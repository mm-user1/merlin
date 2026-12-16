"""Bounded owned chain inputs and shared release ordering."""
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from heapq import heappop, heappush
from itertools import pairwise
import hashlib
import json
from pathlib import Path

from . import contracts as c
from .execution import bucket_kind, frame_at, parts_at
from .schedule import encounters, normalized, scheduled_runs
from .chain_finance import financial, fraction, schedule, policy_fields

INPUT = 'moex.chain-input.v2'
RESULT = 'moex.chain-result.v2'
SOURCES = tuple('src/moex_execution/chain_'+n+'.py' for n in
                ('contracts','finance','schedule','execution','validation','records')) + (
    'tools/pattern_lab/moex_accounts/chain.py', 'tools/pattern_lab/configuration_study/codec.py')
PHASES = 'initial coverageEnd bucketEnd bucketEndAfterFee close support snapshot claimMark settlement terminal terminalAfterFee activation incoming decision open openAfterFee entry entryAfterFee'.split()


def implementation():
    root = Path(__file__).resolve().parents[2]
    return {**c.implementation(), **{p:hashlib.sha256((root/p).read_bytes()).hexdigest() for p in SOURCES}}


def period(start, end, timeframe, policy):
    c.closed(policy, 'capital reserve risk', 'policy')
    c.integer(policy['capital'], 'capital', 1, 10**18)
    c.integer(policy['reserve'], 'reserve', 0, 10**18)
    r = policy['risk']
    c.closed(r, 'numerator denominator', 'risk')
    fraction(r['numerator'], r['denominator'], 1)
    c.require(c.integer(start,'start') < c.integer(end,'end') and start%c.STEP == end%c.STEP == 0
              and end-start <= c.MAX_ROWS*c.STEP, 'aligned account bounds')
    c.require(c.integer(timeframe,'timeframe') in (5,60,120,240,1440), 'timeframe')


def bounds(period, start, end, warmup):
    active = period.active
    c.integer(warmup, 'warmup')
    c.require(warmup % c.STEP == 0 and warmup <= max(start,active) and
              end-warmup <= c.MAX_ROWS*c.STEP, 'warmup window')
    last = min(end,period.trade_end)
    stop = (last+c.STEP-1)//c.STEP*c.STEP
    if warmup >= last or active >= end:
        return None, None
    return warmup, stop


def restrictions(values, start, end, horizon=None):
    result = []
    seen = set()
    for r in c.sequence(values,'restrictions',100000):
        c.restriction(r)
        refs = sorted(r['sourceRefs'])
        key = (r['start'], r['end'], r['knownAt'], r['reason'], tuple(refs))
        c.require(key not in seen and len(set(refs)) == len(refs), 'duplicate restriction or reference')
        seen.add(key)
        if start < end and r['start'] < end and start < r['end'] and r['knownAt'] < (horizon or end):
            result.append(dict(r, sourceRefs=refs))
    return sorted(result, key=lambda x:tuple(x[k] for k in ('start','end','knownAt','reason','sourceRefs')))


def features(values, warmup, raw):
    result = {}
    for item in c.sequence(values,'features',64):
        c.closed(item, 'feature seedAt lookback'+('' if raw else ' observed firstReadyTargetId'), 'feature')
        name = c.text(item['feature'], 'feature')
        c.require(name not in result, 'duplicate feature')
        result[name] = dict(feature=name, seedAt=c.integer(item['seedAt'],'seed',warmup),
                            lookback=c.integer(item['lookback'],'lookback',1,c.MAX_ROWS))
    return [result[k] for k in sorted(result)]


def release_key(t):
    return t['availableAt'], t['start'], t['tradingDate'], t['end']


def prefix(targets, specs, decisions, period, start, last):
    """Keep distinct observations once, including ignored origins and first readiness."""
    required = {d['targetId'] for d in decisions}
    indices = {t['id']:i for i,t in enumerate(targets)}
    c.require(len(indices) == len(targets) and required <= indices.keys(), 'unknown or duplicate release')
    latest = max((indices[k] for k in required), default=-1)
    threshold = -1
    readiness = []
    for spec in specs:
        n, first = 0, None
        for i,t in enumerate(targets):
            if t['start'] >= spec['seedAt']:
                n += 1
                required.add(t['id'])
                if n == spec['lookback']:
                    first = t['id']
                    break
        threshold = max(threshold, indices[first] if first else len(targets))
        readiness.append(dict(spec, observed=n, firstReadyTargetId=first))
    floor = period.active if period.active >= start else period.origin_floor
    first_active = next((t for i,t in enumerate(targets) if i >= threshold and start < last and
                         t['start'] >= floor and t['availableAt'] < last), None)
    if first_active:
        required.add(first_active['id'])
        latest = max(latest, indices[first_active['id']])
    if specs:
        seed = min(s['seedAt'] for s in specs)
        required.update(t['id'] for t in targets[:latest+1] if t['start'] >= seed)
    return readiness, required, threshold, max(start,first_active['availableAt']) if first_active else None


def grouped(decisions, slots):
    rank = {s['seriesId']:i for i,s in enumerate(slots)}
    groups = defaultdict(list)
    ids = set()
    for d in c.sequence(decisions, 'decisions'):
        c.closed(d, 'id instrumentId targetId originalRelease emittedAt direction bandLow bandHigh stop target maxHoldingMs formula','decision')
        sid = c.text(d['instrumentId'],'instrument')
        c.require(sid in rank and c.text(d['id'],'id') not in ids, 'foreign or duplicate decision')
        c.text(d['targetId'],'target')
        c.integer(d['emittedAt'],'emission')
        ids.add(d['id'])
        groups[sid].append(d)
    return groups, sorted(decisions,key=lambda d:(d['emittedAt'],rank[d['instrumentId']],d['id']))


def required_piece(frame,t,begin,stop,row):
    """Whole bins use v4 rules. At a seam only the exposed piece is required."""
    bucket = t//c.STEP*c.STEP
    a,b = max(begin,bucket),min(stop,bucket+c.STEP)
    parts = parts_at(frame,a,b)
    segment = next((p for p in parts if p['start'] <= t < p['end']),None)
    if b-a == c.STEP:
        return bucket_kind(frame,bucket,row),a,b,segment
    if not segment:
        return 'unknown',t,next((p['start'] for p in parts if p['start'] > t),b),None
    if segment['state'] == 'closed':
        kind = 'closed'
    elif segment['eligible'] and segment['state'] == 'covered':
        kind = 'boundaryFragment'
    else:
        kind = 'unsupported'
    return kind,t,min(b,segment['end']),segment


def first_gap(m,begin,stop):
    # A usable row cannot change a calendar category. Visit only structural
    # edges and row exceptions, without enumerating empty whole bins.
    rows = {r['time']:r for r in m['rows']}
    clocks = {begin,(begin//c.STEP+1)*c.STEP,stop//c.STEP*c.STEP}
    frames = m['frames']
    for i,f in enumerate(frames):
        until = frames[i+1]['knownAt'] if i+1 < len(frames) else stop
        clocks.update(encounters(f,max(f['knownAt'],begin),min(stop,until)))
        clocks.update(d['time'] for d in f['dispositions'] if d['status'] != 'usable'
                      and f['knownAt'] <= d['time'] < until)
    for t in sorted(x for x in clocks if begin <= x < stop):
        frame = frame_at(m,t)
        bucket = t//c.STEP*c.STEP
        row = rows.get(bucket)
        kind,a,b,_ = required_piece(frame,t,begin,stop,row)
        if kind in c.CALENDAR_LOSSES:
            return frame,t,bucket,kind,a,b,row


def _schedule(frame):
    """Sweep both partitions. Only a left-clipped run can have an earlier anchor."""
    parts = frame['segments']
    if not parts:
        c.require(not frame['schedule'], 'schedule without segments')
        return {},[],{},{}
    days = defaultdict(list)
    required = []
    lo,hi = parts[0]['start'],parts[-1]['end']
    events = defaultdict(list)
    previous = {}
    refs = {}
    anchors = {}
    for p in sorted(frame['schedule'],key=lambda x:x['start']):
        day,a,b = p['tradingDate'],p['start'],p['end']
        c.require(refs.setdefault(day,p['sourceRefs']) == p['sourceRefs'],'inconsistent schedule refs')
        last,run = previous.get(day,(lo,None))
        c.require(lo <= last <= a < b <= hi,'schedule scope or overlap')
        if not p['eligible']:
            run = None
        elif a != last or run is None:
            run = a
        pieces = days[day]
        if pieces and pieces[-1][1] == a and pieces[-1][2] == p['eligible']:
            a0,_,eligible = pieces[-1]
            pieces[-1] = a0,b,eligible
        else:
            pieces.append((a,b,p['eligible']))
        previous[day] = b,run
        events[a].append((day,run))
        events[b].append((day,False))
    cursor = lo
    for p in parts:
        c.require(p['start'] == cursor,'schedule gap')
        cursor = p['end']
        events.setdefault(p['start'],[])
    events.setdefault(hi,[])
    owners = {}
    i = 0
    eligible_count = 0
    points = sorted(events)
    for t,end in zip(points,points[1:]):
        for day,run in events[t]:
            if run is False:
                eligible_count -= owners.pop(day) is not None
            else:
                owners[day] = run
                eligible_count += run is not None
        if len(owners)>1 and eligible_count:
            required.append((t,end))
        if t >= parts[i]['end']:
            i += 1
        p = parts[i]
        day,run = next(iter(owners.items())) if len(owners)==1 else (None,None)
        anchor = p['blockStart']
        if run is not None:
            if run == lo:
                c.require(anchor is not None and anchor <= lo,'schedule clipped run')
                run = anchors.setdefault(day,anchor)
            valid = p['state'] not in ('closed','ambiguous') and anchor == run
        else:
            state = 'ambiguous' if len(owners)>1 else 'closed' if owners else 'unknown'
            valid = p['state'] == state and anchor is None
        c.require(valid and p['eligible'] == (run is not None) and p['tradingDate'] == day,
                  'schedule and segment ownership')
    # The first visible run may start at a hidden date scope or have an
    # omitted predecessor. An earlier component rules out that scope start.
    established = {}
    for day,pieces in days.items():
        for i,(a,_,eligible) in enumerate(pieces):
            if i and eligible:
                _,end,prior = pieces[i-1]
                established[day,a] = not prior and end==a and bool(refs[day])
    return days,required,anchors,established


def _intersect(parts,starts,a,b):
    i = max(0,bisect_right(starts,a)-1)
    return parts[i:bisect_left(starts,b)] if parts and a < parts[-1]['end'] else []


PHYSICAL_CLOSURE = 'n2PhysicalClosure'
MASKED_GAP = 'n2MaskedGap'
MARKERS = (PHYSICAL_CLOSURE,MASKED_GAP)


def history_start(m,begin,stop):
    if m['support'] != 'present' or begin >= stop:
        return begin
    return min(begin,min((f['seedAt'] for f in m['readiness']),default=begin))


def collector_calendar(m):
    a = m['assurance']
    return a['kind']=='providerRelativeReconstructed' and a['calendarMode']=='evidencedAnnouncements'


def history_pieces(p,required,seed,begin):
    """Eligible warmup time, including overlap with at least one eligible owner."""
    a,b = max(seed,p['start']),min(begin,p['end'])
    if a < b:
        if p['eligible']:
            yield a,b
        elif p['state']=='ambiguous':
            yield from _requirements(required,a,b)


def _history_prices(frame,required,seed,begin,collector):
    """Check reserved reasons against independently established ownership."""
    for p in frame['segments']:
        reason = p['reason']
        if reason in MARKERS:
            c.require(p['state']=='ambiguous' if reason==MASKED_GAP else
                      collector and p['state'] in ('covered','ambiguous'),'warmup marker state')
        length = 0
        for a,b in history_pieces(p,required,seed,begin):
            length += b-a
            if reason==PHYSICAL_CLOSURE:
                yield a,b,'closure'
            elif reason==MASKED_GAP or p['state'] not in ('covered','ambiguous'):
                yield a,b,'missing'
            else:
                yield a,b,'covered'
        c.require(reason not in MARKERS or length==p['end']-p['start'],'warmup marker scope')


def _check_openings(frame,until):
    # A collector closure in a whole opening already visible at that opening
    # would have failed the provider preflight, even if later withdrawn.
    parts = frame['segments']
    if not any(p['reason']==PHYSICAL_CLOSURE and p['eligible'] for p in parts):
        return
    # A change in price support cannot interrupt an eligible calendar run.
    runs = scheduled_runs(parts)
    i = 0
    for p in parts:
        if p['reason']!=PHYSICAL_CLOSURE or not p['eligible']:
            continue
        while runs[i]['end'] <= p['start']:
            i += 1
        left = max(runs[i]['start'],frame['knownAt'])
        first = max((left+c.STEP-1)//c.STEP,p['start']//c.STEP)*c.STEP
        c.require(first >= min(until,p['end']) or first+c.STEP > runs[i]['end'],
                  'warmup closure on eligible opening')


def _check_history(intervals,spans):
    # All views exposing a physical interval describe the same supply.
    # A release requires covered constituents even before the first view.
    end,prior,i = 0,None,0
    for a,b,kind in sorted(intervals):
        if a < end:
            c.require(kind==prior,'inconsistent warmup coverage')
        if kind=='missing':
            while i < len(spans) and spans[i][1] <= a:
                i += 1
            c.require(i==len(spans) or spans[i][0]>=b,'target on missing warmup coverage')
        prior,end = kind,max(end,b)


def _static_prices(m,trade_end,positives):
    """Union of actual price evidence. Schedule-only tails convey no prices."""
    if m['readEnd'] is None:
        return ([],[]),([],[])
    lo,hi = m['readStart'],min(trade_end,m['readEnd'])
    intervals = [(max(lo,p['start']),min(hi,p['end']),p['state']=='covered')
                 for f in m['frames'] for p in f['segments']
                 if p['eligible'] and p['start'] < hi and lo < p['end']]
    intervals.extend((max(lo,a),min(hi,b),True) for a,b in positives if a < hi and lo < b)
    intervals.sort()
    merged = []
    for a,b,ok in intervals:
        if merged and a <= merged[-1][1]:
            x,y,prior = merged[-1]
            c.require(a == y or prior == ok,'row disposition inconsistent with static coverage')
            if prior == ok:
                merged[-1] = x,max(y,b),ok
                continue
        merged.append((a,b,ok))
    return tuple(([x for x,y,k in merged if k==ok],[y for x,y,k in merged if k==ok]) for ok in (False,True))


def _requirements(required,a,b):
    for i in range(max(0,bisect_left(required,(a,))-1),len(required)):
        x,y = required[i]
        if x >= b:
            break
        if y <= a:
            continue
        yield max(x,a),min(y,b)


def _ambiguous_status(required,prices):
    # A proven missing piece outranks every reference issue.
    (missing,ends),(covered,stops) = prices
    unknown = False
    for x,y in required:
        if bisect_right(ends,x) < bisect_left(missing,y):
            return ('coverage_unavailable',)
        j = bisect_right(covered,x)-1
        unknown |= j < 0 or stops[j] < y
    if unknown:
        return ('calendar_reference_unavailable','coverage_unavailable')
    return ('calendar_reference_unavailable',)


def _daily_definition(target,pieces,anchors,limit):
    """Compare maximal eligible runs across the retained publishing date."""
    # Even closed flanks must partition a complete date. Outer scope can be hidden.
    if any(left[1] < right[0] for left,right in pairwise(pieces)):
        return False
    a,b = target['start'],min(target['end'],limit)
    # Only the last aligned constituent can cross the trade cutoff.
    actual = [(anchors.get(target['tradingDate'],x) if i==0 else x,y)
              for i,(x,y,on) in enumerate(pieces) if on]
    if len(actual) != len(target['spans']):
        return False
    expected = [(p['start'],min(p['end'],limit)) for p in target['spans']]
    return (expected == actual and
            sum(min(b,y)-max(a,x) for x,y,_ in pieces if x < b and a < y) == b-a)


def _intraday_definition(target,days,anchors,lo,limit):
    # An entirely ambiguous left-clipped run can hide its true anchor.
    day = target['tradingDate']
    a,b = target['start'],min(target['end'],limit)
    ref = target['spans'][0]['blockStart']
    pieces = days.get(day,())
    i = bisect_left(pieces,(b,))-1
    if i < 0:
        return False
    x,y,on = pieces[i]
    if not on or x > a or y < b:
        return False
    if x == lo and day not in anchors and ref <= lo:
        return None
    return (anchors.get(day,x) if x == lo else x) == ref


def _supported(target,parts,starts):
    # The definition check already established continuous date membership.
    return all(p['state']=='covered' and p['tradingDate']==target['tradingDate']
               and p['blockStart']==s['blockStart']
               for s in target['spans'] for p in _intersect(parts,starts,s['start'],s['end']))


def _targets(m,starts,views,begin,stop,limit):
    """Account for each required view once by range-adding supported starts."""
    targets = m['targets']
    if not targets:
        return
    frames = m['frames']
    clocks = [f['knownAt'] for f in frames]
    rows = m['rows']
    stamps = [r['time'] for r in rows]
    daily = targets[0]['timeframeMinutes']==1440
    derived = targets[0]['timeframeMinutes'] in (60,120,240)
    events = defaultdict(list)
    # A target is live from its release view up to the claimed withdrawal.
    # Check release and withdrawal directly. Sum support over the intervening
    # views with two prefix queries, including pre-start releases still live.
    queries = defaultdict(list)
    counts = defaultdict(int)
    for target in targets:
        first = bisect_right(clocks,target['availableAt'])-1
        frame = frames[first] if first >= 0 else None
        seen = False
        day = target['tradingDate']
        for span in target['spans']:
            a,b,anchor = span['start'],span['end'],span['blockStart']
            if derived:
                c.require((a-anchor)%(target['timeframeMinutes']*60000)==0,'target membership alignment')
            right = min(b,limit)
            if frame and a < right:
                if derived:
                    c.require(views[first][2].get((day,anchor)) is not False,'target membership anchor')
                parts = _intersect(frame['segments'],starts[first],a,right)
                c.require(parts and parts[0]['start'] <= a and right <= parts[-1]['end'] and
                          all(p['state']=='covered' and p['eligible'] and p['tradingDate']==day
                              and p['blockStart']==anchor for p in parts),'target membership at release')
            for j in range(bisect_left(stamps,a),bisect_left(stamps,b)):
                seen = True
                c.require(rows[j]['tradingDate']==day and rows[j]['blockStart']==anchor
                          and (not frame or frame['dispositions'][j]['status']=='usable'),'target membership row')
        c.require(seen or target['start'] < begin or target['end'] > stop,'missing retained target observation')
        if daily:
            c.require(all(p['blockStart']==p['start'] for p in target['spans']),
                      'daily membership or anchor')
            if frame:
                c.require(_daily_definition(target,views[first][0].get(day,()),views[first][1],limit),'daily membership')
        loss = target['contradiction']
        if loss:
            c.require(m['assurance']['calendarMode']!='reconstructedZeroLatency','target contradiction on reconstruction')
        if not daily:
            key = day,target['spans'][0]['blockStart']
            run = events[key]
            # Exclusive expiry in ms. A constituent loss still requires the
            # definition at its own clock. A definition loss expires immediately.
            expiry = c.MAX_STAMP+1
            if loss:
                expiry = loss['knownAt'] + int(loss['reason']=='constituentsUnsupported')
            run.append((target['availableAt'],0,target['end'],expiry))
        last = bisect_left(clocks,loss['knownAt']) if loss else len(frames)
        left = max(0,first)
        if last > left:
            queries[left].append((target,-1))
            queries[last].append((target,1))
            counts[target['id']] = left-last
        if not loss:
            continue
        if loss['knownAt'] < clocks[0]:
            # Without a view, only a required definition reaching at least
            # this far proves the aligned prefix still fits the run.
            if not daily and loss['reason']=='definitionChanged':
                run.append((loss['knownAt'],1,target['end'],None))
            continue
        complete = target['end'] <= limit
        exact = target['timeframeMinutes']==5 and complete
        support_loss = loss['reason']=='constituentsUnsupported'
        # A hidden revision can occur inside an otherwise unchanged view.
        at = bisect_right(clocks,loss['knownAt'])-1
        if clocks[at] != loss['knownAt']:
            c.require(not exact and not (complete and support_loss),'target contradiction clock')
        parts = frames[at]['segments']
        days,anchors,established = views[at]
        if daily:
            defined = _daily_definition(target,days.get(day,()),anchors,limit)
        else:
            defined = _intraday_definition(target,days,anchors,parts[0]['start'] if parts else None,limit)
        if not daily:
            status = established.get(key) if derived else None
            if status is False:
                defined = False
            elif complete and not support_loss and (defined is None or derived and defined):
                # Visible geometry supplies the length. Any required candle
                # on this run proves its start (and derived establishment).
                c.require(status is None,'target contradiction on established run')
                run.append((loss['knownAt'],1,0,None))
        if defined is False:
            c.require(not support_loss,'target contradiction definition')
        elif complete and (exact or support_loss):
            c.require(not _supported(target,parts,starts[at]) and (not exact or defined is None or support_loss),
                      'target contradiction support')

    for changes in events.values():
        # Releases precede queries at ties. Discard expired heap heads lazily.
        required = []
        for clock,query,end,expiry in sorted(changes):
            if not query:
                heappush(required,(-end,expiry))
                continue
            while required and required[0][1] <= clock:
                heappop(required)
            c.require(not required or -required[0][0] < end,'target contradiction on shared run')
    _count_views(m,limit,starts,views,queries,counts)


def _count_views(m,limit,starts,views,queries,counts):
    # Fenwick difference counters per date/block. Whole views of thousands
    # of warm targets take one update per covered run, even without price rows.
    frames,targets = m['frames'],m['targets']
    minutes = targets[0]['timeframeMinutes']
    by_owner = defaultdict(list)
    by_day = {}
    for t in targets:
        day = t['tradingDate']
        if minutes == 1440:
            c.require(day not in by_day,'duplicate daily membership')
            by_day[day] = t
        else:
            by_owner[day,t['spans'][0]['blockStart']].append(t['start'])
    for values in by_owner.values():
        values.sort()
    counters = {key:[0]*(len(values)+1) for key,values in by_owner.items()}
    daily_counts = defaultdict(int)
    for i in range(len(frames)+1):
        for target,sign in queries[i]:
            day = target['tradingDate']
            if by_day:
                total = daily_counts[day]
            else:
                key = day,target['spans'][0]['blockStart']
                j = bisect_left(by_owner[key],target['start'])+1
                total = 0
                while j:
                    total += counters[key][j]
                    j -= j & -j
            counts[target['id']] += sign*total
        if i == len(frames):
            break
        parts = frames[i]['segments']
        if by_day:
            for day,pieces in views[i][0].items():
                t = by_day.get(day)
                if t and _daily_definition(t,pieces,views[i][1],limit) and _supported(t,parts,starts[i]):
                    daily_counts[day] += 1
            continue
        step = minutes*60000
        for p in normalized(parts):
            key = p['tradingDate'],p['blockStart']
            if p['state']!='covered' or key not in by_owner:
                continue
            if minutes!=5 and views[i][2].get(key) is False:
                continue
            values = by_owner[key]
            left = bisect_left(values,p['start'])
            right = bisect_left(values,limit) if p['end'] >= limit else bisect_right(values,p['end']-step)
            if left < right:
                tree = counters[key]
                for j,delta in ((left+1,1),(right+1,-1)):
                    while j < len(tree):
                        tree[j] += delta
                        j += j & -j
    c.require(not any(counts.values()),'target contradiction missing or delayed')


def _retained(m,begin,stop,trade_end,target_spans):
    rows = m['rows']
    positives,ambiguous = [],[]
    c.require(all(r['blockStart'] < r['end'] for r in rows),'row block after bucket')
    by_frame,views = [],[]
    seed = history_start(m,begin,stop)
    history = []
    collector = collector_calendar(m)
    for i,frame in enumerate(m['frames']):
        days,required,anchors,established = _schedule(frame)
        views.append((days,anchors,established))
        history.extend(_history_prices(frame,required,seed,begin,collector))
        if collector and seed < begin:
            _check_openings(frame,m['frames'][i+1]['knownAt'] if i+1<len(m['frames']) else begin)
        parts = frame['segments']
        starts = [p['start'] for p in parts]
        by_frame.append(starts)
        for row,d in zip(rows,frame['dispositions']):
            a,b = row['time'],row['end']
            spans = _intersect(parts,starts,a,b)
            if (not spans or spans[0]['start'] > a or spans[-1]['end'] < b or
                    any(p['state'] in ('unknown','partialTail','mixedUnresolved') for p in spans)):
                allowed = ('coverage_unavailable',)
            elif any(p['state']=='ambiguous' for p in spans):
                pieces = list(_requirements(required,a,b))
                if d['status']=='calendar_reference_unavailable':
                    # Coverage failure would have won on any required piece.
                    positives.extend(pieces)
                ambiguous.append((pieces,d['status']))
                continue
            else:
                matches = [p for p in spans if p['eligible'] and p['tradingDate']==row['tradingDate']
                           and p['blockStart']==row['blockStart']]
                allowed = ('calendar_reference_unavailable',) if not matches else (
                    'usable' if len(matches)==len(spans) else 'eligibilityBoundary',)
            c.require(d['status'] in allowed,'row disposition inconsistent with ownership')
    _check_history(history,target_spans)
    prices = _static_prices(m,trade_end,positives)
    for pieces,status in ambiguous:
        c.require(status in _ambiguous_status(pieces,prices),'row disposition inconsistent with coverage')
    _targets(m,by_frame,views,begin,stop,trade_end)


def _date_window(frame,x,y,point):
    # Find the maximal interval containing point with a constant owner set.
    # An incidental split of one date cannot shorten this window.
    left,right = x,y
    ends = {}
    for p in sorted(frame['schedule'],key=lambda p:p['start']):
        day,a,b = p['tradingDate'],p['start'],p['end']
        if ends.get(day) != a:
            for t in (ends.get(day,x),a):
                if t <= point:
                    left = max(left,t)
                else:
                    right = min(right,t)
        ends[day] = b
    for t in ends.values():
        if t <= point:
            left = max(left,t)
        else:
            right = min(right,t)
    return left,right


def _selected_windows(frame,kind,x,y,row):
    """Select the same decisive local fact as the guard, ignoring text splits."""
    parts = normalized(parts_at(frame,x,y))
    if kind == 'unknown':
        point = x if not parts or parts[0]['start'] > x else parts[-1]['end']
        return 'hole',[(point,point+1)]
    if kind == 'unsupported':
        bad = next((p for p in parts if p['state'] not in ('covered','closed')),None)
        if bad:
            if bad['eligible']:
                return 'static',[]
            point = max(x,bad['start'])
            if bad['state']=='ambiguous':
                return 'dates',[_date_window(frame,x,y,point)]
            return 'hole',[(point,point+1)]
        selected = [next(p for p in parts if p['eligible']==flag) for flag in (False,True)]
        dimension = 'eligibility'
    elif kind == 'mixed':
        selected = parts[:2]
        dimension = 'eligibility' if selected[0]['tradingDate']!=selected[1]['tradingDate'] else 'reference'
    else:
        selected = parts[:1]
        dimension = 'dates' if row and row['tradingDate']!=parts[0]['tradingDate'] else 'reference'
    windows = []
    for p in selected:
        a,b = max(x,p['start']),min(y,p['end'])
        if dimension=='eligibility':
            for other in parts:
                if other['start']==b and other['tradingDate']==p['tradingDate'] and other['eligible']==p['eligible']:
                    b = min(y,other['end'])
        windows.append((a,b))
    return dimension,windows


def _local_fact(frame,dimension,a,b):
    if dimension in ('dates','hole'):
        # The selected date set holds throughout iff exactly these dates
        # own the entire window. A partial overlap breaks the episode.
        lengths = defaultdict(int)
        for p in frame['schedule']:
            size = min(b,p['end'])-max(a,p['start'])
            if size > 0:
                lengths[p['tradingDate']] += size
        return lengths
    parts = parts_at(frame,a,b)
    if not parts or parts[0]['start'] > a or parts[-1]['end'] < b:
        return None
    return {(p['tradingDate'],p['eligible'],p['blockStart'] if dimension=='reference' else None)
            for p in parts}


def _publication(m,issue,known):
    frame,_,_,kind,x,y,row = issue
    dimension,windows = _selected_windows(frame,kind,x,y,row)
    if dimension=='static' or m['assurance']['calendarMode']=='reconstructedZeroLatency':
        c.require(known is None,'calendar witness without publication')
        return
    if dimension=='hole' and known is None:
        # Exact adjacency proves a publication, even without a prior owner.
        # Only the selected point below determines the episode's lower bound.
        left,right = _date_window(frame,x,y,windows[0][0])
        c.require(not any(p['end']==left or p['start']==right for p in frame['schedule']),
                  'calendar witness missing at gap edge')

    def signature(view):
        return [_local_fact(view,dimension,a,b) for a,b in windows]

    fact = signature(frame)
    first = frame['knownAt']
    for prior in reversed(m['frames']):
        if prior['knownAt'] >= first:
            continue
        if signature(prior) != fact:
            # Even with an observed withdrawal, a higher-priority hidden
            # date/scope can become the winning explanation up to detection.
            c.require(known is not None and (first <= known if dimension=='hole' else first == known),
                      'calendar witness episode')
            return
        first = prior['knownAt']
    if dimension!='hole':
        c.require(known is not None and known <= first,'calendar witness prehistory')


def admit(doc):
    c.version(doc, INPUT)
    c.closed(doc, 'schema family start end timeframeMinutes capital reserve risk slots slices rules expiries amendments selections decisions sources provenance inputId '+policy_fields(doc),'chain')
    c.require(doc['sources'] == implementation(), 'chain implementation inventory mismatch')
    start, end = doc['start'], doc['end']
    period(start,end,doc['timeframeMinutes'],{k:doc[k] for k in ('capital','reserve','risk')})
    projection = financial(doc, start, end)
    c.require(all(doc[k] == v for k,v in projection.items()), 'noncanonical financial projection')
    groups, ordered = grouped(doc['decisions'],doc['slots'])
    c.require(ordered == doc['decisions'], 'decision order')
    provenance = doc['provenance']
    c.closed(provenance, 'bundleId generationId readers', 'provenance')
    for key in ('bundleId','generationId'):
        c.sha256(provenance[key],key)
    readers = c.sequence(provenance['readers'],'readers',1024)
    for r in readers:
        c.closed(r,'seriesId readerIdentity cardFinancial coverageSourceRefs','reader')
        c.sha256(r['readerIdentity'],'reader identity')
        c.reader_fields(r)
        for refs in (r['cardFinancial']['references'],r['coverageSourceRefs']):
            c.require(refs == sorted(set(refs)), 'canonical reader refs')
    expected = []
    windows = [p for p in schedule(doc) if p.retirement > start]
    c.require(len(windows) == len(c.sequence(doc['slices'],'slices',1024)), 'slice count')
    total = frames = limits = rows = targets = 0
    for window, m in zip(windows,doc['slices']):
        s, active = window.slot, window.active
        c.closed(m,'seriesId warmupStart readStart readEnd support rows frames targets readiness restrictions calendarSupportLoss assurance','slice')
        sid = s['seriesId']
        ds = groups.pop(sid, [])
        warm = m['warmupStart']
        left,right = bounds(window,start,end,warm)
        c.require(m['seriesId'] == sid and m['support'] in ('present','missingSeries','missingWarmup'), 'slice identity')
        rows += len(c.sequence(m['rows'],'rows'))
        targets += len(c.sequence(m['targets'],'targets'))
        frames += len(c.sequence(m['frames'],'frames',100000))
        c.require(max(rows,targets) <= c.MAX_ROWS and frames <= 100000, 'aggregate market cap')
        specs = features(m['readiness'],warm,False)
        stop = min(end,window.trade_end)
        c.require(restrictions(m['restrictions'], max(active,start), stop, end) == m['restrictions'], 'restriction scope')
        limits += len(m['restrictions'])
        if m['support'] == 'missingSeries':
            c.require(all(m[k] == [] for k in ('rows','frames','targets','readiness')) and not ds and
                      all(m[k] is None for k in ('readStart','readEnd','calendarSupportLoss','assurance')), 'absent series')
            continue
        expected.append(sid)
        for k in ('readStart','readEnd'):
            c.optional_integer(m[k],k)
        c.require((m['readStart'],m['readEnd']) == (left,right), 'price window')
        if right:
            total += (right-left)//c.STEP
        local = dict(m, decisions=ds)
        loss = m['calendarSupportLoss']
        a,b = max(start,active), min(end,window.trade_end)
        if loss is not None:
            c.closed(loss,'bucket reason knownAt','calendar loss')
            t = c.integer(loss['bucket'],'loss bucket')
            c.optional_integer(loss['knownAt'],'publication')
            c.require(t%c.STEP == 0 and t < b and a < t+c.STEP and loss['reason'] in c.CALENDAR_LOSSES
                      and (loss['knownAt'] is None or loss['knownAt'] < end), 'calendar witness')
        c.market_fields(local,dict(warmupStart=warm,start=start,end=end),dict(id=sid))
        c.require(m['frames'] and m['frames'][0]['knownAt'] <= start and
                  all(f['knownAt'] > start for f in m['frames'][1:]), 'notice frames')
        c.require(all(a <= r['time'] and r['end'] <= b for r in m['rows']), 'whole price ownership')
        for frame in m['frames']:
            c.require(all(p['end'] <= window.trade_end for field in ('schedule','segments')
                          for p in frame[field]), 'calendar beyond trading boundary')
            for part in frame['schedule']:
                c.require(part['sourceRefs'] == sorted(set(part['sourceRefs'])), 'canonical schedule refs')
            for span in frame['segments']:
                if span['state'] == 'closed':
                    c.require(not span['eligible'] and span['blockStart'] is None, 'closed span')
                if span['eligible']:
                    c.require(span['tradingDate'] is not None and span['blockStart'] is not None and
                              span['blockStart'] <= span['start'], 'eligible span ownership')
        ts = m['targets']
        for item in [*m['rows'],*ts]:
            day = item['tradingDate']
            try:
                c.require(date.fromisoformat(day).isoformat() == day and s['listing'] <= day <= s['maturity'],
                          'dated market evidence')
            except ValueError as exc:
                raise c.AccountError('invalid market date') from exc
        for t in ts:
            c.require(all(p['start']%c.STEP == p['end']%c.STEP == 0 for p in t['spans']),
                      'unaligned constituent')
            if doc['timeframeMinutes'] != 1440:
                c.require(len(t['spans']) == 1 and t['end']-t['start'] == doc['timeframeMinutes']*60000,
                          'intraday target duration')
        c.require(ts == sorted(ts,key=release_key) and all(t['timeframeMinutes'] == doc['timeframeMinutes']
                  and right and t['end'] <= right for t in ts), 'target scope/order')
        spans = sorted((p['start'],p['end']) for t in ts for p in t['spans'])
        c.require(all(u[1] <= v[0] for u,v in zip(spans,spans[1:])),'target membership overlap')
        _retained(m,a,b,window.trade_end,spans)
        issue = first_gap(m,a,b)
        c.require(bool(issue) == bool(loss), 'calendar witness presence')
        if issue:
            _,clock,bucket,kind,_,_,_ = issue
            known = loss['knownAt']
            c.require((bucket,kind) == (loss['bucket'],loss['reason']) and
                      (known is None or known <= clock), 'calendar witness timing')
            _publication(m,issue,known)
        if m['support'] == 'missingWarmup':
            c.require(not ds and not ts and not specs, 'absent seed')
        ready, needed, _, _ = prefix(ts,specs,ds,window,start,b)
        c.require(len(needed) == len(ts) and c.bounded_json(ready) == c.bounded_json(m['readiness']), 'readiness projection')
    c.require(total <= c.MAX_ROWS and limits <= 100000, 'aggregate cap')
    c.require(not groups and expected == [r['seriesId'] for r in readers], 'reader/decision binding')
    c.require(doc['inputId'] == c.digest(c.economic(doc)), 'chain input identity')
    return doc


@dataclass(frozen=True)
class PreparedChain:
    raw: bytes

    def __post_init__(self):
        self.document()

    def document(self):
        raw = getattr(self,'raw',None)
        c.require(type(raw) is bytes and len(raw) <= c.MAX_BYTES, 'owned bounded chain bytes')
        try:
            doc = json.loads(raw)
        except (ValueError, RecursionError) as exc:
            raise c.AccountError('invalid chain JSON') from exc
        c.require(c.bounded_json(doc) == raw, 'canonical chain bytes')
        return admit(doc)

    def __reduce__(self):
        return PreparedChain, (self.raw,)
