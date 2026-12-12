"""Bounded owned chain inputs and shared release ordering."""
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
import hashlib
import json
from pathlib import Path

from . import contracts as c
from .execution import bucket_kind, frame_at, parts_at
from .schedule import encounters
from .chain_finance import financial, fraction, schedule

INPUT = 'moex.chain-input.v1'
RESULT = 'moex.chain-result.v1'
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


def bounds(slot, start, end, active, warmup):
    c.integer(warmup, 'warmup')
    c.require(warmup % c.STEP == 0 and warmup <= max(start,active) and
              end-warmup <= c.MAX_ROWS*c.STEP, 'warmup window')
    last = min(end,slot['lastTradeEnd'])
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


def prefix(targets, specs, decisions, active, start, last):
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
    first_active = next((t for i,t in enumerate(targets) if i >= threshold and start < last and
                         (active < start or t['start'] >= active) and t['availableAt'] < last), None)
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
        return
    lo,hi = parts[0]['start'],parts[-1]['end']
    events = defaultdict(list)
    previous = {}
    anchors = {}
    for p in sorted(frame['schedule'],key=lambda x:x['start']):
        day,a,b = p['tradingDate'],p['start'],p['end']
        last,run = previous.get(day,(lo,None))
        c.require(lo <= last <= a < b <= hi,'schedule scope or overlap')
        if not p['eligible']:
            run = None
        elif a != last or run is None:
            run = a
        previous[day] = b,run
        events[a].append((day,run))
        events[b].append((day,False))
    cursor = lo
    for p in parts:
        c.require(p['start'] == cursor,'schedule gap')
        cursor = p['end']
        events.setdefault(p['start'],[])
    owners = {}
    i = 0
    for t in sorted(events):
        if t == hi:
            break
        for day,run in events[t]:
            if run is False:
                del owners[day]
            else:
                owners[day] = run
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


def _intersect(parts,starts,a,b):
    i = max(0,bisect_right(starts,a)-1)
    return parts[i:bisect_left(starts,b)] if parts and a < parts[-1]['end'] else []


def _retained(m,begin,stop,trade_end):
    rows = m['rows']
    stamps = [r['time'] for r in rows]
    c.require(all(r['blockStart'] < r['end'] for r in rows),'row block after bucket')
    by_frame = {}
    for frame in m['frames']:
        _schedule(frame)
        parts = frame['segments']
        starts = [p['start'] for p in parts]
        by_frame[frame['knownAt']] = starts
        for row,d in zip(rows,frame['dispositions']):
            a,b = row['time'],row['end']
            spans = _intersect(parts,starts,a,b)
            if (not spans or spans[0]['start'] > a or spans[-1]['end'] < b or
                    any(p['state'] in ('unknown','partialTail','mixedUnresolved') for p in spans)):
                allowed = ('coverage_unavailable',)
            elif any(p['state']=='ambiguous' for p in spans):
                # The provider's private coverage flag is omitted for ambiguous parts.
                allowed = ('calendar_reference_unavailable','coverage_unavailable')
            else:
                matches = [p for p in spans if p['eligible'] and p['tradingDate']==row['tradingDate']
                           and p['blockStart']==row['blockStart']]
                allowed = ('calendar_reference_unavailable',) if not matches else (
                    'usable' if len(matches)==len(spans) else 'eligibilityBoundary',)
            c.require(d['status'] in allowed,'row disposition inconsistent with ownership')
    for target in m['targets']:
        frame = frame_at(m,target['availableAt'])
        seen = False
        for span in target['spans']:
            a,b,anchor = span['start'],span['end'],span['blockStart']
            if target['timeframeMinutes'] in (60,120,240):
                c.require((a-anchor)%(target['timeframeMinutes']*60000)==0,'target membership alignment')
            # A rounded read can release a retired target whose last
            # constituent extends past the retained calendar.
            right = min(b,trade_end)
            if frame and a < right:
                parts = _intersect(frame['segments'],by_frame[frame['knownAt']],a,right)
                c.require(parts and parts[0]['start'] <= a and right <= parts[-1]['end'] and
                          all(p['state']=='covered' and p['eligible'] and p['tradingDate']==target['tradingDate']
                              and p['blockStart']==anchor for p in parts),'target membership at release')
            for j in range(bisect_left(stamps,a),bisect_left(stamps,b)):
                seen = True
                c.require(rows[j]['tradingDate']==target['tradingDate'] and rows[j]['blockStart']==anchor
                          and (not frame or frame['dispositions'][j]['status']=='usable'),'target membership row')
        c.require(seen or target['start'] < begin or target['end'] > stop,'missing retained target observation')


def admit(doc):
    c.version(doc, INPUT)
    c.closed(doc, 'schema family priorSnapshotAt start end timeframeMinutes capital reserve risk slots slices rules expiries amendments selections decisions sources provenance inputId','chain')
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
    windows = [(s,a) for s,a,_ in schedule(doc['slots'],doc['priorSnapshotAt']) if s['snapshotAt'] > start]
    c.require(len(windows) == len(c.sequence(doc['slices'],'slices',1024)), 'slice count')
    total = frames = limits = rows = targets = 0
    for (s,active), m in zip(windows,doc['slices']):
        c.closed(m,'seriesId warmupStart readStart readEnd support rows frames targets readiness restrictions calendarSupportLoss assurance','slice')
        sid = s['seriesId']
        ds = groups.pop(sid, [])
        warm = m['warmupStart']
        left,right = bounds(s,start,end,active,warm)
        c.require(m['seriesId'] == sid and m['support'] in ('present','missingSeries','missingWarmup'), 'slice identity')
        rows += len(c.sequence(m['rows'],'rows'))
        targets += len(c.sequence(m['targets'],'targets'))
        frames += len(c.sequence(m['frames'],'frames',100000))
        c.require(max(rows,targets) <= c.MAX_ROWS and frames <= 100000, 'aggregate market cap')
        specs = features(m['readiness'],warm,False)
        stop = min(end,s['lastTradeEnd'])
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
        a,b = max(start,active), min(end,s['lastTradeEnd'])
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
            for part in frame['schedule']:
                c.require(part['sourceRefs'] == sorted(set(part['sourceRefs'])), 'canonical schedule refs')
            for span in frame['segments']:
                if span['state'] == 'closed':
                    c.require(not span['eligible'] and span['blockStart'] is None, 'closed span')
                if span['eligible']:
                    c.require(span['tradingDate'] is not None and span['blockStart'] is not None and
                              span['blockStart'] <= span['start'], 'eligible span ownership')
        _retained(m,a,b,s['lastTradeEnd'])
        issue = first_gap(m,a,b)
        c.require(bool(issue) == bool(loss), 'calendar witness presence')
        if issue:
            frame,clock,bucket,kind,x,y,_ = issue
            known = loss['knownAt']
            c.require((bucket,kind) == (loss['bucket'],loss['reason']) and
                      (known is None or known <= clock), 'calendar witness timing')
            if kind == 'unsupported':
                bad = next((p for p in parts_at(frame,x,y) if p['state'] not in ('covered','closed')),None)
                if bad and bad['eligible']:
                    c.require(known is None, 'static coverage has no publication')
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
        if m['support'] == 'missingWarmup':
            c.require(not ds and not ts and not specs, 'absent seed')
        ready, needed, _, _ = prefix(ts,specs,ds,active,start,b)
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
