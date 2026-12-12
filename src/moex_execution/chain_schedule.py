"""Causal geometry and bounded fact indexes. No financial or order transitions."""
from bisect import bisect_right
from collections import defaultdict

from . import contracts as c
from .chain_finance import schedule
from .chain_contracts import prefix
from .schedule import encounters, scheduled_eligible, scheduled_runs, normalized
from .execution import parts_at, frame_at, bucket_kind

STEP = c.STEP


def ceil(t):
    return (t+STEP-1)//STEP*STEP


def closed_span(a,b,s):
    return dict(start=a,end=b,state='closed',eligible=False,tradingDate=None,
                blockStart=None,seriesId=s['seriesId'],knownAt=s['knownAt'])


def duty_spans(windows, time):
    """Fold closures across contracts, but coalesce eligible runs only locally."""
    spans = []
    for w in windows:
        s = w.slot
        last, snapshot = s['lastTradeEnd'], s['snapshotAt']
        wait = w.begin_wait
        if wait < w.active:
            spans.append(closed_span(wait,w.active,s))
        frame = frame_at(w.data,time)
        if frame:
            for p in scheduled_runs(frame['segments']):
                a,b = max(w.active,p['start']),min(last,p['end'])
                if a < b:
                    spans.append(dict(p,start=a,end=b,seriesId=w.sid))
        if max(last,w.active) < snapshot:
            spans.append(closed_span(max(last,w.active),snapshot,s))
    result = []
    opening = previous = None
    participants = set()
    i = 0
    while i < len(spans):
        p = spans[i]
        if previous != p['start']:
            opening = None
            participants.clear()
        if scheduled_eligible(p):
            candidate = (p['end']//STEP-1)*STEP
            if candidate >= p['start']:
                opening = candidate
                participants.clear()
            participants.add(p['seriesId'])
        elif p['state'] == 'closed':
            a = p['start']
            participants.add(p['seriesId'])
            while i+1 < len(spans) and spans[i+1]['state'] == 'closed' and spans[i+1]['start'] == p['end']:
                i += 1
                p = spans[i]
                participants.add(p['seriesId'])
            edge = p['end']
            if edge-a >= c.DAY:
                after = spans[i+1] if i+1 < len(spans) else None
                reopen = edge if after and after['start'] == edge and scheduled_eligible(after) else None
                result.append((dict(flatten=opening,start=a,reopen=reopen),tuple(sorted(participants))))
        else:
            opening = None
            participants.clear()
        previous = p['end']
        i += 1
    return result


class Window:
    def __init__(self, slot, active, prior, data, doc, decisions, rules):
        self.slot, self.active, self.data = slot, active, data
        self.sid = slot['seriesId']
        self.begin_wait = prior if prior is not None else doc['start']
        self.begin = max(active,doc['start'])
        self.stop = min(slot['lastTradeEnd'],doc['end'])
        self.end = min(slot['snapshotAt'],doc['end'])
        self.rows = {r['time']:r for r in data['rows']}
        self.rules = rules
        self.rule_times = [r['effectiveAt'] for r in rules]
        self.targets = data['targets']
        self.index = {t['id']:i for i,t in enumerate(self.targets)}
        self.seed = min((f['seedAt'] for f in data['readiness']),default=None)
        _,_,self.ready,self.first = prefix(self.targets,data['readiness'],decisions,active,doc['start'],self.stop)

    def rule(self,t):
        i = bisect_right(self.rule_times,t)
        return self.rules[i-1] if i else None

    def dependencies(self,d):
        index = self.index[d['targetId']]
        if self.seed is not None:
            for i in range(index):
                origin = self.targets[i]
                if origin['start'] >= self.seed:
                    yield origin
        yield self.targets[index]

    def market(self,t):
        """Return elapsed coverage fact, opening row, or unconditional loss."""
        s = self.slot
        if t < self.active or t >= self.stop:
            return closed_span(t,self.end,s), None, None
        frame = frame_at(self.data,t)
        bucket = t//STEP*STEP
        a,b = max(bucket,self.begin),min(bucket+STEP,self.stop)
        parts = parts_at(frame,a,b)
        segment = next((p for p in parts if p['start'] <= t < p['end']),None)
        split = b-a != STEP
        if split:
            if not segment:
                kind = 'unknown'
            elif segment['state'] == 'closed':
                kind = 'closed'
            elif segment['eligible'] and segment['state'] == 'covered':
                kind = 'boundaryFragment'
            else:
                kind = 'unsupported'
        else:
            kind = bucket_kind(frame,bucket,self.rows.get(bucket))
        if kind not in ('covered','closed','boundaryFragment'):
            known = t if kind == 'zeroVolume' else None
            if not split and kind != 'zeroVolume':
                witness = self.data['calendarSupportLoss']
                c.require(witness and (witness['bucket'],witness['reason']) == (bucket,kind), 'calendar evidence mismatch')
                known = witness['knownAt']
                c.require(known is None or known <= t, 'future loss publication')
            elif split and self.data['assurance']['calendarMode'] == 'evidencedAnnouncements':
                known = frame['knownAt']
            return None,None,dict(reason=kind,start=a,end=b,knownAt=known)
        fact = dict(start=t,end=min(segment['end'],b),seriesId=self.sid,knownAt=frame['knownAt'],
                    state=kind,eligible=kind == 'covered',tradingDate=segment['tradingDate'],
                    blockStart=segment['blockStart'])
        return fact, self.rows.get(t) if kind == 'covered' else None, None

    def deadline(self, d, t):
        for p in normalized(frame_at(self.data,t)['segments']):
            if p['eligible'] and p['state'] == 'covered':
                first = ceil(max(p['start'],self.begin,d['emittedAt']))
                if first+STEP <= min(self.stop,p['end']):
                    return p['end']
        return None

    def changed(self, fact, frame):
        a,b = fact['start'],fact['end']
        if a < self.active or a >= self.stop:
            return False
        parts = parts_at(frame,a,b)
        if not parts or parts[0]['start'] > a or parts[-1]['end'] < b or any(
                x['end'] != y['start'] for x,y in zip(parts,parts[1:])):
            return True
        state = 'covered' if fact['state'] == 'boundaryFragment' else fact['state']
        return any(p['state'] != state or p['eligible'] != (state == 'covered') or
                   any(p[k] != fact[k] for k in ('tradingDate','blockStart')) for p in parts)


class Timeline:
    def __init__(self, doc):
        self.start,self.end = start,end = doc['start'],doc['end']
        self.rank = {s['seriesId']:i for i,s in enumerate(doc['slots'])}
        self.emissions = defaultdict(list)
        self.revisions = defaultdict(list)
        self.discovered = defaultdict(list)
        self.restrictions = defaultdict(list)
        self.amendments = {}
        self.challenges = defaultdict(list)
        self.expiries = {x['seriesId']:x for x in doc['expiries']}
        self.windows = {}
        self.retiring = {}
        self.breaks = {}
        self.snapshots = []
        rules, decisions = defaultdict(list), defaultdict(list)
        times = {start,end}
        for d in doc['decisions']:
            decisions[d['instrumentId']].append(d)
            self.emissions[d['emittedAt']].append(d)
            times.add(d['emittedAt'])
        for r in doc['rules']:
            rules[r['seriesId']].append(r)
            times.add(r['effectiveAt'])
        for x in doc['expiries']:
            times.update((x['usableAt'],x['completionAt']))
        for a in doc['amendments']:
            dep = 'rule/'+a['ruleId'] if a['ruleId'] else a['kind']
            self.amendments.setdefault((a['seriesId'],dep),a['discoveredAt'])
            self.challenges[a['discoveredAt']].append((a['seriesId'],dep))
            times.add(a['discoveredAt'])
        slices = {m['seriesId']:m for m in doc['slices']}
        for slot,active,prior in schedule(doc['slots'],doc['priorSnapshotAt']):
            sid = slot['seriesId']
            if sid not in slices:
                continue
            w = Window(slot,active,prior,slices[sid],doc,decisions[sid],rules[sid])
            self.windows[sid] = w
            self.snapshots.append(slot['snapshotAt'])
            self.retiring[slot['snapshotAt']] = w
            times.update((w.begin,w.stop,w.end,w.first,ceil(w.begin),w.stop//STEP*STEP))
            for r in w.rows.values():
                times.update((r['time'],r['end']))
            for x in w.data['restrictions']:
                t = max(x['start'],w.begin,x['knownAt'])
                self.restrictions[t].append((w,x))
                times.add(t)
            for x in w.targets:
                if x['contradiction']:
                    t = x['contradiction']['knownAt']
                    times.add(t)
                    self.discovered[t].append((sid,x))
            frames = w.data['frames']
            for i,f in enumerate(frames):
                t = max(start,f['knownAt'])
                self.revisions[t].append((w,f))
                until = frames[i+1]['knownAt'] if i+1 < len(frames) else end
                times.add(t)
                times.update(encounters(f,t,until))
        # A change in one contract can create an earlier duty on another.
        # Keep the as-of breaks, never a cross-product of copied price frames.
        self.changes = sorted({start,*self.revisions})
        size = 0
        for t in self.changes:
            duties = duty_spans(self.windows.values(),t)
            size += sum(1+len(ids) for _,ids in duties)
            c.require(size <= c.MAX_ROWS, 'calendar join bound')
            self.breaks[t] = duties
            for duty,_ in duties:
                times.update(duty.values())
        self.clocks = sorted(t for t in times if t is not None and start <= t <= end)

    def owner(self,t):
        i = bisect_right(self.snapshots,t)
        return self.retiring[self.snapshots[i]] if i < len(self.snapshots) else None

    def geometry(self,t):
        duties = self.breaks[self.changes[bisect_right(self.changes,t)-1]]
        active = [(d,ids) for d,ids in duties if (d['flatten'] if d['flatten'] is not None else d['start']) <= t
                  and (d['reopen'] is None or t < d['reopen'])]
        reopened = max((d['reopen'] for d,_ in duties if d['reopen'] is not None and d['reopen'] <= t),default=0)
        return active, reopened
