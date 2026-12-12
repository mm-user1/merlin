"""Bounded owned chain inputs and shared release ordering."""
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
import hashlib
import json
from pathlib import Path

from . import contracts as c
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
            c.require(t%c.STEP == 0 and a <= t and t+c.STEP <= b and loss['reason'] in c.CALENDAR_LOSSES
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
