"""One guard across dated price windows and longer-lived notice dependencies."""
from copy import deepcopy
import hashlib

from data_provider import moex_data as data, moex_calendar as calendar, moex_manifest as meta
from moex_execution import contracts as c, chain_contracts as chain
from moex_execution.chain_finance import PROFILES, financial, schedule, identities, policy_fields
from .preparation import _frames, _loss_witness


def _evidence(evidence):
    c.require(type(evidence) is dict and len(evidence) <= 64, 'evidence count')
    total = 0
    for key, body in evidence.items():
        c.sha256(key, 'body key')
        c.require(type(body) is bytes and 0 < len(body) <= 1024**2, 'body length or type')
        total += len(body)
    c.require(total <= c.MAX_BYTES, 'total evidence bound')
    for key, body in evidence.items():
        c.require(hashlib.sha256(body).hexdigest() == key, 'body digest mismatch')
    return sorted(evidence)


def _calendar_only(session, sid, end):
    entry = next((e for e in session.manifest['instruments'] if e['instrumentId'] == sid), None)
    c.require(entry, 'unknown dated instrument')
    path = meta.verify_member(session.root, session.manifest, entry['context'])
    context = calendar.validate_context(meta.read_json(path))
    meta.verify_member(session.root, session.manifest, entry['prices'])
    meta.verify_member(session.root, session.manifest, entry['context'])
    identity = c.digest(dict(seriesId=sid, noticeEnd=end, context=session.manifest['members'][entry['context']]))
    return dict(rows=[], context=context, readerIdentity=identity, card=entry['card'])


def _warmup_evidence(m, coverage, begin, stop):
    """Keep only the physical distinctions lost when normalizing schedule views."""
    seed = chain.history_start(m,begin,stop)
    collector = chain.collector_calendar(m)
    remaining = c.MAX_BYTES
    for frame in m['frames']:
        parts = frame['segments']
        for p in parts:
            if p['reason'] in chain.MARKERS:
                p['reason'] = 'sourceReason'
        ambiguous = any(p['state']=='ambiguous' for p in parts)
        if seed == begin or not (collector or ambiguous):
            continue
        required = chain._schedule(frame)[1] if ambiguous else []
        result = []
        i = 0
        for p in parts:
            cursor = p['start']

            def emit(end,reason):
                nonlocal cursor,remaining
                if end <= cursor:
                    return
                if result and result[-1]['start'] >= p['start'] and result[-1]['reason']==reason:
                    result[-1]['end'] = end
                else:
                    # Lower bound before allocating a split. The enclosing
                    # slice and document still have exact byte checks.
                    remaining -= 80+len(reason)
                    c.require(remaining >= 0 and len(result)<c.MAX_ROWS,'warmup projection bound')
                    result.append(dict(p,start=cursor,end=end,reason=reason))
                cursor = end

            for a,b in chain.history_pieces(p,required,seed,begin):
                while a < b:
                    while i < len(coverage) and coverage[i]['end'] <= a:
                        i += 1
                    span = coverage[i] if i < len(coverage) else None
                    if not span or span['start'] > a:
                        right = min(b,span['start']) if span else b
                        missing,closed = True,False
                    else:
                        right = min(b,span['end'])
                        missing = span['state']!='covered'
                        closed = collector and not missing and span['reason']=='calendarClosed'
                    if closed or missing and p['state']=='ambiguous':
                        emit(a,p['reason'])
                        emit(right,chain.PHYSICAL_CLOSURE if closed else chain.MASKED_GAP)
                    a = right
            emit(p['end'],p['reason'])
        frame['segments'] = result


def _project(session, period, start, end, timeframe, ds, price):
    slot, active = period.slot, period.active
    sid, support, warm = slot['seriesId'], slot['support'], slot['warmupStart']
    left, right = chain.bounds(period,start,end,warm)
    a, b = max(active,start), min(period.trade_end,end)
    m = dict(seriesId=sid, warmupStart=warm, readStart=None, readEnd=None, support=support,
             rows=[], frames=[], targets=[], readiness=[], assurance=None, calendarSupportLoss=None,
             restrictions=chain.restrictions(slot['restrictions'], a, b, end))
    if support == 'missingSeries':
        return m, None
    if left is None:
        raw = _calendar_only(session,sid,end)
        if support == 'present':
            m['readiness'] = [dict(f,observed=0,firstReadyTargetId=None) for f in
                              chain.features(slot['readiness'],warm,True)]
    else:
        m.update(readStart=left,readEnd=right)
        args = dict(start=left, end=right, timeframeMinutes=timeframe, noticeEnd=end)
        raw = session.execution_context(sid, **args)
        if support == 'present':
            releases = sorted((dict(id=f"{t['timestamp']}:{t['end']}", start=t['timestamp'],
                                    end=t['end'], tradingDate=t['tradingDate'], availableAt=t['availableAt'])
                               for t in raw['targets']), key=chain.release_key)
            specs = chain.features(slot['readiness'],warm,True)
            ready, needed, _, _ = chain.prefix(releases,specs,ds,period,start,b)
            m['readiness'] = ready
            if needed:
                c.require(len(needed)*100 <= c.MAX_BYTES, 'target projection bound')
                second = session.execution_context(sid, **args, targetIds=sorted(needed))
                c.require(second['readerIdentity'] == raw['readerIdentity'] and
                          len(second['targetEvidence']) == len(needed), 'origin binding')
                m['targets'] = sorted(second['targetEvidence'],key=chain.release_key)
    context = raw['context']
    assurance = context['assurance']
    m['assurance'] = dict(calendarMode=context['calendar']['mode'],
                          **{k:assurance[k] for k in ('kind','provider','overlapChecked','tailChecked','omissionAssumption')})
    whole = []
    remaining = c.MAX_BYTES
    for r in raw['rows']:
        if r['timestamp'] < a or r['end'] > b:
            continue
        row = dict(time=r['timestamp'], end=r['end'], volume=r['volumeContracts'],
                   firstOffset=r['firstPositiveMinuteOffset'], lastOffset=r['lastPositiveMinuteOffset'],
                   tradingDate=r['tradingDate'], blockStart=r['blockStart'],
                   **{k:price(r[v]) if r['volumeContracts'] else None
                      for k,v in zip(data.PRICES,data.POSITIVE_PRICES)})
        remaining -= len(c.bounded_json(row,remaining))
        m['rows'].append(row)
        whole.append(r)
    raw['rows'] = whole
    # Retain the account-start view even for a successor with a later first price.
    frames = _frames(raw,start,min(end,period.retirement),min(warm,a),notice_end=end,
                     trade_end=period.trade_end,active=active)
    m['frames'] = frames
    _warmup_evidence(m,context['coverage'],a,b)
    issue = chain.first_gap(m,a,b)
    if issue:
        m['calendarSupportLoss'] = _loss_witness(raw,*issue)
    # Separate acquisition ranges may share a calendar. Only the chain projects a set.
    refs = sorted(set(assurance['sourceRefs']))
    card_financial = deepcopy(raw['card']['financial'])
    references = card_financial['references']
    c.require(len(references) == len(set(references)), 'duplicate reader reference')
    references.sort()
    if len(refs) != len(assurance['sourceRefs']):
        tags = [p for p in session.manifest['provenance'] if p.startswith('moex.collection.')]
        c.require(assurance['kind'] == 'providerRelativeReconstructed' and
                  len(tags)==1 and meta.COLLECTION_BINDING.fullmatch(tags[0]),
                  'duplicate reader reference')
    reader = dict(seriesId=sid, readerIdentity=raw['readerIdentity'],
                  cardFinancial=card_financial, coverageSourceRefs=refs)
    return m, reader


def prepare_chain(root, *, start, end, timeframeMinutes, policy, bundle, decisions, evidence):
    chain.period(start,end,timeframeMinutes,policy)
    c.require(type(bundle) is dict,'financial bundle')
    fields = 'schema family slots rules expiries amendments selections '
    if bundle.get('schema') == 'moex.fixed-rub.v1':
        c.closed(bundle,fields+'priorSnapshotAt','financial bundle')
        declared = dict(bundle,transitionPolicy='expiry')
    else:
        c.version(bundle,'moex.fixed-rub.v2')
        c.closed(bundle,fields+policy_fields(bundle),'financial bundle')
        declared = bundle
    c.sequence(decisions,'decisions')
    c.bounded_json(bundle)
    c.bounded_json(decisions)
    digests = _evidence(evidence)
    normalized = financial(declared,start,end,digests)
    family = bundle['family']
    tick = c.decimal(PROFILES[family][0])

    def price(value):
        return c.scaled(value,tick,'price ticks',positive=True,maximum=10**12)

    groups, ordered = chain.grouped(decisions,normalized['slots'])
    doc = dict(schema=chain.INPUT, family=family,
               start=start, end=end, timeframeMinutes=timeframeMinutes, **policy, **normalized,
               decisions=[dict(d, **{k:price(d[k]) for k in ('bandLow','bandHigh','stop','target')})
                          for d in ordered], slices=[], sources=chain.implementation())
    windows = []
    count = restrictions = 0
    for period in schedule(doc,bundle['slots']):
        s = period.slot
        warm = s['warmupStart']
        left,right = chain.bounds(period,start,end,warm)
        chain.features(s['readiness'],warm,True)
        chain.restrictions(s['restrictions'],start,end)
        restrictions += len(s['restrictions'])
        c.require(s['support'] in ('present','missingSeries','missingWarmup'), 'slot support')
        if period.retirement <= start or (period.prior is not None and period.prior >= end):
            continue
        if right and s['support'] != 'missingSeries':
            count += (right-left)//c.STEP
        windows.append(period)
    c.require(count <= c.MAX_ROWS and restrictions <= 100000, 'aggregate projection bound')
    with data.read_session(root) as session:
        readers = []
        cards = {entry['instrumentId']:entry['card'] for entry in session.manifest['instruments']}
        for slot in identities(doc):
            card = cards.get(slot['seriesId'])
            c.require(card is None or card['family'] == family, 'mismatched dated card family')
        remaining = c.MAX_BYTES-len(c.bounded_json(doc))
        for period in windows:
            s = period.slot
            sid = s['seriesId']
            if s['support'] != 'missingSeries':
                c.require(sid in cards, 'missing dated card')
            m, reader = _project(session,period,start,end,timeframeMinutes,groups[sid],price)
            remaining -= len(c.bounded_json(m,remaining))
            doc['slices'].append(m)
            if reader:
                remaining -= len(c.bounded_json(reader,remaining))
                readers.append(reader)
        origin = dict(generationId=session.manifest['generationId'], readers=readers)
        doc['provenance'] = dict(origin,bundleId=c.digest(dict(bundle=bundle,evidenceDigests=digests,**origin)))
        doc['inputId'] = c.digest(c.economic(doc))
        result = chain.PreparedChain(c.bounded_json(doc))
        session.check()
        return result
