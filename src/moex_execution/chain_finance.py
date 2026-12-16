"""Exact fixed-RUB primitives and edition-specific financial admission."""
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from math import gcd
import re

from data_provider.moex_manifest import dated_id, matches_maturity
from . import contracts as c

PROFILES = {'MXI': ('0.05', 10, 50), 'CR': ('0.001', 1000, 100), 'Si': ('1', 1, 100), 'GL': ('0.1', 1, 10)}
CAP = 10**9
CHARGES = ('entry', 'ordinary', 'liquidation', 'synthetic', 'expiry')
SLOT = 'seriesId secId listing maturity eligibleAt lastTradeEnd snapshotAt knownAt tick multiplier tickValue authority refs'
EXTRA = 'warmupStart readiness restrictions support'
# Digest pins authenticate the precise archived bytes, including the original
# spelling and alias. Only these selectors within those bytes are admitted.
SEPTEMBER = {
    'MMU6': dict(
        seriesId='7fe10dec63701fac41644deccf9941de02dca4b64b2539d1ecdea97e7129a79b', family='MXI',
        snapshot=1789660800000, publication=1789651362000, token='2257.93',
        noticeKey='104338/MOEX Index (mini) execution price, 2026-09-17',
        card='f3ffe4494dec640547ed99c0e3215cbc9cef77c3f67f40bafb73969c0254506a',
        history='0d4785e42cffc85ed173ea61c8bdc7461ccd8812c73a2532205fabf78a50bf87',
        notice='6f066db446c1b36b7d7e73e7ae5c9913e5383ef5e9eb60f9fb6a835c176f4822'),
    'CRU6': dict(
        seriesId='a334eadb3dc163fabd77387fabb0305d566a823c1f401dd0b13819fe985a18ba', family='CR',
        snapshot=1789642800000, publication=1789639529000, token='12.5876',
        noticeKey='104322/CNY-9.26',
        card='be4a22a38172799b3379794f030e99c94e500434a2f76f8515b8bca50807f671',
        history='1a47ea07f984c7ad54701fc10861a526e122dbe6eeb5cd16773bb1c6de4aa818',
        notice='072bc369edbe61700573a5bfc05d7696b1020f48e96962f16c3215568d3d1add'),
    'SiU6': dict(
        seriesId='db5eb44030c311e445ff9aea59c5828fe05eec28862b215dc939859171a98b70', family='Si',
        snapshot=1789660800000, publication=1789659175000, token='84509',
        noticeKey='104345/Si-9.26',
        card='626b47d60a484d62429112818a2b4e73e7111b97fa745ec0b5da3a1c989653a2',
        history='be7afae9c42b147b2eb52d34fb969f1a30a627305a20eb1ba49058f801877633',
        notice='1f9ad61d447bb85d6b607e1d927dd27e86bfc471072712fb62dd05f3d12cfeb6'),
}
COMPLETION = 1789680600000


def endpoint(family, token):
    c.require(family in PROFILES and type(token) is str and len(token) <= 19 and
              re.fullmatch(r'(?:0|[1-9][0-9]*)(?:\.[0-9]{1,8})?', token) and
              len(token.replace('.', '')) <= 18, 'fixed RUB decimal token')
    whole, _, fraction = token.partition('.')
    k, remainder = divmod(int(whole + fraction) * PROFILES[family][1] * 100, 10**len(fraction))
    c.require(not remainder, 'fractional per-contract kopeck')
    return c.integer(k, 'endpoint', 1, 10**30)


def fee(tariff, q, k):
    n, d = tariff['rateNumerator'], tariff['rateDenominator']
    if tariff['aggregation'] == 'perContract':
        proportional = q*((2*k*n+d)//(2*d))
    else:
        proportional = (2*q*k*n+d)//(2*d)
    return q*tariff['fixed'] + proportional


def side(d):
    return 'long' if d['direction'] == 1 else 'short'


def costs(doc, rule, d, q):
    tick = PROFILES[doc['family']][2]
    distance = d['bandHigh']-d['stop'] if d['direction'] == 1 else d['stop']-d['bandLow']
    entry = fee(rule['entry'], q, d['bandHigh']*tick)
    risk = q*distance*tick + entry + fee(rule['ordinary'], q, d['stop']*tick)
    return risk, doc['reserve'] + q*rule[side(d)+'Initial'] + entry


def size(doc, rule, d, equity):
    risk = doc['risk']
    budget = equity*risk['numerator']//risk['denominator']
    lo, hi = 0, CAP+2
    while lo+1 < hi:
        q = (lo+hi)//2
        loss, capital = costs(doc, rule, d, q)
        if loss <= budget and capital <= equity:
            lo = q
        else:
            hi = q
    c.require(lo <= CAP, 'computed quantity exceeds supported cap')
    loss, capital = costs(doc, rule, d, lo)
    return dict(quantity=lo, riskCost=loss, fundingCost=capital)


def fraction(n, d, minimum=0):
    c.integer(d, 'denominator', 1, CAP)
    c.integer(n, 'numerator', minimum, d)
    c.require(gcd(n, d) == 1, 'reduced fraction required')


def check_rule(r):
    c.closed(r, 'id seriesId effectiveAt knownAt longInitial shortInitial longMaintenance '
             'shortMaintenance maxMarkAgeMs entry ordinary liquidation synthetic expiry attribution', 'rule')
    c.text(r['id'], 'rule id')
    c.text(r['attribution'], 'attribution')
    c.integer(r['maxMarkAgeMs'], 'age', 1)
    t = c.integer(r['effectiveAt'], 'effective')
    c.require(t % c.STEP == 0 and c.integer(r['knownAt'], 'known') <= t, 'rule timing')
    for s in ('long', 'short'):
        initial = c.integer(r[s+'Initial'], 'initial', 1, 10**18)
        c.integer(r[s+'Maintenance'], 'maintenance', 0, initial)
    for name in CHARGES:
        f = r[name]
        c.closed(f, 'fixed rateNumerator rateDenominator aggregation', 'charge')
        c.integer(f['fixed'], 'fixed', 0, 10**18)
        fraction(f['rateNumerator'], f['rateDenominator'])
        c.require(f['aggregation'] in ('perOrder', 'perContract'), 'fee aggregation')
    c.require(r['expiry']['rateNumerator'] == 0, 'fixed expiry charge only')


def refs(values):
    c.references(values, 'financial refs', 64, 0)
    c.require(len(set(values)) == len(values), 'duplicate reference')
    return sorted(values)


@dataclass(frozen=True)
class Period:
    slot: dict
    active: int
    prior: int | None
    retirement: int
    trade_end: int
    freeze: int | None
    origin_floor: int


def schedule(doc, raw_slots=None):
    """Use physical clocks only for expiry. Raw slots also carry reader instructions."""
    early = doc['transitionPolicy'] == 'previousMainDay'
    prior = doc.get('priorSnapshotAt')
    offset = 0
    if early and not doc['firstRoster']:
        prior = doc['pairs'][0]['handoverAt']
        offset = 1
    for i,slot in enumerate(raw_slots or doc['slots']):
        active = max(prior or 0, slot['eligibleAt'])
        if early:
            pair = doc['pairs'][i+offset]
            cut = pair['handoverAt']
            yield Period(slot,active,prior,cut,cut,pair['freezeAt'],prior or 0)
        else:
            cut = slot['snapshotAt']
            yield Period(slot,active,prior,cut,slot['lastTradeEnd'],None,0)
        prior = cut


def identities(doc):
    return ([doc['predecessor']] if doc.get('predecessor') else []) + doc['slots'] + (
        [doc['successor']] if doc.get('successor') else [])


def iso(value):
    try:
        day = date.fromisoformat(c.text(value,'ISO date'))
    except ValueError as exc:
        raise c.AccountError('ISO date') from exc
    c.require(day.isoformat()==value,'ISO date')
    return day


def policy_fields(doc):
    c.require(type(doc) is dict and doc.get('transitionPolicy') in ('expiry','previousMainDay'),
              'transition policy')
    return 'transitionPolicy '+('priorSnapshotAt' if doc['transitionPolicy']=='expiry'
                               else 'firstRoster predecessor successor pairs')


def transition(doc, start, end, raw):
    policy = doc['transitionPolicy']
    if policy == 'expiry':
        return dict(transitionPolicy=policy,priorSnapshotAt=doc['priorSnapshotAt'])
    c.require(policy == 'previousMainDay', 'transition policy')
    members = identities(doc)
    pairs = c.sequence(doc['pairs'],'transition pairs',1025,1)
    c.require(len(pairs)==len(members)-1,'exact adjacent pairs')
    normalized = []
    previous = None
    total = 0
    for i,(old,new,p) in enumerate(zip(members,members[1:],pairs)):
        fields = 'oldId nextId knownAt firstDate main oldWindow nextOpening'
        c.closed(p,fields if raw else fields+' freezeAt handoverAt','transition pair')
        c.require((p['oldId'],p['nextId'])==(old['seriesId'],new['seriesId']), 'transition adjacency')
        day = iso(p['firstDate'])
        days = c.sequence(p['main'],'main sessions',10000,1)
        total += len(days)
        c.require(total <= 100000 and len(days)==(iso(old['maturity'])-day).days and
                  max(old['listing'],new['listing']) <= p['firstDate'] and old['maturity'] < new['maturity'],
                  'transition lifetimes and consecutive dates')
        for index,flags in enumerate(days):
            c.sequence(flags,'daily flags',2,2)
            c.require(all(type(v) is bool for v in flags) and all(flags)==(index==0),'latest common main day')
        c.require(p['oldWindow'] is True and p['nextOpening'] is True,'scheduled transition eligibility')
        freeze = c.integer((day-date(1970,1,1)).days*c.DAY+36_000_000,'freeze')
        cut = c.integer(freeze+6*c.STEP,'handover')
        known = c.integer(p['knownAt'],'plan assumption')
        c.require(max(known,old['knownAt'],new['knownAt']) <= min(start,freeze),'late transition assumption')
        c.require(max(previous or 0,old['eligibleAt']) <= freeze and cut <= old['lastTradeEnd'] and
                  cut < old['snapshotAt'] and new['eligibleAt'] <= cut < new['lastTradeEnd'],'transition clocks')
        if i==0 and not doc['firstRoster']:
            c.require(cut <= start,'prior handover')
        else:
            c.require(start < cut and (cut >= end)==(i==len(pairs)-1) and
                      max(previous or 0,old['eligibleAt']) < end,'trading ownership')
        if i:
            # Adjacent proofs may describe the intermediate identity on the same dates.
            offset = (cut-previous)//c.DAY
            overlap = pairs[i-1]['main'][offset:]
            c.require(all(left[1] == right[0] for left,right in zip(overlap,days)),
                      'contradictory main sessions')
        if not raw:
            c.integer(p['freezeAt'],'freeze')
            c.integer(p['handoverAt'],'handover')
        normalized.append(dict(p,freezeAt=freeze,handoverAt=cut))
        previous = cut
    return dict(transitionPolicy=policy,firstRoster=doc['firstRoster'],predecessor=doc['predecessor'],
                successor=doc['successor'],pairs=normalized)


def roster(doc, start, raw):
    family = doc['family']
    c.require(type(family) is str and family in PROFILES, 'unsupported fixed RUB family')
    early = doc['transitionPolicy']=='previousMainDay'
    prior = None
    c.sequence(doc['slots'], 'roster', 1024, 1)
    if early:
        c.require(type(doc['firstRoster']) is bool and doc['firstRoster']==(doc['predecessor'] is None)
                  and type(doc['successor']) is dict,'roster edges')
        for edge in (doc['predecessor'],doc['successor']):
            if edge is not None:
                c.closed(edge,SLOT+' family','boundary identity')
                c.require(edge['family']==family,'boundary family')
    else:
        prior = doc['priorSnapshotAt']
        c.optional_integer(prior, 'prior snapshot')
        c.require(prior is None or prior < start, 'include predecessor at start')
    seen = set()
    eligible = 0
    for s in doc['slots']:
        c.closed(s, SLOT+' '+EXTRA if raw else SLOT, 'slot')
    for s in identities(doc):
        sid = s['seriesId']
        c.sha256(sid, 'series')
        c.require(sid not in seen, 'duplicate dated series')
        seen.add(sid)
        c.require(re.fullmatch('[A-Za-z0-9.-]{1,32}', c.text(s['secId'], 'secId')), 'secId')
        for k in ('listing', 'maturity'):
            iso(s[k])
        identity = dict(venue='MOEX', engine='futures', market='forts', board='RFUD',
                        **{k:s[k] for k in ('secId', 'listing', 'maturity')})
        c.require(s['listing'] <= s['maturity'] and dated_id(identity) == sid, 'dated identity')
        c.require(matches_maturity(family, s['secId'], s['maturity']), 'GL maturity code')
        for k in ('eligibleAt', 'lastTradeEnd', 'snapshotAt', 'knownAt', 'multiplier', 'tickValue'):
            c.integer(s[k], k)
        c.require(tuple(s[k] for k in ('tick','multiplier','tickValue')) == PROFILES[family], 'profile units')
        c.require(s['knownAt'] <= start and (early or start <= s['snapshotAt']) and
                  eligible <= s['eligibleAt'] <= s['lastTradeEnd'] <= s['snapshotAt'] and
                  max(prior or 0, s['eligibleAt']) < s['snapshotAt'], 'roster timing')
        prior, eligible = s['snapshotAt'], s['eligibleAt']
        pinned = SEPTEMBER.get(s['secId'])
        verified = s['authority'] == 'reconstructed'
        c.require(verified or s['authority'] == 'scenario', 'slot authority')
        if verified:
            c.require(pinned and pinned['seriesId'] == sid and pinned['family'] == family and
                      pinned['snapshot'] == prior, 'September roster')
        c.require(refs(s['refs']) == ([s['secId']+'/card'] if verified else []), 'card ref')


def selection(slot, kind):
    sec = slot['secId']
    pin = SEPTEMBER[sec]
    key, field = {'card': (sec, 'identity'), 'history': ('RFUD/'+sec+'/2026-09-17', 'SETTLEPRICE'),
                  'notice': (pin['noticeKey'], 'executionPrice')}[kind]
    return dict(id=sec+'/'+kind, seriesId=slot['seriesId'], digest=pin[kind], recordKey=key,
                field=field, edition='sep2026-v1')


def expiry(x, s, family, end):
    c.closed(x, 'seriesId finalToken observedAt usableAt completionAt priceAuthority useAuthority '
             'completionAuthority priceRefs completionRefs', 'expiry')
    x = dict(x, priceRefs=refs(x['priceRefs']), completionRefs=refs(x['completionRefs']))
    sec = s['secId']
    pin = SEPTEMBER[sec] if s['authority'] == 'reconstructed' else None
    observed, usable, complete = (x[k] for k in ('observedAt','usableAt','completionAt'))
    for t in (observed, usable, complete):
        c.optional_integer(t, 'expiry clock')
    if x['finalToken'] is None:
        c.require(observed is usable is x['priceAuthority'] is x['useAuthority'] is None
                  and not x['priceRefs'], 'orphan price fields')
    else:
        endpoint(family, x['finalToken'])
        c.require(observed is None or usable is None or observed <= usable, 'price timing')
        c.require(x['priceRefs'] == ([sec+'/history', sec+'/notice'] if pin else [])
                  and x['priceAuthority'] == ('sourceBacked' if pin else 'scenario')
                  and x['useAuthority'] == s['authority'], 'price authority')
        if pin:
            c.require(x['finalToken'] == pin['token'] and all(t in (None, pin['publication'])
                      for t in (observed, usable)), 'September observation')
        if observed is None or usable is None or usable > end:
            x.update(finalToken=None, observedAt=None, usableAt=None, priceAuthority=None,
                     useAuthority=None, priceRefs=[])
    if complete is None:
        c.require(x['completionAuthority'] is None and not x['completionRefs'], 'orphan completion')
    else:
        c.require(complete >= s['snapshotAt'] and (not pin or complete == COMPLETION)
                  and x['completionAuthority'] == s['authority'] and x['completionRefs'] == s['refs'],
                  'completion evidence')
        if complete > end:
            x.update(completionAt=None, completionAuthority=None, completionRefs=[])
    return x


def financial(doc, start, end, digests=None):
    """Check original foreign keys and claims before any economic clipping."""
    raw = digests is not None
    roster(doc, start, raw)
    plan = transition(doc,start,end,raw)
    early = plan['transitionPolicy']=='previousMainDay'
    members = identities(doc)
    rank = {s['seriesId']:i for i,s in enumerate(members)}
    slots = {s['seriesId']:s for s in members}
    for name in ('rules', 'expiries', 'amendments', 'selections'):
        for item in c.sequence(doc[name], name, 100000):
            c.require(type(item) is dict and c.text(item.get('seriesId'), 'series') in slots, 'foreign series')
    c.require(sum(len(doc[k]) for k in ('rules','expiries','amendments')) <= 100000, 'financial count')
    selections = {}
    for item in doc['selections']:
        s = slots[item['seriesId']]
        key = c.text(item.get('id'), 'selection')
        kind = key.split('/')[-1]
        c.require(s['authority'] == 'reconstructed' and kind in ('card','history','notice')
                  and item == selection(s, kind) and key not in selections and
                  (not raw or item['digest'] in digests), 'invalid or duplicate selection')
        selections[key] = item
    if raw:
        for slot in slots.values():
            if slot['authority'] == 'reconstructed':
                c.require(all(slot['secId']+'/'+kind in selections for kind in ('card','history','notice')),
                          'three verified selections required')
    by_series = defaultdict(list)
    rules = {}
    for r in doc['rules']:
        check_rule(r)
        group = by_series[r['seriesId']]
        c.require(r['id'] not in rules and (not group or group[-1]['effectiveAt'] < r['effectiveAt']),
                  'duplicate or unordered rules')
        rules[r['id']] = r
        group.append(r)
    original, projected = {}, {}
    for x in doc['expiries']:
        sid = x['seriesId']
        c.require(sid not in original, 'duplicate expiry')
        original[sid] = x
        projected[sid] = expiry(x, slots[sid], doc['family'], end)
    keep, retained, due = [], [], {}
    for period in schedule(plan,doc['slots']):
        s, active, snapshot = period.slot, period.active, period.retirement
        sid = s['seriesId']
        keep.append({**{k:s[k] for k in SLOT.split()}, 'refs':refs(s['refs'])})
        if not early and start < snapshot <= end:
            c.require(sid in projected, 'missing expiry record')
            due[sid] = projected[sid]
        if snapshot > start and active < end:
            first = max(active, start)
            retained.extend([r for r in by_series[sid] if r['effectiveAt'] <= first][-1:])
            retained.extend(r for r in by_series[sid] if first < r['effectiveAt'] <= snapshot and
                            (r['effectiveAt'] < min(end,snapshot) if early else
                             r['effectiveAt'] < end or snapshot == end))
        if snapshot >= end:
            break
    ids = set(slots) if early else {s['seriesId'] for s in keep}
    rule_ids = {r['id'] for r in retained}
    notices, seen = [], set()
    for a in doc['amendments']:
        c.closed(a, 'seriesId kind ruleId discoveredAt affectedAt refs', 'notice')
        sid, kind, rid = a['seriesId'], a['kind'], a['ruleId']
        t = c.integer(a['discoveredAt'], 'discovery')
        affected = c.integer(a['affectedAt'], 'affected', 0, t)
        s, x = slots[sid], original.get(sid)
        c.require(kind in ('rule','price','completion','roster'), 'notice kind')
        links = s['refs']
        if kind == 'rule':
            c.require(c.text(rid, 'rule') in rules and rules[rid]['seriesId'] == sid, 'foreign rule')
            clock, relevant = rules[rid]['effectiveAt'], rid in rule_ids
        else:
            c.require(rid is None, 'unexpected rule')
            clock, relevant = s['eligibleAt'], sid in ids
            if kind in ('price','completion'):
                field = 'finalToken' if kind == 'price' else 'completionAt'
                c.require(x and x[field] is not None, 'missing challenged fact')
                links = x[kind+'Refs']
                clock = s['snapshotAt']
                if kind == 'price' and x['observedAt'] is not None:
                    clock = min(clock, x['observedAt'])
                relevant = sid in due and due[sid][field] is not None
        c.require(affected == min(t, clock), 'notice affected time')
        key = sid, kind, rid, t
        links_a = refs(a['refs'])
        c.require(key not in seen and links_a == sorted(links), 'duplicate or conflicting notice')
        seen.add(key)
        if relevant and t <= end:
            notices.append(dict(a, refs=links_a))
    def referenced(group, expiries):
        return {k for s in group for k in s['refs']} | {
            k for x in expiries for k in x['priceRefs']+x['completionRefs']}
    c.require(referenced(slots.values(), original.values()) <= selections.keys(), 'missing selection')
    used = referenced(members if early else keep, due.values())
    notices.sort(key=lambda a:(a['discoveredAt'], rank[a['seriesId']], a['kind'], a['ruleId'] or '', a['affectedAt']))
    return dict(**plan, slots=keep, rules=retained, expiries=list(due.values()), amendments=notices,
                selections=sorted((selections[k] for k in used), key=lambda x:(rank[x['seriesId']], x['id'])))
