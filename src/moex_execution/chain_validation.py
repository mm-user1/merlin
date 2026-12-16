"""Independent obligation scan and fold of the saved chain fills.

Only the admitted observations, release/dependency indexes, exact primitives
and record formats are shared. Neither execution nor its sizing search is used.
"""
from . import contracts as c
from .chain_contracts import PreparedChain, RESULT
from .chain_finance import CAP, PROFILES, costs, endpoint, fee, side
from .chain_records import Records, sample, trade
from .chain_schedule import Timeline


def _quantity(doc, saved, rule, d, cash):
    q = c.integer(saved.get('quantity'),'saved quantity',0,CAP)
    risk = doc['risk']
    budget = cash*risk['numerator']//risk['denominator']
    cost, funds = costs(doc,rule,d,q)
    next_cost, next_funds = costs(doc,rule,d,q+1)
    c.require(not q or cost <= budget and funds <= cash, 'infeasible saved size')
    c.require(next_cost > budget or next_funds > cash, 'nonmaximal saved size')
    return dict(quantity=q,riskCost=cost,fundingCost=funds)


def _suppression(w,t,d,held,failed,blocked,closed,reopen,release,start):
    if t >= w.period.trade_end:
        return 'retired'
    if w.frozen(t):
        return 'switchFreeze'
    if t < w.active:
        return 'inactiveSeries'
    i = w.index[d['targetId']]
    if (w.active >= start or w.period.origin_floor) and min(w.targets[i]['start'],d['originalRelease']) < w.active:
        return 'preActivation'
    if i < w.ready:
        return 'notReady'
    if held:
        return 'held'
    if failed:
        return 'economicFailure'
    if blocked:
        return 'pendingSettlement'
    if closed:
        return 'longBreakEmbargo'
    if d['originalRelease'] < reopen:
        return 'staleBeforeReopen'
    if d['originalRelease'] < release:
        return 'staleAfterSettlement'


def _fold(doc,result):
    calendar = Timeline(doc)
    log = Records(doc,calendar)
    unit = PROFILES[doc['family']][2]
    saved = result['dispositions']
    c.require(len(saved) == len(doc['decisions']) and all(type(d) is dict for d in saved), 'decision inventory')
    sizes = {d['id']:item for d,item in zip(doc['decisions'],saved)}
    fills = iter(result['fills'])
    cash = doc['capital']
    intent = held = entry = hold = fact = None
    opened = {}
    release = reopen = 0
    forced = False
    incurred = set()
    source = price = active_rule = None

    def cancel(phase,reason):
        nonlocal intent
        if intent:
            log.decision(intent,t,phase,'cancelled',reason)
            intent = None

    def check_fill(d,r,kind,signed,phase,level,why,bucket,charge):
        f = next(fills,None)
        required = dict(decisionId=d['id'],seriesId=d['instrumentId'],kind=kind,time=t,phase=phase,
                        ruleId=r['id'],price=level,quantity=signed,fee=charge,reasons=why,
                        synthetic=phase == 'terminal',bucket=bucket,markSource=source)
        c.require(c.bounded_json(f) == c.bounded_json(required),'missing or incorrect required fill')
        log.amounts += charge
        return log.add('fills',f)

    def position_sample(phase):
        signed = entry['quantity']
        value = (price-entry['price'])*unit*signed
        log.state(sample(t,phase,entry['seriesId'],active_rule,cash,signed,price,source,value,
                         abs(signed)*active_rule[side(held)+'Initial'],
                         abs(signed)*active_rule[side(held)+'Maintenance']))

    def mandatory():
        return [name for name,needed in (('liquidation',log.failed),('longBreak',forced),
                ('holdingLimit',entry['time']+held['maxHoldingMs'] <= t)) if needed]

    def offset(phase,level,why):
        nonlocal cash,held,forced
        tariff = 'ordinary'
        bucket = t-c.STEP if phase == 'bucketEnd' else t
        if phase == 'terminal':
            tariff,bucket = 'synthetic',None
        elif 'liquidation' in why:
            tariff = 'liquidation'
        q = entry['quantity']
        cost = fee(active_rule[tariff],abs(q),level*unit)
        f = check_fill(held,active_rule,'exit',q,phase,level,why,bucket,cost)
        amount = (f['price']-entry['price'])*unit*q
        cash += amount-f['fee']
        log.add('trades',trade(entry,t,level,level*unit,amount,cost,why,t,phase == 'terminal'))
        log.state(sample(t,phase+'AfterFee',f['seriesId'],active_rule,cash,mark=level,source=source))
        held,forced = None,False

    def misses(breaks,phase):
        for duty,participants in breaks:
            key = calendar.duty_id(t,duty)
            if key not in incurred:
                if not all(log.roster(key,t,phase) for key in participants):
                    return
                incurred.add(key)
                duty = log.published_duty(duty,t,phase)
                reason = 'lateKnownBreakNoOpportunity' if duty['flatten'] != t else 'missedLongBreakFlatten'
                log.add('policyFailures',dict(duty,seriesId=held['instrumentId'],reason=reason,time=t,phase=phase))

    def stale(phase):
        log.loss(t,phase,entry['seriesId'],'staleMark',knownAt=t,decision=entry['decisionId'])

    # Insert exactly the first unsupported millisecond between successive
    # evidence clocks. A replacement at the clock itself is evaluated below.
    for t in calendar.clocks:
        if held and not log.lost or hold and hold['priceUsedAt'] is None:
            deadline = source+active_rule['maxMarkAgeMs']+1
            disputed = hold and any(u['seriesId'] == hold['seriesId'] and u['reason'] == 'contraryNotice'
                                      and u['dependency'] in ('price','completion','roster','rule/'+hold['ruleId'])
                                      for u in log.arrays['unavailable'])
            if deadline < t and not disputed and not any(u['reason'] == 'staleMark' for u in log.arrays['unavailable']):
                if not log.lost:
                    log.elapsed(fact,deadline)
                log.loss(deadline,'claimMark' if hold else 'incoming',entry['seriesId'],'staleMark',
                         knownAt=deadline,decision=entry['decisionId'])
        if not log.lost:
            log.elapsed(fact,t)
            if held:
                w = calendar.windows[held['instrumentId']]
                completed = w.rows.get(t-c.STEP)
                if (completed and entry['time'] <= completed['time']
                        and w.market(completed['time'])[1] is not None):
                    source = completed['time']+60000*completed['lastOffset']
                    levels = [k for k in ('stop','target') if completed['low'] <= held[k] <= completed['high']]
                    if levels:
                        offset('bucketEnd',held[levels[0]],levels[:1])
                    elif source+active_rule['maxMarkAgeMs'] < t:
                        stale('close')
                    else:
                        price = completed['close']
                        position_sample('close')
        elif hold:
            log.prove_elapsed(fact,t)
        log.discoveries(t)
        if not log.lost:
            if intent and calendar.windows[intent['instrumentId']].period.trade_end <= t:
                cancel('support','retired')
            retiring = calendar.retiring.get(t)
            if retiring and held and t < calendar.end:
                pending = calendar.retiring_duties(t)
                if pending:
                    forced = True
                    misses(pending,'support')
            if retiring and held and not log.lost and doc['transitionPolicy']=='previousMainDay':
                log.missed_switch(t,retiring.sid,held['id'])
            if retiring and not log.lost:
                opened[retiring.sid]['retiredAt'] = t
                if held:
                    r = log.tariff(retiring,t,'snapshot',held['id'])
                    if r:
                        active_rule = r
                        q = abs(entry['quantity'])
                        cost = fee(r['expiry'],q,0)
                        cash -= cost
                        log.amounts += cost
                        hold = log.add('claims',dict(seriesId=retiring.sid,decisionId=held['id'],ruleId=r['id'],
                            snapshotAt=t,signedQuantity=entry['quantity'],entryK=unit*entry['price'],fee=cost,
                            initialHeld=r[side(held)+'Initial']*q,maintenanceHeld=r[side(held)+'Maintenance']*q,
                            reasons=mandatory()+['expiry'],finalK=None,priceUsedAt=None,completionUsedAt=None,
                            recognizedAt=None,gross=None))
                        held,forced = None,False
        if hold:
            sid,did,snap = hold['seriesId'],hold['decisionId'],hold['snapshotAt']
            x = calendar.expiries[sid]
            phase = 'claimMark' if snap < t else 'snapshot'
            if x['usableAt'] is not None and t == max(snap,x['usableAt']) and log.use(sid,'price',t,phase,did):
                hold.update(priceUsedAt=t,finalK=endpoint(doc['family'],x['finalToken']))
            if x['completionAt'] == t and log.use(sid,'completion',t,phase,did):
                hold['completionUsedAt'] = t
            disputed = any((sid,k) in log.used and calendar.amendments.get((sid,k),c.MAX_STAMP+1) <= t
                           for k in ('price','completion','roster','rule/'+hold['ruleId']))
            final = hold['finalK']
            if not disputed:
                if final is None and source+active_rule['maxMarkAgeMs'] < t:
                    stale(phase)
                elif t in (snap,hold['priceUsedAt'],hold['completionUsedAt']):
                    k = price*unit if final is None else final
                    residual = entry['quantity']*(k-entry['price']*unit)
                    if final is None or hold['completionUsedAt'] is None:
                        log.state(sample(t,phase,sid,active_rule,cash,residual=residual,
                            initial=hold['initialHeld'],maintenance=hold['maintenanceHeld'],
                            claim=did,k=k,carry=None if final is not None else source))
                    else:
                        cash += residual
                        hold.update(gross=residual,recognizedAt=t)
                        log.add('trades',trade(entry,snap,None,k,residual,hold['fee'],hold['reasons'],t))
                        log.state(sample(t,'settlement',sid,active_rule,cash))
                        hold,release = None,t
        if t == calendar.end:
            if hold:
                log.loss(t,'terminal',hold['seriesId'],'settlementPending',decision=hold['decisionId'])
            if not log.lost:
                cancel('terminal','periodEnd')
                if held:
                    if source+active_rule['maxMarkAgeMs'] < t:
                        stale('terminal')
                    else:
                        offset('terminal',price,mandatory()+['syntheticTerminal'])
            break
        if log.lost and not (hold and log.proving()):
            continue
        if t == calendar.start and calendar.boundary and not log.use(calendar.boundary,'roster',t,'activation'):
            continue
        w = calendar.owner(t)
        if w is None:
            log.loss(t,'activation',None,'rosterGap')
            continue
        sid = w.sid
        if not log.roster(sid,t,'activation'):
            continue
        if w.begin <= t and w.data['support'] != 'present':
            log.loss(t,'activation',sid,w.data['support'])
            continue
        if t == w.begin and not log.require_history(w,t):
            continue
        if not log.lost and w.begin <= t and sid not in opened:
            opened[sid] = log.add('activations',dict(seriesId=sid,activatedAt=w.begin,
                                      retiredAt=None,firstOpenAt=None,firstReadyAt=None))
        if log.restricted(w,t):
            continue
        fact,row,issue = w.market(t)
        if issue:
            log.loss(t,'incoming',sid,**issue)
            continue
        if not log.lost and sid in opened:
            current = opened[sid]
            if row and current['firstOpenAt'] is None:
                current['firstOpenAt'] = t
            if w.first is not None and t >= w.first:
                current['firstReadyAt'] = w.first
        breaks,edge = calendar.geometry(t)
        if breaks and not all(log.roster(key,t,'incoming') for key in breaks[0][1]):
            continue
        if log.lost:
            continue
        reopen = max(reopen,edge)
        if held:
            old = active_rule
            active_rule = log.tariff(w,t,'incoming',held['id'])
            if not active_rule:
                continue
            if row:
                price,source = row['open'],row['time']+60000*row['firstOffset']
            if source+active_rule['maxMarkAgeMs'] < t:
                stale('incoming')
                continue
            if row or old['id'] != active_rule['id']:
                position_sample('incoming')
            if breaks:
                forced = True
                if not row:
                    misses(breaks,'incoming')
                    if log.lost:
                        continue
        if intent:
            due = w.deadline(intent,t)
            if log.failed or breaks:
                cancel('incoming','economicFailure' if log.failed else 'longBreakEmbargo')
            elif w.frozen(t):
                cancel('incoming','switchFreeze')
            elif due is not None and due <= t:
                log.decision(intent,t,'incoming','expired','emptyFirstBlock')
                intent = None
        for d in calendar.emissions[t]:
            owner = calendar.windows[d['instrumentId']]
            why = _suppression(owner,t,d,held,log.failed,hold,breaks,reopen,release,calendar.start)
            if why:
                log.decision(d,t,'decision','ignored',why)
                continue
            for origin in owner.dependencies(d):
                log.origin(owner.sid,origin,t,'decision',d['id'])
                if log.lost:
                    break
            if log.lost:
                break
            r = log.tariff(owner,t,'decision',d['id'])
            if not r:
                break
            cancel('decision','replaced')
            sized = _quantity(doc,sizes[d['id']],r,d,cash)
            if sized['quantity'] == 0:
                log.decision(d,t,'decision','rejected','zeroQuantity',**sized)
            else:
                log.decision(d,t,'decision','pending','pending',**sized)
                intent = dict(d,quantity=sized['quantity'])
        if log.lost:
            continue
        if fact['state'] == 'boundaryFragment' and (held or intent and not t%c.STEP):
            log.loss(t,'open',sid,'mixedBoundary',t,fact['end'],fact['knownAt'],(held or intent)['id'])
            continue
        if not row:
            continue
        if held:
            why = mandatory()
            if held['direction'] == 1:
                stop,target = price <= held['stop'], price >= held['target']
            else:
                stop,target = price >= held['stop'], price <= held['target']
            why = ['stopGap']*stop + why + ['targetGap']*target
            if w.frozen(t):
                why.append('switch')
            if why:
                offset('open',price,why)
        elif intent:
            d = intent
            r = log.tariff(w,t,'entry',d['id'])
            if not r:
                continue
            intent = None
            price,q = row['open'],d['quantity']
            cost = fee(r['entry'],q,unit*price)
            if price < d['bandLow'] or price > d['bandHigh']:
                log.decision(d,t,'entry','rejected','outsideFrozenBand')
            elif cash-cost < max(1,doc['reserve']+q*r[side(d)+'Initial'],q*r[side(d)+'Maintenance']):
                log.decision(d,t,'entry','rejected','currentAffordability')
            else:
                distance = abs(d['stop']-price)
                log.decision(d,t,'entry','entered','filled',actualStopDistance=distance,
                             rewardRisk=[abs(d['target']-price),distance])
                held,active_rule,source = d,r,t+60000*row['firstOffset']
                entry = check_fill(d,r,'entry',q*d['direction'],'open',price,['entry'],t,cost)
                cash -= entry['fee']
                position_sample('entryAfterFee')
    if log.lost and intent:
        t,phase = log.freeze[:2]
        cancel(phase,'unavailablePrefix')
    c.require(next(fills,None) is None,'unexpected fill')
    return log.finish(entry['quantity'] if held else 0,hold,cash)


def validate_chain(prepared,result):
    c.require(type(prepared) is PreparedChain,'PreparedChain required')
    doc = prepared.document()
    c.version(result,RESULT)
    raw = c.bounded_json(result)
    c.require(result.get('inputId') == doc['inputId'] and result.get('bundleId') == doc['provenance']['bundleId']
              and result.get('sources') == doc['sources'], 'result binding')
    c.require(result.get('resultId') == c.digest({k:v for k,v in result.items() if k != 'resultId'}),'result seal')
    c.sequence(result.get('dispositions'),'dispositions')
    c.sequence(result.get('fills'),'fills')
    expected = _fold(doc,result)
    c.require(expected == result and c.bounded_json(expected) == raw,'chain replay mismatch')
    return True
