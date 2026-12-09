"""Independent saved-ledger fold and mandatory opportunity checks.

This module never imports the executor. Input intervals and saved transitions,
not an executor replay, establish admission, earliest exits and financial facts.
"""
from fractions import Fraction
from .contracts import STEP, DAY, RESULT, PreparedAccount, require, closed, bounded_json, digest


def _rule(doc, time):
    rules=[r for r in doc['rules'] if r['effectiveAt']<=time]
    return rules[-1] if rules else None


def _frame(doc, time):
    frames=[f for f in doc['frames'] if f['knownAt']<=time]
    return frames[-1] if frames else None


def _support(frame, time, row):
    spans=[] if frame is None else [s for s in frame['segments'] if s['start']<time+STEP and s['end']>time]
    if not spans or spans[0]['start']>time or spans[-1]['end']<time+STEP:return 'unknown'
    if any(a['end']!=b['start'] for a,b in zip(spans,spans[1:])):return 'unknown'
    if all(s['state']=='closed' for s in spans):return 'closed'
    if any(s['state']!='covered' or not s['eligible'] for s in spans):return 'unsupported'
    if len({(s['tradingDate'],s['blockStart']) for s in spans})!=1:return 'mixed'
    if row is not None:
        statuses={r['time']:r['status'] for r in frame['dispositions']}
        if statuses.get(time)!='usable':return statuses.get(time,'unclassified')
        if not row['volume']:return 'zeroVolume'
    return 'covered'


def _closures(frame):
    spans=[]
    for s in frame['segments'] if frame else []:
        if s['state']=='closed':
            if spans and spans[-1][1]==s['start']:spans[-1][1]=s['end']
            else:spans.append([s['start'],s['end']])
    out=[]
    for a,b in spans:
        if b-a>=DAY:
            opening=(a//STEP-1)*STEP
            if _support(frame,opening,None)!='covered':opening=a
            out.append((opening,a,b))
    return out


def _key(fill):
    return (fill['time'],0 if fill['phase']=='bucketEnd' else 1 if fill['phase']=='terminal' else 2 if fill['kind']=='exit' else 3)


def validate(prepared, result):
    """Raise AccountError for an invalid result; return True for a checked ledger."""
    require(type(prepared) is PreparedAccount,'PreparedAccount required for validation')
    doc=prepared.document();bounded_json(result)
    stack=[result]
    while stack:
        item=stack.pop()
        require(type(item) in (dict,list,str,int,bool,type(None)),'exact primitive result types')
        if type(item) is dict:stack.extend(item.values())
        elif type(item) is list:stack.extend(item)
    closed(result,'schema inputId sources assurance policy dispositions cancellations fills trades states breaches unavailable policyFailures completed economicFailure unresolvedExposure performance diagnostic resultId','account result')
    require(result['assurance']==doc['assurance'] and result['policy']=={k:doc[k] for k in ('instrument','capital','reserve','risk','rules')},'policy/assurance disclosure')
    require(result['schema']==RESULT and result['inputId']==doc['inputId'] and result['sources']==doc['sources'],'result identity/source closure')
    require(result['resultId']==digest({k:v for k,v in result.items() if k!='resultId'}),'result seal')
    for flag in ('completed','economicFailure'):require(type(result[flag]) is bool,'boolean result flag')
    for name in ('dispositions','cancellations','fills','trades','states','breaches','unavailable','policyFailures'):
        require(type(result[name]) is list,'result collection')
    start,end=doc['period']['start'],doc['period']['end'];tick=doc['instrument']['tickValue']
    rows={r['time']:r for r in doc['rows']};decisions={d['id']:d for d in doc['decisions']}
    dispositions=result['dispositions'];fills=result['fills'];states=result['states']
    require([d['id'] for d in dispositions]==list(decisions),'exact decision disposition inventory')
    require(states and states[0]['phase']=='initial' and states[0]['time']==start,'initial state required')
    require([_key(f) for f in fills]==sorted(_key(f) for f in fills),'fill phase order')

    # Independently locate the first unsupported transition, including later
    # reclassification of a bucket already consumed under an earlier snapshot.
    boundaries={start,end,*[f['knownAt'] for f in doc['frames']],*[r['effectiveAt'] for r in doc['rules']]}
    for f in doc['frames']:
        for s in f['segments']:boundaries.update((s['start'],s['end'],s['start']//STEP*STEP))
    for r in doc['rows']:boundaries.update((r['time'],r['end']))
    for r in doc['restrictions']:boundaries.update((r['knownAt'],r['start']))
    boundaries.update(d['emittedAt'] for d in doc['decisions'])
    consumed={};unsupported=None
    for time in sorted(t for t in boundaries if start<=t<end):
        frame=_frame(doc,time);bucket=time//STEP*STEP
        contradiction=next((a for a,kind in consumed.items() if a<time and _support(frame,a,rows.get(a))!=kind),None)
        restriction=next((r for r in doc['restrictions'] if r['knownAt']<=time and max(start,r['start'])<=time and r['end']>start),None)
        kind=_support(frame,bucket,rows.get(bucket))
        reason=('laterCalendarContradiction' if contradiction is not None else 'unsupportedExecution:'+restriction['reason'] if restriction else
                'financialRuleUnavailable' if _rule(doc,time) is None else kind if kind not in ('covered','closed') else None)
        if reason:
            a=contradiction if contradiction is not None else max(start,restriction['start']) if restriction else bucket
            b=min(end,restriction['end']) if restriction else min(end,a+STEP)
            unsupported=(time,a,b,reason);break
        if time%STEP==0:consumed[time]=kind
    if unsupported:
        require(len(result['unavailable'])==1,'unsupported path must remain unavailable')
        u=result['unavailable'][0];closed(u,'detectedAt start end reason lastSupportedTime','unavailable finding')
        require((u['detectedAt'],u['start'],u['end'],u['reason'])==unsupported,'unsupported detection/affected interval')
        require(all(f['time']<=unsupported[0] and not f['synthetic'] for f in fills),'no continuation after unsupported prefix')
    else:require(not result['unavailable'],'invented unavailable interval')
    limit=unsupported[0] if unsupported else end

    balance=doc['capital'];fees=0;position=None;entries={};exits={};trades=[]
    for f in fills:
        closed(f,'decisionId kind time phase price quantity fee reasons synthetic bucket markSource','fill')
        require(f['decisionId'] in decisions and type(f['synthetic']) is bool,'fill decision/type')
        d=decisions[f['decisionId']];q=abs(f['quantity']);rule=_rule(doc,f['time']-1 if f['phase'] in ('bucketEnd','terminal') else f['time'])
        require(rule is not None and type(f['quantity']) is int and 0<q<=10**9 and f['quantity']==d['direction']*q,'fill quantity/rule')
        require(f['fee']==q*rule['fee'],'fill fee')
        if f['phase']=='open':
            row=rows.get(f['time']);require(row is not None and start<=f['time']<limit,'opening exists within supported prefix')
            require(_support(_frame(doc,f['time']),f['time'],row)=='covered' and f['price']==row['open'],'opening support/price')
            require(f['bucket']==f['time'] and not f['synthetic'],'opening bucket/convention')
            require(f['markSource']==f['time']+row['firstOffset']*60000,'opening source')
        elif f['phase']=='bucketEnd':
            row=rows.get(f['time']-STEP);require(row is not None and f['bucket']==row['time'] and f['time']<=limit,'completed bucket')
            require(not f['synthetic'] and f['markSource']==row['time']+row['lastOffset']*60000,'intrabar source')
        else:require(f['phase']=='terminal' and f['time']==end and f['synthetic'] and not unsupported,'terminal boundary')
        fees+=f['fee']
        if f['kind']=='entry':
            require(position is None and f['decisionId'] not in entries and f['phase']=='open','entry position transition')
            require(d['emittedAt']<=f['time'] and d['bandLow']<=f['price']<=d['bandHigh'],'entry clock/band')
            side='long' if d['direction']==1 else 'short'
            require(balance-f['fee']>=q*rule[side+'Initial']+doc['reserve'] and balance-f['fee']>0 and balance-f['fee']>=q*rule[side+'Maintenance'],'entry affordability')
            balance-=f['fee'];position=f;entries[f['decisionId']]=f
        else:
            require(f['kind']=='exit' and position is not None and position['decisionId']==f['decisionId'] and position['quantity']==f['quantity'],'exit position transition')
            gross=f['quantity']*(f['price']-position['price'])*tick
            balance+=gross-f['fee'];exits[f['decisionId']]=f
            trades.append(dict(decisionId=d['id'],direction=d['direction'],quantity=q,entryTime=position['time'],exitTime=f['time'],entryPrice=position['price'],exitPrice=f['price'],gross=gross,fees=position['fee']+f['fee'],net=gross-position['fee']-f['fee'],reasons=f['reasons'],synthetic=f['synthetic']))
            position=None
    require(result['trades']==trades,'independent trade/fee fold')

    # Reconstruct each saved sampled state from prior fills, then require the
    # economically mandatory samples. This checks seals independently of totals.
    ranks={'initial':-1,'bucketEndAfterFee':0,'close':0,'terminalAfterFee':1,'incoming':1,'openAfterFee':2,'entryAfterFee':3}
    require(all(s.get('phase') in ranks for s in states),'state phase')
    require([(s['time'],ranks[s['phase']]) for s in states]==sorted((s['time'],ranks[s['phase']]) for s in states),'state order')
    breaches=[];state_keys=set()
    for s in states:
        closed(s,'time phase balance equity quantity initialReserved maintenance headroom mark markSource markAge','sampled state')
        require((s['time'],s['phase']) not in state_keys,'duplicate state');state_keys.add((s['time'],s['phase']))
        require(start<=s['time']<=limit,'state after unsupported interval')
        b=doc['capital'];p=None
        for f in fills:
            if _key(f)>(s['time'],ranks[s['phase']]):break
            if f['kind']=='entry':b-=f['fee'];p=f
            else:b+=f['quantity']*(f['price']-p['price'])*tick-f['fee'];p=None
        if s['phase']=='initial':require(s['mark'] is None and s['markSource'] is None,'initial mark')
        else:
            observations=[]
            for time,row in rows.items():
                if time>=start and time+STEP<=s['time'] and _support(_frame(doc,time),time,row)=='covered':
                    observations.append((time+STEP,0,row['close'],time+row['lastOffset']*60000))
                if time>=start and time<=s['time'] and s['phase'] not in ('close','bucketEndAfterFee','terminalAfterFee') and _support(_frame(doc,time),time,row)=='covered':
                    observations.append((time,1,row['open'],time+row['firstOffset']*60000))
            if p:
                require(observations,'held supported mark');latest=max(observations)
                require((s['mark'],s['markSource'])==latest[2:],'supported sampled mark/source')
            elif fills:
                prior=[f for f in fills if _key(f)<=(s['time'],ranks[s['phase']])]
                if prior:require((s['mark'],s['markSource'])==(prior[-1]['price'],prior[-1]['markSource']),'post-fill mark')
        q=p['quantity'] if p else 0;eq=b+(q*(s['mark']-p['price'])*tick if p else 0)
        rule=_rule(doc,s['time']-1 if s['phase'] in ('close','bucketEndAfterFee','terminalAfterFee') else s['time'])
        side='long' if q>0 else 'short';initial=abs(q)*rule[side+'Initial'] if rule else 0;maintenance=abs(q)*rule[side+'Maintenance'] if rule else 0
        require((s['balance'],s['equity'],s['quantity'],s['initialReserved'],s['maintenance'],s['headroom'])==(b,eq,q,initial,maintenance,eq-maintenance),'state financial fold')
        require(s['markAge']==(None if s['markSource'] is None else max(0,s['time']-s['markSource'])),'mark age')
        if not breaches and (eq<=0 or (q and eq<maintenance)):
            breaches.append(dict(time=s['time'],phase=s['phase'],equity=eq,maintenance=maintenance,headroom=eq-maintenance,quantity=q))
    require(result['breaches']==breaches and result['economicFailure']==bool(breaches),'breach evidence/status')
    for f in fills:
        phase='entryAfterFee' if f['kind']=='entry' else f['phase']+'AfterFee'
        require((f['time'],phase) in state_keys,'post-fill state omitted')

    # Require decisions to account for every actual first opportunity. Omitting
    # a whole balanced trade and all its samples cannot make a signal disappear.
    for d,o in zip(doc['decisions'],dispositions):
        keys='id status reason actionAt'
        if 'quantity' in o:keys+=' qRisk qFunds quantity unitRisk'
        if o.get('status')=='entered':keys+=' actualStopDistance rewardRisk'
        closed(o,keys,'decision disposition')
        t=d['emittedAt'];held=next((e for key,e in entries.items() if e['time']<t and (key not in exits or _key(exits[key])>=(t,2))),None)
        closures=_closures(_frame(doc,t));embargo=any(a<=t<b for a,_,b in closures);reopened=max((b for _,_,b in closures if b<=t),default=0)
        reason='beforeStart' if t<start else 'unavailablePrefix' if t>=limit else 'held' if held else 'economicFailure' if breaches and breaches[0]['time']<=t else 'longBreakEmbargo' if embargo else 'staleBeforeReopen' if d['originalRelease']<reopened else None
        if reason:
            require(o['reason']==reason and o['status']==('unprocessed' if reason=='unavailablePrefix' else 'ignored'),'decision suppression');continue
        b=doc['capital']
        for f in fills:
            if _key(f)>=(t,2):break
            if f['kind']=='entry':b-=f['fee']
            else:b+=f['quantity']*(f['price']-entries[f['decisionId']]['price'])*tick-f['fee']
        rule=_rule(doc,t);side='long' if d['direction']==1 else 'short';distance=d['bandHigh']-d['stop'] if d['direction']==1 else d['stop']-d['bandLow']
        loss=distance*tick+2*rule['fee'];qr=b*doc['risk']['numerator']//(doc['risk']['denominator']*loss);qf=max(0,(b-doc['reserve'])//(rule[side+'Initial']+rule['fee']));q=min(qr,qf)
        require((o.get('qRisk'),o.get('qFunds'),o.get('quantity'),o.get('unitRisk'))==(qr,qf,q,loss),'frozen sizing facts')
        if not q:require(o['status']=='rejected' and o['reason']=='zeroQuantity','zero sizing');continue
        next_decision=next((x['emittedAt'] for x in doc['decisions'] if x['emittedAt']>t),end)
        frame=_frame(doc,t);blocks=[]
        for s in frame['segments'] if frame else []:
            if s['eligible']:
                if blocks and blocks[-1][1]==s['start']:blocks[-1][1]=s['end']
                else:blocks.append([s['start'],s['end']])
        block=next(((a,b) for a,b in blocks if ((max(a,t)+STEP-1)//STEP)*STEP+STEP<=b),None)
        expiry=block[1] if block else end
        opportunities=[r for time,r in sorted(rows.items()) if t<=time<min(limit,expiry,next_decision) and time>=start and _support(_frame(doc,time),time,r)=='covered' and not any(a<=time<b for a,_,b in _closures(_frame(doc,time)))]
        # A prospective embargo cancels before an opening, not merely hides it.
        cancel_at=min([end,*[max(f['knownAt'],a) for f in doc['frames'] for a,_,b in _closures(f) if t<=max(f['knownAt'],a)<b]])
        opportunities=[r for r in opportunities if r['time']<cancel_at]
        if opportunities:
            row=opportunities[0];active=_rule(doc,row['time']);fee=q*active['fee']
            rejection='outsideFrozenBand' if not d['bandLow']<=row['open']<=d['bandHigh'] else 'currentAffordability' if b-fee<q*active[side+'Initial']+doc['reserve'] or b-fee<=0 or b-fee<q*active[side+'Maintenance'] else None
            require(o['actionAt']==row['time'] and o['reason']==(rejection or 'filled') and o['status']==('rejected' if rejection else 'entered'),'first entry attempt disposition')
            require((d['id'] in entries)==(rejection is None),'required entry omitted or invented')
            if not rejection:
                require(entries[d['id']]['quantity']==d['direction']*q,'frozen entry quantity')
                distance=abs(row['open']-d['stop'])
                require(o['actualStopDistance']==distance and o['rewardRisk']==[abs(d['target']-row['open']),distance],'actual bracket facts')
        else:
            event=min(expiry,next_decision,cancel_at,limit,end)
            why='unavailablePrefix' if event==limit and unsupported else 'longBreakEmbargo' if event==cancel_at and cancel_at<end else 'emptyFirstBlock' if event==expiry and expiry<end else 'replaced' if event==next_decision and next_decision<end else 'periodEnd'
            require(o['actionAt']==event and o['reason']==why and o['status']==('expired' if why=='emptyFirstBlock' else 'cancelled'),'pending lifetime/cancellation')

    # Inspect every held opening/close and financial change, independently of
    # recorded reasons. An earlier mandatory exit cannot be delayed or erased.
    expected_failures=[]
    for key,entry in entries.items():
        d=decisions[key];exit=exits.get(key);q=abs(entry['quantity']);mandatory=False;verified_exit=False
        for t in sorted({end,*boundaries,*[a for f in doc['frames'] for a,_,_ in _closures(f)]}):
            if t<entry['time'] or t>limit:continue
            if exit and _key(exit)<(t,0):break
            row=rows.get(t-STEP)
            if row is not None and row['time']>=entry['time'] and t<=limit and _support(_frame(doc,row['time']),row['time'],row)=='covered':
                stop=row['low']<=d['stop'] if d['direction']==1 else row['high']>=d['stop'];target=row['high']>=d['target'] if d['direction']==1 else row['low']<=d['target']
                if stop or target:
                    require(exit is not None and (exit['time'],exit['phase'],exit['price'],exit['reasons'])==(t,'bucketEnd',d['stop'] if stop else d['target'],['stop' if stop else 'target']),'first intrabar protection');verified_exit=True;break
                require((t,'close') in state_keys,'required close sample omitted')
            if t==end:
                require(exit is not None and exit['phase']=='terminal','supported terminal closure required')
                prior=[s for s in states if s['time']<=t and s['quantity']]
                require(prior and (exit['price'],exit['markSource'])==(prior[-1]['mark'],prior[-1]['markSource']) and exit['reasons']==['syntheticTerminal'],'terminal mark/source');verified_exit=True;break
            if t>=limit:break
            frame=_frame(doc,t);row=rows.get(t);open_ok=row is not None and _support(frame,t,row)=='covered'
            for a,b,c in _closures(frame):
                if a<=t<c:
                    mandatory=True
                    failure='lateKnownBreakNoOpportunity' if frame['knownAt']>a and t>=b else 'missedLongBreakFlatten' if t==a and not open_ok else None
                    if failure and failure not in expected_failures:expected_failures.append(failure)
            if t==entry['time']:continue
            if open_ok or t in [r['effectiveAt'] for r in doc['rules']]:require((t,'incoming') in state_keys,'required risk observation omitted')
            if open_ok:
                reasons=[];price=row['open']
                if (price<=d['stop'] if d['direction']==1 else price>=d['stop']):reasons.append('stopGap')
                if breaches and breaches[0]['time']<=t:reasons.append('liquidation')
                if mandatory:reasons.append('longBreak')
                if t-entry['time']>=d['maxHoldingMs']:reasons.append('holdingLimit')
                if (price>=d['target'] if d['direction']==1 else price<=d['target']):reasons.append('targetGap')
                if reasons:
                    require(exit is not None and (exit['time'],exit['phase'],exit['price'],exit['reasons'])==(t,'open',price,reasons),'first mandatory opening exit/reasons');verified_exit=True;break
        require(exit is None or verified_exit,'invented or premature exit')
    require(result['policyFailures']==expected_failures,'long-break compliance facts')
    expected_cancellations=[dict(id=o['id'],time=o['actionAt'],reason=o['reason']) for o in dispositions if o['status']=='cancelled']
    require(sorted(result['cancellations'],key=lambda x:(x['time'],x['id']))==sorted(expected_cancellations,key=lambda x:(x['time'],x['id'])),'cancellation inventory')
    completed=not breaches and not unsupported and not expected_failures
    require(result['completed']==completed,'completion consistency')
    require(result['unresolvedExposure']==(position['quantity'] if position else 0),'unresolved exposure')
    peak=doc['capital'];dd=Fraction(0)
    for s in states:peak=max(peak,s['equity']);dd=max(dd,Fraction(peak-s['equity'],peak))
    eq=states[-1]['equity'];facts=dict(balance=balance,equity=eq,fees=fees,trades=len(trades),maxExposure=max(abs(s['quantity']) for s in states),minimumHeadroom=min(s['headroom'] for s in states),drawdown=[dd.numerator,dd.denominator],returnFraction=[eq-doc['capital'],doc['capital']])
    require(result['diagnostic']==facts and result['performance']==(facts if completed else None),'independent metrics/availability')
    return True
