"""One chronological, exact-integer account sweep. No broker cash settlement."""
from fractions import Fraction
from .contracts import STEP,DAY,RESULT,PreparedAccount,require,bounded_json,digest


def frame_at(doc,time):
    return next((f for f in reversed(doc['frames']) if f['knownAt']<=time),None)


def rule_at(doc,time):
    return next((r for r in reversed(doc['rules']) if r['effectiveAt']<=time),None)


def parts_at(frame,start,end):
    return [s for s in frame['segments'] if s['start']<end and start<s['end']] if frame else []


def bucket_kind(frame,time,row=None):
    parts=parts_at(frame,time,time+STEP)
    if not parts or parts[0]['start']>time or parts[-1]['end']<time+STEP or any(a['end']!=b['start'] for a,b in zip(parts,parts[1:])):return 'unknown'
    if all(p['state']=='closed' for p in parts):return 'closed'
    if not all(p['state']=='covered' and p['eligible'] for p in parts):return 'unsupported'
    if len({(p['tradingDate'],p['blockStart']) for p in parts})!=1:return 'mixed'
    if row:
        status=next((r['status'] for r in frame['dispositions'] if r['time']==time),None)
        if status!='usable':return status or 'unclassified'
        if row['volume']==0:return 'zeroVolume'
    return 'covered'


def breaks(frame):
    """Only explicitly continuous closed spans establish the elapsed threshold."""
    if not frame:return []
    groups=[]
    for s in frame['segments']:
        if s['state']=='closed':
            if groups and groups[-1][1]==s['start']:groups[-1][1]=s['end']
            else:groups.append([s['start'],s['end']])
    result=[]
    for a,b in groups:
        if b-a<DAY:continue
        flatten=(a//STEP)*STEP-STEP
        preceding=parts_at(frame,flatten,flatten+STEP)
        if preceding and all(s['eligible'] for s in preceding) and preceding[0]['start']<=flatten and preceding[-1]['end']>=flatten+STEP:
            result.append(dict(flatten=flatten,start=a,reopen=b))
        else:result.append(dict(flatten=a,start=a,reopen=b))
    return result


def execute(prepared):
    require(type(prepared) is PreparedAccount,'PreparedAccount required')
    doc=prepared.document();start=doc['period']['start'];end=doc['period']['end'];tick=doc['instrument']['tickValue']
    rows={r['time']:r for r in doc['rows'] if start<=r['time']<end}
    decisions={d['emittedAt']:d for d in doc['decisions']}
    times={start,end,*decisions}
    for r in rows.values():times.update((r['time'],r['end']))
    for r in doc['rules']:times.add(r['effectiveAt'])
    for f in doc['frames']:
        times.add(f['knownAt'])
        for s in f['segments']:times.update((s['start'],s['end'],(s['start']//STEP)*STEP))
        for b in breaks(f):times.update((b['flatten'],b['start'],b['reopen']))
    for r in doc['restrictions']:times.update((r['start'],r['end'],r['knownAt']))
    times=sorted(t for t in times if start<=t<=end)
    balance=doc['capital'];fees=0;position=None;pending=None;mark=None;source=None
    states=[];fills=[];trades=[];dispositions={};breaches=[];unavailable=[];policy_failures=[];cancellations=[]
    failed=False;stopped=False;mandatory=False;last_frame=None;used={};finished=set();last_time=start

    def equity(price=None):
        return balance+(position['direction']*position['quantity']*((mark if price is None else price)-position['entryPrice'])*tick if position else 0)

    def state(t,phase,rule):
        nonlocal failed,pending
        side='long' if position and position['direction']==1 else 'short'
        q=position['quantity'] if position else 0;eq=equity()
        maintenance=q*rule[side+'Maintenance'] if rule else 0
        initial=q*rule[side+'Initial'] if rule else 0
        states.append(dict(time=t,phase=phase,balance=balance,equity=eq,quantity=q*(position['direction'] if position else 0),
            initialReserved=initial,maintenance=maintenance,headroom=eq-maintenance,mark=mark,markSource=source,markAge=None if source is None else max(0,t-source)))
        if eq<=0 or (position and eq<maintenance):
            if not failed:breaches.append(dict(time=t,phase=phase,equity=eq,maintenance=maintenance,headroom=eq-maintenance,quantity=q*(position['direction'] if position else 0)))
            failed=True
            cancel(t,'economicFailure')

    def cancel(t,reason):
        nonlocal pending
        if pending:
            dispositions[pending['id']].update(status='cancelled',reason=reason,actionAt=t)
            cancellations.append(dict(id=pending['id'],time=t,reason=reason));pending=None

    def close(t,phase,price,rule,reasons,synthetic=False,bucket=None):
        nonlocal position,balance,fees,mark,source
        q=position['quantity'];fee=q*rule['fee'];gross=position['direction']*q*(price-position['entryPrice'])*tick
        balance+=gross-fee;fees+=fee;mark=price
        fills.append(dict(decisionId=position['id'],kind='exit',time=t,phase=phase,price=price,quantity=position['direction']*q,fee=fee,reasons=reasons,synthetic=synthetic,bucket=bucket,markSource=source))
        trades.append(dict(decisionId=position['id'],direction=position['direction'],quantity=q,entryTime=position['entryTime'],exitTime=t,
            entryPrice=position['entryPrice'],exitPrice=price,gross=gross,fees=position['entryFee']+fee,net=gross-position['entryFee']-fee,reasons=reasons,synthetic=synthetic))
        position=None;state(t,phase+'AfterFee',rule)

    def stop(t,a,b,reason):
        nonlocal stopped
        unavailable.append(dict(detectedAt=t,start=a,end=b,reason=reason,lastSupportedTime=last_time))
        stopped=True;cancel(t,'unavailablePrefix')

    for d in doc['decisions']:
        if d['emittedAt']<start:dispositions[d['id']]=dict(id=d['id'],status='ignored',reason='beforeStart',actionAt=start)
    state(start,'initial',None)
    for t in times:
        if stopped:break
        # Complete only the outgoing candle; never expose its extrema mid-bucket.
        outgoing=rows.get(t-STEP)
        if outgoing and used.get(outgoing['time'])=='covered' and t not in finished:
            finished.add(t);old_rule=rule_at(doc,t-1)
            if position and position['entryTime']<=outgoing['time']:
                d=position['direction'];stop_hit=outgoing['low']<=position['stop'] if d==1 else outgoing['high']>=position['stop']
                target_hit=outgoing['high']>=position['target'] if d==1 else outgoing['low']<=position['target']
                source=outgoing['time']+outgoing['lastOffset']*60000
                if stop_hit or target_hit:
                    close(t,'bucketEnd',position['stop'] if stop_hit else position['target'],old_rule,['stop' if stop_hit else 'target'],bucket=outgoing['time'])
                else:
                    mark=outgoing['close'];state(t,'close',old_rule)
        if t==end:
            cancel(t,'periodEnd')
            if position:
                if mark is None:stop(t,t,t,'terminalMarkUnavailable')
                else:close(t,'terminal',mark,rule_at(doc,t-1),['syntheticTerminal'],True)
            break
        frame=frame_at(doc,t);rule=rule_at(doc,t);row=rows.get(t)
        # Reclassification is a new finding, not a rewrite of earlier actions.
        if frame is not last_frame:
            for a,kind in used.items():
                if a<t and bucket_kind(frame,a,rows.get(a))!=kind:
                    stop(t,a,a+STEP,'laterCalendarContradiction');break
            last_frame=frame
        if stopped:break
        for restriction in doc['restrictions']:
            if restriction['knownAt']<=t and restriction['start']<end and max(start,restriction['start'])<=t and restriction['end']>start:
                stop(t,max(start,restriction['start']),min(end,restriction['end']),'unsupportedExecution:'+restriction['reason']);break
        if stopped:break
        if rule is None:
            stop(t,t,min(end,t+STEP),'financialRuleUnavailable');break
        kind=bucket_kind(frame,(t//STEP)*STEP,rows.get((t//STEP)*STEP))
        if kind not in ('covered','closed'):
            stop(t,(t//STEP)*STEP,min(end,(t//STEP)*STEP+STEP),kind);break
        if t%STEP==0:used[t]=kind
        known_breaks=breaks(frame)
        embargo=next((b for b in known_breaks if b['flatten']<=t<b['reopen']),None)
        reopened=max((b['reopen'] for b in known_breaks if b['reopen']<=t),default=0)
        eligible_open=row is not None and kind=='covered'
        if position:
            if eligible_open:mark=row['open'];source=t+row['firstOffset']*60000
            if mark is None:stop(t,t,min(end,t+STEP),'markUnavailable');break
            state(t,'incoming',rule)
        if embargo:
            cancel(t,'longBreakEmbargo')
            if position:
                mandatory=True
                if t>embargo['flatten'] and frame['knownAt']>embargo['flatten']:
                    reason='lateKnownBreakNoOpportunity' if t>=embargo['start'] else None
                    if reason and reason not in policy_failures:policy_failures.append(reason)
                elif t==embargo['flatten'] and not eligible_open:
                    if 'missedLongBreakFlatten' not in policy_failures:policy_failures.append('missedLongBreakFlatten')
        if pending:
            eligible=[]
            for s in frame['segments'] if frame else []:
                if s['eligible'] and s['end']>pending['emittedAt']:
                    if eligible and eligible[-1]['end']==s['start'] and eligible[-1]['blockStart']==s['blockStart']:eligible[-1]['end']=s['end']
                    else:eligible.append(dict(s))
            first=next((s for s in eligible if ((max(s['start'],pending['emittedAt'])+STEP-1)//STEP)*STEP+STEP<=s['end']),None)
            if first and t>=first['end']:
                dispositions[pending['id']].update(status='expired',reason='emptyFirstBlock',actionAt=t);pending=None
        decision=decisions.get(t)
        if decision and t>=start:
            outcome=dict(id=decision['id'],status='ignored',reason='held' if position else 'economicFailure' if failed else 'longBreakEmbargo' if embargo else 'staleBeforeReopen' if decision['originalRelease']<reopened else 'pending',actionAt=t)
            dispositions[decision['id']]=outcome
            if outcome['reason']=='pending':
                cancel(t,'replaced');side='long' if decision['direction']==1 else 'short'
                distance=(decision['bandHigh']-decision['stop']) if decision['direction']==1 else (decision['stop']-decision['bandLow'])
                loss=distance*tick+2*rule['fee'];risk=doc['risk']
                qr=balance*risk['numerator']//(risk['denominator']*loss);qf=max(0,(balance-doc['reserve'])//(rule[side+'Initial']+rule['fee']));q=min(qr,qf)
                require(q<=10**9,'computed quantity exceeds supported cap')
                outcome.update(status='pending' if q else 'rejected',reason='pending' if q else 'zeroQuantity',qRisk=qr,qFunds=qf,quantity=q,unitRisk=loss)
                if q:pending={**decision,'quantity':q}
        exited=False
        if position and eligible_open:
            d=position['direction'];price=row['open'];reasons=[]
            if (price<=position['stop'] if d==1 else price>=position['stop']):reasons.append('stopGap')
            if failed:reasons.append('liquidation')
            if mandatory:reasons.append('longBreak')
            if t-position['entryTime']>=position['maxHoldingMs']:reasons.append('holdingLimit')
            if (price>=position['target'] if d==1 else price<=position['target']):reasons.append('targetGap')
            if reasons:close(t,'open',price,rule,reasons,bucket=t);exited=True;mandatory=False
        if pending and not position and not exited and eligible_open and not embargo and not failed:
            order=pending;pending=None;outcome=dispositions[order['id']];q=order['quantity'];side='long' if order['direction']==1 else 'short';price=row['open'];fee=q*rule['fee']
            reason='outsideFrozenBand' if not order['bandLow']<=price<=order['bandHigh'] else 'currentAffordability' if balance-fee<q*rule[side+'Initial']+doc['reserve'] or balance-fee<=0 or balance-fee<q*rule[side+'Maintenance'] else None
            outcome.update(status='rejected' if reason else 'entered',reason=reason or 'filled',actionAt=t)
            if not reason:
                balance-=fee;fees+=fee;mark=price;source=t+row['firstOffset']*60000
                position={**order,'entryTime':t,'entryPrice':price,'entryFee':fee}
                outcome.update(actualStopDistance=abs(price-order['stop']),rewardRisk=[abs(order['target']-price),abs(price-order['stop'])])
                fills.append(dict(decisionId=order['id'],kind='entry',time=t,phase='open',price=price,quantity=order['direction']*q,fee=fee,reasons=['entry'],synthetic=False,bucket=t,markSource=source))
                state(t,'entryAfterFee',rule)
        last_time=t
    for d in doc['decisions']:
        if d['id'] not in dispositions:dispositions[d['id']]=dict(id=d['id'],status='unprocessed',reason='unavailablePrefix',actionAt=unavailable[0]['detectedAt'])
    completed=not failed and not unavailable and not policy_failures
    peak=doc['capital'];dd=Fraction(0)
    for s in states:
        peak=max(peak,s['equity']);dd=max(dd,Fraction(peak-s['equity'],peak))
    facts=dict(balance=balance,equity=equity(),fees=fees,trades=len(trades),maxExposure=max(abs(s['quantity']) for s in states),minimumHeadroom=min(s['headroom'] for s in states),drawdown=[dd.numerator,dd.denominator],returnFraction=[equity()-doc['capital'],doc['capital']])
    value=dict(schema=RESULT,inputId=doc['inputId'],sources=doc['sources'],assurance=doc['assurance'],policy={k:doc[k] for k in ('instrument','capital','reserve','risk','rules')},dispositions=[dispositions[d['id']] for d in doc['decisions']],cancellations=cancellations,
        fills=fills,trades=trades,states=states,breaches=breaches,unavailable=unavailable,policyFailures=policy_failures,completed=completed,economicFailure=failed,
        unresolvedExposure=position['direction']*position['quantity'] if position else 0,performance=facts if completed else None,diagnostic=facts)
    value['resultId']=digest(value);bounded_json(value)
    return value
