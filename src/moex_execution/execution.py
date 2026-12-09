"""One chronological, exact-integer account sweep. No broker cash settlement."""
from fractions import Fraction
from .contracts import STEP,DAY,RESULT,FINANCIAL,PreparedAccount,require,bounded_json,digest
from .schedule import normalized,append_coverage,scheduled_eligible,encounters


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
    groups=[];runs=normalized(frame['segments'])
    for s in runs:
        if s['state']=='closed':
            if groups and groups[-1][1]==s['start']:groups[-1][1]=s['end']
            else:groups.append([s['start'],s['end']])
    result=[]
    for a,b in groups:
        if b-a<DAY:continue
        cursor=a;flatten=None
        for s in reversed(runs):
            if s['start']>=a:continue
            if s['end']<cursor or s['state'] not in ('covered','closed'):break
            if s['eligible']:
                candidate=(min(cursor,s['end'])//STEP-1)*STEP
                if candidate>=s['start'] and bucket_kind(frame,candidate)=='covered':
                    flatten=candidate;break
            cursor=s['start']
        reopen=b if any(s['start']==b and scheduled_eligible(s) for s in runs) else None
        result.append(dict(flatten=flatten,start=a,reopen=reopen))
    return result


def execute(prepared):
    require(type(prepared) is PreparedAccount,'PreparedAccount required')
    doc=PreparedAccount.document(prepared);start=doc['period']['start'];end=doc['period']['end'];tick=doc['instrument']['tickValue']
    rows={r['time']:r for r in doc['rows'] if start<=r['time']<end}
    decisions={d['emittedAt']:d for d in doc['decisions']}
    times={start,end,*decisions}
    for r in rows.values():times.update((r['time'],r['end']))
    for r in doc['rules']:times.add(r['effectiveAt'])
    for index,f in enumerate(doc['frames']):
        until=doc['frames'][index+1]['knownAt'] if index+1<len(doc['frames']) else end
        candidates=encounters(f,max(start,f['knownAt']),until)
        for b in breaks(f):candidates.update(v for v in b.values() if v is not None)
        times.update(t for t in candidates if f['knownAt']<=t<until)
    for r in doc['restrictions']:times.add(max(start,r['start'],r['knownAt']))
    for origin in doc['targets']:
        if origin['contradiction']:times.add(origin['contradiction']['knownAt'])
    times=sorted(t for t in times if start<=t<=end)
    balance=doc['capital'];fees=0;position=None;pending=None;mark=None;source=None
    states=[];fills=[];trades=[];dispositions={};breaches=[];unavailable=[];policy_failures=[];cancellations=[]
    failed=False;stopped=False;mandatory=False;last_frame=None;used={};finished=set();last_time=start
    coverage=[];history=[];active_origins={};last_phase='initial';previous_rule=None

    def remember(t,phase,identifier):
        history.append(dict(time=t,phase=phase,disposition=dict(dispositions[identifier])))

    def equity(price=None):
        return balance+(position['direction']*position['quantity']*((mark if price is None else price)-position['entryPrice'])*tick if position else 0)

    def state(t,phase,rule):
        nonlocal failed,pending,last_time,last_phase
        side='long' if position and position['direction']==1 else 'short'
        q=position['quantity'] if position else 0;eq=equity()
        maintenance=q*rule[side+'Maintenance'] if rule else 0
        initial=q*rule[side+'Initial'] if rule else 0
        states.append(dict(time=t,phase=phase,balance=balance,equity=eq,quantity=q*(position['direction'] if position else 0),
            initialReserved=initial,maintenance=maintenance,headroom=eq-maintenance,mark=mark,markSource=source,markAge=None if source is None else max(0,t-source)))
        last_time=t;last_phase=phase
        if eq<=0 or (position and eq<maintenance):
            if not failed:breaches.append(dict(time=t,phase=phase,equity=eq,maintenance=maintenance,headroom=eq-maintenance,quantity=q*(position['direction'] if position else 0)))
            failed=True
            cancel(t,'economicFailure',phase)

    def cancel(t,reason,phase='incoming'):
        nonlocal pending
        if pending:
            dispositions[pending['id']].update(status='cancelled',reason=reason,actionAt=t)
            remember(t,phase,pending['id'])
            cancellations.append(dict(id=pending['id'],time=t,reason=reason));pending=None

    def close(t,phase,price,rule,reasons,synthetic=False,bucket=None):
        nonlocal position,balance,fees,mark,source
        q=position['quantity'];fee=q*rule['fee'];gross=position['direction']*q*(price-position['entryPrice'])*tick
        balance+=gross-fee;fees+=fee;mark=price
        fills.append(dict(decisionId=position['id'],kind='exit',time=t,phase=phase,price=price,quantity=position['direction']*q,fee=fee,reasons=reasons,synthetic=synthetic,bucket=bucket,markSource=source))
        trades.append(dict(decisionId=position['id'],direction=position['direction'],quantity=q,entryTime=position['entryTime'],exitTime=t,
            entryPrice=position['entryPrice'],exitPrice=price,gross=gross,fees=position['entryFee']+fee,net=gross-position['entryFee']-fee,reasons=reasons,synthetic=synthetic))
        position=None;state(t,phase+'AfterFee',rule)

    def stop(t,a,b,reason,known='encounter',target=None,phase='incoming'):
        nonlocal stopped
        unavailable.append(dict(detectedAt=t,detectedPhase=phase,start=a,end=b,reason=reason,knownAt=t if known=='encounter' else known,
            targetId=target,lastSupportedTime=last_time,lastSupportedPhase=last_phase))
        stopped=True;cancel(t,'unavailablePrefix',phase)

    for d in doc['decisions']:
        if d['emittedAt']<start:
            dispositions[d['id']]=dict(id=d['id'],status='ignored',reason='beforeStart',actionAt=start)
            remember(start,'initial',d['id'])
    state(start,'initial',None)
    for t in times:
        if stopped:break
        if t>last_time:
            last_time=t;last_phase='coverageEnd'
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
            cancel(t,'periodEnd','terminal')
            if position:
                if mark is None:stop(t,t,t,'terminalMarkUnavailable')
                else:close(t,'terminal',mark,rule_at(doc,t-1),['syntheticTerminal'],True)
            break
        frame=frame_at(doc,t);rule=rule_at(doc,t);row=rows.get(t)
        # Reclassification is a new finding, not a rewrite of earlier actions.
        if frame is not last_frame:
            for fact in coverage:
                a,b=fact['start'],fact['end']
                parts=parts_at(frame,a,b)
                if not parts or parts[0]['start']>a or parts[-1]['end']<b or any(x['end']!=y['start'] for x,y in zip(parts,parts[1:])) or any(
                        p['state']!=fact['state'] or p['eligible']!=fact['eligible'] or
                        p['tradingDate']!=fact['tradingDate'] or p['blockStart']!=fact['blockStart'] for p in parts):
                    stop(t,a,b,'laterCalendarContradiction',frame['knownAt']);break
            last_frame=frame
        if stopped:break
        for restriction in doc['restrictions']:
            if restriction['knownAt']<=t and restriction['start']<end and max(start,restriction['start'])<=t and restriction['end']>start:
                stop(t,max(start,restriction['start']),min(end,restriction['end']),'unsupportedExecution:'+restriction['reason'],restriction['knownAt']);break
        if stopped:break
        for origin in sorted(active_origins.values(),key=lambda o:(o['availableAt'],o['start'],o['end'],o['id'])):
            conflict=origin['contradiction']
            if conflict and conflict['knownAt']<=t:
                stop(t,origin['start'],origin['end'],'releasedTargetContradiction',conflict['knownAt'],origin['id']);break
        if stopped:break
        if rule is None:
            stop(t,t,min(end,t+STEP),'financialRuleUnavailable');break
        kind=bucket_kind(frame,(t//STEP)*STEP,rows.get((t//STEP)*STEP))
        if kind not in ('covered','closed'):
            bucket=(t//STEP)*STEP;known=t
            if kind!='zeroVolume':
                loss=doc['calendarSupportLoss']
                require(loss is not None and (loss['bucket'],loss['reason'])==(bucket,kind),'applicable calendar support evidence required')
                known=loss['knownAt'];require(known is None or known<=t,'calendar publication after detection')
            stop(t,bucket,min(end,bucket+STEP),kind,known);break
        if t%STEP==0:used[t]=kind
        known_breaks=breaks(frame)
        embargoes=[b for b in known_breaks if (b['flatten'] if b['flatten'] is not None else b['start'])<=t and (b['reopen'] is None or t<b['reopen'])]
        embargo=bool(embargoes)
        reopened=max((b['reopen'] for b in known_breaks if b['reopen'] is not None and b['reopen']<=t),default=0)
        eligible_open=row is not None and kind=='covered'
        if position:
            if eligible_open:mark=row['open'];source=t+row['firstOffset']*60000
            if mark is None:stop(t,t,min(end,t+STEP),'markUnavailable');break
            if eligible_open or previous_rule is not None and any(rule[k]!=previous_rule[k] for k in FINANCIAL):
                state(t,'incoming',rule)
        previous_rule=rule
        if embargo:
            cancel(t,'longBreakEmbargo')
            if position:
                mandatory=True
                for obligation in embargoes:
                    a=obligation['flatten']
                    reason='lateKnownBreakNoOpportunity' if a is None or t>a and frame['knownAt']>a else 'missedLongBreakFlatten' if t==a and not eligible_open else None
                    if reason and not any(p['start']==obligation['start'] for p in policy_failures):
                        policy_failures.append(dict(reason=reason,time=t,phase='incoming',**obligation))
        if pending:
            eligible=[s for s in normalized(frame['segments']) if s['state']=='covered' and s['eligible']]
            first=next((s for s in eligible if ((max(s['start'],pending['emittedAt'])+STEP-1)//STEP)*STEP+STEP<=s['end']),None)
            if first and t>=first['end']:
                dispositions[pending['id']].update(status='expired',reason='emptyFirstBlock',actionAt=t)
                remember(t,'incoming',pending['id']);pending=None
        decision=decisions.get(t)
        if decision and t>=start:
            outcome=dict(id=decision['id'],status='ignored',reason='held' if position else 'economicFailure' if failed else 'longBreakEmbargo' if embargo else 'staleBeforeReopen' if decision['originalRelease']<reopened else 'pending',actionAt=t)
            dispositions[decision['id']]=outcome
            if outcome['reason']=='pending':
                origin=next(o for o in doc['targets'] if o['id']==decision['targetId'])
                active_origins[origin['id']]=origin
                conflict=origin['contradiction']
                if conflict and conflict['knownAt']<=t:
                    del dispositions[decision['id']]
                    stop(t,origin['start'],origin['end'],'releasedTargetContradiction',conflict['knownAt'],origin['id'],'decision');break
                cancel(t,'replaced','decision');side='long' if decision['direction']==1 else 'short'
                distance=(decision['bandHigh']-decision['stop']) if decision['direction']==1 else (decision['stop']-decision['bandLow'])
                loss=distance*tick+2*rule['fee'];risk=doc['risk']
                qr=balance*risk['numerator']//(risk['denominator']*loss);qf=max(0,(balance-doc['reserve'])//(rule[side+'Initial']+rule['fee']));q=min(qr,qf)
                require(q<=10**9,'computed quantity exceeds supported cap')
                outcome.update(status='pending' if q else 'rejected',reason='pending' if q else 'zeroQuantity',qRisk=qr,qFunds=qf,quantity=q,unitRisk=loss)
                if q:pending={**decision,'quantity':q}
            remember(t,'decision',decision['id'])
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
            remember(t,'entry',order['id'])
        # Record supported elapsed intervals independently of financial samples.
        next_time=next((clock for clock in times if clock>t),end)
        for part in parts_at(frame,t,next_time):
            fact={k:part[k] for k in ('state','eligible','tradingDate','blockStart')}
            fact.update(start=max(t,part['start']),end=min(next_time,part['end']),knownAt=frame['knownAt'])
            if fact['start']<fact['end']:append_coverage(coverage,fact)
    for d in doc['decisions']:
        if d['id'] not in dispositions:
            dispositions[d['id']]=dict(id=d['id'],status='unprocessed',reason='unavailablePrefix',actionAt=unavailable[0]['detectedAt'])
            remember(unavailable[0]['detectedAt'],'decision',d['id'])
    completed=not failed and not unavailable and not policy_failures
    peak=doc['capital'];dd=Fraction(0)
    for s in states:
        peak=max(peak,s['equity']);dd=max(dd,Fraction(peak-s['equity'],peak))
    facts=dict(balance=balance,equity=equity(),fees=fees,trades=len(trades),maxExposure=max(abs(s['quantity']) for s in states),minimumHeadroom=min(s['headroom'] for s in states),drawdown=[dd.numerator,dd.denominator],returnFraction=[equity()-doc['capital'],doc['capital']])
    from .contracts import PHASES
    order={d['id']:i for i,d in enumerate(doc['decisions'])}
    history.sort(key=lambda h:(h['time'],PHASES[h['phase']],order[h['disposition']['id']]))
    value=dict(schema=RESULT,inputId=doc['inputId'],sources=doc['sources'],assurance=doc['assurance'],policy={k:doc[k] for k in ('instrument','capital','reserve','risk','rules')},dispositions=[dispositions[d['id']] for d in doc['decisions']],cancellations=cancellations,
        fills=fills,trades=trades,states=states,breaches=breaches,unavailable=unavailable,policyFailures=policy_failures,coverage=coverage,decisionHistory=history,completed=completed,economicFailure=failed,
        unresolvedExposure=position['direction']*position['quantity'] if position else 0,performance=facts if completed else None,diagnostic=facts)
    value['resultId']=digest(value);bounded_json(value)
    return value
