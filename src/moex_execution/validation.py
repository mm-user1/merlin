"""Independent saved-ledger fold and mandatory opportunity checks.

This module never imports the executor. Input intervals and saved transitions,
not an executor replay, establish admission, earliest exits and financial facts.
"""
from fractions import Fraction
from .contracts import STEP, DAY, RESULT, PHASES, FINANCIAL, PreparedAccount, require, closed, bounded_json, digest, result_document
from .schedule import normalized,append_coverage,scheduled_eligible,scheduled_runs,encounters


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
    spans=[];runs=scheduled_runs(frame['segments']) if frame else []
    for s in runs:
        if s['state']=='closed':
            if spans and spans[-1][1]==s['start']:spans[-1][1]=s['end']
            else:spans.append([s['start'],s['end']])
    out=[]
    for a,b in spans:
        if b-a>=DAY:
            opening=None;cursor=a
            for segment in reversed(runs):
                if segment['start']>=a:continue
                if segment['end']<cursor or not (segment['state']=='closed' or scheduled_eligible(segment)):break
                candidate=(min(cursor,segment['end'])//STEP-1)*STEP
                if scheduled_eligible(segment) and candidate>=segment['start']:
                    opening=candidate;break
                cursor=segment['start']
            witness=next((s for s in runs if s['start']==b and scheduled_eligible(s)),None)
            out.append((opening,a,b if witness is not None else None))
    return out


def _key(fill):
    return (fill['time'],PHASES['entry' if fill['kind']=='entry' else fill['phase']])


def _embargo(frame,time):
    return any((a if a is not None else b)<=time and (c is None or time<c) for a,b,c in _closures(frame))


def _boundaries(doc):
    start,end=doc['period']['start'],doc['period']['end']
    times={start,end,*[d['emittedAt'] for d in doc['decisions']],*[r['effectiveAt'] for r in doc['rules']]}
    for row in doc['rows']:times.update((row['time'],row['end']))
    for index,frame in enumerate(doc['frames']):
        until=doc['frames'][index+1]['knownAt'] if index+1<len(doc['frames']) else end
        values=encounters(frame,max(start,frame['knownAt']),until)
        for closure in _closures(frame):values.update(v for v in closure if v is not None)
        times.update(v for v in values if frame['knownAt']<=v<until)
    for r in doc['restrictions']:times.add(max(start,r['knownAt'],r['start']))
    for target in doc['targets']:
        if target['contradiction']:times.add(target['contradiction']['knownAt'])
    return sorted(t for t in times if start<=t<=end)


def validate(prepared, result):
    """Raise AccountError for an invalid result; return True for a checked ledger."""
    require(type(prepared) is PreparedAccount,'PreparedAccount required for validation')
    doc=PreparedAccount.document(prepared);result_document(result)
    require(bounded_json(result['assurance'])==bounded_json(doc['assurance']) and bounded_json(result['policy'])==bounded_json({k:doc[k] for k in ('instrument','capital','reserve','risk','rules')}),'policy/assurance disclosure')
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
    boundaries=_boundaries(doc)
    consumed=[];unsupported=None;last_frame=None;origins={o['id']:o for o in doc['targets']};activated=set();replacement_clocks=set()
    for index,time in enumerate(boundaries[:-1]):
        frame=_frame(doc,time);bucket=time//STEP*STEP
        contradiction=None
        if frame is not last_frame:
            for fact in consumed:
                spans=[] if frame is None else [s for s in frame['segments'] if s['start']<fact['end'] and fact['start']<s['end']]
                if not spans or spans[0]['start']>fact['start'] or spans[-1]['end']<fact['end'] or any(a['end']!=b['start'] for a,b in zip(spans,spans[1:])) or any(any(s[k]!=fact[k] for k in ('state','eligible','tradingDate','blockStart')) for s in spans):
                    contradiction=fact;break
            last_frame=frame
        restriction=next((r for r in doc['restrictions'] if r['knownAt']<=time and max(start,r['start'])<=time and r['end']>start),None)
        kind=_support(frame,bucket,rows.get(bucket))
        already_bad=min((origins[key] for key in activated if origins[key]['contradiction'] and origins[key]['contradiction']['knownAt']<=time),key=lambda o:(o['availableAt'],o['start'],o['end'],o['id']),default=None)
        if contradiction is None and restriction is None and already_bad:
            unsupported=(time,already_bad['start'],already_bad['end'],'releasedTargetContradiction',already_bad['contradiction']['knownAt'],already_bad['id'],'incoming');break
        reason=('laterCalendarContradiction' if contradiction is not None else 'unsupportedExecution:'+restriction['reason'] if restriction else
                'financialRuleUnavailable' if _rule(doc,time) is None else kind if kind not in ('covered','closed') else None)
        if reason:
            a=contradiction['start'] if contradiction is not None else max(start,restriction['start']) if restriction else bucket
            b=contradiction['end'] if contradiction is not None else min(end,restriction['end']) if restriction else min(end,a+STEP)
            known=frame['knownAt'] if contradiction is not None else restriction['knownAt'] if restriction else time
            if contradiction is None and restriction is None and reason not in ('financialRuleUnavailable','zeroVolume'):
                publication=doc['calendarSupportLoss']
                require(publication is not None and publication['bucket']==bucket and publication['reason']==reason,'calendar support witness mismatch')
                known=publication['knownAt'];require(known is None or known<=time,'publication follows encounter')
            unsupported=(time,a,b,reason,known,None,'incoming');break
        # A released origin is consumed only by an otherwise eligible flat
        # decision. Ledger transitions are checked independently below.
        decision=next((d for d in doc['decisions'] if d['emittedAt']==time),None)
        held=0
        for fill in fills:
            if _key(fill)>=(time,PHASES['decision']):break
            held=fill['quantity'] if fill['kind']=='entry' else 0
        failure=any((b['time'],PHASES[b['phase']])<(time,PHASES['decision']) for b in result['breaches'])
        reopened=max((c for _,_,c in _closures(frame) if c is not None and c<=time),default=0)
        if decision and not held and not failure and not _embargo(frame,time) and decision['originalRelease']>=reopened:
            activated.add(decision['targetId'])
        bad=next((origins[key] for key in origins if key in activated and origins[key]['contradiction'] and origins[key]['contradiction']['knownAt']<=time),None)
        if bad:
            unsupported=(time,bad['start'],bad['end'],'releasedTargetContradiction',bad['contradiction']['knownAt'],bad['id'],'decision');break
        if decision and not held and not failure and not _embargo(frame,time) and decision['originalRelease']>=reopened:
            replacement_clocks.add(time)
        for segment in frame['segments']:
            a,b=max(time,segment['start']),min(boundaries[index+1],segment['end'])
            if a<b:append_coverage(consumed,dict(start=a,end=b,knownAt=frame['knownAt'],**{k:segment[k] for k in ('state','eligible','tradingDate','blockStart')}))
    require(result['coverage']==consumed,'exact supported interval progression')
    if unsupported:
        require(len(result['unavailable'])==1,'unsupported path must remain unavailable')
        u=result['unavailable'][0]
        require(tuple(u[k] for k in ('detectedAt','start','end','reason','knownAt','targetId','detectedPhase'))==unsupported,'unsupported detection/affected interval')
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
            row=rows.get(f['time']-STEP)
            require(row is not None and start<=row['time'] and row['end']==f['time'] and f['bucket']==row['time'], 'completed bucket chronology')
            require(_support(_frame(doc,row['time']),row['time'],row)=='covered' and f['time']<=limit, 'completed bucket support')
            require(not f['synthetic'] and f['markSource']==row['time']+row['lastOffset']*60000,'intrabar source')
        else:require(f['phase']=='terminal' and f['time']==end and f['synthetic'] and f['bucket'] is None and not unsupported,'terminal boundary/null bucket')
        fees+=f['fee']
        if f['kind']=='entry':
            require(position is None and f['decisionId'] not in entries and f['phase']=='open' and f['reasons']==['entry'],'entry position transition')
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
    ranks={k:PHASES[k] for k in ('initial','bucketEndAfterFee','close','terminalAfterFee','incoming','openAfterFee','entryAfterFee')}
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
        if s['phase']=='initial':require(s['mark'] is None and s['markSource'] is None and not p and b==doc['capital'],'initial mark/capital')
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
    expected_samples={(start,'initial')}
    for f in fills:expected_samples.add((f['time'],'entryAfterFee' if f['kind']=='entry' else f['phase']+'AfterFee'))
    for time in boundaries:
        if time>limit:break
        held=None;outgoing_held=None
        for f in fills:
            if _key(f)<(time,PHASES['close']):outgoing_held=f if f['kind']=='entry' else None
            if _key(f)>=(time,PHASES['incoming']):break
            held=f if f['kind']=='entry' else None
        outgoing=rows.get(time-STEP)
        if outgoing_held and outgoing and outgoing_held['time']<=outgoing['time'] and _support(_frame(doc,outgoing['time']),outgoing['time'],outgoing)=='covered':
            expected_samples.add((time,'close'))
        if held and time<limit:
            rule=_rule(doc,time);previous=_rule(doc,time-1)
            if (time in rows and _support(_frame(doc,time),time,rows[time])=='covered') or previous is not None and any(rule[k]!=previous[k] for k in FINANCIAL):
                expected_samples.add((time,'incoming'))
    require([(s['time'],s['phase']) for s in states]==sorted(expected_samples,key=lambda k:(k[0],PHASES[k[1]])),'exact financial sample triggers')
    if unsupported:
        supported=[(start,PHASES['initial'],'initial')]
        supported.extend((c['end'],PHASES['coverageEnd'],'coverageEnd') for c in consumed)
        supported.extend((s['time'],PHASES[s['phase']],s['phase']) for s in states)
        latest=max(supported)
        require((u['lastSupportedTime'],u['lastSupportedPhase'])==(latest[0],latest[2]),'latest retained supported fact')

    # Require decisions to account for every actual first opportunity. Omitting
    # a whole balanced trade and all its samples cannot make a signal disappear.
    for d,o in zip(doc['decisions'],dispositions):
        keys='id status reason actionAt'
        if 'quantity' in o:keys+=' qRisk qFunds quantity unitRisk'
        if o.get('status')=='entered':keys+=' actualStopDistance rewardRisk'
        closed(o,keys,'decision disposition')
        require((o['status']=='entered')==(d['id'] in entries),'complete disposition to entry correspondence')
        t=d['emittedAt'];held=next((e for key,e in entries.items() if e['time']<t and (key not in exits or _key(exits[key])>=(t,PHASES['decision']))),None)
        closures=_closures(_frame(doc,t));embargo=_embargo(_frame(doc,t),t);reopened=max((b for _,_,b in closures if b is not None and b<=t),default=0)
        reason='beforeStart' if t<start else 'unavailablePrefix' if t>=limit else 'held' if held else 'economicFailure' if breaches and (breaches[0]['time'],PHASES[breaches[0]['phase']])<(t,PHASES['decision']) else 'longBreakEmbargo' if embargo else 'staleBeforeReopen' if d['originalRelease']<reopened else None
        if reason:
            require(o==dict(id=d['id'],status='unprocessed' if reason=='unavailablePrefix' else 'ignored',reason=reason,actionAt=start if reason=='beforeStart' else limit if reason=='unavailablePrefix' else t),'decision suppression');continue
        b=doc['capital']
        for f in fills:
            if _key(f)>=(t,PHASES['decision']):break
            if f['kind']=='entry':b-=f['fee']
            else:b+=f['quantity']*(f['price']-entries[f['decisionId']]['price'])*tick-f['fee']
        rule=_rule(doc,t);side='long' if d['direction']==1 else 'short';distance=d['bandHigh']-d['stop'] if d['direction']==1 else d['stop']-d['bandLow']
        loss=distance*tick+2*rule['fee'];qr=b*doc['risk']['numerator']//(doc['risk']['denominator']*loss);qf=max(0,(b-doc['reserve'])//(rule[side+'Initial']+rule['fee']));q=min(qr,qf)
        require((o.get('qRisk'),o.get('qFunds'),o.get('quantity'),o.get('unitRisk'))==(qr,qf,q,loss),'frozen sizing facts')
        if not q:require(o['status']=='rejected' and o['reason']=='zeroQuantity' and o['actionAt']==t,'zero sizing');continue
        next_decision=min((clock for clock in replacement_clocks if clock>t),default=end)
        # Reassess the prospective deadline at each effective boundary. A
        # disposition ends this scan permanently; later snapshots cannot revive it.
        stop_key=(limit,PHASES[unsupported[6]]) if unsupported else (end,PHASES['terminal'])
        event=end;why='periodEnd';opportunities=[]
        for clock in boundaries:
            if clock<t:continue
            if clock>=end:break
            if (clock,PHASES['incoming'])>=stop_key:
                event=limit;why='unavailablePrefix';break
            frame=_frame(doc,clock)
            failure=next((x for x in breaches if (x['time'],PHASES[x['phase']])<=(clock,PHASES['incoming'])),None)
            if failure:event=failure['time'];why='economicFailure';break
            if _embargo(frame,clock):event=clock;why='longBreakEmbargo';break
            block=next((s for s in normalized(frame['segments']) if s['state']=='covered' and s['eligible'] and
                ((max(s['start'],t)+STEP-1)//STEP)*STEP+STEP<=s['end']),None)
            if block is not None and clock>=block['end']:event=clock;why='emptyFirstBlock';break
            if (clock,PHASES['decision'])>=stop_key:event=limit;why='unavailablePrefix';break
            if clock>=next_decision:event=clock;why='replaced';break
            row=rows.get(clock)
            if row is not None and _support(frame,clock,row)=='covered':opportunities=[row];break
        if opportunities:
            row=opportunities[0];active=_rule(doc,row['time']);fee=q*active['fee']
            rejection='outsideFrozenBand' if not d['bandLow']<=row['open']<=d['bandHigh'] else 'currentAffordability' if b-fee<q*active[side+'Initial']+doc['reserve'] or b-fee<=0 or b-fee<q*active[side+'Maintenance'] else None
            require(o['actionAt']==row['time'] and o['reason']==(rejection or 'filled') and o['status']==('rejected' if rejection else 'entered'),'first entry attempt disposition')
            require((d['id'] in entries)==(rejection is None),'required entry omitted or invented')
            if not rejection:
                e=entries[d['id']]
                require((e['time'],e['phase'],e['price'],e['quantity'],e['fee'],e['bucket'],e['markSource'],e['reasons'],e['synthetic'])==
                    (row['time'],'open',row['open'],d['direction']*q,fee,row['time'],row['time']+row['firstOffset']*60000,['entry'],False),'first lawful entry and frozen quantity')
                distance=abs(row['open']-d['stop'])
                require(o['actualStopDistance']==distance and o['rewardRisk']==[abs(d['target']-row['open']),distance],'actual bracket facts')
        else:
            require(o['actionAt']==event and o['reason']==why and o['status']==('expired' if why=='emptyFirstBlock' else 'cancelled'),'pending lifetime/cancellation')

    # Inspect every held opening/close and financial change, independently of
    # recorded reasons. An earlier mandatory exit cannot be delayed or erased.
    expected_failures=[]
    for key,entry in entries.items():
        d=decisions[key];exit=exits.get(key);q=abs(entry['quantity']);mandatory=False;verified_exit=False
        for t in boundaries:
            if t<entry['time'] or t>limit:continue
            if exit and _key(exit)<(t,PHASES['bucketEnd']):break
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
            if unsupported and (t,PHASES['incoming'])>=(limit,PHASES[unsupported[6]]):break
            frame=_frame(doc,t);row=rows.get(t);open_ok=row is not None and _support(frame,t,row)=='covered'
            for a,b,c in _closures(frame):
                if (a if a is not None else b)<=t and (c is None or t<c):
                    mandatory=True
                    failure='lateKnownBreakNoOpportunity' if a is None or t>a and frame['knownAt']>a else 'missedLongBreakFlatten' if t==a and not open_ok else None
                    if failure and not any(p['start']==b for p in expected_failures):expected_failures.append(dict(reason=failure,time=t,phase='incoming',flatten=a,start=b,reopen=c))
            if t==entry['time']:continue
            if open_ok:
                reasons=[];price=row['open']
                if (price<=d['stop'] if d['direction']==1 else price>=d['stop']):reasons.append('stopGap')
                if breaches and (breaches[0]['time'],PHASES[breaches[0]['phase']])<(t,PHASES['open']):reasons.append('liquidation')
                if mandatory:reasons.append('longBreak')
                if t-entry['time']>=d['maxHoldingMs']:reasons.append('holdingLimit')
                if (price>=d['target'] if d['direction']==1 else price<=d['target']):reasons.append('targetGap')
                if reasons:
                    require(exit is not None and (exit['time'],exit['phase'],exit['price'],exit['reasons'])==(t,'open',price,reasons),'first mandatory opening exit/reasons');verified_exit=True;break
        require(exit is None or verified_exit,'invented or premature exit')
    require(result['policyFailures']==expected_failures,'long-break compliance facts')
    expected_history=[]
    for d,o in zip(doc['decisions'],dispositions):
        if 'quantity' in o and o['quantity']:
            initial={k:o[k] for k in ('id','qRisk','qFunds','quantity','unitRisk')}
            initial.update(status='pending',reason='pending',actionAt=d['emittedAt'])
            expected_history.append(dict(time=d['emittedAt'],phase='decision',disposition=initial))
            phase='entry' if o['status'] in ('entered','rejected') else 'decision' if o['reason']=='replaced' else 'terminal' if o['reason']=='periodEnd' else breaches[0]['phase'] if o['reason']=='economicFailure' else u['detectedPhase'] if o['reason']=='unavailablePrefix' else 'incoming'
        else:phase='initial' if o['reason']=='beforeStart' else 'decision'
        expected_history.append(dict(time=o['actionAt'],phase=phase,disposition=o))
    order={d['id']:i for i,d in enumerate(doc['decisions'])}
    history_key=lambda h:(h['time'],PHASES[h['phase']],order[h['disposition']['id']])
    require(result['decisionHistory']==sorted(expected_history,key=history_key),'complete ordered causal disposition history')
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
