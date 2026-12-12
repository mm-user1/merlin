"""Guarded causal projection; numerical policy is always supplied by the caller."""
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
import pandas as pd
from data_provider import moex_data as data,moex_calendar as calendar
from moex_execution import contracts as c
from moex_execution.schedule import normalized,scheduled_eligible,scheduled_runs,encounters


def _chain_horizon(segments,active,end,last):
    """Continue the incoming opening until an actual hole or a whole displacement."""
    cursor = max(active,end)
    for p in scheduled_runs(segments):
        if p['end'] <= cursor:
            continue
        if p['start'] > cursor or cursor >= last:
            break
        if scheduled_eligible(p):
            first = (cursor+c.STEP-1)//c.STEP*c.STEP
            if first+c.STEP <= min(last,p['end']):
                return first+c.STEP
        elif p['state'] != 'closed':
            break
        cursor = min(p['end'],last)
    return cursor


def _frames(raw,start,end,warmup, *, notice_end=None,trade_end=None,active=None):
    context=raw['context'];rows=pd.DataFrame(raw['rows'],columns=data.COLUMNS)
    all_clocks=sorted({0,*((r['knownAt'] or 0) for d in context['calendar']['dates'] for r in d['revisions'])})
    # Find the last *relevant* pre-start change, not the last unrelated notice.
    clocks=[t for t in all_clocks if t<(notice_end or end)]
    remaining=c.MAX_BYTES
    result=[]
    for clock in clocks:
        state=calendar.snapshot(context,clock)
        components=[p for revision in state.values() for p in revision['components']]
        if not components:
            segments=[]
        else:
            full=normalized(calendar.segments(state,context['coverage'],min(p['start'] for p in components),max(p['end'] for p in components)))
            horizon = end
            if active is not None:
                # The last in-scope owner may have no whole opening locally.
                # Preserve schedule only outside the price horizon.
                horizon = _chain_horizon(full,active,end,trade_end)
                schedule_only = []
                for p in full:
                    if p['end'] > end and scheduled_eligible(p):
                        if p['start'] < end:
                            schedule_only.append(dict(p,end=end))
                        p = dict(p,start=max(end,p['start']),state='unknown',reason='coverageUnmentioned')
                    schedule_only.append(p)
                full = normalized(schedule_only)
            # Include the connected neighbouring closure and its eligible boundary;
            # distant unrelated future schedules are not economic dependencies.
            indexes=[i for i,s in enumerate(full) if s['start']<horizon and warmup<s['end']]
            if indexes:
                lo,hi=min(indexes),max(indexes)
                # Previous connected closure supplies reset/freshness context;
                # future closure matters only if its flatten can be in-period.
                while lo>0 and full[lo-1]['state']=='closed' and full[lo-1]['end']==full[lo]['start']:lo-=1
                lower=min(warmup,full[lo]['start']) if full[lo]['state']=='closed' else warmup
                if lo>0 and full[lo]['state']=='closed':
                    lo-=1
                    # Clamp this predecessor's contribution, before proved extension.
                    lower=min(lower,max(full[lo]['start'],full[lo]['end']-c.STEP))
                upper=end
                if full[hi]['state']=='closed':upper=max(end,full[hi]['end'])
                if full[hi]['eligible']:upper=min(full[hi]['end'],end+c.STEP)
                # Carry a proved whole opening through continuous known schedule.
                # Inspection of future geometry alone does not retain it.
                geometry=scheduled_runs(full)
                opening=None;previous=None;pos=0
                while pos<len(geometry):
                    current=geometry[pos]
                    if previous!=current['start']:opening=None
                    if scheduled_eligible(current):
                        candidate=current['end']//c.STEP*c.STEP-c.STEP
                        if candidate>=current['start']:opening=candidate
                    elif current['state']=='closed':
                        beginning=current['start']
                        while pos+1<len(geometry) and geometry[pos+1]['state']=='closed' and geometry[pos]['end']==geometry[pos+1]['start']:pos+=1
                        edge=geometry[pos]['end']
                        reopens=pos+1<len(geometry) and geometry[pos+1]['start']==edge and scheduled_eligible(geometry[pos+1])
                        # Base closures remain evidence. Extra long closures need
                        # an in-period opening or an embargo inherited at start.
                        base=beginning<end and lower<edge
                        relevant=(edge-beginning>=c.DAY and opening is not None and opening<end
                                  and (opening>=start or not reopens or edge>start))
                        if base or relevant:
                            upper=max(upper,edge+int(reopens))
                            if relevant:lower=min(lower,opening)
                    else:opening=None
                    previous=geometry[pos]['end'];pos+=1
                if active is not None:
                    upper = horizon
                segments=[{**s,'start':max(lower,s['start']),'end':min(upper,s['end'])} for s in full if s['start']<upper and lower<s['end']]
            else:segments=[]
        if trade_end is not None:
            segments=[dict(s,end=min(s['end'],trade_end)) for s in segments if s['start']<trade_end]
        evidence=calendar.segments(state,context['coverage'],warmup,end)
        statuses=calendar.classify(rows,state,evidence)
        schedule=[]
        schedule_bytes=0
        if segments:
            a,b=segments[0]['start'],segments[-1]['end']
            for day,revision in sorted(state.items()):
                for part in calendar.clipped(revision['components'],a,b,('eligible','reason')):
                    refs=revision['sourceRefs']
                    if notice_end is not None:
                        # Repeated source lists can be much larger than their source context.
                        c.require(len(set(refs))==len(refs),'duplicate schedule reference')
                        refs=sorted(refs)
                        schedule_bytes+=sum(map(len,refs))+len(part['reason'])+60
                        c.require(schedule_bytes<=c.MAX_BYTES,'schedule projection byte limit')
                    schedule.append(dict(tradingDate=day,sourceRefs=refs,**part))
        if notice_end is not None:
            c.require(len(statuses)*20<=c.MAX_BYTES,'calendar projection byte limit')
        projected=dict(segments=segments,schedule=schedule,dispositions=[dict(time=int(t),status=s) for t,s in zip(rows['timestamp'],statuses)])
        if not result or {k:v for k,v in result[-1].items() if k!='knownAt'}!=projected:
            frame=dict(knownAt=clock,**projected)
            if clock<=start:result=[frame]
            else:result.append(frame)
            if notice_end is None:
                c.bounded_json(result)
            else:
                if clock<=start:remaining=c.MAX_BYTES
                remaining-=len(c.bounded_json(frame,remaining))
    return result


def _source_parts(state,coverage,start,end):
    """Transient structural owners and coverage; descriptive text is excluded."""
    declared=[];points={start,end}
    for day,revision in sorted(state.items()):
        runs=calendar.runs(revision)
        for part in revision['components']:
            a,b=max(start,part['start']),min(end,part['end'])
            if a>=b:continue
            reference=next((r['start'] for r in runs if r['start']<=part['start']<r['end']),None) if part['eligible'] else None
            declared.append((a,b,(day,part['eligible'],reference)));points.update((a,b))
    for cov in coverage:
        if cov['start']<end and cov['end']>start:points.update((max(start,cov['start']),min(end,cov['end'])))
    result=[];points=sorted(points)
    for a,b in zip(points,points[1:]):
        owners=tuple(owner for x,y,owner in declared if x<=a and b<=y)
        covered=next((p['state'] for p in coverage if p['start']<=a and b<=p['end']),'unknown')
        if result and result[-1]['owners']==owners and result[-1]['coverage']==covered:result[-1]['end']=b
        else:result.append(dict(start=a,end=b,owners=owners,coverage=covered))
    return result


def _selected_cause(frame,state,coverage,bucket,end,reason,row):
    """Select fixed local source windows for the winning encounter category."""
    parts=_source_parts(state,coverage,bucket,end)
    projected=[s for s in frame['segments'] if s['start']<end and s['end']>bucket] if frame else []
    kind='reference'
    if reason=='unknown':
        cursor=bucket
        for span in projected:
            if span['start']>cursor:break
            cursor=max(cursor,span['end'])
        bad=next(p for p in parts if p['start']<=cursor<p['end'])
        windows=[(cursor,bad['end'])]
        kind='dates'
    elif reason=='unsupported':
        # A sufficient single defect takes priority over a closed/eligible pair.
        bad=next((p for p in parts if len(p['owners'])!=1 or p['owners'][0][1] and p['coverage']!='covered'),None)
        if bad is None:bad=next(p for p in parts if not p['owners'][0][1])
        owners=bad['owners']
        if len(owners)==1 and owners[0][1] and bad['coverage']!='covered':return None
        windows=[(bad['start'],bad['end'])]
        kind='dates'
        if len(owners)==1 and not owners[0][1]:
            # A closed piece is harmless while the entire bucket is closed.
            other=next(p for p in parts if len(p['owners'])!=1 or p['owners'][0][1])
            windows.append((other['start'],other['end']))
            kind='eligibility'
    elif reason=='mixed':
        first=parts[0];other=next(p for p in parts if p['owners']!=first['owners'])
        windows=[(first['start'],first['end']),(other['start'],other['end'])]
        if first['owners'][0][0]!=other['owners'][0][0]:kind='eligibility'
    else:
        expected=((row['tradingDate'],True,row['blockStart']),) if row else ()
        bad=next((p for p in parts if p['owners']!=expected),parts[0])
        if bad['coverage']!='covered' and bad['owners']==expected:return None
        windows=[(bad['start'],bad['end'])]
        if row and tuple(o[0] for o in bad['owners'])!=(row['tradingDate'],):kind='dates'
    semantic=_semantic_parts(parts,kind)
    windows=[next((p['start'],p['end']) for p in semantic if p['start']<=a<p['end']) for a,b in windows]
    return kind,windows


def _semantic_parts(parts,kind):
    """Only facts necessary for the selected cause, with incidental splits removed."""
    result=[]
    width={'dates':1,'eligibility':2,'reference':3}[kind]
    for part in parts:
        owners=tuple(sorted({owner[:width] for owner in part['owners']}))
        if result and result[-1]['end']==part['start'] and result[-1]['owners']==owners:result[-1]['end']=part['end']
        else:result.append(dict(start=part['start'],end=part['end'],owners=owners))
    return result


def _membership(revision,a,b):
    """Union of local membership, irrespective of eligible/closed status."""
    result=[]
    for p in revision['components'] if revision else []:
        left,right=max(a,p['start']),min(b,p['end'])
        if left>=right:continue
        if result and result[-1][1]==left:result[-1]=(result[-1][0],right)
        else:result.append((left,right))
    return result


def _subtract(intervals,removed):
    """Interval difference, retaining boundaries between distinct episodes."""
    result=[]
    for a,b in intervals:
        for left,right in removed:
            if right<=a:continue
            if left>=b:break
            if a<left:result.append((a,left))
            a=max(a,right)
            if a>=b:break
        if a<b:result.append((a,b))
    return result


def _cause_history(context,start,end,detection):
    """Grouped local membership differences; restoration clears only its pieces."""
    clocks=sorted({r['knownAt'] for d in context['calendar']['dates'] for r in d['revisions']
                   if r['knownAt'] is not None and r['knownAt']<=detection})
    prior={};withdrawn=[]
    for clock in clocks:
        state=calendar.snapshot(context,clock)
        current={day:_membership(revision,start,end) for day,revision in state.items()}
        withdrawn=[(day,episode,a,b) for day,episode,x,y in withdrawn
                   for a,b in _subtract([(x,y)],current.get(day,[]))]
        for day,membership in prior.items():
            withdrawn.extend((day,clock,a,b) for a,b in _subtract(membership,current.get(day,[])))
        prior=current
        yield clock,state,withdrawn


def _missing_domains(state,withdrawn,a,b,window=None):
    """Witness identities and qualifying domains inside the bounded empty hole.

    Exact adjacency is relative to the whole hole, before incidental coverage or
    scope subdivisions. Withdrawal domains belong to their actual notice group.
    """
    candidates=[]
    for day,episode,left,right in withdrawn:
        x,y=max(a,left),min(b,right)
        if x<y:candidates.append(((day,0,episode),x,y))
    x0,y0=window or (a,b)
    for day,revision in state.items():
        if _membership(revision,x0,y0):continue
        left=max((p['end'] for p in revision['components'] if p['end']<=x0),default=None)
        right=min((p['start'] for p in revision['components'] if p['start']>=y0),default=None)
        scope=revision['dateScope']
        for side,edge,boundary in ((0,left,a),(1,right,b)):
            if edge is None:continue
            x,y=(a,b) if edge==boundary else (max(a,scope['start']),min(b,scope['end'])) if scope else (a,a)
            if x<y:candidates.append(((day,1,side,edge),x,y))
    return candidates


def _calendar_loss(raw,frames,start,end):
    """One direct calendar loss, independently of decisions or financial state.

    Only the selected bucket is compared through pre-start announcements. Raw
    history remains inside the provider guard; it is not copied into the input.
    """
    rows={r['timestamp']:r for r in raw['rows']}
    def category(frame,bucket):
        parts=[s for s in frame['segments'] if s['start']<bucket+c.STEP and s['end']>bucket] if frame else []
        if not parts or parts[0]['start']>bucket or parts[-1]['end']<bucket+c.STEP or any(a['end']!=b['start'] for a,b in zip(parts,parts[1:])):return 'unknown'
        if all(s['state']=='closed' for s in parts):return None
        if any(s['state']!='covered' or not s['eligible'] for s in parts):return 'unsupported'
        if len({(s['tradingDate'],s['blockStart']) for s in parts})>1:return 'mixed'
        if bucket in rows:
            status=next((r['status'] for r in frame['dispositions'] if r['time']==bucket),'unclassified')
            if status!='usable':return status
        return None
    times={start,*rows,*(r['end'] for r in raw['rows'])}
    for index,frame in enumerate(frames):
        until=frames[index+1]['knownAt'] if index+1<len(frames) else end
        times.update(encounters(frame,max(start,frame['knownAt']),until))
    selected=None
    for clock in sorted(t for t in times if start<=t<end):
        frame=next((f for f in reversed(frames) if f['knownAt']<=clock),None)
        bucket=clock//c.STEP*c.STEP;reason=category(frame,bucket)
        if reason is not None:selected=(clock,bucket,reason);break
    if selected is None:return None
    detection,bucket,reason=selected
    return _loss_witness(raw,frame,detection,bucket,reason,bucket,min(end,bucket+c.STEP),rows.get(bucket))


def _loss_witness(raw,frame,detection,bucket,reason,begin,history_end,row):
    context=raw['context'];mode=context['calendar']['mode']
    state=calendar.snapshot(context,detection)
    cause=_selected_cause(frame,state,context['coverage'],begin,history_end,reason,row)
    if cause is None or mode=='reconstructedZeroLatency':return dict(bucket=bucket,reason=reason,knownAt=None)
    kind,windows=cause
    def signature(snapshot):
        return tuple(tuple((p['start'],p['end'],p['owners']) for p in _semantic_parts(_source_parts(snapshot,[],a,b),kind)) for a,b in windows)
    withdrawn=[]
    for _,_,withdrawn in _cause_history(context,begin,history_end,detection):pass
    witnesses={}
    for index,(a,b) in enumerate(windows):
        if all(not p['owners'] for p in _source_parts(state,[],a,b)):
            # Semantic coalescing has bounded the connected empty-owner hole.
            candidates=[entry for entry in _missing_domains(state,withdrawn,a,b) if entry[1]<=a<entry[2]]
            if not candidates:return dict(bucket=bucket,reason=reason,knownAt=None)
            witness,left,right=min(candidates,key=lambda entry:entry[0])
            witnesses[index]=(witness,a,b)
            windows[index]=(left,right)
    selected_fact=signature(state)
    present=False;known=None
    for clock,snapshot,withdrawn in _cause_history(context,begin,history_end,detection):
        matches=signature(snapshot)==selected_fact and all(
            any(key==witness and left<=windows[index][0] and windows[index][1]<=right
                for key,left,right in _missing_domains(snapshot,withdrawn,a,b,windows[index]))
            for index,(witness,a,b) in witnesses.items())
        if matches and not present:known=clock
        if not matches:known=None
        present=matches
    return dict(bucket=bucket,reason=reason,knownAt=known)


def prepare(root,instrumentId,*,start,end,warmupStart=None,timeframeMinutes=5,policy,decisions):
    """Normalize explicit decimal policy/decisions; own all data before releasing guard."""
    c.closed(policy,'capital reserve risk tick multiplier supportedUntil attribution rules unsupportedExecutionIntervals','account policy')
    c.require(type(decisions) in (list,tuple) and len(decisions)<=c.MAX_ROWS,'decision count')
    c.require(type(policy['rules']) is list and len(policy['rules'])<=100000,'financial rule count')
    c.require(type(policy['unsupportedExecutionIntervals']) is list and len(policy['unsupportedExecutionIntervals'])<=100000,'restriction count')
    c.bounded_json(policy);c.bounded_json(decisions)
    tick=c.decimal(policy['tick']);multiplier=c.decimal(policy['multiplier'])
    c.require(tick>0 and multiplier>0,'positive tick/multiplier')
    product=Fraction(tick)*Fraction(multiplier)*100
    c.require(product.denominator==1,'tick value must be exact kopecks')
    tick_value=c.integer(product.numerator,'tick value',1,10**18)
    money=lambda x:c.scaled(x,Decimal('.01'),'money')
    price=lambda x:c.scaled(x,tick,'price ticks',positive=True,maximum=10**12)
    warmup=start if warmupStart is None else warmupStart
    target_ids=[]
    for d in decisions:
        c.closed(d,'id targetId originalRelease emittedAt direction bandLow bandHigh stop target maxHoldingMs formula','decision request')
        c.text(d['targetId'],'target identity');target_ids.append(d['targetId'])
    included=[];excluded=[]
    for r in policy['unsupportedExecutionIntervals']:
        c.restriction(r)
        (included if r['start']<end and r['end']>start and r['knownAt']<end else excluded).append(deepcopy(r))
    with data.read_session(root) as session:
        raw=session.execution_context(instrumentId,start=start,end=end,warmupStart=warmup,timeframeMinutes=timeframeMinutes,targetIds=target_ids)
        card=raw['card'];c.require(card['family']=='MXI','only dated MXI supported')
        rows=[dict(time=r['timestamp'],end=r['end'],
            **{name:price(r[field]) if r['volumeContracts'] else None for name,field in zip(data.PRICES,data.POSITIVE_PRICES)},
            volume=r['volumeContracts'],firstOffset=r['firstPositiveMinuteOffset'],lastOffset=r['lastPositiveMinuteOffset'],
            tradingDate=r['tradingDate'],blockStart=r['blockStart']) for r in raw['rows']]
        targets=sorted(raw['targetEvidence'],key=lambda t:(t['availableAt'],t['id']))
        normalized=[]
        for d in decisions:
            c.closed(d,'id targetId originalRelease emittedAt direction bandLow bandHigh stop target maxHoldingMs formula','decision request')
            normalized.append({**deepcopy(d),'instrumentId':instrumentId,**{k:price(d[k]) for k in ('bandLow','bandHigh','stop','target')}})
        rules=[]
        for rule in policy['rules']:
            c.closed(rule,'effectiveAt knownAt longInitial shortInitial longMaintenance shortMaintenance fee attribution kind','financial rule request')
            rules.append({**deepcopy(rule),**{k:money(rule[k]) for k in ('longInitial','shortInitial','longMaintenance','shortMaintenance','fee')}})
        clocks=[]
        for rule in rules:
            c.integer(rule['effectiveAt'],'rule effective time');c.integer(rule['knownAt'],'rule publication')
            c.require(rule['effectiveAt']%c.STEP==0 and rule['knownAt']<=rule['effectiveAt'],'unsupported financial clock')
            clocks.append(rule['effectiveAt'])
        c.require(clocks==sorted(set(clocks)),'conflicting financial schedules')
        prior=[r for r in rules if r['effectiveAt']<=start]
        rules=prior[-1:]+[r for r in rules if start<r['effectiveAt']<end]
        frames=_frames(raw,start,end,warmup)
        doc=dict(schema=c.SCHEMA,calendarSupportLoss=_calendar_loss(raw,frames,start,end),instrument=dict(id=instrumentId,family='MXI',currency='RUB',listing=card['listing'],maturity=card['maturity'],
            supportedUntil=policy['supportedUntil'],attribution=policy['attribution'],tick=str(tick),multiplier=str(multiplier),tickValue=tick_value),
            period=dict(start=start,end=end,warmupStart=warmup),capital=money(policy['capital']),reserve=money(policy['reserve']),risk=deepcopy(policy['risk']),
            rows=rows,frames=frames,targets=targets,decisions=normalized,rules=rules,restrictions=included,
            assurance={**{k:raw['context']['assurance'][k] for k in ('kind','provider','overlapChecked','tailChecked','omissionAssumption')},'calendarMode':raw['context']['calendar']['mode']},sources=c.implementation(),
            provenance=dict(readerIdentity=raw['readerIdentity'],generationId=raw['generationId'],cardFinancial=card['financial'],timeframeMinutes=timeframeMinutes,
                coverageSourceRefs=deepcopy(raw['context']['assurance']['sourceRefs']),excludedRestrictions=excluded))
        session.check()
    return c.prepare_document(doc)
