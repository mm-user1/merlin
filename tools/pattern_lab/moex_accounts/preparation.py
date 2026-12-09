"""Guarded causal projection; numerical policy is always supplied by the caller."""
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
import pandas as pd
from data_provider import moex_data as data,moex_calendar as calendar
from moex_execution import contracts as c
from moex_execution.schedule import normalized,scheduled_eligible


def _frames(raw,start,end,warmup):
    context=raw['context'];rows=pd.DataFrame(raw['rows'],columns=data.COLUMNS)
    all_clocks=sorted({0,*((r['knownAt'] or 0) for d in context['calendar']['dates'] for r in d['revisions'])})
    # Find the last *relevant* pre-start change, not the last unrelated notice.
    clocks=[t for t in all_clocks if t<end]
    result=[]
    for clock in clocks:
        state=calendar.snapshot(context,clock)
        components=[p for revision in state.values() for p in revision['components']]
        if not components:
            segments=[]
        else:
            full=normalized(calendar.segments(state,context['coverage'],min(p['start'] for p in components),max(p['end'] for p in components)))
            # Include the connected neighbouring closure and its eligible boundary;
            # distant unrelated future schedules are not economic dependencies.
            indexes=[i for i,s in enumerate(full) if s['start']<end and warmup<s['end']]
            if indexes:
                lo,hi=min(indexes),max(indexes)
                # Previous connected closure supplies reset/freshness context;
                # future closure matters only if its flatten can be in-period.
                while lo>0 and full[lo-1]['state']=='closed' and full[lo-1]['end']==full[lo]['start']:lo-=1
                lower=min(warmup,full[lo]['start']) if full[lo]['state']=='closed' else warmup
                if lo>0 and full[lo]['state']=='closed':lo-=1;lower=min(lower,full[lo]['end']-c.STEP)
                upper=end
                if full[hi]['state']=='closed':upper=max(end,full[hi]['end'])
                if full[hi]['eligible']:upper=min(full[hi]['end'],end+c.STEP)
                # Retain short adjacent fragments until either a later whole
                # opening or the next closure is established. Unknown support
                # is a boundary, never evidence for a continuous long break.
                while hi+1<len(full) and full[hi]['end']==full[hi+1]['start']:
                    current=full[hi]
                    if current['eligible'] and ((max(end,current['start'])+c.STEP-1)//c.STEP)*c.STEP+c.STEP<=current['end']:break
                    s=full[hi+1]
                    if s['state'] not in ('covered','closed'):break
                    opening=((max(end,s['start'])+c.STEP-1)//c.STEP)*c.STEP
                    if s['eligible'] and opening+c.STEP<=s['end']:break
                    hi+=1;upper=max(upper,s['end'])
                    if s['state']=='closed' and s['end']-s['start']>=c.DAY:
                        # The complete continuous closure is retained. Its edge
                        # is not a reopening unless positively witnessed.
                        if hi+1<len(full) and full[hi+1]['start']==s['end'] and scheduled_eligible(full[hi+1]):
                            hi+=1;upper=full[hi]['start']+1
                        break
                if full[hi]['state']=='closed' and hi+1<len(full) and full[hi+1]['start']==full[hi]['end'] and scheduled_eligible(full[hi+1]):
                    hi+=1;upper=full[hi]['start']+1
                segments=[{**{k:v for k,v in s.items() if not k.startswith('_')},'start':max(lower,s['start']),'end':min(upper,s['end'])} for s in full[lo:hi+1] if s['start']<upper and lower<s['end']]
            else:segments=[]
        evidence=calendar.segments(state,context['coverage'],warmup,end)
        statuses=calendar.classify(rows,state,evidence)
        schedule=[]
        if segments:
            a,b=segments[0]['start'],segments[-1]['end']
            for day,revision in sorted(state.items()):
                for part in calendar.clipped(revision['components'],a,b,('eligible','reason')):
                    schedule.append(dict(tradingDate=day,sourceRefs=revision['sourceRefs'],**part))
        projected=dict(segments=segments,schedule=schedule,dispositions=[dict(time=int(t),status=s) for t,s in zip(rows['timestamp'],statuses)])
        if not result or {k:v for k,v in result[-1].items() if k!='knownAt'}!=projected:
            frame=dict(knownAt=clock,**projected)
            if clock<=start:result=[frame]
            else:result.append(frame)
            c.bounded_json(result)
    return result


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
    times={start,*rows}
    for frame in frames:
        times.add(frame['knownAt'])
        for s in frame['segments']:times.update((s['start'],s['end'],s['start']//c.STEP*c.STEP))
    selected=None
    for clock in sorted(t for t in times if start<=t<end):
        frame=next((f for f in reversed(frames) if f['knownAt']<=clock),None)
        bucket=clock//c.STEP*c.STEP;reason=category(frame,bucket)
        if reason is not None:selected=(clock,bucket,reason);break
    if selected is None:return None
    detection,bucket,reason=selected
    context=raw['context'];mode=context['calendar']['mode']
    announcements={r['knownAt'] for d in context['calendar']['dates'] for r in d['revisions'] if r['knownAt'] is not None}
    previous=None;known=None
    for clock in sorted({0,*(t for t in announcements if t<=detection)}):
        state=calendar.snapshot(context,clock)
        parts=normalized(calendar.segments(state,context['coverage'],bucket,bucket+c.STEP))
        frame=dict(segments=parts,dispositions=[])
        if bucket in rows:
            status=calendar.classify(pd.DataFrame([rows[bucket]],columns=data.COLUMNS),state,parts)[0]
            frame['dispositions']=[dict(time=bucket,status=status)]
        current=category(frame,bucket)
        # An absent schedule beyond its declared extent retains the existing
        # account 'unknown' classifier, rather than inventing an explicit span.
        components=[p for revision in state.values() for p in revision['components']]
        if not components or min(p['start'] for p in components)>bucket or max(p['end'] for p in components)<bucket+c.STEP:current='unknown'
        bad=next((s for s in parts if s['state'] not in ('covered','closed') or current=='unsupported' and not s['eligible']),parts[0])
        if current=='mixed':
            bad=next(s for s in parts if (s['tradingDate'],s['blockStart'])!=(parts[0]['tradingDate'],parts[0]['blockStart']))
        fact=(max(bucket,bad['start']),min(end,bad['end']),bad['state'],bad['eligible'],bad['tradingDate'],bad['blockStart'])
        reference=(rows[bucket]['tradingDate'],rows[bucket]['blockStart']) if bucket in rows and current in ('calendar_reference_unavailable','eligibilityBoundary') else None
        signature=(current,fact,reference) if current is not None else None
        if signature!=previous:
            calendar_cause=bad['state'] in ('closed','ambiguous') or bad['reason'] in ('calendarUnmentioned','calendarOwnership') or current in ('mixed','calendar_reference_unavailable','eligibilityBoundary')
            known=clock if calendar_cause and clock in announcements and mode=='evidencedAnnouncements' else None
            previous=signature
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
        rows=[dict(time=r['timestamp'],end=r['end'],open=price(r['open']),high=price(r['high']),low=price(r['low']),close=price(r['close']),
            volume=r['volumeContracts'],firstOffset=r['firstObservedMinuteOffset'],lastOffset=r['lastObservedMinuteOffset'],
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
