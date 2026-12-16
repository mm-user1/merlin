"""Explicit RFUD collection using supplied calendars; no financial execution."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, date, timezone
from decimal import Decimal
import hashlib
from importlib import import_module
from itertools import groupby
import json
from pathlib import Path
import re
import sys

from . import moex_manifest as meta
from . import moex_calendar as calendar
from . import moex_data as data
from . import moex_iss as iss
from . import moex_update as managed
from .moex_publication import _write_instrument
from .manifest import write_text_atomic
from .pack_lock import pack_guard
from .errors import DataError, PendingError

ASSETS={'MXI':'MXI','CR':'CNY','Si':'Si','BR':'BR','GL':'GL'}
DAY=86400000


def utc(value):
    meta.require(type(value) is str and re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z',value),'canonical UTC bound required')
    try: stamp=int(datetime.strptime(value,'%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc).timestamp()*1000)
    except ValueError:meta.fail('invalid UTC bound')
    meta.integer(stamp,'UTC bound');meta.require(stamp%meta.STEP==0,'5m aligned bound required')
    return stamp


def iso_day(value):
    meta.require(type(value) is str and re.fullmatch(r'\d{4}-\d{2}-\d{2}',value),'ISO date required')
    try:meta.require(date.fromisoformat(value).isoformat()==value,'canonical date')
    except ValueError:meta.fail('invalid ISO date')
    return value


def calendar_sources(value):
    meta.closed(value,'mode dates','calendar input')
    refs=set()
    for day in value['dates']:
        for revision in day['revisions']:
            meta.require(bool(revision['sourceRefs']),'phase evidence is required')
            refs.update(revision['sourceRefs'])
            if revision['dateScope'] is not None:refs.update(revision['dateScope']['sourceRefs'])
    return refs


def _calendar(raw):
    value=json.loads(raw,object_pairs_hook=meta._pairs,parse_constant=lambda x:meta.fail('nonfinite calendar'))
    placeholder=dict(calendar=value,coverage=[],assurance=dict(kind='syntheticDeclared',provider='input admission',
        requestStart=0,requestEnd=meta.STEP,overlapChecked=True,tailChecked=True,omissionAssumption='structure only',sourceRefs=['structure']))
    calendar.validate_context(placeholder);calendar_sources(value)
    return value


def request_file(path, root, *, catalogue=False):
    path=meta.safe_path(path);root=meta.safe_path(root)
    meta.require(path.is_file() and path.stat().st_size<=iss.MIB,'request byte limit','resource_limit')
    request=meta.read_json(path)
    key='candidates' if catalogue else 'instruments'
    meta.closed(request,'schema '+key+' transport limits'+('' if catalogue else ' evidencePolicy'),'request')
    meta.require(request['schema']==('moex.catalogue-request.v1' if catalogue else 'moex.collection-request.v1'),'request schema')
    iss.options(request['transport'],request['limits'])
    entries=meta.sequence(request[key],'explicit roster',128);meta.require(bool(entries),'empty roster')
    seen=set();files={};total=0
    def pin(relative,digest):
        nonlocal total
        meta.require(type(relative) is str and relative and type(digest) is str and re.fullmatch('[0-9a-f]{64}',digest) and digest!='0'*64,'input path/hash')
        source=meta.safe_path(path.parent/relative)
        meta.require(not source.resolve().is_relative_to(root.resolve()) and not root.resolve().is_relative_to(source.resolve()),'input aliases data/stage root','unsafe_path')
        meta.require(source.is_file() and source.stat().st_size<=16*iss.MIB,'input file limit','resource_limit')
        info=managed.blob(source);meta.require(info['sha256']==digest,'input hash mismatch')
        name=str(source.resolve())
        meta.require(name not in files or files[name]==info,'conflicting declarations for resolved input path')
        if name not in files:total+=info['bytes'];files[name]=info
        meta.require(total<=64*iss.MIB,'aggregate input limit','resource_limit')
        return name
    local={}
    if not catalogue:
        policy=request['evidencePolicy'];meta.closed(policy,'omissionAssumption dailyHistory calendarEvidence','evidence policy')
        meta.require(policy['omissionAssumption']=='providerRelativeSparse' and type(policy['dailyHistory']) is bool,'explicit provider-relative/reference policy')
        evidence_rows=meta.sequence(policy['calendarEvidence'],'calendar evidence',512)
        meta.require(bool(evidence_rows),'nonempty calendar evidence required')
        for row in evidence_rows:
            meta.closed(row,'id path sha256','calendar source')
            ident=row['id'];meta.require(type(ident) is str and 0<len(ident)<=256 and ident.strip()==ident and ident not in local,'unique local source ID')
            local[ident]=pin(row['path'],row['sha256'])
    normalized=[]
    for row in entries:
        meta.closed(row,'family secId listing maturity'+('' if catalogue else ' start end calendarPath calendarSha256'),'candidate')
        meta.require(row['family'] in ASSETS and type(row['secId']) is str and re.fullmatch(r'[A-Za-z0-9.-]{1,32}',row['secId']),'candidate family/SECID')
        iso_day(row['listing']);iso_day(row['maturity']);meta.require(row['listing']<=row['maturity'],'candidate lifetime')
        meta.require(meta.matches_maturity(row['family'],row['secId'],row['maturity']),'GL maturity code')
        meta.require(row['secId'] not in seen,'duplicate RFUD source contract/alias');seen.add(row['secId'])
        entry={k:row[k] for k in ('family','secId','listing','maturity')}
        if not catalogue:
            entry.update(start=utc(row['start']),end=utc(row['end']))
            meta.require(entry['start']<entry['end'] and (entry['end']-entry['start'])//meta.STEP<=meta.MAX_ROWS,'managed bounds limit')
            entry['calendarFile']=pin(row['calendarPath'],row['calendarSha256'])
            # One expanded calendar at a time; it is rechecked when pinned in staging.
            value=_calendar(Path(entry['calendarFile']).read_bytes())
            meta.require(calendar_sources(value)<=set(local),'unresolved local calendar source')
        normalized.append(entry)
    return request,normalized,local,files


def validate_card_response(document, candidate):
    description=iss.table(document,'description',('name','value'))
    meta.require(len({r['name'] for r in description})==len(description),'duplicate card description','source_error')
    desc={r['name']:r['value'] for r in description}
    boards=iss.table(document,'boards',('secid','boardid','engine','market','listed_from','history_from','history_till'))
    matches=[r for r in boards if (r['secid'],r['boardid'],r['engine'],r['market'])==(candidate['secId'],'RFUD','futures','forts')]
    meta.require(len(matches)==1,'historical RFUD identity unavailable','source_unavailable')
    board=matches[0]
    meta.require(desc.get('SECID')==candidate['secId'] and desc.get('ASSETCODE')==ASSETS[candidate['family']],'dated card identity/family mismatch','source_conflict')
    meta.require(board['listed_from']==candidate['listing'] and desc.get('LSTDELDATE')==candidate['maturity'],'selected RFUD listing/maturity conflict','source_conflict')
    if candidate['family']=='GL':
        meta.require(desc.get('TYPE')=='futures' and desc.get('GROUP')=='futures_forts' and
            desc.get('EXECTYPE')=='Расчетный' and desc.get('LOTSIZE')=='1' and
            type(board.get('decimals')) is int and board['decimals']==1,'GL contract terms','source_conflict')
        full=desc.get('UNIT') in ('В рублях за 1 грамм','В RUB за 1 грамм')
        abbreviated=(desc.get('UNIT')=='RUB' and desc.get('FACEUNIT')=='RUB' and
            (desc['SECID'],board['listed_from'],desc['LSTDELDATE'])==('GLU6','2025-09-10','2026-09-17'))
        meta.require((full and desc.get('FACEUNIT','RUB')=='RUB') or abbreviated,'GL price unit','source_conflict')
    evidence=[]
    for kind,value,label in [('listing',board['listed_from'],'RFUD listed_from'),('maturity',desc['LSTDELDATE'],'description LSTDELDATE'),
        ('listing',desc.get('FRSTTRADE'),'description FRSTTRADE'),('historyStart',board['history_from'],'RFUD history_from'),
        ('lastTrading',board['history_till'],'RFUD history_till'),('lastTrading',desc.get('LSTTRADE'),'description LSTTRADE')]:
        if value is not None:evidence.append(dict(kind=kind,value=str(value),precision='date' if re.fullmatch(r'\d{4}-\d{2}-\d{2}',str(value)) else 'unknown',source=label))
    card=dict(venue='MOEX',engine='futures',market='forts',board='RFUD',**{k:candidate[k] for k in ('family','secId','listing','maturity')},
        units=dict(price=meta.UNITS[candidate['family']],volume='contracts'),dateEvidence=evidence,
        financial=dict(availability='unavailable',references=[]))
    meta.validate_card(card)
    return card


def borders_response(document):
    rows=[r for r in iss.table(document,'borders',('begin','end','interval')) if r['interval']==1 and type(r['interval']) is int]
    if len(rows)!=1:return None
    a,b=iss.civil(rows[0]['begin']),iss.civil(rows[0]['end'])
    meta.require(a%60000==0 and a<=b,'invalid minute-opening borders','source_error')
    if b%60000==0:
        return a,b+60000
    # MSK has a whole-hour offset. The entire labelled hour is uncertain.
    meta.require(b%3600000==3599000,'invalid minute border end','source_error')
    cap=b-3599000
    return (a,cap) if a<cap else None


def _minute_json(row):
    return [row[0],*(str(v) for v in row[1:5]),row[5]]


def minute_values(rows):
    return [(r[0],*(Decimal(v) for v in r[1:5]),r[5]) for r in rows]


def positive_summary(minutes, bucket):
    """Positive support from the same validated, ordered source observations."""
    positive = [r for r in minutes if r[5] > 0]
    if not positive:
        return dict.fromkeys(data.POSITIVE)
    return dict(zip(data.POSITIVE, (float(positive[0][1]), float(max(r[2] for r in positive)),
        float(min(r[3] for r in positive)), float(positive[-1][4]),
        (positive[0][0]-bucket)//60000, (positive[-1][0]-bucket)//60000)))


def preserve_sample(old,new,complete):
    retained=minute_values(old)
    observed=minute_values(new)
    if not complete and retained:observed=[r for r in observed if r[0]<=retained[-1][0]]
    if complete or retained:
        meta.require(retained==observed,'retained ordered minute facts changed/disappeared','source_conflict')


def bucket_calendar(value,start,end,frozen_now):
    """Index relevant dates once; reuse calendar primitives for both acquisition clocks."""
    events={}
    for day in value['dates']:
        spans=[p for r in day['revisions'] for p in ([r['dateScope']] if r['dateScope'] else r['components'])]
        if not spans:continue
        a=max(start,min(p['start'] for p in spans)//meta.STEP*meta.STEP)
        b=min(end,(max(p['end'] for p in spans)+meta.STEP-1)//meta.STEP*meta.STEP)
        if a<b:
            events.setdefault(a,[]).append((day['tradingDate'],day))
            events.setdefault(b,[]).append((day['tradingDate'],None))
    active={}
    for a in range(start,end,meta.STEP):
        for name,day in events.get(a,[]):
            if day is None:active.pop(name,None)
            else:active[name]=day
        b=a+meta.STEP;initial=min(b,frozen_now)
        context={'calendar':dict(mode=value['mode'],dates=list(active.values()))}
        cover=[dict(start=a,end=b,state='covered',reason='traversed')]
        parts=calendar.segments(calendar.snapshot(context,initial),cover,a,b)
        def signature(spans):
            return calendar.clipped(spans,a,b,('state','eligible','tradingDate','blockStart'))
        original=signature(parts);contradicted=False
        clocks=sorted({r['knownAt'] for d in active.values() for r in d['revisions']
            if r['knownAt'] is not None and initial<r['knownAt']<=frozen_now})
        for clock in clocks:
            later=signature(calendar.segments(calendar.snapshot(context,clock),cover,a,b))
            # Only established facts constrain a later notice; unknown stays unknown.
            for old in original:
                if old['state'] not in ('covered','closed'):continue
                if calendar.clipped(later,old['start'],old['end'],('state','eligible','tradingDate','blockStart'))!=[old]:
                    contradicted=True;break
            if contradicted:break
        yield a,parts,contradicted


def merge_coverage(old, new, start, end):
    parts=[]
    for span in old:
        if span['start']<start:parts.extend(calendar.clipped([span],span['start'],min(start,span['end']),('state','reason')))
        if span['end']>end:parts.extend(calendar.clipped([span],max(end,span['start']),span['end'],('state','reason')))
    parts.extend(new)
    return calendar.clipped(sorted(parts,key=lambda p:p['start']),0,meta.MAX_STAMP,('state','reason'))


COUNT_KEYS='observedMinutes excludedMinutes excludedVolume eligibleMinutes ineligibleMinutes withheldMinutes quarantinedRows contradictedBuckets'


def merge_diagnostics(old,new,start,end):
    parts=[]
    for run in old:
        if run['start']<start:parts.append(dict(run,end=min(start,run['end'])))
        if run['end']>end:parts.append(dict(run,start=max(end,run['start'])))
    parts.extend(new);result=[]
    for run in sorted(parts,key=lambda r:r['start']):
        if result and result[-1]['end']==run['start'] and result[-1]['counts']==run['counts']:result[-1]['end']=run['end']
        else:result.append(deepcopy(run))
    return result


def diagnostic_counts(runs, overfetch):
    counts={key:0 for key in COUNT_KEYS.split()}
    for run in runs:
        for key in counts:counts[key]+=run['counts'][key]*((run['end']-run['start'])//meta.STEP)
    return dict(counts,overfetchMinutes=overfetch)


def convert(minutes, value, card, start, end, borders, frozen_now, *, prior_prefixes=None, boundary=None, check=lambda:None):
    """One observed minute group at a time; coverage is assigned at bucket completion."""
    import pandas as pd
    context={'calendar':value};groups=iter(groupby(minutes,key=lambda r:r[0]//meta.STEP*meta.STEP))
    current=next(groups,None);rows=[];coverage=[];prefixes={};observed_dates=set();diagnostics=[]
    counts={key:0 for key in COUNT_KEYS.split()};counts['overfetchMinutes']=0
    while current is not None and current[0]<start:
        counts['overfetchMinutes']+=sum(1 for _ in current[1]);current=next(groups,None)
    selected_first=max([card['listing']]+[x['value'] for x in card['dateEvidence'] if x['kind']=='listing' and x['precision']=='date'])
    for a,parts,contradicted in bucket_calendar(value,start,end,frozen_now):
        check();b=a+meta.STEP
        before=dict(counts)
        observations=list(current[1]) if current is not None and current[0]==a else []
        if current is not None and current[0]==a:current=next(groups,None)
        raw=[_minute_json(r) for r in observations]
        old=(prior_prefixes or {}).get(str(a),[])
        preserve_sample(old,raw,False)
        counts['observedMinutes']+=len(observations)
        owners={(p['tradingDate'],p['blockStart']) for p in parts if p['eligible']}
        closed=all(p['state']=='closed' for p in parts)
        unique=len(owners)==1 and all(p['state'] in ('covered','closed') for p in parts)
        owner=next(iter(owners)) if unique else None
        counts['eligibleMinutes']+=sum(any(p['eligible'] and p['start']<=r[0]<p['end'] for p in parts) for r in observations)
        counts['ineligibleMinutes']+=sum(any(p['state']=='closed' and p['start']<=r[0]<p['end'] for p in parts) for r in observations)
        mature=b+120000<=frozen_now
        supported=borders is not None and borders[0]<=a and b<=borders[1]
        lifetime=owner is not None and selected_first<=owner[0]<=card['maturity']
        if closed:
            status,reason='covered','calendarClosed'
            counts['excludedMinutes']+=len(observations);counts['excludedVolume']+=sum(r[5] for r in observations)
        elif not mature:status,reason='partialTail','unfinishedSourceBucket'
        elif not supported:status,reason='unknown','unsupportedMinuteBorders'
        elif not unique or not lifetime:status,reason='unknown','unavailableThenKnownOwner'
        elif any(p['state']=='closed' for p in parts):status,reason='mixedUnresolved','eligibilityBoundary'
        else:status,reason='covered','providerRelativeSparse'
        coverage.append(dict(start=a,end=b,state=status,reason=reason))
        if observations and unique and not closed:observed_dates.add(owner[0])
        if observations and status in ('covered','mixedUnresolved') and not closed:
            volume=sum(r[5] for r in observations);meta.require(volume<=2**63-1,'aggregated contract overflow','volume_overflow')
            rows.append(dict(timestamp=a,end=b,open=float(observations[0][1]),high=float(max(r[2] for r in observations)),
                low=float(min(r[3] for r in observations)),close=float(observations[-1][4]),volumeContracts=volume,
                firstObservedMinuteOffset=(observations[0][0]-a)//60000,lastObservedMinuteOffset=(observations[-1][0]-a)//60000,
                tradingDate=owner[0],blockStart=owner[1],**positive_summary(observations,a)))
            counts['quarantinedRows']+=int(status=='mixedUnresolved')
            meta.require(len(rows)<=managed.MAX_ROWS,'managed row ceiling','resource_limit')
        elif observations and not closed:
            prefixes[str(a)]=raw;counts['withheldMinutes']+=len(observations)
        if closed and observations and not mature:prefixes[str(a)]=raw
        if boundary:boundary(a,status,raw)
        counts['contradictedBuckets']+=int(contradicted)
        delta={key:counts[key]-before[key] for key in COUNT_KEYS.split()}
        if diagnostics and diagnostics[-1]['counts']==delta:diagnostics[-1]['end']=b
        else:diagnostics.append(dict(start=a,end=b,counts=delta))
    while current is not None:
        counts['overfetchMinutes']+=sum(1 for _ in current[1]);current=next(groups,None)
    return data.canonical_rows(rows,publish=True),calendar.clipped(coverage,start,end,('state','reason')),counts,prefixes,observed_dates,diagnostics


def calendar_facts(value,start,end):
    value=deepcopy(value)
    for day in value['dates']:
        for revision in day['revisions']:
            for part in revision['components']:part['reason']='eligible' if part['eligible'] else 'closed'
    context={'calendar':value}
    relevant={d['tradingDate'] for d in value['dates'] if any(calendar.date_applies(r,start,end) for r in d['revisions'])}
    clocks=sorted({0,*((r['knownAt'] or 0) for d in value['dates'] for r in d['revisions'])})
    result=[]
    for clock in clocks:
        facts=calendar.projection(calendar.snapshot(context,clock),relevant,start,end,1440)
        if not result or facts!=result[-1]['dates']:result.append(dict(knownAt=clock,dates=facts))
    return dict(mode=value['mode'],history=result)


def coverage_status(series,frame):
    parts=series['coverage']
    complete=all(p['state']=='covered' for p in parts) and not series['counts']['contradictedBuckets']
    return dict(instrumentId=series['instrumentId'],rows=len(frame),coverage='complete' if complete else 'incomplete',diagnostics=series['counts'],
        unresolved=[dict(start=p['start'],end=p['end'],state=p['state']) for p in parts if p['state']!='covered']+
            [dict(start=r['start'],end=r['end'],state='calendarContradiction') for r in series.get('diagnostics',[]) if r['counts']['contradictedBuckets']])


def _producer():
    from . import READER_MODULES
    names=(*READER_MODULES,*(f'data_provider.{n}' for n in ('moex_collect','moex_iss','moex_resolver','moex_update','moex_publication','moex_data','moex_calendar','moex_manifest')))
    return {name:hashlib.sha256(Path(import_module(name).__file__).read_bytes()).hexdigest() for name in names}


def _fetch_ranges(entry,old):
    if old is None:return [(entry['start'],entry['end'])]
    a,b=old['start'],old['end'];ranges=[]
    if entry['start']<a:ranges.append((entry['start'],min(b,a+7*DAY)))
    if entry['end']>b:ranges.append((max(a,b-7*DAY),entry['end']))
    if not ranges:ranges=[(max(a,b-7*DAY),b)]
    result=[]
    for x,y in sorted(ranges):
        if result and x<=result[-1][1]:result[-1]=(result[-1][0],max(result[-1][1],y))
        else:result.append((x,y))
    return result


def _equivalent_daily(left,right):
    return iss.typed_equal(left,right)


def _write_managed(stage, card, context, frame, check):
    meta.require(len(frame)<=managed.MAX_ROWS,'managed row ceiling','resource_limit')
    output,members=_write_instrument(stage,dict(card=card,context=context,rows=frame),
        _managed_output=lambda path:managed.CappedOutput(path,check,managed.MAX_MEMBER),_managed_check=check)
    meta.require(members[output['prices']]['bytes']<=managed.MAX_MEMBER,'managed Parquet byte limit','resource_limit')
    return output,members


def retained_samples(series,records,bodies):
    result={}
    for acquisition in series['acquisitions']:
        for ident in acquisition['sources']:
            record=records[ident]
            if record['role']!='boundary':continue
            stamp=record['details']['bucket']
            result.setdefault(stamp,[]).append(dict(minutes=json.loads(bodies[record['body']]),
                complete=record['details']['state'] not in ('unknown','partialTail') and stamp+meta.STEP+120000<=acquisition['frozenNow']))
        prefix=records[acquisition['prefixSource']]
        for stamp,minutes in json.loads(bodies[prefix['body']]).items():
            result.setdefault(int(stamp),[]).append(dict(minutes=minutes,complete=False))
    return result


def reference_dates(frame,prefixes,acquisitions,calendar_for):
    """Physical ownership plus actually observed eligible minutes at their retained clock."""
    dates=set(frame.tradingDate);suppliers={}
    for key,minutes in prefixes.items():
        stamp=int(key)
        acquisition=next(ac for ac in reversed(acquisitions) if ac['start']<=stamp<ac['end'])
        ident=acquisition['calendarSource']
        suppliers.setdefault(ident,[]).append((stamp,minutes,acquisition['frozenNow']))
    for ident,buckets in suppliers.items():
        value=calendar_for(ident)
        for stamp,minutes,frozen_now in buckets:
            cutoff=min(stamp+meta.STEP,frozen_now)
            parts=calendar.segments(calendar.snapshot({'calendar':value},cutoff),[],stamp,stamp+meta.STEP)
            dates.update(p['tradingDate'] for p in parts if p['eligible'] and any(p['start']<=m[0]<p['end'] for m in minutes))
            del parts
        del value
    return dates


def historical_overlap(old,frame,rebuilt,cov,runs,start,end):
    """Independent physical rows and logically expanded per-bucket retained facts."""
    from bisect import bisect_right
    old_cov=old['coverage'];old_runs=old['diagnostics']
    starts=[[r['start'] for r in rows] for rows in (old_cov,old_runs,cov,runs)]
    left={int(r[0]):r for r in frame.itertuples(index=False,name=None)}
    right={int(r[0]):r for r in rebuilt.itertuples(index=False,name=None)}
    for stamp in range(max(start,old['start']),min(end,old['end']),meta.STEP):
        p,c,q,d=[rows[bisect_right(keys,stamp)-1] for rows,keys in zip((old_cov,old_runs,cov,runs),starts)]
        cutoff=next(ac['frozenNow'] for ac in reversed(old['acquisitions']) if ac['start']<=stamp<ac['end'])
        immutable=p['state'] in ('covered','mixedUnresolved') and stamp+meta.STEP+120000<=cutoff
        if stamp in left or immutable:
            meta.require(left.get(stamp)==right.get(stamp),'old physical overlap changed/appeared/disappeared','source_conflict')
        if immutable:
            meta.require(p['state']==q['state'] and p['reason']==q['reason'],'old overlap lost source coverage/verifiability','source_conflict')
            keys=('observedMinutes','eligibleMinutes','ineligibleMinutes','excludedMinutes','excludedVolume','withheldMinutes','quarantinedRows')
            meta.require(all(c['counts'][key]==d['counts'][key] for key in keys),'retained per-bucket facts changed','source_conflict')


def _build_series(root,stage,entry,raw_calendar,local_ids,evidence,client,old,old_entry,daily_policy,check,prior_samples,calendar_for):
    import pandas as pd
    ids=[]
    def receive(role,raw,receipt,details):
        ident=evidence.source(role,raw,receipt,details);ids.append(ident);return ident
    candidate={k:entry[k] for k in ('family','secId','listing','maturity')}
    document,raw,receipt=client.request('/iss/securities/'+entry['secId']+'.json',{})
    card=validate_card_response(document,candidate)
    card_id=receive('card',raw,receipt,dict(secId=entry['secId']))
    for fact in card['dateEvidence']:fact['source']=card_id+':'+fact['source']
    document,raw,receipt=client.request(iss.PREFIX+entry['secId']+'/candleborders.json',{})
    borders=borders_response(document);receive('borders',raw,receipt,dict(secId=entry['secId']))
    value=_calendar(raw_calendar)
    for day in value['dates']:
        for revision in day['revisions']:
            revision['sourceRefs']=[local_ids[x] for x in revision['sourceRefs']]
            if revision['dateScope'] is not None:revision['dateScope']['sourceRefs']=[local_ids[x] for x in revision['dateScope']['sourceRefs']]
    ident=meta.dated_id(card)
    if old:
        meta.require(meta.dated_id(old['card'])==ident and calendar_facts(value,old['start'],old['end'])==calendar_facts(old['calendar'],old['start'],old['end']),
            'material old-calendar history change; use separately authorized new pack','source_conflict')
    cal_id=receive('calendar',meta.canonical(value),None,dict(instrumentId=ident))
    fixed_ids=list(ids)
    frame=data.read_prices(root/old_entry['prices']) if old else data.canonical_rows(pd.DataFrame(columns=data.COLUMNS))
    retained_dates=reference_dates(frame,old['prefixes'],old['acquisitions'],calendar_for) if old else set()
    coverage=deepcopy(old['coverage']) if old else []
    acquisitions=deepcopy(old['acquisitions']) if old else []
    prefixes=deepcopy(old['prefixes']) if old else {}
    daily=deepcopy(old['dailyRows']) if old else {}
    diagnostics=deepcopy(old['diagnostics']) if old else []
    overfetch=old['counts']['overfetchMinutes'] if old else 0
    changed=old is None or entry['start']!=old['start'] or entry['end']!=old['end']
    for a,b in _fetch_ranges(entry,old):
        fetch_ids=list(fixed_ids)
        page_started=False
        def page(raw,receipt,minutes):
            nonlocal page_started
            check(len(raw)+8)
            # One bounded scratch stream retains exact bodies until this range is
            # converted and compared. It is not a permanent minute archive.
            with meta.safe_path(stage/'pages.bin').open('ab' if page_started else 'xb') as stream:
                stream.write(len(raw).to_bytes(8,'big'));stream.write(raw)
            page_started=True
            fetch_ids.append(receive('candles',raw,receipt,dict(secId=entry['secId'],count=len(minutes),first=minutes[0][0] if minutes else None,last=minutes[-1][0] if minutes else None,valuesSha256=iss.values_digest(minutes))))
        boundary_count=0
        def boundary(stamp,state,minutes):
            nonlocal boundary_count
            for previous in prior_samples.get(stamp,[]):
                preserve_sample(previous['minutes'],minutes,previous['complete'])
            if minutes and boundary_count<64:
                fetch_ids.append(receive('boundary',meta.canonical(minutes),None,dict(instrumentId=ident,bucket=stamp,state=state)))
                boundary_count+=1
        rebuilt,cov,stats,partial,observed,runs=convert(iss.candles(client,entry['secId'],a,b,page),value,card,a,b,borders,client.frozen_now,
            prior_prefixes=prefixes,boundary=boundary,check=lambda:client.remaining())
        prefix_raw=meta.canonical(partial)
        meta.require(len(prefix_raw)<=16*iss.MIB,'retained prefix payload limit','resource_limit')
        prefix_id=receive('prefixes',prefix_raw,None,dict(instrumentId=ident,start=a,end=b))
        fetch_ids.append(prefix_id)
        if old:
            old_rows=frame[(frame.timestamp>=a)&(frame.timestamp<b)]
            historical_overlap(old,frame,rebuilt,cov,runs,a,b)
            same_rows=old_rows.reset_index(drop=True).equals(rebuilt)
            same_cov=calendar.clipped(coverage,a,b,('state','reason'))==cov
            old_runs=[dict(r,start=max(a,r['start']),end=min(b,r['end'])) for r in diagnostics if r['start']<b and a<r['end']]
            changed|=not (same_rows and same_cov and old_runs==runs)
        if daily_policy:
            dates={d['tradingDate'] for d in value['dates'] if any(calendar.date_applies(r,a,b) and calendar.blocks(r) for r in d['revisions'])}
            def history_page(raw,receipt,rows):fetch_ids.append(receive('history',raw,receipt,dict(secId=entry['secId'])))
            obtained=iss.history(client,entry['secId'],ASSETS[entry['family']],dates,history_page)
            for day in dates:
                new=obtained.get(day)
                if day in daily and daily[day] is not None:
                    meta.require(new is not None and _equivalent_daily(new,daily[day]),'retained daily reference changed/disappeared','source_conflict')
                elif day not in daily or new is not None:
                    changed|=day not in daily or new!=daily[day];daily[day]=new
        frame=pd.concat([frame[(frame.timestamp<a)|(frame.timestamp>=b)],rebuilt],ignore_index=True).sort_values('timestamp').reset_index(drop=True)
        meta.require(len(frame)<=managed.MAX_ROWS,'managed row ceiling','resource_limit')
        coverage=merge_coverage(coverage,cov,a,b)
        prefixes={k:v for k,v in prefixes.items() if not a<=int(k)<b};prefixes.update(partial)
        diagnostics=merge_diagnostics(diagnostics,runs,a,b);overfetch+=stats['overfetchMinutes']
        acquisitions.append(dict(start=a,end=b,sources=list(dict.fromkeys(fetch_ids)),calendarSource=cal_id,prefixSource=prefix_id,
            frozenNow=client.frozen_now,coverage=cov,diagnostics=runs,overfetchMinutes=stats['overfetchMinutes'],
            operation=evidence.opid,policy=evidence.policy))
        # Exact ordinary page bodies are scratch, not a permanent minute archive.
        (stage/'pages.bin').unlink()
    observed_dates=reference_dates(frame,prefixes,acquisitions,lambda source:value if source==cal_id else calendar_for(source))
    changed|=observed_dates!=retained_dates
    if old and not changed:return None
    card['financial']=dict(availability='referenceOnly' if daily_policy and any(v is not None for v in daily.values()) else 'unavailable',
        references=[managed.STATE+'#'+ident+'/dailyRows'] if daily_policy else [])
    assurance=dict(kind='providerRelativeReconstructed',provider='MOEX ISS RFUD minutes',requestStart=entry['start'],requestEnd=entry['end'],
        overlapChecked=True,tailChecked=True,omissionAssumption='providerRelativeSparse',sourceRefs=[a['calendarSource'] for a in acquisitions])
    meta.require(len(assurance['sourceRefs'])<=128,'retained acquisition limit','resource_limit')
    context=dict(calendar=value,coverage=coverage,assurance=assurance)
    output,members=_write_managed(stage,card,context,frame,check)
    reference_complete=not daily_policy or all(daily.get(day) is not None for day in observed_dates)
    counts=diagnostic_counts(diagnostics,overfetch)
    result=dict(instrumentId=ident,card=card,calendar=value,start=entry['start'],end=entry['end'],rows=len(frame),coverage=coverage,counts=counts,
        diagnostics=diagnostics,referenceComplete=reference_complete,dailyHistory=daily_policy,dailyRows=daily,acquisitions=acquisitions,prefixes=prefixes)
    return output,members,result


def _operate(request_path,root,*,initial,transport=None,clock=None,progress=None,_failpoint=None,_client=None):
    request,entries,local,files=request_file(request_path,root)
    data.require_pyarrow()  # fail before any acquisition
    root=meta.safe_path(root)
    operation_policy=dict(transport=deepcopy(request['transport']),limits=deepcopy(request['limits']),omissionAssumption=request['evidencePolicy']['omissionAssumption'])
    requested={meta.dated_id(dict(venue='MOEX',engine='futures',market='forts',board='RFUD',**{k:e[k] for k in ('secId','listing','maturity')})):e for e in entries}
    input_hashes=sorted({i['sha256'] for i in files.values()})
    if initial:
        meta.require(not root.exists(),'initial managed collect requires an absent root','existing_destination')
        initial_plan=managed.journal_plan(root,None,{},sorted(requested),input_hashes,operation_policy)
        pin_bytes=sum({info['sha256']:info['bytes'] for info in files.values()}.values())
        meta.require(len(meta.canonical(initial_plan))+18+pin_bytes<=request['limits']['maxScratchBytes'],'initial journal/evidence/pins reservation exceeds scratch budget','resource_limit')
        root.mkdir(parents=True,exist_ok=False)
    with managed.guarded(root) as (root,check):
        if managed.pending(root):raise PendingError('MOEX transaction or unexplained collector residue')
        base=None;old_state=None
        if not initial:base,old_state,_=managed._verify(root,meta.read_json(root/'manifest.json'))
        old_series={s['instrumentId']:s for s in old_state['instruments']} if old_state else {}
        prior_samples={};records={};bodies={}
        if old_state:
            records,bodies=managed.read_evidence(root/managed.EVIDENCE)
            prior_samples={s['instrumentId']:retained_samples(s,records,bodies) for s in old_state['instruments']}
        def calendar_for(ident):return json.loads(bodies[records[ident]['body']])
        meta.require(set(old_series)<=set(requested),'cannot drop existing series')
        policy=request['evidencePolicy']['dailyHistory']
        if old_state:meta.require(old_state['dailyHistory']==policy,'daily-history policy is frozen')
        for ident,s in old_series.items():
            meta.require(requested[ident]['family']==s['card']['family'],'cannot change managed family')
            meta.require(requested[ident]['start']<=s['start'] and requested[ident]['end']>=s['end'],'cannot shrink managed history')
        client=_client or iss.Client(request['transport'],request['limits'],transport=transport,clock=clock,progress=progress)
        meta.require(client.options==request['transport'] and client.limits==request['limits'],'shared client policy mismatch')
        operation_start=client.operation_start()
        doc=managed.begin(root,base,check,_failpoint,instrument_ids=sorted(requested),input_hashes=input_hashes,policy=operation_policy);stage=root/doc['stage']
        def space(extra=0):
            check();client.remaining();return managed.scratch_check(stage,request['limits']['maxScratchBytes'],extra)
        evidence=managed.Evidence(stage/managed.EVIDENCE,doc['operation'],prior=root/managed.EVIDENCE if base else None,check=space)
        evidence.policy=operation_policy
        try:
            (stage/'pins').mkdir()
            for name,info in files.items():
                source=meta.safe_path(name)
                try:
                    with source.open('rb') as stream:raw=stream.read(info['bytes']+1)
                except OSError as exc:meta.fail(f'cannot read admitted input: {exc}','member_integrity')
                meta.require(len(raw)==info['bytes'] and hashlib.sha256(raw).hexdigest()==info['sha256'],'input changed before staging')
                target=stage/'pins'/info['sha256']
                if not target.exists():
                    space(len(raw));target.write_bytes(raw)
                del raw
            local_ids={name:evidence.source('local',(stage/'pins'/files[path]['sha256']).read_bytes(),None,dict(name=name)) for name,path in local.items()}
            result_entries={e['instrumentId']:e for e in base['instruments']} if base else {}
            members=dict(base['members']) if base else {};result_series=dict(old_series);changed=False
            for ident,entry in sorted(requested.items()):
                raw=(stage/'pins'/files[entry['calendarFile']]['sha256']).read_bytes()
                output=_build_series(root,stage,entry,raw,local_ids,evidence,client,old_series.get(ident),result_entries.get(ident),policy,space,prior_samples.get(ident,{}),calendar_for)
                managed._checkpoint(_failpoint,'seriesStaged',check)
                if output:
                    written,hashes,series=output;result_entries[ident]=written;members.update(hashes);result_series[ident]=series;changed=True
            evidence.close()
            record=client.operation_record(doc['operation'],operation_policy,operation_start)
            managed.validate_operation(record,doc['operation'])
            if base and not changed:
                return managed.finish(root,doc,base,space,limit=request['limits']['maxScratchBytes'],record=record,callback=_failpoint,ownership_check=check)
            state=dict(schema=managed.STATE_SCHEMA,parentGeneration=base['generationId'] if base else None,dailyHistory=policy,
                instruments=[result_series[i] for i in sorted(result_series)],evidence=dict(path=managed.EVIDENCE,**managed.blob(stage/managed.EVIDENCE)),producer=_producer(),
                operations={**(old_state['operations'] if old_state else {}),doc['operation']:record})
            raw=meta.canonical(state);meta.require(len(raw)<=meta.MAX_JSON,'collection state limit','resource_limit');space(len(raw)*2)
            write_text_atomic(stage/managed.STATE,raw.decode())
            binding=f'{managed.STATE_SCHEMA}:{len(raw)}:{hashlib.sha256(raw).hexdigest()}'
            manifest=dict(schema=meta.SCHEMA,market='moexFutures',baseTimeframeMinutes=5,provenance=[binding],
                instruments=[result_entries[i] for i in sorted(result_entries)],members=members)
            manifest['generationId']=meta.digest(manifest)
            return managed.finish(root,doc,manifest,space,limit=request['limits']['maxScratchBytes'],record=record,callback=_failpoint,ownership_check=check)
        finally:
            failure=sys.exception()
            try:evidence.close(validate=False)
            except Exception as closing_error:
                if failure is None:raise
                failure.add_note('Evidence close refused: '+str(closing_error))
            if stage.exists():
                # Attempt logs are owned diagnostics, never target-generation semantics.
                raw=meta.canonical(client.operation_record(doc['operation'],operation_policy,operation_start))
                if len(raw)<=meta.MAX_JSON:
                    try:
                        managed.scratch_check(stage,request['limits']['maxScratchBytes'],len(raw)*2)
                        write_text_atomic(stage/'attempts.json',raw.decode())
                    except Exception as diagnostic_error:
                        if failure is None:raise
                        failure.add_note('Attempt log could not be retained within the scratch budget: '+str(diagnostic_error))
                elif failure is not None:
                    failure.add_note('Attempt log could not be retained: canonical record exceeds 16 MiB.')
                else:
                    meta.fail('attempt log canonical record exceeds 16 MiB','resource_limit')


def collect(request,root,*,transport=None,clock=None,progress=None,_failpoint=None,_client=None):
    return _operate(request,root,initial=True,transport=transport,clock=clock,progress=progress,_failpoint=_failpoint,_client=_client)


def update(request,root,*,transport=None,clock=None,progress=None,_failpoint=None,_client=None):
    return _operate(request,root,initial=False,transport=transport,clock=clock,progress=progress,_failpoint=_failpoint,_client=_client)


def catalogue(request_path,root,*,transport=None,clock=None,progress=None):
    request,entries,_,_=request_file(request_path,root,catalogue=True)
    root=meta.safe_path(root);meta.require(not root.exists(),'catalogue output must be absent','existing_destination')
    minimum=dict(schema='moex.catalogue.v1',policy=dict(transport=request['transport'],limits=request['limits'],omissionAssumption='providerRelativeSparse'),candidates=[])
    meta.require(len(meta.canonical(minimum))<=request['limits']['maxScratchBytes'],'catalogue report reservation exceeds scratch budget','resource_limit')
    root.mkdir(parents=True)
    with managed.guarded(root) as (root,check):
        return _catalogue(root,request,entries,transport,clock,progress,check)


def _catalogue(root,request,entries,transport,clock,progress,check):
    client=iss.Client(request['transport'],request['limits'],transport=transport,clock=clock,progress=progress)
    import uuid
    operation=uuid.uuid4().hex;start=client.operation_start()
    policy=dict(transport=deepcopy(request['transport']),limits=deepcopy(request['limits']),omissionAssumption='providerRelativeSparse')
    output=[]
    for candidate in entries:
        check();client.remaining()
        document,raw,receipt=client.request('/iss/securities/'+candidate['secId']+'.json',{})
        try:
            card=validate_card_response(document,candidate)
            border_doc,border_raw,border_receipt=client.request(iss.PREFIX+candidate['secId']+'/candleborders.json',{})
            borders=borders_response(border_doc)
            output.append(dict(candidate=candidate,status='supported' if borders else 'unavailable',card=card,borders=borders,receipts=[receipt,border_receipt]))
        except DataError as exc:
            if exc.error_code not in ('source_unavailable','source_conflict'):raise
            output.append(dict(candidate=candidate,status='unavailable' if exc.error_code=='source_unavailable' else 'conflict',error=str(exc),receipts=[receipt]))
    result=dict(schema='moex.catalogue.v1',candidates=output,integrity='verified',coverage='complete' if all(x['status']=='supported' for x in output) else 'incomplete',
        references='unrequested',noOp=False,acquisition=client.counters(),record=client.operation_record(operation,policy,start))
    managed.validate_operation(result['record'],operation)
    meta.require(len(meta.canonical(result))<=meta.MAX_JSON,'catalogue report byte limit','resource_limit')
    managed.scratch_check(root,request['limits']['maxScratchBytes'],len(meta.canonical(result)))
    check();write_text_atomic(root/'catalogue.json',meta.canonical(result).decode());return result
