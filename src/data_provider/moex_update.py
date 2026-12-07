"""MOEX-only managed evidence, already-locked verification and two-phase recovery."""
from __future__ import annotations

import base64
from contextlib import contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import uuid
from urllib.parse import urlsplit, parse_qs

from . import moex_manifest as meta
from . import moex_calendar as calendar
from . import moex_data as data
from .errors import PendingError
from .manifest import file_sha256, write_text_atomic, fsync_path, fsync_directory
from .pack_lock import pack_guard

MIB=1024**2
MAX_MEMBER=64*MIB
MAX_ROWS=400000
STATE='collection.json'
EVIDENCE='collection-evidence.jsonl.gz'
JOURNAL='.moex-update.json'
TEMP='..moex-update.json.tmp'
STATE_SCHEMA='moex.collection.v1'
SERIES_KEYS='instrumentId card calendar start end rows coverage counts diagnostics referenceComplete dailyHistory dailyRows acquisitions prefixes'
SOURCE_KEYS='type id role body receipt details'
ACQUISITION_KEYS='start end sources calendarSource prefixSource frozenNow coverage diagnostics overfetchMinutes'


def blob(path):
    path=meta.safe_path(path)
    meta.require(path.is_file(),f'missing regular file {path}','member_integrity')
    return dict(bytes=path.stat().st_size,sha256=file_sha256(path))


def matches(path, info):
    path=meta.safe_path(path)
    return not path.exists() if info is None else path.is_file() and blob(path)==info


def identities(root):
    return [[p.stat().st_dev,p.stat().st_ino] for p in (meta.safe_path(root),meta.safe_path(root/'.pack-lock'))]


def precheck(root):
    root=meta.safe_path(root)
    meta.require(root.is_dir(),'managed data root does not exist','missing_data_root')
    for name in ('.pack-lock',STATE,EVIDENCE,'manifest.json',JOURNAL,TEMP,'.moex-incomplete.json',
                 '.'+STATE+'.tmp','.manifest.json.tmp','prices','context'):
        meta.safe_path(root/name)
    for pattern in ('.moex-stage-*','.moex-success-*','..moex-success-*'):
        for path in root.glob(pattern):meta.safe_path(path)
    return root


def pending(root):
    return any((root/n).exists() for n in (JOURNAL,TEMP,'.moex-incomplete.json','.'+STATE+'.tmp','.manifest.json.tmp')) or any(root.glob('.moex-stage-*'))


@contextmanager
def guarded(root):
    root=precheck(root)
    with pack_guard(root) as guard:
        precheck(root)
        fixed=identities(root)
        def check():
            guard.verify_root_unchanged();precheck(root)
            meta.require(identities(root)==fixed,'managed root/lock identity changed','generation_changed')
        yield root,check
        check()


def scratch_check(stage, limit, extra=0):
    used=0
    if stage.exists():
        meta.safe_path(stage)
        # Inspect each entry once and refuse reparse points before descending.
        # Rechecking every ancestor for every retained page is quadratic I/O.
        directories=[stage]
        while directories:
            with os.scandir(directories.pop()) as entries:
                for entry in entries:
                    info=entry.stat(follow_symlinks=False)
                    meta.require(not stat.S_ISLNK(info.st_mode) and not (getattr(info,'st_file_attributes',0)&0x400),'linked scratch entry','unsafe_path')
                    if stat.S_ISDIR(info.st_mode):directories.append(Path(entry.path))
                    elif stat.S_ISREG(info.st_mode):used+=info.st_size
                    else:meta.fail('nonregular scratch entry','unsafe_path')
    meta.require(used+extra<=limit,'managed scratch limit','resource_limit')
    meta.require(shutil.disk_usage(stage.parent).free>=max(10*1024**3,extra+64*MIB),'insufficient free disk reserve','resource_limit')
    return used


def evidence_lines(path):
    meta.require(blob(path)['bytes']<=32*MIB,'compressed evidence limit','resource_limit')
    count=decoded=0
    try:
        with gzip.open(path,'rb') as stream:
            while True:
                raw=stream.readline(256*1024+1)
                if not raw:break
                count+=1;decoded+=len(raw)
                meta.require(count<=250000 and decoded<=128*MIB and len(raw)<=256*1024 and raw.endswith(b'\n'),'evidence expansion/record limit','resource_limit')
                yield json.loads(raw,object_pairs_hook=meta._pairs,parse_constant=lambda x:meta.fail('nonfinite evidence'))
    except (OSError,ValueError,EOFError) as exc:meta.fail(f'invalid evidence stream: {exc}','member_integrity')


class Evidence:
    """One deterministic bounded stream; body dedup never deduplicates source facts."""
    def __init__(self,path,opid,*,prior=None,check=lambda extra=0:None):
        self.path=path;self.opid=opid;self.check=check;self.count=0;self.decoded=0;self.ids=set();self.bodies=set();self.number=0
        self.raw=path.open('xb');self.stream=gzip.GzipFile(filename='',mode='wb',fileobj=self.raw,mtime=0)
        if prior:
            for record in evidence_lines(prior):
                self.write(record)
                if record['type']=='source':self.ids.add(record['id'])
                if record['type']=='body':self.bodies.add(record['sha256'])

    def write(self,record):
        raw=meta.canonical(record)+b'\n'
        self.count+=1;self.decoded+=len(raw)
        meta.require(len(raw)<=256*1024 and self.count<=250000 and self.decoded<=128*MIB,'evidence record budget','resource_limit')
        self.check(len(raw))
        self.stream.write(raw)
        self.stream.flush()
        meta.require(self.raw.tell()<=32*MIB,'compressed evidence budget','resource_limit')

    def source(self,role,raw,receipt,details):
        self.number+=1;ident=f'source:{self.opid}:{self.number}'
        digest=hashlib.sha256(raw).hexdigest()
        if role!='candles' and digest not in self.bodies:
            self.write(dict(type='body',sha256=digest,bytes=len(raw),chunks=(len(raw)+65535)//65536))
            for i,offset in enumerate(range(0,len(raw),65536)):
                self.write(dict(type='chunk',sha256=digest,index=i,data=base64.b64encode(raw[offset:offset+65536]).decode('ascii')))
            self.bodies.add(digest)
        self.write(dict(type='source',id=ident,role=role,body=None if role=='candles' else digest,receipt=receipt,details=details))
        meta.require(ident not in self.ids,'duplicate source ID');self.ids.add(ident)
        return ident

    def close(self,*,validate=True):
        if self.stream is not None:
            self.stream.close();self.raw.close();self.stream=None
            fsync_path(self.path)
            if validate:self.check()


def read_evidence(path):
    sources={};bodies={};current=None;parts=[];index=0
    for record in evidence_lines(path):
        kind=record.get('type')
        if kind=='body':
            meta.closed(record,'type sha256 bytes chunks','evidence body')
            meta.require(current is None and record['sha256'] not in bodies,'overlapping/duplicate payload')
            meta.integer(record['bytes'],'embedded body bytes',0,16*MIB)
            meta.require(type(record['sha256']) is str and re.fullmatch('[0-9a-f]{64}',record['sha256']),'payload digest')
            meta.require(record['chunks']==(record['bytes']+65535)//65536,'payload chunk count')
            current=record;parts=[];index=0
            if not record['chunks']:
                meta.require(record['sha256']==hashlib.sha256(b'').hexdigest(),'empty payload digest')
                bodies[record['sha256']]=b'';current=None
        elif kind=='chunk':
            meta.closed(record,'type sha256 index data','evidence chunk')
            meta.require(current is not None and record['sha256']==current['sha256'] and record['index']==index,'payload chunk order')
            try:part=base64.b64decode(record['data'],validate=True)
            except (ValueError,TypeError):meta.fail('invalid payload chunk')
            meta.require(len(part)==min(65536,current['bytes']-index*65536),'payload chunk length')
            parts.append(part);index+=1
            if index==current['chunks']:
                raw=b''.join(parts)
                meta.require(hashlib.sha256(raw).hexdigest()==current['sha256'],'embedded payload digest')
                bodies[current['sha256']]=raw;current=None;parts=[]
        elif kind=='source':
            meta.closed(record,SOURCE_KEYS,'source record')
            meta.require(current is None and type(record['id']) is str and re.fullmatch(r'source:[0-9a-f]{32}:[1-9][0-9]*',record['id']) and record['id'] not in sources,'source identity')
            meta.require(record['role'] in ('local','calendar','card','borders','candles','history','boundary','prefixes'),'source role')
            details=record['details']
            meta.closed(details,{'local':'name','calendar':'instrumentId','card':'secId','borders':'secId','history':'secId','candles':'secId count first last valuesSha256','boundary':'instrumentId bucket state','prefixes':'instrumentId start end'}[record['role']],'source details')
            if record['role']=='candles':meta.require(record['body'] is None,'ordinary page must be hash-only')
            else:meta.require(record['body'] in bodies,'missing embedded source')
            receipt=record['receipt']
            if record['role'] in ('local','calendar','boundary','prefixes'):meta.require(receipt is None,'local source is not a retrieval')
            else:
                meta.closed(receipt,'url path query attempt retrievedAt status wireBytes decodedBytes sha256 error','retrieval')
                meta.require(receipt['status']==200 and receipt['error'] is None and receipt['attempt']>=1,'successful source receipt required')
                meta.require(type(receipt['sha256']) is str and re.fullmatch('[0-9a-f]{64}',receipt['sha256']),'receipt digest')
                for key in ('wireBytes','decodedBytes'):meta.integer(receipt[key],key,0,8*MIB)
                meta.require(receipt['url'].startswith(('http://iss.moex.com/iss/','https://iss.moex.com/iss/')),'receipt origin')
                url=urlsplit(receipt['url'])
                meta.require(url.netloc=='iss.moex.com' and not url.fragment and url.path==receipt['path'] and
                    parse_qs(url.query,strict_parsing=True)=={k:[str(v)] for k,v in receipt['query'].items()},'receipt exact query binding')
                meta.integer(receipt['attempt'],'attempt',1,15000);meta.integer(receipt['retrievedAt'],'retrieval clock')
                if record['body'] is not None:
                    meta.require(receipt['sha256']==record['body'] and receipt['decodedBytes']==len(bodies[record['body']]),'receipt payload binding')
            sources[record['id']]=record
        else:meta.fail('unknown evidence record')
    meta.require(current is None,'incomplete embedded source')
    return sources,bodies


def _pages(records, secid, start, end):
    """Verify recorded traversal shape, not an unavailable offline raw-page replay."""
    from . import moex_iss as iss
    pages=[r for r in records if r['role']=='candles']
    meta.require(bool(pages),'missing page traversal')
    fixed={'interval':1,'from':iss.day_string(start),'till':iss.day_string(end-1),'iss.meta':'off'}
    envelope=(iss.civil(fixed['from']+' 00:00:00'),iss.civil(fixed['till']+' 23:59:00')+60000)
    for r in pages:
        details=r['details'];receipt=r['receipt'];q=receipt['query']
        meta.closed(q,'interval from till start iss.meta','candle query')
        meta.require(receipt['path']==iss.PREFIX+secid+'/candles.json' and all(q[k]==v for k,v in fixed.items()) and details['secId']==secid,'page query range/identity')
        meta.integer(q['start'],'page offset',0,2_000_000);meta.integer(details['count'],'page count',0,500)
        meta.require(type(details['valuesSha256']) is str and re.fullmatch('[0-9a-f]{64}',details['valuesSha256']),'page values digest')
        if details['count']:
            meta.require(type(details['first']) is int and type(details['last']) is int and envelope[0]<=details['first']<=details['last']<=envelope[1],'page source envelope')
        else:meta.require(details['first'] is None and details['last'] is None,'empty page bounds')
    offset=0;index=0;total=0
    while True:
        meta.require(index<len(pages),'missing page continuation')
        r=pages[index];n=r['details']['count']
        meta.require(r['receipt']['query']['start']==offset and (index==0 or n>=5),'recorded continuation/overlap')
        total+=n-(5 if index else 0)
        if n==500:offset+=495;index+=1;continue
        rest=pages[index+1:]
        meta.require(len(rest)==(2 if n else 1),'missing exhaustion/repeat')
        if n:
            meta.require(rest[0]['receipt']['query']['start']==offset+n and rest[0]['details']['count']==0,'missing first-unseen empty')
        repeat=rest[-1]
        meta.require(repeat['receipt']['query']==r['receipt']['query'] and repeat['details']==r['details'],'recorded tail conflict')
        return total


def _diagnostics(runs,start,end):
    from .moex_collect import COUNT_KEYS
    meta.require(type(runs) is list and bool(runs) and len(runs)<=meta.MAX_ITEMS,'diagnostic runs')
    edge=start
    for run in runs:
        meta.closed(run,'start end counts','diagnostic run')
        meta.require(run['start']==edge and type(run['end']) is int and edge<run['end']<=end and run['end']%meta.STEP==0,'diagnostic range')
        meta.closed(run['counts'],COUNT_KEYS,'bucket diagnostic counts')
        meta.require(all(type(v) is int and v>=0 for v in run['counts'].values()),'diagnostic values')
        c=run['counts']
        meta.require(c['observedMinutes']<=5 and c['excludedMinutes']+c['withheldMinutes']<=c['observedMinutes'] and
            c['eligibleMinutes']+c['ineligibleMinutes']<=c['observedMinutes'] and c['quarantinedRows']<=1 and c['contradictedBuckets']<=1,'diagnostic minute/row bounds')
        edge=run['end']
    meta.require(edge==end,'diagnostic extent')


def _prefixes(value,start,end):
    from decimal import Decimal
    from .moex_iss import decimal_value
    meta.require(type(value) is dict,'prefix map')
    for stamp,minutes in value.items():
        meta.require(type(stamp) is str and re.fullmatch('[0-9]+',stamp) and str(int(stamp))==stamp and int(stamp)%meta.STEP==0 and start<=int(stamp)<end,'prefix bucket')
        meta.require(type(minutes) is list and 0<len(minutes)<=5,'prefix minute count')
        previous=-1
        for r in minutes:
            meta.require(type(r) is list and len(r)==6 and type(r[0]) is int and int(stamp)<=r[0]<int(stamp)+meta.STEP and r[0]%60000==0 and r[0]>previous,'prefix minute timestamp')
            meta.require(all(type(v) is str for v in r[1:5]),'exact prefix decimal tokens')
            values=[decimal_value(Decimal(v)) for v in r[1:5]]
            meta.require(values[2]<=min(values[0],values[3])<=max(values[0],values[3])<=values[1],'prefix OHLC')
            meta.integer(r[5],'prefix contracts',0,2**63-1);previous=r[0]


def state_binding(manifest):
    refs=[r for r in manifest['provenance'] if r.startswith(STATE_SCHEMA)]
    meta.require(len(refs)==1,'exactly one collector binding required','unmanaged_moex')
    match=re.fullmatch(r'moex\.collection\.v1:([1-9][0-9]*):([0-9a-f]{64})',refs[0])
    meta.require(match is not None,'noncanonical collector binding')
    return dict(bytes=int(match[1]),sha256=match[2])


def _verify(root, manifest, resolve=None):
    """Already-locked full managed verifier, also used on composed applying targets."""
    manifest=meta.validate_manifest(manifest)
    resolve=resolve or (lambda relative:meta.safe_path(root/relative))
    def checked(relative,expected):
        path=resolve(relative)
        meta.require(matches(path,expected),f'managed member mismatch: {relative}','member_integrity')
        return path
    state_path=checked(STATE,state_binding(manifest));state=meta.read_json(state_path)
    meta.require(state_path.read_bytes()==meta.canonical(state),'noncanonical collection state')
    meta.closed(state,'schema parentGeneration dailyHistory instruments evidence producer','collection state')
    meta.require(state['schema']==STATE_SCHEMA and type(state['dailyHistory']) is bool,'collection schema/policy')
    meta.require(state['parentGeneration'] is None or re.fullmatch('[0-9a-f]{64}',state['parentGeneration']),'parent generation')
    meta.closed(state['evidence'],'path bytes sha256','evidence binding')
    meta.require(state['evidence']['path']==EVIDENCE,'fixed evidence path')
    sources,bodies=read_evidence(checked(EVIDENCE,{k:state['evidence'][k] for k in ('bytes','sha256')}))
    series=state['instruments']
    meta.require(type(series) is list and 0<len(series)<=128 and [s['instrumentId'] for s in series]==sorted(e['instrumentId'] for e in manifest['instruments']),'state/manifest roster')
    entries={e['instrumentId']:e for e in manifest['instruments']}
    from .moex_collect import (validate_card_response, calendar_sources, coverage_status, calendar_facts, merge_coverage,
        merge_diagnostics, diagnostic_counts, COUNT_KEYS, borders_response, ASSETS, _equivalent_daily, convert)
    from . import moex_iss as iss
    from .moex_iss import parse_json
    statuses=[]
    for s in series:
        meta.closed(s,SERIES_KEYS,'managed series');entry=entries[s['instrumentId']]
        meta.require(s['card']==entry['card'] and s['dailyHistory']==state['dailyHistory'],'managed card/policy')
        meta.integer(s['start'],'managed start');meta.integer(s['end'],'managed end')
        meta.require(s['start']<s['end'] and s['start']%meta.STEP==s['end']%meta.STEP==0,'managed interval')
        context=calendar.validate_context(meta.read_json(checked(entry['context'],manifest['members'][entry['context']])))
        meta.require(context['calendar']==s['calendar'] and context['coverage']==s['coverage'] and
            context['assurance']['requestStart']==s['start'] and context['assurance']['requestEnd']==s['end'],'managed context relationships')
        for ref in calendar_sources(s['calendar']):meta.require(ref in sources and sources[ref]['role']=='local','missing calendar evidence')
        meta.require(context['assurance']['sourceRefs']==[a['calendarSource'] for a in s['acquisitions']],'assurance acquisition binding')
        price=checked(entry['prices'],manifest['members'][entry['prices']])
        meta.require(price.stat().st_size<=MAX_MEMBER,'managed Parquet byte limit','resource_limit')
        _,pq=data.require_pyarrow()
        with pq.ParquetFile(price) as parquet:meta.require(parquet.metadata.num_rows<=MAX_ROWS,'managed row ceiling','resource_limit')
        frame=data.validate_references(data.read_prices(price),context,s['card'])
        meta.require(len(frame)==s['rows'] and ((frame.timestamp>=s['start']) & (frame.end<=s['end'])).all(),'managed physical row range/count')
        meta.closed(s['counts'],COUNT_KEYS+' overfetchMinutes','physical diagnostic counts')
        meta.require(all(type(v) is int and v>=0 for v in s['counts'].values()),'nonnegative counts')
        meta.require(type(s['referenceComplete']) is bool and type(s['dailyRows']) is dict and type(s['prefixes']) is dict,'reference/prefix schema')
        covered=[];merged_coverage=[];merged_diagnostics=[];merged_prefixes={};daily={};overfetch=0
        meta.sequence(s['acquisitions'],'acquisitions',128)
        for acquisition in s['acquisitions']:
            meta.closed(acquisition,ACQUISITION_KEYS,'acquisition range')
            a,b=acquisition['start'],acquisition['end']
            meta.require(s['start']<=a<b<=s['end'] and a%meta.STEP==b%meta.STEP==0,'acquisition range')
            meta.integer(acquisition['frozenNow'],'acquisition frozen clock')
            meta.integer(acquisition['overfetchMinutes'],'overfetch count',0,2_000_000)
            ids=acquisition['sources'];meta.require(type(ids) is list and len(ids)==len(set(ids)) and all(i in sources for i in ids),'missing retained range evidence')
            roles={sources[i]['role'] for i in ids}
            meta.require({'card','borders','candles','calendar'}<=roles,'incomplete range source chain')
            for role in ('card','borders','calendar','prefixes'):
                meta.require(sum(sources[i]['role']==role for i in ids)==1,'ambiguous acquisition source')
            calendar_id=acquisition['calendarSource']
            meta.require(calendar_id in ids and sources[calendar_id]['role']=='calendar','range calendar source')
            raw_calendar=json.loads(bodies[sources[calendar_id]['body']],object_pairs_hook=meta._pairs)
            meta.require(type(raw_calendar) is dict and 'dates' in raw_calendar,'embedded calendar')
            acquired_context=dict(calendar=raw_calendar,coverage=acquisition['coverage'],assurance=dict(context['assurance'],requestStart=a,requestEnd=b))
            calendar.validate_context(acquired_context)
            meta.require(calendar_facts(raw_calendar,a,b)==calendar_facts(s['calendar'],a,b),'retained calendar facts changed')
            # Retained range calendars must keep their actual local evidence references.
            for ref in calendar_sources(raw_calendar):meta.require(ref in sources and sources[ref]['role']=='local','lost historical calendar source')
            for ident in ids:
                record=sources[ident]
                if record['role']=='card':
                    candidate={k:s['card'][k] for k in ('family','secId','listing','maturity')}
                    card=validate_card_response(parse_json(bodies[record['body']]),candidate)
                    meta.require(record['details']['secId']==card['secId'] and record['receipt']['path']=='/iss/securities/'+card['secId']+'.json' and
                        record['receipt']['query']=={'iss.meta':'off'},'card source binding')
                elif record['role']=='borders':
                    borders=borders_response(parse_json(bodies[record['body']]))
                    meta.require(record['details']['secId']==s['card']['secId'] and record['receipt']['path']==iss.PREFIX+s['card']['secId']+'/candleborders.json' and
                        record['receipt']['query']=={'iss.meta':'off'},'border source binding')
            expected_coverage=convert([],raw_calendar,card,a,b,borders,acquisition['frozenNow'])[1]
            meta.require(acquisition['coverage']==expected_coverage,'coverage does not follow then-known calendar/source limits')
            page_total=_pages([sources[i] for i in ids],s['card']['secId'],a,b)
            _diagnostics(acquisition['diagnostics'],a,b)
            counts=diagnostic_counts(acquisition['diagnostics'],acquisition['overfetchMinutes'])
            meta.require(counts['observedMinutes']+counts['overfetchMinutes']==page_total,'page/count relationships')
            prefix_id=acquisition['prefixSource']
            meta.require(prefix_id in ids and sources[prefix_id]['role']=='prefixes' and sources[prefix_id]['details']==dict(instrumentId=s['instrumentId'],start=a,end=b),'prefix source binding')
            prefixes=json.loads(bodies[sources[prefix_id]['body']],object_pairs_hook=meta._pairs)
            _prefixes(prefixes,a,b)
            meta.require(sum(map(len,prefixes.values()))==counts['withheldMinutes'],'missing withheld minute prefix')
            for stamp,minutes in prefixes.items():
                cov=calendar.clipped(acquisition['coverage'],int(stamp),int(stamp)+meta.STEP,('state','reason'))
                meta.require(cov and all(p['state'] in ('unknown','partialTail') for p in cov),'withheld observation declared covered')
            samples=[sources[i] for i in ids if sources[i]['role']=='boundary']
            meta.require(len(samples)<=64,'boundary sample limit')
            seen_buckets=set()
            for sample in samples:
                details=sample['details'];stamp=details['bucket'];minutes=json.loads(bodies[sample['body']])
                meta.require(details['instrumentId']==s['instrumentId'] and stamp not in seen_buckets,'boundary sample identity/uniqueness')
                seen_buckets.add(stamp);_prefixes({str(stamp):minutes},a,b)
                cov=calendar.clipped(acquisition['coverage'],stamp,stamp+meta.STEP,('state','reason'))
                meta.require(len(cov)==1 and details['state']==cov[0]['state'],'boundary sample coverage')
                if details['state'] in ('unknown','partialTail'):meta.require(prefixes.get(str(stamp))==minutes,'boundary/prefix mismatch')
            merged_prefixes={k:v for k,v in merged_prefixes.items() if not a<=int(k)<b};merged_prefixes.update(prefixes)
            merged_diagnostics=merge_diagnostics(merged_diagnostics,acquisition['diagnostics'],a,b)
            merged_coverage=merge_coverage(merged_coverage,acquisition['coverage'],a,b);overfetch+=acquisition['overfetchMinutes']
            history_records=[sources[i] for i in ids if sources[i]['role']=='history']
            expected_dates={d['tradingDate'] for d in raw_calendar['dates'] if any(calendar.date_applies(r,a,b) and calendar.blocks(r) for r in d['revisions'])} if s['dailyHistory'] else set()
            seen_dates=set()
            for record in history_records:
                receipt=record['receipt'];q=receipt['query']
                meta.closed(q,'from till start iss.meta','daily query')
                day=q['from']
                meta.require(q=={'from':day,'till':day,'start':0,'iss.meta':'off'} and day in expected_dates and day not in seen_dates and
                    receipt['path']==iss.HISTORY+s['card']['secId']+'.json' and record['details']['secId']==s['card']['secId'],'daily query identity/date')
                seen_dates.add(day)
                doc=parse_json(bodies[record['body']]);rows=iss.table(doc,'history',('TRADEDATE','SECID','BOARDID','ASSETCODE'))
                cursor=iss.table(doc,'history.cursor',('INDEX','TOTAL','PAGESIZE'),1)
                meta.require(len(cursor)==1 and cursor[0]['INDEX']==0 and type(cursor[0]['TOTAL']) is int and cursor[0]['TOTAL']==len(rows)<=1 and
                    type(cursor[0]['PAGESIZE']) is int and cursor[0]['PAGESIZE']>0,'daily cursor/key uniqueness')
                value=None
                if rows:
                    row=rows[0];meta.require((row['TRADEDATE'],row['SECID'],row['BOARDID'],row['ASSETCODE'])==(day,s['card']['secId'],'RFUD',ASSETS[s['card']['family']]),'daily identity')
                    from decimal import Decimal
                    value={k:({'decimal':str(v)} if type(v) is Decimal else v) for k,v in row.items()}
                if daily.get(day) is not None:meta.require(value is not None and _equivalent_daily(value,daily[day]),'conflicting retained daily values')
                else:daily[day]=value
            meta.require(seen_dates==expected_dates,'missing requested daily facts')
            meta.require(acquisition['coverage'] and acquisition['coverage'][0]['start']==a and acquisition['coverage'][-1]['end']==b,'acquisition coverage extent')
            covered.append((a,b))
        end=s['start']
        for a,b in sorted(covered):
            meta.require(a<=end,'lost old-range evidence');end=max(end,b)
        meta.require(end==s['end'],'missing managed range evidence')
        meta.require(merged_coverage==s['coverage'] and merged_diagnostics==s['diagnostics'] and merged_prefixes==s['prefixes'],'retained acquisition/current summaries')
        last=s['acquisitions'][-1]
        card_id=next(i for i in last['sources'] if sources[i]['role']=='card')
        official_card=validate_card_response(parse_json(bodies[sources[card_id]['body']]),s['card'])
        for fact in official_card['dateEvidence']:fact['source']=card_id+':'+fact['source']
        meta.require(official_card['dateEvidence']==s['card']['dateEvidence'],'dated card evidence relationship')
        meta.require(diagnostic_counts(merged_diagnostics,overfetch)==s['counts'],'exact current diagnostic counts')
        meta.require(daily==s['dailyRows'],'daily payload/state relationship')
        references=[STATE+'#'+s['instrumentId']+'/dailyRows'] if s['dailyHistory'] else []
        availability='referenceOnly' if any(v is not None for v in daily.values()) else 'unavailable'
        meta.require(s['card']['financial']==dict(availability=availability,references=references),'financial reference relationship')
        observed_dates=set(frame.tradingDate)
        for stamp in s['prefixes']:
            a=int(stamp);parts=calendar.segments(calendar.snapshot({'calendar':s['calendar']},a+meta.STEP),[],a,a+meta.STEP)
            observed_dates.update(p['tradingDate'] for p in parts if p['eligible'])
        meta.require(s['referenceComplete']==(not s['dailyHistory'] or all(daily.get(day) is not None for day in observed_dates)),'reference availability relationship')
        # Physical rows may never occupy a withheld or calendar-closed bucket.
        starts=[p['start'] for p in s['coverage']];quarantine=0
        from bisect import bisect_right
        run_starts=[r['start'] for r in s['diagnostics']]
        def stored(c):return c['observedMinutes']>0 and c['withheldMinutes']==c['excludedMinutes']==0
        expected_rows=sum((r['end']-r['start'])//meta.STEP for r in s['diagnostics'] if stored(r['counts']))
        meta.require(expected_rows==len(frame),'exact physical row count')
        for row in frame.itertuples(index=False):
            c=s['diagnostics'][bisect_right(run_starts,row.timestamp)-1]['counts']
            meta.require(stored(c) and c['observedMinutes']<=row.lastObservedMinuteOffset-row.firstObservedMinuteOffset+1,'physical observation/offset counts')
            parts=list(calendar.intersecting(s['coverage'],starts,row.timestamp,row.end))
            meta.require(parts and all(p['state'] in ('covered','mixedUnresolved') and p['reason']!='calendarClosed' for p in parts),'physical row/coverage conflict')
            assigned=calendar.segments(calendar.snapshot({'calendar':s['calendar']},row.end),[],row.timestamp,row.end)
            owners={(p['tradingDate'],p['blockStart']) for p in assigned if p['eligible']}
            meta.require(owners=={(row.tradingDate,row.blockStart)} and all(p['state']!='ambiguous' for p in assigned),'physical then-known owner conflict')
            quarantine+=int(any(p['state']=='mixedUnresolved' for p in parts))
        meta.require(quarantine==s['counts']['quarantinedRows'] and len(frame)<=s['counts']['observedMinutes']-s['counts']['excludedMinutes']-s['counts']['withheldMinutes'],'physical counts')
        statuses.append(coverage_status(s,frame))
    from . import READER_MODULES
    names=set(READER_MODULES)|{'data_provider.'+n for n in ('moex_collect','moex_iss','moex_update','moex_publication','moex_data','moex_calendar','moex_manifest')}
    meta.require(type(state['producer']) is dict and set(state['producer'])==names and all(type(v) is str and re.fullmatch('[0-9a-f]{64}',v) for v in state['producer'].values()),'producer closure')
    return manifest,state,dict(integrity='verified',coverage='complete' if all(x['coverage']=='complete' for x in statuses) else 'incomplete',
        references='complete' if all(s['referenceComplete'] for s in series) else 'incomplete',noOp=False,generationId=manifest['generationId'],instruments=statuses)


def verify(root):
    with guarded(root) as (root,check):
        if pending(root):raise PendingError('MOEX transaction or incomplete reservation requires explicit recovery/abort')
        manifest=meta.read_json(meta.safe_path(root/'manifest.json'))
        result=_verify(root,manifest)[2];check();return result


def _file_names(manifest):
    return set(manifest['members'])|{STATE,EVIDENCE,'manifest.json'} if manifest else set()


def _journal(root,doc):
    meta.closed(doc,'schema phase root rootIdentity lockIdentity operation mode baseManifest baseFiles stage instrumentIds inputHashes targetManifest targetFiles','MOEX journal')
    meta.require(doc['schema']=='moex.update.v1' and doc['phase'] in ('staging','applying') and doc['mode'] in ('initial','update'),'journal schema/phase')
    meta.require(type(doc['operation']) is str and re.fullmatch('[0-9a-f]{32}',doc['operation']),'operation ID')
    meta.require(doc['root']==os.path.normcase(str(root.resolve())) and [doc['rootIdentity'],doc['lockIdentity']]==identities(root),'pending root/lock identity')
    meta.require(doc['stage']=='.moex-stage-'+doc['operation'],'owned stage name')
    for key,limit in (('instrumentIds',128),('inputHashes',640)):
        values=meta.sequence(doc[key],key,limit)
        meta.require(bool(values) and all(type(v) is str and re.fullmatch('[0-9a-f]{64}',v) for v in values) and values==sorted(set(values)),'owned path plan')
    base=doc['baseManifest'];target=doc['targetManifest']
    if base is not None:meta.validate_manifest(base)
    if base:meta.require({e['instrumentId'] for e in base['instruments']}<=set(doc['instrumentIds']),'journal dropped base identity')
    meta.require((base is None)==(doc['mode']=='initial') and set(doc['baseFiles'])==_file_names(base),'journal base roster')
    if target is not None:meta.validate_manifest(target)
    if target:meta.require({e['instrumentId'] for e in target['instruments']}==set(doc['instrumentIds']),'journal target path plan')
    meta.require((doc['phase']=='applying')==(target is not None) and (set(doc['targetFiles']) if doc['targetFiles'] is not None else set())==_file_names(target),'journal target roster')
    for files in (doc['baseFiles'],doc['targetFiles'] or {}):
        for relative,info in files.items():
            meta.closed(info,'bytes sha256','journal file hash')
            meta.integer(info['bytes'],'file bytes',0,128*MIB)
            meta.require(re.fullmatch('[0-9a-f]{64}',info['sha256']),'file hash')
            meta.safe_path(root/relative)
    if base:
        meta.require(all(doc['baseFiles'][n]==v for n,v in base['members'].items()),'base member bindings')
        meta.require(doc['baseFiles']['manifest.json']==dict(bytes=len(meta.canonical(base)),sha256=hashlib.sha256(meta.canonical(base)).hexdigest()),'base manifest binding')
    if target:
        meta.require(all(doc['targetFiles'][n]==v for n,v in target['members'].items()),'target member bindings')
        meta.require(doc['targetFiles']['manifest.json']==dict(bytes=len(meta.canonical(target)),sha256=hashlib.sha256(meta.canonical(target)).hexdigest()),'target manifest binding')
    return doc


def _stage_files(root,doc):
    stage=meta.safe_path(root/doc['stage'])
    if not stage.exists():return []
    meta.require(stage.is_dir(),'stage must be a directory')
    entries=list(stage.rglob('*'))
    allowed_files={STATE,EVIDENCE,'manifest.json','attempts.json','.'+STATE+'.tmp','.manifest.json.tmp','.attempts.json.tmp','pages.bin'}
    allowed_files.update('pins/'+digest for digest in doc['inputHashes'])
    for ident in doc['instrumentIds']:
        allowed_files.update((f'prices/{ident}.parquet',f'context/{ident}.json',f'context/.{ident}.json.tmp'))
    for path in entries:
        meta.safe_path(path)
        relative=path.relative_to(stage).as_posix()
        allowed=relative in ('prices','context','pins') if path.is_dir() else relative in allowed_files
        meta.require(allowed,'foreign/unowned stage residue; preserved','unsafe_path')
    return entries


def _load_journal(root):
    canonical=root/JOURNAL;temporary=root/TEMP
    meta.require(canonical.exists() or temporary.exists(),'unowned/incomplete reservation','unowned_reservation')
    doc=_journal(root,meta.read_json(canonical if canonical.exists() else temporary))
    if canonical.exists() and temporary.exists():
        other=_journal(root,meta.read_json(temporary))
        stable=('root','rootIdentity','lockIdentity','operation','mode','baseManifest','baseFiles','stage','instrumentIds','inputHashes')
        meta.require(all(doc[k]==other[k] for k in stable),'conflicting journal temporary')
        meta.require(other==doc or (doc['phase']=='staging' and other['phase']=='applying'),'invalid temporary phase')
    _stage_files(root,doc)
    return doc


def _checkpoint(callback,name,check):
    if callback:callback(name)
    check()


def _write_journal(root, doc, check, callback=None):
    """Exclusive reserved temporary; expose actual first-write crash boundaries."""
    temporary=meta.safe_path(root/TEMP)
    meta.require(not temporary.exists(),'unexplained journal temporary','unowned_reservation')
    raw=meta.canonical(doc)
    meta.require(len(raw)<=meta.MAX_JSON,'journal byte limit','resource_limit')
    with temporary.open('xb') as stream:
        middle=len(raw)//2
        stream.write(raw[:middle]);stream.flush();os.fsync(stream.fileno())
        if doc['phase']=='staging':_checkpoint(callback,'firstJournalPartial',check)
        stream.write(raw[middle:]);stream.flush();os.fsync(stream.fileno())
    _checkpoint(callback,'firstJournalComplete' if doc['phase']=='staging' else 'phaseTemporary',check)
    os.replace(temporary,root/JOURNAL);fsync_directory(root)


def begin(root,base,check,callback=None,*,instrument_ids,input_hashes):
    if pending(root):raise PendingError('MOEX transaction or unexplained collector residue')
    files={n:blob(root/n) for n in _file_names(base)}
    opid=uuid.uuid4().hex;root_id,lock_id=identities(root)
    doc=dict(schema='moex.update.v1',phase='staging',root=os.path.normcase(str(root.resolve())),rootIdentity=root_id,lockIdentity=lock_id,
        operation=opid,mode='initial' if base is None else 'update',baseManifest=base,baseFiles=files,stage='.moex-stage-'+opid,
        instrumentIds=instrument_ids,inputHashes=input_hashes,targetManifest=None,targetFiles=None)
    _checkpoint(callback,'beforeJournal',check)
    # Explicit first-write test seam: complete temporary is recoverable only after validation.
    _write_journal(root,doc,check,callback)
    _checkpoint(callback,'journalBeforeChild',check)
    (root/doc['stage']).mkdir()
    _checkpoint(callback,'stageCreated',check)
    return doc


def _cleanup(root,doc,check,callback=None):
    entries=_stage_files(root,doc)
    for path in sorted(entries,key=lambda p:len(p.parts),reverse=True):
        if path.is_dir():path.rmdir()
        else:path.unlink()
        _checkpoint(callback,'cleanupEntry',check)
    stage=root/doc['stage']
    if stage.exists():stage.rmdir()
    _checkpoint(callback,'stageRemoved',check)
    if (root/TEMP).exists():
        _load_journal(root);(root/TEMP).unlink()
    if (root/JOURNAL).exists():(root/JOURNAL).unlink()
    fsync_directory(root)


def _base_valid(root,doc):
    for relative,info in doc['baseFiles'].items():meta.require(matches(root/relative,info),'base changed during staging','source_conflict')
    if doc['baseManifest'] is not None:return _verify(root,doc['baseManifest'])[2]
    meta.require(not any((root/n).exists() for n in ('manifest.json',STATE,EVIDENCE)),'foreign initial files')
    return dict(integrity='unpublished',coverage='unpublished',references='unrequested',noOp=False)


def _apply(root,doc,check,callback=None):
    _journal(root,doc);check();_stage_files(root,doc)
    stage=root/doc['stage'];target=doc['targetFiles'];base=doc['baseFiles']
    # Check every destination before any install, including unchanged members.
    for relative,info in target.items():
        live=meta.safe_path(root/relative)
        meta.require(matches(live,info) or matches(live,base.get(relative)),f'foreign/missing live target: {relative}','source_conflict')
        if not matches(live,info):meta.require(matches(stage/relative,info),f'missing staged target: {relative}','member_integrity')
    def resolve(relative):return root/relative if matches(root/relative,target[relative]) else stage/relative
    result=_verify(root,doc['targetManifest'],resolve)[2]
    scratch_check(stage,1024*MIB)
    _checkpoint(callback,'preflightComplete',check)
    names=sorted(set(target)-{'manifest.json'})+['manifest.json']
    for relative in names:
        check();live=meta.safe_path(root/relative)
        if matches(live,target[relative]):continue
        meta.require(matches(live,base.get(relative)) and matches(stage/relative,target[relative]),'install state changed','source_conflict')
        if relative=='manifest.json':_checkpoint(callback,'beforeManifest',check)
        live.parent.mkdir(exist_ok=True)
        os.replace(stage/relative,live);fsync_directory(live.parent)
        _checkpoint(callback,'installed:'+relative,check)
    result=_verify(root,doc['targetManifest'])[2]
    _checkpoint(callback,'afterManifest',check)
    receipt=root/('.moex-success-'+doc['operation']+'.json')
    payload=meta.canonical(dict(schema='moex.success.v1',operation=doc['operation'],generationId=doc['targetManifest']['generationId']))
    meta.safe_path(receipt);temporary=meta.safe_path(receipt.with_name('.'+receipt.name+'.tmp'))
    if temporary.exists():
        meta.require(temporary.is_file() and temporary.read_bytes()==payload,'foreign success temporary')
    if receipt.exists():meta.require(receipt.read_bytes()==payload,'foreign success receipt')
    elif temporary.exists():os.replace(temporary,receipt);fsync_directory(root)
    else:write_text_atomic(receipt,payload.decode())
    if temporary.exists():temporary.unlink()
    _checkpoint(callback,'successReceipt',check)
    _cleanup(root,doc,check,callback)
    return result


def finish(root,doc,manifest,check,*,limit,callback=None):
    stage=root/doc['stage']
    manifest_path=stage/'manifest.json'
    raw=meta.canonical(manifest);meta.require(len(raw)<=meta.MAX_JSON,'manifest size limit')
    scratch_check(stage,limit,len(raw)*2+meta.MAX_JSON)
    write_text_atomic(manifest_path,raw.decode())
    target={n:blob(stage/n) if (stage/n).exists() else blob(root/n) for n in _file_names(manifest)}
    prospective={**doc,'phase':'applying','targetManifest':manifest,'targetFiles':target}
    _journal(root,prospective)
    # Same composed verification/preflight is repeated by _apply after durable phase change.
    for n,info in target.items():
        meta.require(matches(root/n,doc['baseFiles'].get(n)),'foreign destination before applying','source_conflict')
    _verify(root,manifest,lambda n:stage/n if (stage/n).exists() else root/n)
    _checkpoint(callback,'targetValidated',check)
    scratch_check(stage,limit,len(meta.canonical(prospective))*2)
    _write_journal(root,prospective,check,callback)
    _checkpoint(callback,'applying',check)
    return _apply(root,prospective,check,callback)


def abort(root,*,_failpoint=None):
    with guarded(root) as (root,check):
        if not pending(root):
            meta.require((root/'manifest.json').is_file(),'unowned/incomplete reservation; use a fresh destination','unowned_reservation')
            result=_verify(root,meta.read_json(root/'manifest.json'))[2];result['noOp']=True;return result
        doc=_load_journal(root)
        meta.require(doc['phase']=='staging','applying cannot be aborted; recover forward','pending_update')
        result=_base_valid(root,doc)
        _cleanup(root,doc,check,_failpoint);result['action']='aborted';return result


def recover(root,*,_failpoint=None):
    with guarded(root) as (root,check):
        if not pending(root):
            meta.require((root/'manifest.json').is_file(),'unowned/incomplete reservation; use a fresh destination','unowned_reservation')
            result=_verify(root,meta.read_json(root/'manifest.json'))[2];result['noOp']=True;return result
        doc=_load_journal(root)
        if not (root/JOURNAL).exists():
            # A fully validated first temporary may be adopted only by this explicit operation.
            os.replace(root/TEMP,root/JOURNAL);fsync_directory(root)
        if doc['phase']=='staging':
            _base_valid(root,doc)
            raise PendingError('Staging has no network resume; abort the owned staging operation.')
        return _apply(root,doc,check,_failpoint)
