"""Literal retained-prefix, readiness, staging, pin and retrieval regressions (offline)."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest
from ._moex_collect_helpers import Clock,T,H,Transport,minute,request
from ._moex_helpers import source,phase,revisions
from .test_moex_collect import authoritative
from data_provider import moex_collect as collect,moex_update as managed,moex_manifest as meta,moex_data as data
from data_provider.errors import DataError

STEP=300000

def read(path):return json.loads(path.read_bytes())
def cal(end):return source(count=0,spans=[phase(T,end)],scope=(T,end))['context']['calendar']
def feed(rows,end):
    value=Transport(rows);value.borders=(T,end-60000);return value

def reseal(root,state):
    raw=meta.canonical(state);(root/managed.STATE).write_bytes(raw)
    manifest=read(root/'manifest.json');manifest['provenance']=[f'{managed.STATE_SCHEMA}:{len(raw)}:{hashlib.sha256(raw).hexdigest()}']
    manifest['generationId']=meta.digest({k:v for k,v in manifest.items() if k!='generationId'})
    (root/'manifest.json').write_bytes(meta.canonical(manifest))

def reseal_evidence(root,change):
    records=list(managed.evidence_lines(root/managed.EVIDENCE));change(records)
    import gzip
    with gzip.GzipFile(filename='',mode='wb',fileobj=(root/managed.EVIDENCE).open('wb'),mtime=0) as writer:
        for record in records:writer.write(meta.canonical(record)+b'\n')
    state=read(root/managed.STATE);state['evidence'].update(managed.blob(root/managed.EVIDENCE));reseal(root,state)


@pytest.mark.parametrize('change',['close','delete','earlier','gap','empty','unchanged','later'])
def test_superseded_unsampled_prefix_still_constrains_fetch(tmp_path,change):
    end=T+65*STEP;stamp=end-STEP;req=request(tmp_path/'input',end=end,calendar=cal(end));root=tmp_path/'pack'
    rows=[minute(T+i*STEP) for i in range(64)]+[minute(stamp+60000,0),minute(stamp+180000,4)]
    collect.collect(req,root,transport=feed(rows,end),clock=Clock(stamp+120000))
    mature=deepcopy(rows)
    if change=='later':mature.append(minute(stamp+240000,2))
    collect.update(req,root,transport=feed(mature,end),clock=Clock(end+180000))
    state=read(root/managed.STATE)['instruments'][0];assert str(stamp) not in state['prefixes']
    records,bodies=managed.read_evidence(root/managed.EVIDENCE)
    assert all(stamp not in [records[i]['details']['bucket'] for i in ac['sources'] if records[i]['role']=='boundary'] for ac in state['acquisitions'])
    before=authoritative(root);receipts=set(root.glob('.moex-success-*'));new=deepcopy(mature)
    if change=='close':new[64]['close']=10
    elif change=='delete':new.pop(64)
    elif change=='earlier':new.insert(64,minute(stamp,0))
    elif change=='gap':new.insert(65,minute(stamp+120000,0))
    elif change=='empty':new=new[:64]
    if change in ('unchanged','later'):
        result=collect.update(req,root,transport=feed(new,end),clock=Clock(end+180000));assert result['noOp']
        assert authoritative(root)==before
    else:
        with pytest.raises(DataError,match='ordered minute facts') as error:collect.update(req,root,transport=feed(new,end),clock=Clock(end+180000))
        assert error.value.error_code=='source_conflict' and authoritative(root)==before and set(root.glob('.moex-success-*'))==receipts
        assert read(root/managed.JOURNAL)['phase']=='staging';managed.abort(root)


@pytest.mark.parametrize('index',[0,64])
@pytest.mark.parametrize('delta',[-1,1])
def test_every_prefix_matches_its_bucket_counts(tmp_path,index,delta):
    end=T+66*STEP;req=request(tmp_path/'input',end=end,calendar=cal(end));root=tmp_path/'pack'
    rows=[minute(T+i*STEP+j*60000) for i in range(66) for j in range(2)]
    transport=Transport(rows);transport.borders=None
    collect.collect(req,root,transport=transport,clock=Clock(end+180000));assert managed.verify(root)['integrity']=='verified'
    state=read(root/managed.STATE);series=state['instruments'][0];ac=series['acquisitions'][0]
    original=ac['diagnostics'][0];expanded=[dict(start=T+i*STEP,end=T+(i+1)*STEP,counts=deepcopy(original['counts'])) for i in range(66)]
    for key in ('observedMinutes','withheldMinutes','eligibleMinutes'):
        expanded[index]['counts'][key]+=delta;expanded[index+1]['counts'][key]-=delta
    ac['diagnostics']=deepcopy(expanded);series['diagnostics']=expanded;before=managed.blob(root/managed.EVIDENCE)
    reseal(root,state);data.inspect_pack(root,verify=True)
    with pytest.raises(DataError,match='prefix/count'):managed.verify(root)
    assert managed.blob(root/managed.EVIDENCE)==before


def test_unfinished_closed_prefix_counts_and_volume(tmp_path):
    req=request(tmp_path/'input',end=T+STEP,calendar=source(count=0,spans=[phase(T,T+STEP,False,'closed')],scope=(T,T+STEP))['context']['calendar']);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport([minute(T,7),minute(T+60000,3)]),clock=Clock(T+120000))
    state=read(root/managed.STATE);series=state['instruments'][0];assert managed.verify(root)['integrity']=='verified'
    assert series['counts']['excludedVolume']==10 and series['counts']['withheldMinutes']==0
    series['counts']['excludedVolume']=11;series['diagnostics'][0]['counts']['excludedVolume']=11
    series['acquisitions'][0]['diagnostics'][0]['counts']['excludedVolume']=11;reseal(root,state)
    with pytest.raises(DataError,match='prefix/count'):managed.verify(root)


@pytest.mark.parametrize('notice,expected',[(None,'incomplete'),(120000,'complete'),(120001,'incomplete'),(180000,'incomplete')])
def test_reference_clock_uses_observed_cutoff(tmp_path,notice,expected):
    changes=[] if notice is None else [(T+notice,True,[phase(T,T+STEP,False,'closed')])]
    calendar=revisions(source(count=0,scope=(T,T+STEP)),[(T-1,True,[phase(T,T+STEP)])]+changes)['context']['calendar']
    req=request(tmp_path/'input',end=T+STEP,calendar=calendar,daily=True);root=tmp_path/'pack';transport=Transport([minute(T,7)]);transport.daily=False
    result=collect.collect(req,root,transport=transport,clock=Clock(T+120000))
    assert result['references']==expected and managed.verify(root)['references']==expected
    if notice!=120000:assert result['coverage']=='incomplete'


@pytest.mark.parametrize('daily',[False,True])
def test_only_actual_eligible_prefix_minutes_need_daily_rows(tmp_path,daily):
    calendar=source(count=0,spans=[phase(T,T+120000,False,'closed'),phase(T+120000,T+STEP)],scope=(T,T+STEP))['context']['calendar']
    req=request(tmp_path/'input',end=T+STEP,calendar=calendar,daily=daily);root=tmp_path/'pack';transport=Transport([minute(T,7)]);transport.daily=False
    result=collect.collect(req,root,transport=transport,clock=Clock(T+120000))
    assert result['references']=='complete'
    if not daily:assert read(root/managed.STATE)['instruments'][0]['dailyRows']=={}
    assert managed.verify(root)['references']==result['references'] and result['coverage']=='incomplete'


def test_unfetched_prefix_keeps_its_original_clock(tmp_path):
    end=T+21*collect.DAY
    calendar=revisions(source(count=0,scope=(T,end)),[(T-1,True,[phase(T,end)]),(T+180000,True,[phase(T,T+STEP,False,'closed'),phase(T+STEP,end)])])['context']['calendar']
    req=request(tmp_path/'input',end=end-collect.DAY,calendar=calendar,daily=True);root=tmp_path/'pack'
    transport=Transport([minute(T,7)]);transport.borders=None;transport.daily=False
    result=collect.collect(req,root,transport=transport,clock=Clock(T+120000));assert result['references']=='incomplete'
    prefix=read(root/managed.STATE)['instruments'][0]['prefixes'][str(T)]
    req=request(tmp_path/'input',end=end,calendar=calendar,daily=True)
    result=collect.update(req,root,transport=transport,clock=Clock(end+180000))
    assert result['references']=='incomplete' and managed.verify(root)['references']=='incomplete'
    assert read(root/managed.STATE)['instruments'][0]['prefixes'][str(T)]==prefix


@pytest.mark.parametrize('mode',['initial','changed','noop'])
@pytest.mark.parametrize('point',['seriesStaged','completionFlushed','phaseTemporary'])
@pytest.mark.parametrize('directory',[False,True])
def test_foreign_stage_refuses_before_applying(tmp_path,mode,point,directory):
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack';before={};receipts=set()
    if mode!='initial':
        collect.collect(req,root,transport=Transport([minute(T,7)]),clock=Clock());before=authoritative(root);receipts=set(root.glob('.moex-success-*'))
    if mode=='changed':req=request(tmp_path/'input',end=T+2*STEP)
    markers=[]
    def inject(name):
        if name==point:
            marker=next(root.glob('.moex-stage-*'))/'owner-note'
            if directory:marker.mkdir()
            else:marker.write_text('test-owned foreign marker')
            markers.append(marker)
    operation=collect.collect if mode=='initial' else collect.update
    with pytest.raises(DataError,match='foreign/unowned stage residue') as error:operation(req,root,transport=Transport([minute(T,7)]),clock=Clock(),_failpoint=inject)
    assert error.value.error_code=='unsafe_path' and read(root/managed.JOURNAL)['phase']=='staging' and markers[0].exists()
    assert set(root.glob('.moex-success-*'))==receipts
    if before:assert authoritative(root)==before
    else:assert not (root/'manifest.json').exists() and not (root/'prices').exists()
    with pytest.raises(DataError,match='foreign/unowned'):managed.abort(root)
    if directory:markers[0].rmdir()
    else:markers[0].unlink()
    managed.abort(root)
    if before:assert authoritative(root)==before and managed.verify(root)['integrity']=='verified'
    else:assert not managed.pending(root)


@pytest.mark.parametrize('duplicate',[False,True])
@pytest.mark.parametrize('delta',[-1,0])
def test_distinct_fixed_pin_reservation(tmp_path,duplicate,delta,monkeypatch):
    req=request(tmp_path/'input',end=T+STEP);config=read(req);root=tmp_path/'pack'
    notice=req.parent/'notice.txt';notice.write_bytes(b'z'*8192)
    for row in config['evidencePolicy']['calendarEvidence']:row['sha256']=hashlib.sha256(notice.read_bytes()).hexdigest()
    if duplicate:
        (req.parent/'same.txt').write_bytes(notice.read_bytes());config['evidencePolicy']['calendarEvidence'][1]['path']='same.txt'
    cap=12000
    for _ in range(10):
        config['limits']['maxScratchBytes']=cap;req.write_bytes(meta.canonical(config))
        parsed,entries,local,pins=collect.request_file(req,root)
        ids=sorted(meta.dated_id(dict(venue='MOEX',engine='futures',market='forts',board='RFUD',**{k:e[k] for k in ('secId','listing','maturity')})) for e in entries)
        policy=dict(transport=config['transport'],limits=config['limits'],omissionAssumption='providerRelativeSparse')
        distinct={v['sha256']:v['bytes'] for v in pins.values()}
        bound=len(meta.canonical(managed.journal_plan(root,None,{},ids,sorted(distinct),policy)))+18+sum(distinct.values())
        if cap==bound+delta:break
        cap=bound+delta
    else:raise AssertionError('reservation did not converge')
    class Stop(Exception):pass
    def stop(name):
        if name=='stageCreated':raise Stop()
    def forbidden(*args):raise AssertionError('request before fixed admission')
    if delta<0:
        with pytest.raises(DataError,match='reservation') as error:collect.collect(req,root,transport=forbidden,clock=Clock(),_failpoint=stop)
        assert error.value.error_code=='resource_limit' and not root.exists()
    else:
        with pytest.raises(Stop):collect.collect(req,root,transport=forbidden,clock=Clock(),_failpoint=stop)
        assert read(root/managed.JOURNAL)['phase']=='staging';managed.abort(root)


def test_pin_change_after_admission_is_refused(tmp_path):
    req=request(tmp_path/'input');root=tmp_path/'pack';calls=[]
    def mutate(name):
        if name=='stageCreated':(req.parent/'notice.txt').write_bytes(b'changed admitted pin')
    with pytest.raises(DataError,match='input changed before staging'):
        collect.collect(req,root,transport=lambda *args:calls.append(args),clock=Clock(),_failpoint=mutate)
    assert not calls and read(root/managed.JOURNAL)['phase']=='staging' and not (root/'manifest.json').exists()
    managed.abort(root)


def siblings(tmp_path):
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport([minute(T,7)]),clock=Clock())
    config=read(req);config['instruments'].append(dict(config['instruments'][0],secId='SiM0'));req.write_bytes(meta.canonical(config))
    first,second=Transport([minute(T,7)]),Transport([minute(T,3)]);second.card['secId']='SiM0'
    collect.update(req,root,transport=lambda url,*a:(second if 'SiM0' in url else first)(url,*a),clock=Clock())
    assert managed.verify(root)['integrity']=='verified'
    state=read(root/managed.STATE);opid=next(s for s in state['instruments'] if s['card']['secId']=='SiM0')['acquisitions'][0]['operation']
    records,_=managed.read_evidence(root/managed.EVIDENCE)
    ident=next(i for i,r in records.items() if i.split(':')[1]==opid and r['role']=='card' and r['details']['secId']=='SiH0')
    assert all(ident not in ac['sources'] for s in state['instruments'] for ac in s['acquisitions'])
    return root,state,ident,records[ident]


@pytest.mark.parametrize('kind',['digest','missingOperation','missingAttempt','conflictingDuplicate','identicalDuplicate'])
def test_receipt_only_recheck_is_bound_without_new_history_authority(tmp_path,kind):
    root,state,ident,record=siblings(tmp_path);opid=ident.split(':')[1]
    if kind=='digest':
        next(r for r in state['operations'][opid]['attempts'] if r['attempt']==record['receipt']['attempt'])['sha256']='1'*64;reseal(root,state)
    else:
        def change(records):
            value=next(r for r in records if r.get('id')==ident)
            if kind=='missingOperation':value['id']='source:'+'f'*32+':999999'
            elif kind=='missingAttempt':value['receipt']['attempt']=15000
            else:
                duplicate=deepcopy(value);duplicate['id']='source:'+opid+':999999'
                if kind=='conflictingDuplicate':duplicate['receipt']['retrievedAt']+=1
                records.append(duplicate)
        reseal_evidence(root,change)
    data.inspect_pack(root,verify=True)
    if kind=='identicalDuplicate':assert managed.verify(root)['integrity']=='verified'
    else:
        with pytest.raises(DataError,match='source/operation attempt relationship'):managed.verify(root)


def test_unreferenced_boundary_does_not_replace_acquisition_sample(tmp_path):
    import base64
    root,state,ident,_=siblings(tmp_path);opid=ident.split(':')[1]
    sources,bodies=managed.read_evidence(root/managed.EVIDENCE)
    referenced={i for s in state['instruments'] for ac in s['acquisitions'] for i in ac['sources']}
    ident=next(i for i,r in sources.items() if i.split(':')[1]==opid and r['role']=='boundary' and i not in referenced)
    minutes=json.loads(bodies[sources[ident]['body']]);minutes[0][4]={'decimal':'10'}
    raw=meta.canonical(minutes);digest=hashlib.sha256(raw).hexdigest()
    def change(records):
        index=next(i for i,r in enumerate(records) if r.get('id')==ident);records[index]['body']=digest
        records[index:index]=[dict(type='body',sha256=digest,bytes=len(raw),chunks=1),dict(type='chunk',sha256=digest,index=0,data=base64.b64encode(raw).decode())]
    reseal_evidence(root,change)
    assert managed.verify(root)['integrity']=='verified'


def test_successful_retrieval_can_be_referenced_by_two_ranges(tmp_path):
    end=T+21*collect.DAY;req=request(tmp_path/'input',start=T+collect.DAY,end=end-collect.DAY,calendar=cal(end));root=tmp_path/'pack'
    transport=feed([minute(T+10*collect.DAY,7)],end)
    collect.collect(req,root,transport=transport,clock=Clock(end+180000))
    req=request(tmp_path/'input',start=T,end=end,calendar=cal(end))
    collect.update(req,root,transport=transport,clock=Clock(end+180000))
    state=read(root/managed.STATE);acquisitions=state['instruments'][0]['acquisitions'];assert len(acquisitions)==3
    common=set(acquisitions[-1]['sources']) & set(acquisitions[-2]['sources'])
    records,_=managed.read_evidence(root/managed.EVIDENCE)
    assert {records[i]['role'] for i in common}=={'card','borders','calendar'}
    assert managed.verify(root)['integrity']=='verified'
