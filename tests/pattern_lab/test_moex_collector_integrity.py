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


def quoted(stamp,price,volume):
    return dict(minute(stamp,volume),open=price,high=price,low=price,close=price)


@pytest.mark.parametrize('index',[0,64])
@pytest.mark.parametrize('prefix_kind',['positive','zero','last4'])
def test_retained_positive_prefix_after_maturation(tmp_path,index,prefix_kind):
    from .test_moex_collector_followup import reseal_prices
    end=T+65*STEP;stamp=T+index*STEP
    rows=[minute(T+i*STEP) for i in range(65) if i!=index]
    prefix=[quoted(stamp,101,0),quoted(stamp+(4 if prefix_kind=='last4' else 2)*60000,120,int(prefix_kind!='zero'))]
    rows=sorted(rows+prefix,key=lambda r:r['begin'])
    req=request(tmp_path/'input',end=end,calendar=cal(end));root=tmp_path/'pack'
    first=feed(rows,end);first.borders=None  # Withhold the whole range; exact prefix evidence remains.
    collect.collect(req,root,transport=first,clock=Clock(end+H))
    mature=deepcopy(rows)
    if prefix_kind!='last4':mature=sorted(mature+[quoted(stamp+240000,130,0)],key=lambda r:r['begin'])
    collect.update(req,root,transport=feed(mature,end),clock=Clock(end+H))
    series=read(root/managed.STATE)['instruments'][0]
    assert str(stamp) not in series['prefixes'] and managed.verify(root)['integrity']=='verified'
    records,_=managed.read_evidence(root/managed.EVIDENCE)
    if index==64:
        assert all(stamp not in [records[i]['details']['bucket'] for i in ac['sources'] if records[i]['role']=='boundary'] for ac in series['acquisitions'])
    def corrupt(frame):
        mask=frame.timestamp==stamp
        if prefix_kind=='positive':frame.loc[mask,list(data.POSITIVE_PRICES)]=119.
        elif prefix_kind=='zero':
            frame.loc[mask,'volumeContracts']=1
            frame.loc[mask,list(data.POSITIVE_PRICES)]=120.
            frame.loc[mask,list(data.POSITIVE_OFFSETS)]=2
        else:
            # Growth after observed offset four is impossible even with the
            # original plausible OHLC and a single declared positive minute.
            frame.loc[mask,'volumeContracts']=2
    reseal_prices(root,corrupt)
    data.inspect_pack(root,verify=True)
    with pytest.raises(DataError,match='positive prefix|sample/physical'):managed.verify(root)


@pytest.mark.parametrize('first_volume',[0,1])
def test_positive_prefix_growing_append_and_refetch_conflict(tmp_path,first_volume):
    stamp=T+64*STEP;end=stamp+STEP;req=request(tmp_path/'input',end=end,calendar=cal(end));root=tmp_path/'pack'
    rows=[minute(T+i*STEP) for i in range(64)]+[quoted(stamp,101,0),quoted(stamp+120000,120,first_volume)]
    collect.collect(req,root,transport=feed(rows,end),clock=Clock(stamp+120000))
    mature=rows+[quoted(stamp+240000,130,1)]
    collect.update(req,root,transport=feed(mature,end),clock=Clock(end+180000))
    assert managed.verify(root)['integrity']=='verified'
    broken=deepcopy(mature);broken[65].update(open=119,high=119,low=119,close=119)
    with pytest.raises(DataError,match='ordered minute facts'):
        collect.update(req,root,transport=feed(broken,end),clock=Clock(end+180000))
    managed.abort(root)


def test_all_zero_managed_noop_and_interrupted_recovery(tmp_path):
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack';rows=[quoted(T,101,0),quoted(T+120000,120,0)]
    collect.collect(req,root,transport=Transport(rows),clock=Clock())
    before=authoritative(root)
    assert collect.update(req,root,transport=Transport(rows),clock=Clock())['noOp']
    assert authoritative(root)==before
    frame=data.read_prices(root/read(root/'manifest.json')['instruments'][0]['prices'])
    assert all(v is None for v in frame.loc[0,list(data.POSITIVE)])
    class Interrupted(Exception):pass
    def stop(name):
        if name=='applying':raise Interrupted()
    with pytest.raises(Interrupted):collect.update(req,root,transport=Transport(rows),clock=Clock(),_failpoint=stop)
    assert managed.recover(root)['noOp'] and authoritative(root)==before
    assert managed.verify(root)['integrity']=='verified'


def test_same_observations_changed_positive_overlap_refuses(tmp_path):
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack'
    rows=[quoted(T,100,0),quoted(T+60000,105,1),quoted(T+120000,110,0),quoted(T+240000,120,0)]
    collect.collect(req,root,transport=Transport(rows),clock=Clock())
    changed=deepcopy(rows);changed[1]['volume']=0;changed[2]['volume']=1
    with pytest.raises(DataError,match='minute facts|physical overlap'):
        collect.update(req,root,transport=Transport(changed),clock=Clock())
    managed.abort(root)


@pytest.mark.parametrize('artifact',['market','state','binding','journal','temporary'])
def test_legacy_v2_refusal_preserves_bytes_and_membership(tmp_path,artifact):
    from ._moex_helpers import published
    req=request(tmp_path/'input');root,_=published(tmp_path/'pack')
    manifest=read(root/'manifest.json')
    if artifact=='market':manifest['schema']='merlin.moex-market-pack.v2'
    elif artifact=='state':(root/managed.STATE).write_bytes(meta.canonical(dict(schema='moex.collection.v2')))
    elif artifact=='binding':manifest['provenance']=['moex.collection.v2:1:'+'0'*64]
    else:(root/(managed.JOURNAL if artifact=='journal' else managed.TEMP)).write_bytes(meta.canonical(dict(schema='moex.update.v2')))
    (root/'manifest.json').write_bytes(meta.canonical(manifest));(root/'.pack-lock').unlink()
    def snapshot():return {p.relative_to(root).as_posix():p.read_bytes() if p.is_file() else None for p in root.rglob('*')}
    before=snapshot()
    operations=[lambda:managed.verify(root),lambda:managed.recover(root),lambda:managed.abort(root),
        lambda:collect.update(req,root,transport=lambda *a:pytest.fail('network on legacy'),clock=Clock())]
    if artifact=='market':operations.extend([lambda:data.inspect_pack(root),lambda:data.load_slice(root,manifest['instruments'][0]['instrumentId'],start=T,end=T+H)])
    for operation in operations:
        with pytest.raises(DataError) as error:operation()
        assert error.value.error_code=='unsupported_format' and snapshot()==before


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


def reference_transfer(tmp_path,present,daily=True):
    from urllib.parse import parse_qs,urlsplit
    end=T+STEP;switch=T+180000
    def day(first,second):
        return revisions(source(count=0,scope=None,complete=False),
            [(T-1,False,[first]),(switch,False,[second])])['context']['calendar']
    earlier=phase(T,end);later=phase(end,end+STEP)
    calendar=day(earlier,later);other=day(later,earlier)['dates'][0]
    other['tradingDate']='2020-01-02';calendar['dates'].append(other)
    req=request(tmp_path/'input',end=end,calendar=calendar,daily=daily)
    venue=Transport([minute(T,7)])
    def transport(url,*args):
        uri=urlsplit(url)
        if '/history/' in uri.path:venue.daily=parse_qs(uri.query)['from'][0] in present
        return venue(url,*args)
    return req,transport,switch


@pytest.mark.parametrize('present',[(),('2020-01-01',),('2020-01-02',),('2020-01-01','2020-01-02')])
@pytest.mark.parametrize('offset',[0,1])
def test_required_date_transfer_is_meaningful_before_noop(tmp_path,present,offset):
    req,transport,switch=reference_transfer(tmp_path,present);root=tmp_path/'pack'
    initial=collect.collect(req,root,transport=transport,clock=Clock(T+120000));before=authoritative(root)
    unchanged=collect.update(req,root,transport=transport,clock=Clock(switch-1))
    assert unchanged['noOp'] and authoritative(root)==before
    assert initial['references']==unchanged['references']==('complete' if '2020-01-01' in present else 'incomplete')
    updated=collect.update(req,root,transport=transport,clock=Clock(switch+offset))
    fresh=collect.collect(req,tmp_path/'fresh',transport=transport,clock=Clock(switch+offset))
    assert not updated['noOp'] and updated['generationId']!=initial['generationId']
    assert updated['references']==fresh['references']==managed.verify(root)['references']==('complete' if '2020-01-02' in present else 'incomplete')
    assert updated['coverage']==fresh['coverage']=='incomplete'
    saved=read(root/managed.STATE)['instruments'][0]
    assert saved['acquisitions'][-1]['frozenNow']==switch+offset
    before=authoritative(root);again=collect.update(req,root,transport=transport,clock=Clock(switch+offset+1))
    assert again['noOp'] and authoritative(root)==before


def test_disabled_history_still_persists_required_date_change(tmp_path):
    req,transport,switch=reference_transfer(tmp_path,(),daily=False);root=tmp_path/'pack'
    collect.collect(req,root,transport=transport,clock=Clock(T+120000))
    result=collect.update(req,root,transport=transport,clock=Clock(switch))
    assert not result['noOp'] and result['references']=='complete'
    assert read(root/managed.STATE)['instruments'][0]['dailyRows']=={}
    assert managed.verify(root)['references']=='complete'
    assert collect.update(req,root,transport=transport,clock=Clock(switch+1))['noOp']


def test_reference_change_failure_preserves_base_before_commit(tmp_path):
    req,transport,switch=reference_transfer(tmp_path,('2020-01-01',));root=tmp_path/'pack'
    collect.collect(req,root,transport=transport,clock=Clock(T+120000));before=authoritative(root);receipts=set(root.glob('.moex-success-*'))
    class Stop(Exception):pass
    def fail(name):
        if name=='phaseTemporary':raise Stop()
    with pytest.raises(Stop):collect.update(req,root,transport=transport,clock=Clock(switch),_failpoint=fail)
    assert read(root/managed.JOURNAL)['phase']=='staging' and authoritative(root)==before and set(root.glob('.moex-success-*'))==receipts
    managed.abort(root);assert managed.verify(root)['references']=='complete'


@pytest.mark.parametrize('kind',['failed','retry','flagInt','statusFloat','attemptFloat','clockFloat','queryFloat','queryBool','queryList','urlList','pathList','retryList'])
def test_receipt_only_success_requires_exact_supported_types(tmp_path,kind):
    root,state,ident,record=siblings(tmp_path);opid=ident.split(':')[1]
    if kind in ('failed','retry'):
        next(r for r in state['operations'][opid]['attempts'] if r['attempt']==record['receipt']['attempt'])['retry']=kind
        reseal(root,state)
    # Card receipts have a string query; use an unreferenced candle receipt for
    # numeric query aliases so its recorded URL remains equal after stringifying.
    if kind in ('queryFloat','queryBool'):
        records,_=managed.read_evidence(root/managed.EVIDENCE)
        referenced={i for s in state['instruments'] for ac in s['acquisitions'] for i in ac['sources']}
        ident=next(i for i,r in records.items() if i.split(':')[1]==opid and i not in referenced and r['role']=='candles' and r['receipt']['query']['start']==0)
    def mutate(records):
        receipt=next(r for r in records if r.get('id')==ident)['receipt']
        if kind in ('failed','retry'):receipt['retry']=kind
        elif kind=='flagInt':receipt['errorTruncated']=0
        elif kind=='statusFloat':receipt['status']=200.0
        elif kind=='attemptFloat':receipt['attempt']=float(receipt['attempt'])
        elif kind=='clockFloat':receipt['retrievedAt']=float(receipt['retrievedAt'])
        elif kind=='queryFloat':receipt['query']['start']=0.0
        elif kind=='queryBool':receipt['query']['start']=False
        elif kind=='queryList':receipt['query']=[]
        elif kind=='urlList':receipt['url']=[]
        elif kind=='pathList':receipt['path']=[]
        else:receipt['retry']=[]
    reseal_evidence(root,mutate)
    with pytest.raises(DataError,match='receipt|attempt|retrieval clock'):managed.verify(root)


def pin_snapshot_probe(tmp_path,monkeypatch,mode,change,duplicate=False):
    """Observe actual bounded input read and staged bytes, not a hash-call count."""
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack';before={};receipts=set()
    if mode=='update':
        collect.collect(req,root,transport=Transport([minute(T,7)]),clock=Clock());before=authoritative(root);receipts=set(root.glob('.moex-success-*'))
    config=read(req);notice=(req.parent/'notice.txt').resolve();original=notice.read_bytes()
    if duplicate:
        other=req.parent/'same.txt';other.write_bytes(original);config['evidencePolicy']['calendarEvidence'][1]['path']='same.txt';req.write_bytes(meta.canonical(config));notice=other.resolve()
    digest=hashlib.sha256(original).hexdigest();active=False;reads=[];staged=[]
    original_open=Path.open
    class ReadOnce:
        def __init__(self,stream):self.stream=stream
        def __enter__(self):return self
        def __exit__(self,*args):self.stream.close()
        def read(self,size=-1):
            assert size==len(original)+1,'staging read must be admitted length plus overflow probe'
            raw=self.stream.read(size);reads.append(dict(requested=size,returned=len(raw)))
            if change=='after':
                # Close the input first: an ordinary caller can now save it.
                self.stream.close()
                with original_open(notice,'wb') as out:out.write(b'z'*len(original))
            return raw
    def open_spy(path,*args,**kwargs):
        stream=original_open(path,*args,**kwargs)
        return ReadOnce(stream) if active and path.resolve()==notice and (args[0] if args else kwargs.get('mode','r'))=='rb' else stream
    def checkpoint(name):
        nonlocal active
        if name=='stageCreated':
            if change in ('same','short','oversized'):
                replacement=b'z'*(len(original) if change=='same' else len(original)-1 if change=='short' else 1024*1024)
                with original_open(notice,'wb') as out:out.write(replacement)
            active=True
        elif name=='seriesStaged':
            path=next(root.glob('.moex-stage-*'))/'pins'/digest
            staged.append(path.read_bytes());assert staged[-1]==original
            assert len(list(path.parent.glob(digest)))==1
    venue=Transport([minute(T,7)]);operation=collect.collect if mode=='initial' else collect.update
    monkeypatch.setattr(Path,'open',open_spy)
    if change in ('same','short','oversized'):
        with pytest.raises(DataError,match='input changed before staging'):operation(req,root,transport=venue,clock=Clock(),_failpoint=checkpoint)
        assert not venue.calls and reads and not staged
        assert read(root/managed.JOURNAL)['phase']=='staging'
        assert set(root.glob('.moex-success-*'))==receipts
        if before:assert authoritative(root)==before
        else:assert not (root/'manifest.json').exists() and not (root/'prices').exists()
        pin=next(root.glob('.moex-stage-*'))/'pins'/digest
        assert (pin.read_bytes()==original) if duplicate else not pin.exists()
        managed.abort(root)
        if mode=='update':assert managed.verify(root)['integrity']=='verified'
    else:
        result=operation(req,root,transport=venue,clock=Clock(),_failpoint=checkpoint)
        assert staged==[original] and result['integrity']=='verified' and managed.verify(root)['integrity']=='verified'
        if mode=='update':assert result['noOp'] and authoritative(root)==before
        if mode=='initial':
            records,bodies=managed.read_evidence(root/managed.EVIDENCE)
            assert any(r['role']=='local' and bodies[r['body']]==original for r in records.values())
    assert len(reads)==1
    return dict(mode=mode,change=change,duplicate=duplicate,reads=reads,stagedMatches=bool(staged),oldBytesPreserved=not before or authoritative(root)==before)


@pytest.mark.parametrize('mode',['initial','update'])
@pytest.mark.parametrize('change',['same','short','oversized','after','unchanged'])
@pytest.mark.parametrize('duplicate',[False,True])
def test_staged_pin_is_the_same_bounded_validated_snapshot(tmp_path,monkeypatch,mode,change,duplicate):
    pin_snapshot_probe(tmp_path,monkeypatch,mode,change,duplicate)


def calendar_supplier_probe():
    """Count actual expanded supplier lifetimes; small fixture, not peak RAM proof."""
    import weakref
    import pandas as pd
    living=[];resolved=[];peaks=[]
    class Expanded(dict):pass
    calendars={}
    for ident,day in [('a','2020-01-01'),('b','2020-01-02'),('c','2020-01-03'),('unused','2020-01-04')]:
        value=cal(T+4*STEP);value['dates'][0]['tradingDate']=day;calendars[ident]=meta.canonical(value)
    def resolve(ident):
        assert not any(ref() is not None for ref in living),'previous expanded supplier retained'
        value=Expanded(json.loads(calendars[ident]));living.append(weakref.ref(value));resolved.append(ident)
        peaks.append(sum(ref() is not None for ref in living));return value
    acquisitions=[dict(start=T,end=T+3*STEP,calendarSource='unused',frozenNow=T+60000),
        dict(start=T,end=T+2*STEP,calendarSource='a',frozenNow=T+60000),
        dict(start=T+2*STEP,end=T+3*STEP,calendarSource='b',frozenNow=T+2*STEP+60000)]
    prefixes={str(T+i*STEP):[[T+i*STEP,10,11,9,10,1]] for i in range(3)}
    frame=pd.DataFrame({'tradingDate':['2020-01-05']})
    dates=collect.reference_dates(frame,prefixes,acquisitions,resolve)
    assert dates=={'2020-01-01','2020-01-02','2020-01-05'} and resolved==['a','b']
    other=collect.reference_dates(frame,{str(T):prefixes[str(T)]},[dict(start=T,end=T+STEP,calendarSource='c',frozenNow=T+60000)],resolve)
    assert other=={'2020-01-03','2020-01-05'} and resolved==['a','b','c']
    assert not any(ref() is not None for ref in living)
    return dict(resolved=resolved,maximumLiveExpandedSuppliers=max(peaks),firstDates=sorted(dates),secondDates=sorted(other),unusedExpanded=False)


def test_reference_supplier_expansion_is_on_demand_and_released():
    calendar_supplier_probe()


def zero_prefix_probe(tmp_path,monkeypatch):
    root,state,_,_=siblings(tmp_path);assert len(state['instruments'])==2 and all(not s['prefixes'] for s in state['instruments'])
    records,bodies=managed.read_evidence(root/managed.EVIDENCE)
    historical={bodies[records[ac['calendarSource']]['body']] for s in state['instruments'] for ac in s['acquisitions']}
    decode=json.loads;verify=managed._verify;reference=collect.reference_dates;depth=0;expanded=[];calls=[]
    def verifying(*args,**kwargs):
        nonlocal depth
        depth+=1
        try:return verify(*args,**kwargs)
        finally:depth-=1
    def decoding(raw,*args,**kwargs):
        if type(raw) is bytes and raw in historical and not depth:expanded.append(len(raw))
        return decode(raw,*args,**kwargs)
    def calculating(frame,prefixes,acquisitions,resolve):
        calls.append(dict(verifier=bool(depth),prefixes=len(prefixes)))
        return reference(frame,prefixes,acquisitions,resolve)
    monkeypatch.setattr(managed,'_verify',verifying);monkeypatch.setattr(json,'loads',decoding);monkeypatch.setattr(collect,'reference_dates',calculating)
    first,second=Transport([minute(T,7)]),Transport([minute(T,3)]);second.card['secId']='SiM0'
    result=collect.update(tmp_path/'input/request.json',root,transport=lambda url,*a:(second if 'SiM0' in url else first)(url,*a),clock=Clock())
    assert result['noOp'] and managed.verify(root)['integrity']=='verified' and not expanded
    assert any(not r['verifier'] for r in calls) and any(r['verifier'] for r in calls)
    return dict(series=2,currentPrefixes=0,extraHistoricalDecodes=len(expanded),helperCalls=calls,noOp=result['noOp'])


def test_zero_prefix_update_has_no_eager_historical_calendar_expansion(tmp_path,monkeypatch):
    zero_prefix_probe(tmp_path,monkeypatch)


def test_unfetched_prefix_suppliers_survive_changed_sibling_and_release(tmp_path,monkeypatch):
    import weakref
    end=T+21*collect.DAY;tail=end-STEP
    calendar=cal(end);first=calendar['dates'][0]
    first['revisions'][0]['components']=[phase(T,T+STEP)]
    second=deepcopy(first);second['tradingDate']='2020-01-02';second['revisions'][0]['components']=[phase(tail,end)]
    # Use incomplete date scopes: the intervals are owned but intervening time
    # is intentionally unresolved rather than closed-empty history.
    for day in (first,second):
        day['revisions'][0]['dateScope']=None;day['revisions'][0]['complete']=False
    calendar['dates']=[first,second]
    req=request(tmp_path/'input',end=end,calendar=calendar);root=tmp_path/'pack'
    rows=[minute(T,7),minute(tail,3)];venue=Transport(rows);venue.borders=None
    collect.collect(req,root,transport=venue,clock=Clock(T+120000))
    for offset in (60000,120000):
        rows.append(minute(tail+offset,0));venue=Transport(rows);venue.borders=None
        result=collect.update(req,root,transport=venue,clock=Clock(end-60000));assert not result['noOp']
    saved=read(root/managed.STATE)['instruments'][0];assert len(saved['acquisitions'])==3
    initial,middle,last=[a['calendarSource'] for a in saved['acquisitions']]
    real=collect.reference_dates;observations=[];living=[]
    class Expanded(dict):pass
    def inspect(frame,prefixes,acquisitions,resolve):
        resolved=[]
        def supplier(ident):
            assert not any(ref() is not None for ref in living)
            value=Expanded(resolve(ident));living.append(weakref.ref(value));resolved.append(ident);return value
        dates=real(frame,prefixes,acquisitions,supplier)
        assert not any(ref() is not None for ref in living)
        observations.append(dict(resolved=resolved,dates=dates,prefixes=set(prefixes)))
        return dates
    monkeypatch.setattr(collect,'reference_dates',inspect)
    config=read(req);config['instruments'].append(dict(config['instruments'][0],secId='SiM0'));req.write_bytes(meta.canonical(config))
    sibling=Transport([minute(T,5)]);sibling.card['secId']='SiM0';sibling.borders=None
    result=collect.update(req,root,transport=lambda url,*a:(sibling if 'SiM0' in url else venue)(url,*a),clock=Clock(end-60000))
    assert not result['noOp'] and managed.verify(root)['integrity']=='verified'
    current=next(s for s in read(root/managed.STATE)['instruments'] if s['card']['secId']=='SiH0')
    assert current==saved # Sibling changed; first series remained a true no-op.
    retained=[r for r in observations if initial in r['resolved'] and last in r['resolved']]
    assert retained and all(r['dates']=={'2020-01-01','2020-01-02'} and middle not in r['resolved'] and len(r['resolved'])==2 for r in retained)


@pytest.mark.parametrize('mode',['initial','update'])
@pytest.mark.parametrize('spelling',['notice.txt','./notice.txt'])
@pytest.mark.parametrize('interleaved',[False,True])
def test_one_resolved_input_cannot_admit_conflicting_snapshots(tmp_path,monkeypatch,mode,spelling,interleaved):
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack'
    if mode=='update':collect.collect(req,root,transport=Transport([minute(T)]),clock=Clock())
    before=authoritative(root) if mode=='update' else None;receipts=set(root.glob('.moex-success-*'))
    pin=req.parent/'notice.txt';first=pin.read_bytes();second=b'revised synthetic notice';config=read(req)
    for row in config['evidencePolicy']['calendarEvidence'][1:]:row.update(path=spelling,sha256=hashlib.sha256(second).hexdigest())
    req.write_bytes(meta.canonical(config));original=managed.blob;observed=[];checkpoints=[]
    def observe(path):
        value=original(path)
        if Path(path).resolve()==pin.resolve():
            observed.append(value['sha256'])
            if interleaved and len(observed)==1:pin.write_bytes(second)
        return value
    def checkpoint(name):
        checkpoints.append(name)
        if name=='stageCreated':pin.write_bytes(first)
    monkeypatch.setattr(managed,'blob',observe);venue=Transport([minute(T)])
    with pytest.raises(DataError,match='conflicting declarations|input hash mismatch') as error:
        (collect.collect if mode=='initial' else collect.update)(req,root,transport=venue,clock=Clock(),_failpoint=checkpoint)
    assert error.value.error_code=='invalid_moex' and not venue.calls and not checkpoints
    if interleaved:assert observed==[hashlib.sha256(first).hexdigest(),hashlib.sha256(second).hexdigest()]
    assert set(root.glob('.moex-success-*'))==receipts
    if mode=='initial':assert not root.exists()
    else:assert authoritative(root)==before and not managed.pending(root) and managed.verify(root)['integrity']=='verified'


@pytest.mark.parametrize('distinct',[False,True])
def test_consistent_named_pins_preserve_each_declared_digest(tmp_path,distinct):
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack';config=read(req)
    if distinct:
        (req.parent/'same.txt').write_bytes((req.parent/'notice.txt').read_bytes())
        config['evidencePolicy']['calendarEvidence'][1]['path']='same.txt';req.write_bytes(meta.canonical(config))
    expected={r['id']:r['sha256'] for r in config['evidencePolicy']['calendarEvidence']};staged=[]
    def inspect(name):
        if name=='seriesStaged':staged.extend(p.name for p in (next(root.glob('.moex-stage-*'))/'pins').iterdir())
    result=collect.collect(req,root,transport=Transport([minute(T)]),clock=Clock(),_failpoint=inspect)
    records,bodies=managed.read_evidence(root/managed.EVIDENCE)
    actual={r['details']['name']:hashlib.sha256(bodies[r['body']]).hexdigest() for r in records.values() if r['role']=='local'}
    assert actual==expected and staged.count(next(iter(expected.values())))==1
    assert result['integrity']==managed.verify(root)['integrity']=='verified'


ATTEMPT_MUTATIONS=['rowList','rowNull','missingNumber','extraKey','urlList','urlNull','pathList','queryList','queryNull',
    'queryValueList','queryBool','badUrl','badQuery','attemptBool','attemptFloat','clockBool','wireFloat','statusBool',
    'digestList','digestUpper','digestShort','digestNull','errorList','outcomeList','truncatedInt']


def malformed_attempt(row,kind):
    if kind=='rowList':return []
    if kind=='rowNull':return None
    if kind=='missingNumber':del row['attempt']
    elif kind=='extraKey':row['extra']=1
    else:
        fields={'urlList':('url',[]),'urlNull':('url',None),'pathList':('path',[]),'queryList':('query',[]),'queryNull':('query',None),
            'queryValueList':('query',{'iss.meta':[]}),'queryBool':('query',{'iss.meta':False}),
            'badUrl':('url','http://[invalid/iss/card.json'),'badQuery':('url',row['url'].split('?')[0]+'?missing_equality'),
            'attemptBool':('attempt',True),'attemptFloat':('attempt',float(row['attempt'])),'clockBool':('retrievedAt',True),
            'wireFloat':('wireBytes',float(row['wireBytes'])),'statusBool':('status',True),'digestList':('sha256',[]),
            'digestUpper':('sha256','A'*64),'digestShort':('sha256','a'*63),'digestNull':('sha256',None),
            'errorList':('error',[]),'outcomeList':('retry',[]),'truncatedInt':('errorTruncated',0)}
        key,value=fields[kind];row[key]=value
    return row


@pytest.mark.parametrize('location',['operation','receipt'])
@pytest.mark.parametrize('kind',ATTEMPT_MUTATIONS)
def test_attempt_shapes_fail_through_provider_contract(tmp_path,location,kind):
    root,state,ident,record=siblings(tmp_path);opid=ident.split(':')[1];number=record['receipt']['attempt']
    assert managed.verify(root)['integrity']=='verified'
    if location=='operation':
        rows=state['operations'][opid]['attempts'];index=next(i for i,r in enumerate(rows) if r['attempt']==number)
        rows[index]=malformed_attempt(rows[index],kind);reseal(root,state)
    else:
        def mutate(rows):
            row=next(r for r in rows if r.get('id')==ident);row['receipt']=malformed_attempt(row['receipt'],kind)
        reseal_evidence(root,mutate)
    with pytest.raises(DataError,match='attempt|retrieval clock|wireBytes') as error:managed.verify(root)
    assert error.value.error_code=='invalid_moex'


def retry_pack(tmp_path,kind):
    from data_provider import moex_iss as iss
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack';venue=Transport([minute(T)]);calls=0
    def transient(url,*args):
        nonlocal calls
        calls+=1
        if calls==1 or kind=='terminal':
            if kind=='timeout':raise TimeoutError('synthetic timeout before body')
            raw=b'retryable synthetic response';return iss.Response(url,503,{},[raw])
        return venue(url,*args)
    config=read(req);client=iss.Client(config['transport'],config['limits'],transport=transient,clock=Clock())
    if kind=='terminal':
        with pytest.raises(DataError,match='HTTP 503'):collect.collect(req,root,_client=client)
        record=read(next(root.glob('.moex-stage-*'))/'attempts.json')
        managed.validate_operation(record,record['operation'])
        assert record['attempts'][-1]['retry']=='failed' and all(r['sha256']==hashlib.sha256(b'retryable synthetic response').hexdigest() for r in record['attempts'])
        managed.abort(root);return root,record
    collect.collect(req,root,_client=client);assert managed.verify(root)['integrity']=='verified'
    state=read(root/managed.STATE);record=next(iter(state['operations'].values()));first=record['attempts'][0]
    assert first['retry']=='retry' and record['attempts'][1]['retry']=='succeeded'
    assert first['sha256']==(None if kind=='timeout' else hashlib.sha256(b'retryable synthetic response').hexdigest())
    records,_=managed.read_evidence(root/managed.EVIDENCE)
    assert first['attempt'] not in {r['receipt']['attempt'] for r in records.values() if r['receipt'] is not None}
    return root,state


@pytest.mark.parametrize('kind',['timeout','http503','terminal'])
def test_real_client_retry_and_failure_digest_forms_are_preserved(tmp_path,kind):
    retry_pack(tmp_path,kind)


@pytest.mark.parametrize('digest',[[],{},True,0,'A'*64,'a'*63])
def test_unreferenced_retry_digest_requires_nullable_hex(tmp_path,digest):
    root,state=retry_pack(tmp_path,'timeout')
    next(iter(state['operations'].values()))['attempts'][0]['sha256']=digest;reseal(root,state)
    with pytest.raises(DataError,match='attempt digest') as error:managed.verify(root)
    assert error.value.error_code=='invalid_moex'


@pytest.mark.parametrize('field,value',[('attempts',True),('wireBytes',0.0),('decodedBytes',False),('elapsedSeconds',True),('elapsedSeconds',[]),('frozenNow',True)])
def test_operation_counters_require_exact_numeric_types(tmp_path,field,value):
    root,state,ident,_=siblings(tmp_path);state['operations'][ident.split(':')[1]]['counters'][field]=value;reseal(root,state)
    with pytest.raises(DataError) as error:managed.verify(root)
    assert error.value.error_code=='invalid_moex'


def test_actual_cli_reports_provider_error_for_malformed_attempt(tmp_path):
    from .test_moex_cli import cli
    root,state,ident,record=siblings(tmp_path);rows=state['operations'][ident.split(':')[1]]['attempts']
    rows[next(i for i,r in enumerate(rows) if r['attempt']==record['receipt']['attempt'])]=[];reseal(root,state)
    code,status,stderr=cli(['verify','--data-root',root])
    assert code==2 and status['errorCode']=='invalid_moex' and 'invalid_moex' in stderr


@pytest.mark.parametrize('mode',['initial','update'])
@pytest.mark.parametrize('failure',['missing','directory','readIO'])
def test_bounded_staging_io_keeps_domain_error_and_ownership(tmp_path,monkeypatch,mode,failure):
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack';pin=req.parent/'notice.txt';saved=pin.with_suffix('.saved')
    if mode=='update':collect.collect(req,root,transport=Transport([minute(T)]),clock=Clock())
    before=authoritative(root) if mode=='update' else None;receipts=set(root.glob('.moex-success-*'));active=False;reads=[]
    original=Path.open
    class BrokenRead:
        def __init__(self,stream):self.stream=stream
        def __enter__(self):return self
        def __exit__(self,*args):self.stream.close()
        def read(self,size=-1):
            reads.append(size);assert size==len(b'explicit synthetic notice')+1
            raise OSError('synthetic bounded-read IO failure')
    def opening(path,*args,**kwargs):
        stream=original(path,*args,**kwargs)
        if active and failure=='readIO' and path.resolve()==pin.resolve() and args and args[0]=='rb':return BrokenRead(stream)
        return stream
    def change(name):
        nonlocal active
        if name=='stageCreated':
            if failure!='readIO':
                pin.rename(saved)
                if failure=='directory':pin.mkdir()
            active=True
    monkeypatch.setattr(Path,'open',opening);venue=Transport([minute(T)])
    with pytest.raises(DataError,match='cannot read admitted input') as error:
        (collect.collect if mode=='initial' else collect.update)(req,root,transport=venue,clock=Clock(),_failpoint=change)
    assert error.value.error_code=='member_integrity' and not venue.calls and read(root/managed.JOURNAL)['phase']=='staging'
    assert set(root.glob('.moex-success-*'))==receipts
    if before:assert authoritative(root)==before
    else:assert not (root/'manifest.json').exists()
    active=False
    if failure=='directory':pin.rmdir()
    if failure!='readIO':saved.rename(pin)
    else:assert len(reads)==1
    managed.abort(root);assert not managed.pending(root)
    if before:assert authoritative(root)==before and managed.verify(root)['integrity']=='verified'


QUERY_BOUNDARIES=[
    ('scalar','a=one&n=2',{'a':'one','n':2},True),
    ('empty','',{},True),('declared-empty','a=',{'a':''},True),
    ('undeclared-empty','a=one&extra=',{'a':'one'},False),
    ('empty-key','a=one&=x',{'a':'one'},False),
    ('blank-last','a=one&a=',{'a':'one'},False),
    ('blank-first','a=&a=one',{'a':'one'},False),
    ('both-blank','a=&a=',{'a':''},False),
    ('identical','a=one&a=one',{'a':'one'},False),
    ('different','a=one&a=two',{'a':'one'},False),
    ('reordered','b=two&a=one',{'a':'one','b':'two'},True),
    ('encoded-key','%61=one',{'a':'one'},True),
    ('encoded-alias','a=one&%61=',{'a':'one'},False),
    ('plus-space','a=one+two',{'a':'one two'},True),
    ('percent-space','a=one%20two',{'a':'one two'},True),
    ('literal-plus','a=one%2Btwo',{'a':'one+two'},True),
    ('encoded-delimiters','a=x%26b%3Dy',{'a':'x&b=y'},True),
    ('decode-once','a=%252B',{'a':'%2B'},True),
    ('no-second-decode','a=%252B',{'a':'+'},False),
    ('malformed-query','missing_equality',{},False),
]


@pytest.mark.parametrize('name,query,declared,valid',QUERY_BOUNDARIES,ids=[r[0] for r in QUERY_BOUNDARIES])
def test_complete_decoded_query_boundary_table(name,query,declared,valid):
    row=dict(url='http://iss.moex.com/iss/card.json'+('?' + query if query else ''),path='/iss/card.json',query=declared,
        attempt=1,retrievedAt=T,status=200,wireBytes=0,decodedBytes=0,sha256='a'*64,error=None,retry='succeeded',errorTruncated=False)
    if valid:
        managed.validate_attempt(row,1024,scheme='http');managed.validate_attempt(row,1024,receipt=True)
    else:
        for kwargs in ({'scheme':'http'},{'receipt':True}):
            with pytest.raises(DataError,match='attempt.*query') as error:managed.validate_attempt(row,1024,**kwargs)
            assert error.value.error_code=='invalid_moex'


@pytest.mark.parametrize('location',['retry','matched-success'])
@pytest.mark.parametrize('suffix',['&iss.meta=','&iss.meta=on','&%69ss.meta='])
def test_full_query_provenance_preserves_duplicate_occurrences(tmp_path,location,suffix):
    root,original=retry_pack(tmp_path,'timeout');manifest=(root/'manifest.json').read_bytes();saved=(root/managed.EVIDENCE).read_bytes()
    opid=next(iter(original['operations']));number=original['operations'][opid]['attempts'][0]['attempt']
    if location=='matched-success':
        records,_=managed.read_evidence(root/managed.EVIDENCE);card=next(r for r in records.values() if r['role']=='card');number=card['receipt']['attempt']
        def mutate(rows):next(r for r in rows if r.get('id')==card['id'])['receipt']['url']+=suffix
        reseal_evidence(root,mutate)
    state=read(root/managed.STATE);next(r for r in state['operations'][opid]['attempts'] if r['attempt']==number)['url']+=suffix;reseal(root,state)
    with pytest.raises(DataError,match='attempt exact endpoint/query') as error:managed.verify(root)
    assert error.value.error_code=='invalid_moex'
    (root/managed.EVIDENCE).write_bytes(saved);reseal(root,original)
    assert (root/'manifest.json').read_bytes()==manifest and managed.verify(root)['integrity']=='verified'


NUMERIC_BOUNDARIES=[
    ('zero-int',b'0',True,None),('zero-float',b'0.0',True,None),('finite-float',b'0.25',True,None),
    ('limit-int',b'600',True,None),('limit-float',b'600.0',True,None),
    ('negative',b'-1.0',False,'operation elapsed limit'),('over-limit',b'601.0',False,'operation elapsed limit'),
    ('boolean',b'true',False,'operation elapsed limit'),('string',b'"1"',False,'operation elapsed limit'),
    ('positive-overflow',b'1e309',False,'invalid managed numeric metadata'),
    ('negative-overflow',b'-1e309',False,'invalid managed numeric metadata'),
    ('nan',b'NaN',False,'nonfinite JSON'),('infinity',b'Infinity',False,'nonfinite JSON'),
    ('negative-infinity',b'-Infinity',False,'nonfinite JSON'),('noncanonical',b'0e0',False,'canonical'),
]


def elapsed_token(raw,record,token):
    marker=b'"elapsedSeconds":'+meta.canonical(record['counters']['elapsedSeconds'])+b','
    assert raw.count(marker)==1
    return raw.replace(marker,b'"elapsedSeconds":'+token+b',')


@pytest.mark.parametrize('name,token,valid,message',NUMERIC_BOUNDARIES,ids=[r[0] for r in NUMERIC_BOUNDARIES])
def test_saved_numeric_boundary_table(tmp_path,name,token,valid,message):
    from .test_moex_cli import cli
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport([minute(T)]),clock=Clock());assert managed.verify(root)['integrity']=='verified'
    original=authoritative(root);state=read(root/managed.STATE);record=next(iter(state['operations'].values()))
    raw=elapsed_token(original[managed.STATE],record,token);(root/managed.STATE).write_bytes(raw)
    manifest=read(root/'manifest.json');manifest['provenance']=[f'{managed.STATE_SCHEMA}:{len(raw)}:{hashlib.sha256(raw).hexdigest()}']
    manifest['generationId']=meta.digest({k:v for k,v in manifest.items() if k!='generationId'});(root/'manifest.json').write_bytes(meta.canonical(manifest))
    if valid:assert managed.verify(root)['integrity']=='verified'
    else:
        with pytest.raises(DataError,match=message) as error:managed.verify(root)
        assert error.value.error_code=='invalid_moex'
        if name in ('positive-overflow','negative-overflow','over-limit'):
            code,status,_=cli(['verify','--data-root',root]);assert code==2 and status['errorCode']=='invalid_moex'
    assert (root/managed.STATE).read_bytes()==raw
    for path,body in original.items():(root/path).write_bytes(body)
    assert authoritative(root)==original and managed.verify(root)['integrity']=='verified'


@pytest.mark.parametrize('name,token,valid,message',[('unchanged',None,True,None),*NUMERIC_BOUNDARIES],ids=['unchanged',*[r[0] for r in NUMERIC_BOUNDARIES]])
def test_completion_numeric_boundary_recovery_preserves_ownership(tmp_path,name,token,valid,message):
    from .test_moex_cli import cli
    req=request(tmp_path/'input',end=T+STEP);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport([minute(T)]),clock=Clock());before=authoritative(root)
    receipts={p.name:p.read_bytes() for p in root.glob('.moex-success-*')}
    # Invalid cases and unchanged control have real pending replacements; finite
    # accepted elapsed variants use a no-op, whose separate completion record is valid.
    rows=[minute(T)]
    if not valid or token is None:
        req=request(tmp_path/'input',end=T+2*STEP);rows.append(minute(T+STEP))
    class Interrupted(Exception):pass
    def interrupt(point):
        if point=='applying':raise Interrupted()
    with pytest.raises(Interrupted):collect.update(req,root,transport=Transport(rows),clock=Clock(),_failpoint=interrupt)
    journal=(root/managed.JOURNAL).read_bytes();doc=read(root/managed.JOURNAL);assert doc['phase']=='applying'
    path=root/doc['stage']/managed.COMPLETION;original=path.read_bytes();value=read(path)
    assert managed.completion(root,doc)==value and authoritative(root)==before
    if token is not None:
        path.write_bytes(elapsed_token(original,value['record'],token));doc['completion'].update(managed.blob(path));(root/managed.JOURNAL).write_bytes(meta.canonical(doc))
    pending={p.relative_to(root).as_posix():p.read_bytes() for p in (root/doc['stage']).rglob('*') if p.is_file()}
    mutated_journal=(root/managed.JOURNAL).read_bytes()
    if not valid:
        with pytest.raises(DataError,match=message) as error:managed.recover(root)
        assert error.value.error_code=='invalid_moex'
        if name in ('positive-overflow','negative-overflow'):
            code,status,_=cli(['recover','--data-root',root]);assert code==2 and status['errorCode']=='invalid_moex'
        assert authoritative(root)==before and {p.name:p.read_bytes() for p in root.glob('.moex-success-*')}==receipts
        assert managed.pending(root) and (root/managed.JOURNAL).read_bytes()==mutated_journal
        assert {p.relative_to(root).as_posix():p.read_bytes() for p in (root/doc['stage']).rglob('*') if p.is_file()}==pending
        path.write_bytes(original);(root/managed.JOURNAL).write_bytes(journal)
    result=managed.recover(root)
    assert result['integrity']=='verified' and not managed.pending(root) and managed.verify(root)['integrity']=='verified'
    assert all((root/n).read_bytes()==body for n,body in receipts.items())
    assert len(list(root.glob('.moex-success-*')))==len(receipts)+1
    if not valid or token is None:assert authoritative(root)!=before and not result['noOp']
    else:assert authoritative(root)==before and result['noOp']


def gl_transport(rows, *, family='GL', cap=T+H, unit='В RUB за 1 грамм'):
    venue = Transport(rows, family=family, secId='GLH0')
    venue.borders = (T, cap+H-1000)

    def describe(path, query, doc):
        if family == 'GL' and 'description' in doc:
            terms = dict(TYPE='futures', GROUP='futures_forts', EXECTYPE='Расчетный',
                         LOTSIZE='1', UNIT=unit, FACEUNIT='RUB')
            doc['description']['data'].extend([k,v] for k,v in terms.items())
            doc['boards']['columns'].append('decimals')
            doc['boards']['data'][0].append(1)
        return doc

    venue.transform = describe
    return venue


def test_b1_quarterly_card_and_abbreviated_unit(tmp_path):
    from data_provider.moex_iss import parse_json
    venue = gl_transport([])
    venue.card.update(secId='GLU6', listing='2025-09-10', maturity='2026-09-17')
    candidate = {k:venue.card[k] for k in ('family','secId','listing','maturity')}
    doc = parse_json(b''.join(venue('https://example.invalid/iss/securities/GLU6.json',1,1).chunks))
    validate = collect.validate_card_response
    desc = dict(doc['description']['data'])
    board = doc['boards']['data'][0]
    board[doc['boards']['columns'].index('history_till')] = '2026-01-01'

    def card(fields, selected=candidate):
        doc['description']['data'] = [list(pair) for pair in fields.items()]
        return validate(doc, selected)

    good = card(desc)
    short = dict(desc, UNIT='RUB')
    assert card(short) == good
    for unit in ('В рублях за 1 грамм','В RUB за 1 грамм'):
        full = dict(desc, UNIT=unit)
        del full['FACEUNIT']
        assert card(full) == good
    del short['FACEUNIT']
    with pytest.raises(DataError):
        card(short)
    for k,bad in [('UNIT','RUB/g'), ('FACEUNIT',None), ('FACEUNIT','USD'), ('LOTSIZE',1),
                  ('LOTSIZE','10'), ('EXECTYPE','other'), ('TYPE','other'), ('GROUP','other'),
                  ('ASSETCODE','GOLD'), ('LSTDELDATE','2026-09-18')]:
        with pytest.raises(DataError):
            card(dict(desc, **{k:bad}))
    for decimals in (True, 1.0, 2, None):
        board[-1] = decimals
        with pytest.raises(DataError):
            card(desc)
    board[-1] = 1
    doc['boards']['data'].append(board)
    with pytest.raises(DataError):
        card(desc)
    doc['boards']['data'].pop()
    later = dict(candidate, listing='2035-09-10', maturity='2036-09-17')
    board[doc['boards']['columns'].index('listed_from')] = later['listing']
    fields = dict(desc, LSTDELDATE=later['maturity'])
    assert meta.validate_card(card(fields,later)) != meta.validate_card(good)
    with pytest.raises(DataError, match='GL price unit'):
        card(dict(fields,UNIT='RUB'),later)
    with pytest.raises(DataError, match='units'):
        meta.validate_card(dict(good,units=dict(price='RUB',volume='contracts')))
    for sec in ('GLU5','GLM6','GOLD','GLD','GLDRUBF','GLU6.GLZ6','glU6'):
        with pytest.raises(DataError, match='GL maturity'):
            meta.validate_card(dict(good,secId=sec))

    req = request(tmp_path, family='GL', secId='GLM0')
    with pytest.raises(DataError, match='GL maturity'):
        collect.request_file(req,tmp_path/'out')
    config = read(req)
    entry = config['instruments'][0]
    entry.update(candidate)
    config['instruments'].append({**entry,**later})
    req.write_bytes(meta.canonical(config))
    with pytest.raises(DataError, match='duplicate RFUD'):
        collect.request_file(req,tmp_path/'out')


def test_b3_half_open_border_limits():
    from data_provider.moex_iss import civil

    def bounds(start, end, count=1):
        return collect.borders_response(dict(borders=dict(columns=['begin','end','interval'],
            data=[['2026-12-16 '+start,'2026-12-16 '+end,1]]*count)))

    assert bounds('13:59:00','14:59:59')[1] == civil('2026-12-16 14:00:00')
    assert bounds('23:59:00','23:59:00')[1] == civil('2026-12-17 00:00:00')
    assert bounds('00:00:00','00:59:59') is None
    assert bounds('14:01:00','14:59:59') is None
    for count in (0,2):
        assert bounds('13:55:00','14:59:59',count) is None
    for begin,end in [('14:00:01','14:59:59'),('15:00:00','14:59:59'),('14:00:00','14:58:59'),
                      ('13:59:00','14:59:58'),('13:00:00','24:59:59')]:
        with pytest.raises(DataError) as err:
            bounds(begin,end)
        assert err.value.error_code == 'source_error'


@pytest.mark.parametrize('before,after',[('GL','Si'),('Si','GL')])
def test_b2_update_pins_family_before_transport(tmp_path,before,after):
    root = tmp_path/'pack'
    req = request(tmp_path/'in', family=before, secId='GLH0', end=T+STEP)
    config = read(req)
    member = config['instruments'][0]
    sibling = dict(member, family='Si', secId='SiH0')
    config['instruments'].append(sibling)
    req.write_bytes(meta.canonical(config))
    venue = gl_transport([minute(T)], family=before)
    other = Transport([minute(T)])
    def send(url,*args):
        return (venue if 'GLH0' in url else other)(url,*args)
    collect.collect(req,root,transport=send,clock=Clock())
    saved = authoritative(root)
    assert collect.update(req,root,transport=send,clock=Clock())['noOp']
    venue = gl_transport([minute(T)], family=after)
    other.calls.clear()
    member['family'] = after
    for end in (member['end'],'2020-01-01T00:10:00Z'):
        sibling['end'] = end
        req.write_bytes(meta.canonical(config))
        with pytest.raises(DataError,match='cannot change managed family'):
            collect.update(req,root,transport=send,clock=Clock())
        assert not venue.calls and not other.calls and not managed.pending(root)
        assert authoritative(root) == saved


def test_b2_b3_gl_catalogue_and_retained_hour_cap(tmp_path):
    root = tmp_path/'pack'
    a = T+H
    req = request(tmp_path/'in',family='GL',secId='GLH0',start=a-STEP,end=a+STEP,daily=True)
    config = read(req)
    candidate = {k:config['instruments'][0][k] for k in ('family','secId','listing','maturity')}
    cat = tmp_path/'catalogue.json'
    cat.write_bytes(meta.canonical(dict(schema='moex.catalogue-request.v1',transport=config['transport'],
                                        limits=config['limits'],candidates=[candidate])))
    rows = [minute(a-120000),minute(a+60000)]
    venue = gl_transport(rows)
    item, = collect.catalogue(cat,tmp_path/'catalogue',transport=venue,clock=Clock())['candidates']
    assert item['status'] == 'supported' and tuple(item['borders']) == (T,a)
    assert collect.collect(req,root,transport=venue,clock=Clock())['references'] == 'complete'
    first, = read(root/managed.STATE)['instruments']
    day, = first['dailyRows'].values()
    assert (day['ASSETCODE'],day['CLOSE'],day['SETTLEPRICE']) == ('GL',75290,75300)
    assert [c['reason'] for c in first['coverage']] == ['providerRelativeSparse','unsupportedMinuteBorders']
    assert first['coverage'][1]['state'] == 'unknown' and first['prefixes'][str(a)][0][0] == a+60000
    saved = authoritative(root)
    assert collect.update(req,root,transport=venue,clock=Clock())['noOp']
    assert authoritative(root) == saved

    better = gl_transport(rows+[minute(a+180000)],cap=a+H)
    assert collect.update(req,root,transport=better,clock=Clock())['coverage'] == 'complete'
    assert managed.verify(root)['integrity'] == 'verified'
    latest, = read(root/managed.STATE)['instruments']
    assert latest['rows'] == 2 and not latest['prefixes']
    old,new = latest['acquisitions']
    records,bodies = managed.read_evidence(root/managed.EVIDENCE)
    for ac in (old,new):
        sources = [records[i] for i in ac['sources'] if records[i]['role'] in ('card','borders')]
        if ac == old:
            assert [r['body'] for r in sources] == [r['sha256'] for r in item['receipts']]
        raw = bodies[sources[1]['body']]
        assert hashlib.sha256(raw).hexdigest() == sources[1]['receipt']['sha256']
        assert json.loads(raw)['borders']['data'][0][1].endswith('04:59:59' if ac == old else '05:59:59')
    saved = authoritative(root)
    with pytest.raises(DataError) as err:
        collect.update(req,root,transport=gl_transport(better.rows),clock=Clock())
    assert err.value.error_code == 'source_conflict' and authoritative(root) == saved
    managed.abort(root)
    assert managed.verify(root)['coverage'] == 'complete'


def test_b2_gl_rejects_foreign_daily_asset(tmp_path):
    req = request(tmp_path/'in',family='GL',secId='GLH0',daily=True)
    venue = gl_transport([minute(T)])
    describe = venue.transform
    def foreign(path,query,doc):
        if 'history' in doc and doc['history']['data']:
            doc['history']['data'][0][doc['history']['columns'].index('ASSETCODE')] = 'GOLD'
        return describe(path,query,doc)
    venue.transform = foreign
    with pytest.raises(DataError,match='history identity'):
        collect.collect(req,tmp_path/'pack',transport=venue,clock=Clock())
    assert not (tmp_path/'pack/manifest.json').exists()


@pytest.mark.parametrize('delta,state', [(-1,'partialTail'),(0,'covered')])
def test_b3_delayed_print_at_frozen_maturity(tmp_path,delta,state):
    root = tmp_path/'pack'
    a = T+H
    req = request(tmp_path/'in',start=a-STEP,end=a)
    venue = Transport([])
    venue.borders = (T,a+H-1000)
    now = a+120000+delta
    collect.collect(req,root,transport=venue,clock=Clock(now))
    first, = read(root/managed.STATE)['instruments']
    assert first['acquisitions'][0]['frozenNow'] == now
    assert first['coverage'][0]['state'] == state and first['rows'] == 0
    assert managed.verify(root)['integrity'] == 'verified'
    venue.rows.append(minute(a-120000))
    if delta:
        assert collect.update(req,root,transport=venue,clock=Clock())['coverage'] == 'complete'
        assert read(root/managed.STATE)['instruments'][0]['rows'] == 1
    else:
        saved = authoritative(root)
        with pytest.raises(DataError) as err:
            collect.update(req,root,transport=venue,clock=Clock())
        assert err.value.error_code == 'source_conflict' and authoritative(root) == saved
        managed.abort(root)
    assert managed.verify(root)['coverage'] == 'complete'


@pytest.mark.parametrize('old,new,reason', [
    (b'"LOTSIZE","1"', b'"LOTSIZE","2"', 'GL contract terms'),
    (b'"FACEUNIT","RUB"', b'"FACEUNIT","USD"', 'GL price unit')])
def test_b2_historical_card_rechecked_after_outer_reseal(tmp_path,old,new,reason):
    import base64

    root = tmp_path/'pack'
    for action,length,unit in [(collect.collect,1,'В RUB за 1 грамм'),(collect.update,2,'В рублях за 1 грамм')]:
        req = request(tmp_path/'in',family='GL',secId='GLH0',end=T+length*STEP)
        action(req,root,transport=gl_transport([minute(T)],unit=unit),clock=Clock())
    assert managed.verify(root)['integrity'] == 'verified'
    state = read(root/managed.STATE)
    first,last = state['instruments'][0]['acquisitions']
    records,bodies = managed.read_evidence(root/managed.EVIDENCE)
    card,later = [next(records[i] for i in a['sources'] if records[i]['role']=='card') for a in (first,last)]
    before = card['body']
    assert later['body'] != before and old in bodies[later['body']]
    altered = bodies[before].replace(old,new)
    after = hashlib.sha256(altered).hexdigest()
    assert before != after

    def change(lines):
        for row in lines:
            if row.get('sha256') == before:
                row['sha256'] = after
                if row['type'] == 'chunk':
                    row['data'] = base64.b64encode(altered).decode()
            if row.get('id') == card['id']:
                row['body'] = row['receipt']['sha256'] = after

    attempts = state['operations'][first['operation']]['attempts']
    next(r for r in attempts if r['attempt']==card['receipt']['attempt'])['sha256'] = after
    reseal(root,state)
    reseal_evidence(root,change)
    data.inspect_pack(root,verify=True)
    with pytest.raises(DataError,match=reason):
        managed.verify(root)


@pytest.mark.parametrize('family',['Si','GL'])
def test_b2_b5_shared_calendar_after_two_sided_extension(tmp_path,family):
    from ._moex_chain import Case, prepare_chain, execute_chain, validate_chain
    from moex_execution import PreparedChain, AccountError

    root = tmp_path/'pack'
    p = Case()
    p.ds[0].update(bandLow='10',bandHigh='10',stop='5',target='15')
    p.x[0]['finalToken'] = '11'
    sec = family+'H0'
    if family == 'GL':
        sid = meta.dated_id(source(family=family,secId=sec)['card'])
        p.bundle['family'] = family
        p.slots[0].update(seriesId=sid,secId=sec,tick='0.1',tickValue=10)
        p.rules[0]['seriesId'] = p.x[0]['seriesId'] = p.ds[0]['instrumentId'] = sid
    end = T+15*collect.DAY
    rows = [minute(T,0),minute(T+120000),minute(T+STEP)]
    venue = gl_transport(rows,cap=end+H) if family=='GL' else feed(rows,end+H)
    for action,pad in [(collect.collect,0),(collect.update,STEP)]:
        req = request(tmp_path/'in',family=family,secId=sec,start=T-pad,end=end+pad)
        action(req,root,transport=venue,clock=Clock(end+H))
        assert managed.verify(root)['integrity'] == 'verified'
        prepared = PreparedChain(prepare_chain(root,**p.request).raw)
        doc = prepared.document()
        result = execute_chain(prepared)
        assert validate_chain(prepared,result) and result['completed']
        assert doc['slices'][0]['rows'][0]['firstOffset'] == 2
        # Schedule evidence receives new local source IDs on update.
        economics = {k:v for k,v in result.items() if k not in ('inputId','bundleId','resultId')}
        assert result['trades'][0]['gross'] == 100
        if not pad:
            initial,original = doc,economics
    assert economics == original and doc['slices'][0]['rows'] == initial['slices'][0]['rows']
    assert doc['provenance']['generationId'] != initial['provenance']['generationId']
    assert doc['provenance']['bundleId'] != initial['provenance']['bundleId']
    assert doc['provenance']['readers'][0]['readerIdentity'] == initial['provenance']['readers'][0]['readerIdentity']
    state = read(root/managed.STATE)
    ac = state['instruments'][0]['acquisitions']
    refs = [a['calendarSource'] for a in ac]
    context = read(root/read(root/'manifest.json')['instruments'][0]['context'])
    assert context['assurance']['sourceRefs'] == refs and len(refs)==3 and refs[0]!=refs[1]==refs[2]
    reader, = doc['provenance']['readers']
    assert reader['coverageSourceRefs'] == sorted(set(refs))
    for bad in (refs,sorted(set(refs),reverse=True)):
        reader['coverageSourceRefs'] = bad
        with pytest.raises(AccountError,match='canonical reader refs'):
            PreparedChain(meta.canonical(doc))
    ac[2]['calendarSource'] = refs[0]
    reseal(root,state)
    with pytest.raises(DataError,match='assurance acquisition binding'):
        managed.verify(root)


@pytest.mark.parametrize('token,volume,tick', [
    ('11669.3000000000001',1,116693),('11669.3',1,116693),('11669.31',1,None),('11669.31',0,None)])
def test_b4_managed_normalized_positive_grid(tmp_path,token,volume,tick):
    from ._moex_chain import Case, prepare_chain, execute_chain, validate_chain
    from moex_execution import AccountError
    from data_provider.moex_iss import Response

    root = tmp_path/'pack'
    req = request(tmp_path/'in',family='GL',secId='GLH0',end=T+2*STEP,daily=True)
    row = minute(T+STEP,volume)
    row.update(open=11669.3,close=11669.3,high=11670,low=11669)
    venue = gl_transport([minute(T),row])
    def transport(url,*args):
        response = venue(url,*args)
        if '/candles.json' not in url:
            return response
        raw = b''.join(response.chunks).replace(b'11669.3',token.encode())
        return Response(url,200,{'content-length':str(len(raw))},[raw])

    collect.collect(req,root,transport=transport,clock=Clock())
    assert managed.verify(root)['integrity'] == 'verified'
    sid = read(root/managed.STATE)['instruments'][0]['instrumentId']
    view = data.load_slice(root,sid,start=T,end=T+2*STEP,timeframeMinutes=5)
    assert view.base.iloc[1].open == float(token)
    p = Case()
    p.bundle['family'] = 'GL'
    p.slots[0].update(seriesId=sid,secId='GLH0',tick='0.1',tickValue=10)
    p.rules[0]['seriesId'] = p.x[0]['seriesId'] = sid
    p.ds[0].update(instrumentId=sid,bandLow='11669.3',bandHigh='11669.3',stop='11660',target='11680')
    p.x[0]['finalToken'] = '11671.68'
    if volume and not tick:
        with pytest.raises(AccountError,match='not exactly on grid'):
            prepare_chain(root,**p.request)
        return
    prepared = prepare_chain(root,**p.request)
    result = execute_chain(prepared)
    assert validate_chain(prepared,result)
    if tick:
        assert result['fills'][0]['price'] == tick and result['finalEquity'] == 10238
    else:
        assert not result['fills']


@pytest.mark.parametrize('sec,snapshot,last,prefix',[
    ('GLU5','2025-09-18 18:50:00','2025-09-18 18:44:00',False),
    ('GLU6','2026-09-17 19:00:00','2026-09-17 18:57:00',True)])
def test_b3_gl_unfinished_retirement_is_unsupported(sec,snapshot,last,prefix):
    from decimal import Decimal
    from data_provider.moex_iss import civil
    end = civil(snapshot)
    start = end-2*STEP
    day = snapshot[:10]
    item = source(family='GL',secId=sec,count=0,spans=[phase(start,end)],scope=(start,end))
    item['card'].update(maturity=day)
    item['card']['dateEvidence'][1]['value'] = day
    meta.validate_card(item['card'])
    calendar = item['context']['calendar']
    calendar['dates'][0]['tradingDate'] = day
    borders = collect.borders_response(dict(borders=dict(columns=['begin','end','interval'],
                                 data=[[day+' 00:00:00',last,1]])))
    minutes = [(t,*([Decimal(100)]*4),2) for t in (start,civil(last))]
    frame,cov,_,withheld,*_ = collect.convert(minutes,calendar,item['card'],start,end,borders,end+H)
    assert list(frame.timestamp) == [start] and bool(withheld) == prefix
    assert cov[-1] == dict(start=end-STEP,end=end,state='unknown',reason='unsupportedMinuteBorders')
