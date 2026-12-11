"""Literal T02-1 history/evidence/type/recovery witnesses; all acquisition is offline."""
from copy import deepcopy
from decimal import Decimal
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest
from ._moex_collect_helpers import Clock,T,H,Transport,minute,request,table
from ._moex_helpers import source,phase,revisions
from .test_moex_collect import authoritative,state
from .test_moex_update import interrupt,files
from data_provider import moex_collect as collect,moex_update as managed,moex_iss as iss,moex_data as data,moex_manifest as meta
from data_provider.errors import DataError,PendingError


def one(tmp,rows=None,calendar=None,now=None,daily=False,end=None):
    req=request(tmp/'input',end=end or T+300000,calendar=calendar,daily=daily);root=tmp/'pack'
    result=collect.collect(req,root,transport=Transport(rows or [minute(T,7)]),clock=Clock(now or T+H))
    return req,root,result


@pytest.mark.parametrize('kind,expected',[('restore',1),('cutoff',1),('future',0),('label',0),('closedReopen',1),('unfinished',0),('unknown',0)])
def test_calendar_notice_clocks_are_literal(tmp_path,kind,expected):
    b=T+300000;now=b+120002
    eligible=[phase(T,b)];closed=[phase(T,b,False,'closed')]
    chain=[(T-1,True,eligible)]
    if kind=='restore':chain += [(b+1,True,closed),(b+2,True,eligible)]
    if kind=='cutoff':chain += [(now,True,closed)]
    if kind=='future':chain += [(now+1,True,closed)]
    if kind=='label':chain += [(b+1,True,[phase(T,T+60000,True,'a'),phase(T+60000,b,True,'b')])]
    if kind=='closedReopen':chain=[(T-1,True,closed),(b+1,True,eligible)]
    if kind=='unfinished':chain=[(b,True,closed)];now=b-60000
    if kind=='unknown':chain=[(now+1,True,closed)]
    cal=revisions(source(count=0,scope=(T,b)),chain)['context']['calendar']
    req=request(tmp_path/'input',end=b,calendar=cal);root=tmp_path/'pack'
    result=collect.collect(req,root,transport=Transport([]),clock=Clock(now))
    assert result['instruments'][0]['diagnostics']['contradictedBuckets']==expected
    assert result['coverage']==('incomplete' if expected or kind in ('unknown','unfinished') else 'complete')
    assert managed.verify(root)['coverage']==result['coverage']


def test_65th_closed_bucket_fact_is_immutable(tmp_path):
    end=T+65*300000;cal=source(count=0,spans=[phase(T,end,False,'closed')],scope=(T,end))['context']['calendar']
    rows=[minute(T+i*300000,1) for i in range(65)]
    req,root,_=one(tmp_path,rows,cal,now=end+180000,end=end);before=authoritative(root)
    rows[-1]['volume']=9
    with pytest.raises(DataError,match='per-bucket facts') as exc:collect.update(req,root,transport=Transport(rows),clock=Clock(end+180000))
    assert exc.value.error_code=='source_conflict' and authoritative(root)==before
    managed.abort(root);assert authoritative(root)==before


@pytest.mark.parametrize('kind',['earlier','gap','delete','value'])
def test_ordered_prefix_rejects_rewrites(tmp_path,kind):
    rows=[minute(T+60000,3),minute(T+180000,4)]
    req,root,_=one(tmp_path,rows,now=T+240000);before=authoritative(root)
    new=deepcopy(rows)
    if kind=='earlier':new.insert(0,minute(T,2))
    if kind=='gap':new.insert(1,minute(T+120000,2))
    if kind=='delete':new.pop(0)
    if kind=='value':new[0]['volume']=5
    with pytest.raises(DataError,match='ordered minute facts') as exc:collect.update(req,root,transport=Transport(new),clock=Clock())
    assert exc.value.error_code=='source_conflict' and before==authoritative(root)


def test_prefix_numeric_spelling_and_later_append(tmp_path):
    req,root,_=one(tmp_path,[minute(T+60000,3)],now=T+150000)
    def transport(url,*args):
        response=Transport([minute(T+60000,3),minute(T+180000,4)])(url,*args)
        raw=b''.join(response.chunks).replace(b'10,12,9,11',b'10.00,12.0,9.00,11.0')
        return iss.Response(url,200,{},iter([raw]))
    collect.update(req,root,transport=transport,clock=Clock())
    frame=data.read_prices(next((root/'prices').glob('*.parquet')))
    assert int(frame.iloc[0].volumeContracts)==7 and int(frame.iloc[0].firstObservedMinuteOffset)==1
    assert managed.verify(root)['integrity']=='verified'


def reseal_prices(root,change):
    manifest=json.loads((root/'manifest.json').read_bytes());name=manifest['instruments'][0]['prices'];path=root/name
    frame=data.read_prices(path);change(frame)
    pa,pq=data.require_pyarrow();pq.write_table(pa.Table.from_pandas(frame,schema=data.arrow_schema(),preserve_index=False),path,compression='zstd',row_group_size=8192)
    manifest['members'][name]=managed.blob(path)
    manifest['generationId']=meta.digest({k:v for k,v in manifest.items() if k!='generationId'})
    (root/'manifest.json').write_bytes(meta.canonical(manifest))


@pytest.mark.parametrize('field,value',[('open',10.5),('high',13.),('low',8.),('close',10.5),('volumeContracts',941),('firstObservedMinuteOffset',1),('lastObservedMinuteOffset',4)])
def test_complete_sample_constrains_resealed_physical_values(tmp_path,field,value):
    cal=source(count=0,spans=[phase(T,T+180000),phase(T+180000,T+300000,False,'halt')],scope=(T,T+300000))['context']['calendar']
    _,root,_=one(tmp_path,[minute(T+i*60000,v) for i,v in enumerate([294,291,293,62])],cal)
    def change(frame):
        frame[field]=value
        # Preserve this test's structurally plausible all-positive forgery.
        linked=dict(zip(data.PRICES,data.POSITIVE_PRICES))
        linked.update(zip(('firstObservedMinuteOffset','lastObservedMinuteOffset'),data.POSITIVE_OFFSETS))
        if field in linked:frame[linked[field]]=value
    reseal_prices(root,change)
    # The resealed member remains a valid ordinary physical/context artifact.
    data.inspect_pack(root,verify=True)
    with pytest.raises(DataError,match='sample/physical'):managed.verify(root)


@pytest.mark.parametrize('role',['description','boards','borders','candles','history','history.cursor'])
@pytest.mark.parametrize('marker',['error','errors'])
def test_explicit_error_table_boundary(role,marker):
    with pytest.raises(DataError,match='failure envelope'):
        iss.table({marker:{'message':'failed'},role:{'columns':[],'data':[]}},role,())
    assert iss.table({marker:None,role:{'columns':[],'data':[]},'legitimateSibling':{}},role,())==[]


@pytest.mark.parametrize('value',[True,'1',{'decimal':'1'},[],float('inf')])
def test_daily_numeric_and_nested_admission(value):
    row=dict(TRADEDATE='2020-01-01',SECID='SiH0',BOARDID='RFUD',ASSETCODE='Si',CLOSE=value)
    doc={'history':table([row],list(row)),'history.cursor':table([dict(INDEX=0,TOTAL=1,PAGESIZE=100)],['INDEX','TOTAL','PAGESIZE'])}
    with pytest.raises(DataError):iss.history_page(doc,'SiH0','Si','2020-01-01',0)


def test_daily_type_comparison_and_cursor():
    assert iss.typed_equal({'CLOSE':1},{'CLOSE':{'decimal':'1.00'}})
    for bad in (True,'1',None):assert not iss.typed_equal({'CLOSE':1},{'CLOSE':bad})
    assert not iss.typed_equal({}, {'CLOSE':None})
    row=dict(TRADEDATE='2020-01-01',SECID='SiH0',BOARDID='RFUD',ASSETCODE='Si',UNKNOWN={'decimal':'1'})
    doc={'history':table([row],list(row)),'history.cursor':table([dict(INDEX=0,TOTAL=1,PAGESIZE=100)],['INDEX','TOTAL','PAGESIZE'])}
    with pytest.raises(DataError):iss.history_page(doc,'SiH0','Si','2020-01-01',0)
    row.pop('UNKNOWN');doc['history']=table([row],list(row));doc['history.cursor']['data'][0][0]=False
    with pytest.raises(DataError):iss.history_page(doc,'SiH0','Si','2020-01-01',0)


@pytest.mark.parametrize('bad',['emptyEvidence','tinyBudget'])
def test_preflight_has_no_root_or_network(tmp_path,bad):
    req=request(tmp_path/'input');value=json.loads(req.read_bytes())
    if bad=='emptyEvidence':value['evidencePolicy']['calendarEvidence']=[]
    else:value['limits']['maxScratchBytes']=1
    req.write_text(json.dumps(value));root=tmp_path/'pack'
    def forbidden(*args):raise AssertionError('network before admission')
    with pytest.raises(DataError):collect.collect(req,root,transport=forbidden,clock=Clock())
    assert not root.exists()


@pytest.mark.parametrize('mode',['success','two','sleep','oversize','malformed','empty','error','family','port','dnsname','ipv6','pid','startup'])
def test_supervised_resolver_is_bounded_offline_and_reaped(mode):
    children=[];started=time.monotonic();deadline=started+.8
    def remaining():
        left=deadline-time.monotonic()
        if left<=0:raise DataError('deadline',error_code='resource_limit')
        return left
    def launcher(command,**kwargs):
        assert command[1:6]==['-I','-S','-B','-X','utf8']
        if mode=='startup':raise OSError('fixed offline startup failure')
        command[6]=str(Path(__file__).parent/'fixtures/moex_resolver_worker.py')
        child=subprocess.Popen([*command,mode],**kwargs);children.append(child);return child
    if mode in ('success','two'):
        result=iss.resolve_addresses(80,remaining,_launcher=launcher)
        assert len(result)==(2 if mode=='two' else 1)
    else:
        with pytest.raises(DataError):iss.resolve_addresses(80,remaining,_launcher=launcher)
    assert all(c.poll() is not None and c.stdout.closed for c in children)
    assert time.monotonic()-started<1.3  # Includes explicit termination/reap scheduling tolerance.


@pytest.mark.parametrize('point',['completionCreated','completionPartial','completionFlushed','phasePartial','beforeCompletionMove','afterCompletionMove'])
def test_actual_completion_write_and_move_deaths(tmp_path,point):
    req=request(tmp_path/'input');root=tmp_path/'pack';interrupt(req,root,point)
    doc=json.loads((root/managed.JOURNAL).read_bytes())
    assert not list(root.glob('..moex-success-*.tmp'))
    if point in ('completionCreated','completionPartial','completionFlushed','phasePartial'):
        assert doc['phase']=='staging' and not list(root.glob('.moex-success-*'))
        managed.abort(root);assert not managed.pending(root)
    else:
        assert doc['phase']=='applying'
        managed.recover(root);before=files(root);managed.recover(root);assert files(root)==before


def test_missing_lock_or_base_first_temporary_never_mutates(tmp_path):
    req,root,_=one(tmp_path)
    interrupt(req,root,'firstJournalComplete','update')
    lock=root/'.pack-lock';lock.rename(root/'saved-lock')
    before=files(root)
    for operation in (managed.verify,managed.recover,managed.abort):
        with pytest.raises(DataError):operation(root)
        assert files(root)==before
    (root/'saved-lock').rename(lock)
    price=next((root/'prices').glob('*.parquet'));raw=price.read_bytes();price.unlink();before=files(root)
    with pytest.raises(DataError):managed.recover(root)
    assert files(root)==before and (root/managed.TEMP).exists() and not (root/managed.JOURNAL).exists()
    price.write_bytes(raw);managed.abort(root)


def test_old_managed_format_refuses_before_creating_lock(tmp_path):
    _,root,_=one(tmp_path)
    manifest=json.loads((root/'manifest.json').read_bytes())
    state_doc=json.loads((root/managed.STATE).read_bytes());state_doc['schema']='moex.collection.v1'
    (root/managed.STATE).write_bytes(meta.canonical(state_doc))
    manifest['provenance']=[f"moex.collection.v1:{(root/managed.STATE).stat().st_size}:{managed.blob(root/managed.STATE)['sha256']}"]
    manifest['generationId']=meta.digest({k:v for k,v in manifest.items() if k!='generationId'})
    (root/'manifest.json').write_bytes(meta.canonical(manifest));(root/'.pack-lock').unlink();before=files(root)
    for operation in (managed.verify,managed.recover,managed.abort):
        with pytest.raises(DataError) as error:operation(root)
        assert error.value.error_code=='unsupported_format' and files(root)==before
    assert data.inspect_pack(root,verify=True)


def test_shared_client_noop_receipt_owns_only_its_attempt_interval(tmp_path):
    req=request(tmp_path/'input',end=T+300000);config=json.loads(req.read_bytes())
    transport=Transport([minute(T)]);calls=0
    def retry(url,*args):
        nonlocal calls
        calls+=1
        if calls==1:raise TimeoutError('first acquisition only')
        return transport(url,*args)
    client=iss.Client(config['transport'],config['limits'],transport=retry,clock=Clock());root=tmp_path/'pack'
    collect.collect(req,root,_client=client);before=authoritative(root);old=client.attempts
    old_receipts=set(root.glob('.moex-success-*'))
    collect.update(req,root,_client=client)
    new=list(set(root.glob('.moex-success-*'))-old_receipts);assert len(new)==1 and authoritative(root)==before
    record=json.loads(new[0].read_bytes())['record']
    assert record['attemptStart']==old and record['attemptEnd']==client.attempts
    assert [r['attempt'] for r in record['attempts']]==list(range(old+1,client.attempts+1))
    operations=json.loads((root/managed.STATE).read_bytes())['operations'];initial=next(iter(operations.values()))
    assert initial['attempts'][0]['retry']=='retry' and initial['attempts'][0]['error'].startswith('TimeoutError')


def test_older_complete_sample_survives_new_hash_only_traversal(tmp_path):
    # First sample is at bucket 65. Earlier extension consumes all 64 later sample slots.
    stamp=T+64*300000;end=stamp+300000
    cal=source(count=0,spans=[phase(T,end)],scope=(T,end))['context']['calendar']
    req=request(tmp_path/'input',start=stamp,end=end,calendar=cal);root=tmp_path/'pack'
    first=Transport([minute(stamp,7)]);first.borders=(T,end-60000)
    collect.collect(req,root,transport=first,clock=Clock(end+180000))
    req=request(tmp_path/'input',start=T,end=end,calendar=cal)
    next_source=Transport([minute(T+i*300000,1 if i<64 else 7) for i in range(65)]);next_source.borders=(T,end-60000)
    collect.update(req,root,transport=next_source,clock=Clock(end+180000))
    doc=json.loads((root/managed.STATE).read_bytes());records,_=managed.read_evidence(root/managed.EVIDENCE)
    acquisitions=doc['instruments'][0]['acquisitions']
    assert len(acquisitions)==2
    assert stamp not in [records[i]['details']['bucket'] for i in acquisitions[1]['sources'] if records[i]['role']=='boundary']
    def alter(frame):frame.loc[frame.timestamp==stamp,'volumeContracts']=8
    reseal_prices(root,alter);data.inspect_pack(root,verify=True)
    with pytest.raises(DataError,match='sample/physical'):managed.verify(root)


def test_eligible_and_mixed_empty_membership_and_counts_are_facts(tmp_path):
    cal=source(count=0,spans=[phase(T,T+180000),phase(T+180000,T+600000,False,'closed')],scope=(T,T+600000))['context']['calendar']
    req=request(tmp_path/'input',end=T+300000,calendar=cal);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport([]),clock=Clock());before=authoritative(root)
    with pytest.raises(DataError,match='physical overlap'):collect.update(req,root,transport=Transport([minute(T,0)]),clock=Clock())
    assert authoritative(root)==before
    managed.abort(root)
    # Physical OHLCV and offsets can match while an interior zero-volume minute changes count.
    other=tmp_path/'second';other.mkdir();req,root,_=one(other,[minute(T,3),minute(T+120000,0),minute(T+240000,4)])
    with pytest.raises(DataError,match='minute facts|per-bucket facts'):
        collect.update(req,root,transport=Transport([minute(T,3),minute(T+240000,4)]),clock=Clock())


@pytest.mark.parametrize('point',['applying','beforeCompletionMove','afterCompletionMove','stageRemoved'])
def test_noop_has_same_applying_commit_point(tmp_path,point):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    before=files(root);interrupt(req,root,point,'update')
    with pytest.raises(PendingError) as error:managed.abort(root)
    assert error.value.error_code=='pending_update'
    result=managed.recover(root);after=files(root)
    assert result['noOp'] and all(after[n]==raw for n,raw in before.items())
    added=set(after)-set(before);assert len(added)==1 and next(iter(added)).startswith('.moex-success-')
    managed.recover(root);assert files(root)==after


@pytest.mark.parametrize('where',['live','temporary','stageMissing'])
def test_completion_preflight_refuses_before_any_member_move(tmp_path,where):
    req=request(tmp_path/'input');root=tmp_path/'pack';interrupt(req,root,'applying')
    doc=json.loads((root/managed.JOURNAL).read_bytes());dest=root/doc['completion']['path']
    if where=='live':dest.write_bytes(b'foreign')
    elif where=='temporary':dest.with_name('.'+dest.name+'.tmp').write_bytes(b'foreign')
    else:(root/doc['stage']/managed.COMPLETION).unlink()
    before=files(root)
    with pytest.raises(DataError,match='completion'):managed.recover(root)
    assert files(root)==before and not (root/'manifest.json').exists()


def test_staging_abort_preserves_foreign_live_receipt(tmp_path):
    req=request(tmp_path/'input');root=tmp_path/'pack';interrupt(req,root,'completionPartial')
    doc=json.loads((root/managed.JOURNAL).read_bytes());foreign=root/('.moex-success-'+doc['operation']+'.json');foreign.write_bytes(b'owner residue')
    managed.abort(root);assert foreign.read_bytes()==b'owner residue' and not managed.pending(root)


@pytest.mark.parametrize('limit',[19,20])
def test_actual_capped_writes_charge_before_bytes(tmp_path,limit):
    stage=tmp_path/'.moex-stage-test';stage.mkdir();(tmp_path/managed.JOURNAL).write_bytes(b'1234567890')
    check=lambda extra=0:managed.scratch_check(stage,limit,extra)
    with managed.CappedOutput(stage/'pages.bin',check) as output:
        output.write((2).to_bytes(8,'big'))
        if limit==19:
            with pytest.raises(DataError,match='scratch'):output.write(b'xx')
        else:output.write(b'xx')
    assert sum(p.stat().st_size for p in tmp_path.rglob('*') if p.is_file())<=limit
    assert (stage/'pages.bin').stat().st_size==(8 if limit==19 else 10)


def test_gzip_constructor_and_close_bytes_cannot_cross_cap(tmp_path):
    import gzip,random
    raw=random.Random(1).randbytes(4096)
    for limit in (9,10,4100,5000):
        stage=tmp_path/str(limit);stage.mkdir()
        check=lambda extra=0:managed.scratch_check(stage,limit,extra)
        try:
            with managed.CappedOutput(stage/'e.gz',check) as output:
                with gzip.GzipFile(filename='',mode='wb',fileobj=output,mtime=0) as compressed:compressed.write(raw)
        except DataError as error:assert error.error_code=='resource_limit' and limit<5000
        else:assert limit==5000
        assert (stage/'e.gz').stat().st_size<=limit


def test_context_hook_preserves_fixture_bytes_and_rejects_before_context_write(tmp_path):
    from data_provider.moex_publication import _write_instrument
    item=source(count=1)
    ordinary=tmp_path/'ordinary';ordinary.mkdir();expected,members=_write_instrument(ordinary,item)
    capped=tmp_path/'capped';capped.mkdir()
    check=lambda extra=0:managed.scratch_check(capped,10*iss.MIB,extra)
    actual,hashes=_write_instrument(capped,item,_managed_output=lambda path:managed.CappedOutput(path,check),_managed_check=check)
    assert expected==actual and members==hashes
    limited=tmp_path/'limited';limited.mkdir();context_bytes=len(meta.canonical(item['context']))
    def context_check(size):
        assert size==context_bytes
        raise DataError('context reservation',error_code='resource_limit')
    with pytest.raises(DataError,match='context reservation'):_write_instrument(limited,item,_managed_check=context_check)
    assert not list((limited/'context').iterdir())


def test_operation_record_limit_uses_actual_escaped_json_bytes(tmp_path):
    req,root,_=one(tmp_path);record=next(iter(json.loads((root/managed.STATE).read_bytes())['operations'].values()))
    record['policy']['limits']['maxRequests']=15000
    failed=dict(record['attempts'][0],status=None,sha256=None,wireBytes=0,decodedBytes=0,error='\u2603'*1024,retry='retry',errorTruncated=False)
    record['attemptStart']=0;record['attemptEnd']=3000
    record['attempts']=[dict(failed,attempt=i) for i in range(1,3001)]
    record['counters'].update(attempts=3000,wireBytes=0,decodedBytes=0)
    with pytest.raises(DataError,match='record byte limit'):managed.validate_operation(record,record['operation'])


@pytest.mark.parametrize('scheme',['http','https'])
def test_numeric_connect_keeps_original_host_and_tls(monkeypatch,scheme):
    import socket,io
    events=[]
    class Socket:
        def __init__(self,*args):self.number=len([e for e in events if e[0]=='socket']);events.append(('socket',args))
        def settimeout(self,value):assert 0<value<=1
        def connect(self,address):
            events.append(('connect',address))
            if self.number==0:raise OSError('first numeric address fails')
        def close(self):events.append(('close',self.number))
    class Context:
        def wrap_socket(self,sock,server_hostname):events.append(('sni',server_hostname));return sock
    class Connection:
        def __init__(self,host,**kwargs):self.sock=None;self.host=host;self.response_class=None;self.auto_open=None
        def request(self,method,path,headers):
            assert self.auto_open==0 and headers['Host']=='iss.moex.com';events.append(('host',headers['Host']))
        def getresponse(self):
            class Response:
                status=200;fp=None
                def getheaders(self):return []
                def read1(self,n):return b''
                def close(self):pass
            return Response()
        def close(self):
            if self.sock:self.sock.close()
    def forbidden(*args,**kwargs):raise AssertionError('second DNS lookup forbidden')
    monkeypatch.setattr(iss.socket,'socket',Socket);monkeypatch.setattr(iss.socket,'getaddrinfo',forbidden)
    monkeypatch.setattr(iss.http.client,'HTTPConnection',Connection);monkeypatch.setattr(iss.ssl,'create_default_context',lambda:Context())
    port=443 if scheme=='https' else 80
    response=iss.http_transport(scheme+'://iss.moex.com/iss/securities/SiH0.json',1,lambda:1,
        addresses=[(socket.AF_INET,('127.0.0.1',port)),(socket.AF_INET,('127.0.0.2',port))])
    list(response.chunks);response.close()
    assert ('close',0) in events and ('host','iss.moex.com') in events
    assert (('sni','iss.moex.com') in events)==(scheme=='https')


@pytest.mark.parametrize('point',['connect','tls','interrupt'])
def test_connection_deadline_and_interrupt_close_owned_socket(monkeypatch,point):
    import socket
    clock=Clock();closed=[]
    def remaining():
        if clock.elapsed>=1:raise DataError('overall deadline',error_code='resource_limit')
        return 1-clock.elapsed
    class Socket:
        def __init__(self,*args):pass
        def settimeout(self,value):assert 0<value<=1
        def connect(self,address):
            if point=='interrupt':raise KeyboardInterrupt()
            if point=='connect':clock.elapsed=2;raise TimeoutError('connect stall')
        def close(self):closed.append(True)
    class Context:
        def wrap_socket(self,sock,server_hostname):clock.elapsed=2;raise TimeoutError('TLS stall')
    monkeypatch.setattr(iss.socket,'socket',Socket)
    monkeypatch.setattr(iss.ssl,'create_default_context',lambda:Context())
    with pytest.raises(KeyboardInterrupt if point=='interrupt' else DataError):
        iss.http_transport('https://iss.moex.com/iss/securities/SiH0.json',10,remaining,addresses=[(socket.AF_INET,('127.0.0.1',443))])
    assert closed==[True]


def test_overall_expiry_on_last_attempt_is_resource_limit():
    clock=Clock()
    def transport(*args):clock.elapsed=601;raise TimeoutError('last request')
    options=dict(scheme='http',requestsPerSecond=1,timeoutSeconds=30,maxAttempts=1)
    limits=dict(maxRequests=1,maxResponseBytes=65536,maxTotalResponseBytes=65536,maxElapsedSeconds=600,maxScratchBytes=65536)
    client=iss.Client(options,limits,clock=clock,transport=transport)
    with pytest.raises(DataError) as error:client.request('/iss/securities/SiH0.json',{})
    assert error.value.error_code=='resource_limit' and client.attempts==1


@pytest.mark.parametrize('call,count',[(1,0),(2,501),(2,5),(3,5)])
def test_failure_envelope_on_each_traversal_step(call,count):
    base=Transport([minute(T+i*60000) for i in range(count)]);calls=0
    def transport(url,*args):
        nonlocal calls
        calls+=1;response=base(url,*args);doc=json.loads(b''.join(response.chunks))
        if calls==call:doc['errors']=['explicit failure']
        return iss.Response(url,200,{},iter([json.dumps(doc).encode()]))
    options=dict(scheme='http',requestsPerSecond=1,timeoutSeconds=30,maxAttempts=1)
    limits=dict(maxRequests=20,maxResponseBytes=8*iss.MIB,maxTotalResponseBytes=16*iss.MIB,maxElapsedSeconds=600,maxScratchBytes=65536)
    with pytest.raises(DataError,match='failure envelope'):
        list(iss.candles(iss.Client(options,limits,transport=transport,clock=Clock()),'SiH0',T,T+H,lambda *a:None))
    assert calls==call


def test_noop_different_policy_is_receipt_only(tmp_path):
    req,root,_=one(tmp_path);before=authoritative(root);old=set(root.glob('.moex-success-*'))
    value=json.loads(req.read_bytes());value['limits']['maxRequests']=90;value['transport']['requestsPerSecond']=.5
    req.write_text(json.dumps(value));collect.update(req,root,transport=Transport([minute(T,7)]),clock=Clock())
    assert authoritative(root)==before
    receipt=json.loads(next(iter(set(root.glob('.moex-success-*'))-old)).read_bytes())
    assert receipt['noOp'] and receipt['record']['policy']['limits']['maxRequests']==90
    assert receipt['record']['policy']['transport']['requestsPerSecond']==.5


def test_evidence_header_failure_closes_handle(tmp_path):
    def check(extra=0):
        if extra:raise DataError('header cap',error_code='resource_limit')
    path=tmp_path/'e.gz'
    with pytest.raises(DataError,match='header cap'):managed.Evidence(path,'a'*32,check=check)
    path.unlink()  # Windows refuses removal if the failed constructor leaked its handle.
