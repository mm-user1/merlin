from copy import deepcopy
import json
import shutil

import pytest
from data_provider import moex_data as data, moex_manifest as meta
from data_provider.errors import DataError
from ._moex_helpers import T,H,source,published,revisions,phase


@pytest.mark.parametrize('family,secid',[('MXI','MMH0'),('CR','CRH0'),('Si','SiH0'),('BR','BRF0')])
def test_dated_units_case_and_relocation(tmp_path,family,secid):
    item=source(family=family,secId=secid);root,ident=published(tmp_path/'pack',item)
    assert data.inspect_pack(root,verify=True)['verified']
    a=data.load_slice(root,ident,start=T,end=T+4*H)
    assert a.card['secId']==secid and a.card['units']['volume']=='contracts'
    shutil.copytree(root,tmp_path/'relocated',ignore=shutil.ignore_patterns('.pack-lock'))
    b=data.load_slice(tmp_path/'relocated',ident,start=T,end=T+4*H)
    assert a.inputIdentity==b.inputIdentity
    other=deepcopy(item['card']);other['maturity']='2030-03-19'
    assert meta.dated_id(other)!=ident


def test_exact_large_volume_overflow_and_zero(tmp_path):
    item=source(count=2);item['rows']['volumeContracts']=[2**53+1,1]
    item['rows']['low']=-0.0
    item['rows']['positiveVolumeLow']=-0.0
    item['rows']['lastPositiveMinuteOffset']=item['rows']['firstPositiveMinuteOffset'].copy()
    root,ident=published(tmp_path/'pack',item)
    result=data.load_slice(root,ident,start=T,end=T+H,timeframeMinutes=60)
    assert result.bars.volumeContracts.tolist()==[2**53+2]
    assert result.base.low.tolist()==[0.,0.]
    item['rows']['volumeContracts']=[2**63-1,1]
    root,ident=published(tmp_path/'overflow',item)
    with pytest.raises(DataError,match='overflow'):data.load_slice(root,ident,start=T,end=T+H,timeframeMinutes=60)


@pytest.mark.parametrize('change',['duplicate','nonfinite','ohlc','offset','floatVolume','negativeVolume','wrongUnit','outside'])
def test_invalid_prices_and_units(tmp_path,change):
    item=source()
    if change=='duplicate':item['rows'].loc[1,'timestamp']=T
    if change=='nonfinite':item['rows'].loc[0,'high']=float('inf')
    if change=='ohlc':item['rows'].loc[0,'low']=100
    if change=='offset':item['rows'].loc[0,'firstObservedMinuteOffset']=5
    if change=='floatVolume':item['rows']['volumeContracts']=item['rows']['volumeContracts'].astype(float)
    if change=='negativeVolume':item['rows'].loc[0,'volumeContracts']=-1
    if change=='wrongUnit':item['card']['units']['volume']='quote_turnover'
    if change=='outside':item['rows'].loc[0,'tradingDate']='2020-02-01'
    with pytest.raises(DataError):published(tmp_path/'bad',item)


def test_scoped_identity_tails_coverage_and_future(tmp_path):
    item=source(count=60,spans=[phase(T,T+5*H)],scope=(T,T+5*H))
    root,ident=published(tmp_path/'pack',item)
    a=data.load_slice(root,ident,start=T,end=T+90*60000,timeframeMinutes=60)
    changed=deepcopy(item);changed['rows'].loc[59,'high']+=1
    changed['context']['coverage'][0]['end']+=H;changed['context']['assurance']['requestEnd']+=H
    r2,i2=published(tmp_path/'future',changed)
    b=data.load_slice(r2,i2,start=T,end=T+90*60000,timeframeMinutes=60)
    assert a.inputIdentity==b.inputIdentity and a.generationId!=b.generationId
    changed['rows'].loc[17,'high']+=1
    r3,i3=published(tmp_path/'tail',changed)
    c=data.load_slice(r3,i3,start=T,end=T+90*60000,timeframeMinutes=60)
    assert a.bars.equals(c.bars) and a.inputIdentity!=c.inputIdentity
    changed=deepcopy(item);changed['rows'].loc[0,['firstObservedMinuteOffset','firstPositiveMinuteOffset','lastPositiveMinuteOffset']]=2
    r4,i4=published(tmp_path/'offset',changed)
    assert data.load_slice(r4,i4,start=T,end=T+90*60000,timeframeMinutes=60).inputIdentity!=a.inputIdentity


def test_touched_hash_no_unrelated_member_and_no_future_decode(tmp_path,monkeypatch):
    from data_provider.moex_publication import publish_pack
    a,b=source(),source(family='BR',secId='BRF0')
    doc=publish_pack(tmp_path/'pack',[a,b],provenance=['fixture'])
    untouched=next(e for e in doc['instruments'] if e['card']['family']=='BR')
    (tmp_path/'pack'/untouched['prices']).write_bytes(b'tampered')
    calls=[];real=data.read_prices
    def bounded(path,**kwargs):
        calls.append(kwargs);return real(path,**kwargs)
    monkeypatch.setattr(data,'read_prices',bounded)
    result=data.load_slice(tmp_path/'pack',meta.dated_id(a['card']),start=T,end=T+H)
    assert len(result.base)==12 and calls==[dict(start=T,end=T+H)]
    with pytest.raises(DataError,match='integrity'):data.inspect_pack(tmp_path/'pack',verify=True)
    entry=next(e for e in doc['instruments'] if e['card']['family']=='Si')
    path=tmp_path/'pack'/entry['context'];path.write_bytes(path.read_bytes()+b' ')
    with pytest.raises(DataError,match='integrity'):data.load_slice(tmp_path/'pack',meta.dated_id(a['card']),start=T,end=T+H)


def test_request_limits_and_closed_schema(tmp_path):
    root,ident=published(tmp_path/'pack')
    for args in [dict(start=T+1,end=T+H),dict(start=T,end=meta.MAX_STAMP+1),dict(start=T,end=T+H,timeframeMinutes=30)]:
        with pytest.raises(DataError):data.load_slice(root,ident,**args)
    path=root/'manifest.json';raw=json.loads(path.read_text());raw['extra']=1
    path.write_text(json.dumps(raw))
    with pytest.raises(DataError,match='exactly'):data.inspect_pack(root)


@pytest.mark.parametrize('mutation',['signedZero','blockReference'])
def test_full_inspection_checks_semantics_after_valid_reseal(tmp_path,mutation):
    root,ident=published(tmp_path/'pack')
    doc=json.loads((root/'manifest.json').read_text())
    entry=doc['instruments'][0];path=root/entry['prices']
    frame=data.read_prices(path)
    if mutation=='signedZero':frame.loc[0,'low']=-0.0
    else:frame.loc[0,'blockStart']+=300000
    pa,pq=data.require_pyarrow()
    pq.write_table(pa.Table.from_pandas(frame,schema=data.arrow_schema(),preserve_index=False),path)
    doc['members'][entry['prices']]=dict(bytes=path.stat().st_size,sha256=meta.file_sha256(path))
    doc['generationId']=meta.digest({k:v for k,v in doc.items() if k!='generationId'})
    (root/'manifest.json').write_bytes(meta.canonical(doc))
    assert data.inspect_pack(root)['manifest']['generationId']==doc['generationId']
    with pytest.raises(DataError,match='signed zero|outside referenced block'):
        data.inspect_pack(root,verify=True)


def test_metadata_limit_and_mutation_during_bounded_read(tmp_path,monkeypatch):
    root,ident=published(tmp_path/'pack')
    with monkeypatch.context() as patch:
        patch.setattr(meta,'MAX_JSON',64)
        with pytest.raises(DataError,match='size limit'):data.inspect_pack(root)
    real=data.read_prices
    def replace_after_decode(path,**kwargs):
        result=real(path,**kwargs)
        path.write_bytes(path.read_bytes()+b'changed')
        return result
    monkeypatch.setattr(data,'read_prices',replace_after_decode)
    with pytest.raises(DataError,match='integrity'):data.load_slice(root,ident,start=T,end=T+H)


def test_coverage_reason_and_full_date_are_semantic(tmp_path):
    item=source();root,ident=published(tmp_path/'original',item)
    old=data.load_slice(root,ident,start=T,end=T+H,timeframeMinutes=1440)
    changed=deepcopy(item);changed['context']['coverage'][0]['reason']='different assurance reason'
    r2,i2=published(tmp_path/'coverage',changed)
    assert data.load_slice(r2,i2,start=T,end=T+H,timeframeMinutes=1440).inputIdentity!=old.inputIdentity
    changed=deepcopy(item)
    changed['context']['calendar']['dates'][0]['revisions'][0]['components'][0]['end']+=H
    changed['context']['calendar']['dates'][0]['revisions'][0]['dateScope']['end']+=H
    r3,i3=published(tmp_path/'daily',changed)
    assert data.load_slice(r3,i3,start=T,end=T+H,timeframeMinutes=1440).inputIdentity!=old.inputIdentity


def _dated(item,listing,maturity):
    item['card'].update(listing=listing,maturity=maturity)
    item['card']['dateEvidence']=[dict(kind=k,value=v,precision='date',source='scenario') for k,v in [('listing',listing),('maturity',maturity)]]


@pytest.mark.parametrize('listing,maturity',[('2039-01-01','2040-03-19'),('2010-01-01','2011-03-19')])
def test_lifetime_at_publication_inspection_and_bounded_read(tmp_path,listing,maturity):
    item=source(count=1);_dated(item,listing,maturity)
    with pytest.raises(DataError,match='contract lifetime'):published(tmp_path/'publication',item)
    root,old_id=published(tmp_path/'resealed',source(count=1))
    doc=json.loads((root/'manifest.json').read_bytes());entry=doc['instruments'][0]
    entry['card']=item['card'];ident=meta.dated_id(entry['card']);entry['instrumentId']=ident
    for key in ('prices','context'):
        old=entry[key];new=old.replace(old_id,ident)
        (root/old).rename(root/new);entry[key]=new;doc['members'][new]=doc['members'].pop(old)
    doc['generationId']=meta.digest({k:v for k,v in doc.items() if k!='generationId'})
    (root/'manifest.json').write_bytes(meta.canonical(doc))
    assert data.inspect_pack(root)['manifest']['generationId']==doc['generationId']
    with pytest.raises(DataError,match='contract lifetime'):data.inspect_pack(root,verify=True)
    for strict in (True,False):
        with pytest.raises(DataError,match='contract lifetime'):data.load_slice(root,ident,start=T,end=T+H,strict=strict)


def test_inclusive_trading_date_bounds_admit_prior_evening(tmp_path):
    item=source(stamp=[T-H,T],spans=[phase(T-H,T+H)],scope=(T-H,T+H))
    _dated(item,'2020-01-01','2020-01-01')
    root,ident=published(tmp_path/'pack',item)
    assert data.inspect_pack(root,verify=True)['verified']
    result=data.load_slice(root,ident,start=T-H,end=T+H,timeframeMinutes=1440)
    assert result.bars.volumeContracts.tolist()==[3] and result.bars.availableAt.tolist()==[T+H]
    for key in ('listing','maturity'):
        broken=deepcopy(item)
        next(x for x in broken['card']['dateEvidence'] if x['kind']==key)['value']='2020-01-02'
        with pytest.raises(DataError,match='matching date evidence'):published(tmp_path/key,broken)


def test_returned_nested_metadata_has_no_session_alias(tmp_path):
    root,ident=published(tmp_path/'pack')
    with data.read_session(root) as session:
        first=session.load_slice(ident,start=T,end=T+H)
        expected=deepcopy(first.card)
        first.card['units']['price']='corrupted'
        first.card['dateEvidence'][0]['value']='1900-01-01'
        first.card['financial']['references'].append('caller')
        second=session.load_slice(ident,start=T,end=T+H)
    fresh=data.load_slice(root,ident,start=T,end=T+H)
    assert second.card==fresh.card==expected
    assert first.inputIdentity==second.inputIdentity==fresh.inputIdentity
    assert first.generationId==second.generationId==fresh.generationId


def test_v1_is_explicitly_refused_before_decode(tmp_path,monkeypatch):
    root,ident=published(tmp_path/'pack')
    doc=json.loads((root/'manifest.json').read_bytes());doc['schema']='merlin.moex-market-pack.v1'
    (root/'manifest.json').write_bytes(meta.canonical(doc))
    monkeypatch.setattr(data,'read_prices',lambda *a,**k:pytest.fail('old format decoded'))
    for operation in (lambda:data.inspect_pack(root),lambda:data.load_slice(root,ident,start=T,end=T+H)):
        with pytest.raises(DataError) as error:operation()
        assert error.value.error_code=='unsupported_format'


def positive_records():
    rows=data.canonical_rows(source(count=2)['rows']).to_dict('records')
    rows[0]['volumeContracts']=0
    rows[0].update(dict.fromkeys(data.POSITIVE))
    rows[1]['volumeContracts']=2**53+1
    return rows


def test_positive_nulls_physical_roundtrip_and_empty_identity(tmp_path):
    item=source(count=2);item['rows']=positive_records()
    root,ident=published(tmp_path/'mixed',item)
    doc=data.inspect_pack(root,verify=True)['manifest'];path=root/doc['instruments'][0]['prices']
    pa,pq=data.require_pyarrow();table=pq.read_table(path)
    for name in data.POSITIVE:
        assert table[name].null_count==1 and table[name][0].as_py() is None
    frame=data.read_prices(path)
    assert all(frame[n].dtype==object and frame[n].iloc[0] is None for n in data.POSITIVE)
    assert frame.volumeContracts.tolist()==[0,2**53+1]
    with data.read_session(root) as session:
        records=session.execution_context(ident,start=T,end=T+H)['rows']
    assert records==item['rows']
    assert type(records[1]['firstPositiveMinuteOffset']) is int
    assert type(records[1]['positiveVolumeOpen']) is float
    for label,rows in [('zero',records[:1]),('empty',[])]:
        item['rows']=rows;r,key=published(tmp_path/label,item)
        a=data.load_slice(r,key,start=T,end=T+H)
        assert a.inputIdentity==data.load_slice(r,key,start=T,end=T+H).inputIdentity
        assert all(a.base[n].dtype==object for n in data.POSITIVE)


@pytest.mark.parametrize('bad',['missing','floatOffset','boolOffset','nan','pdNA','partial','boolPrice','floatVolume'])
def test_original_record_and_dataframe_positive_admission(bad):
    import pandas as pd
    rows=positive_records()
    if bad=='missing':rows[0].pop(data.POSITIVE[0])
    elif bad=='floatOffset':rows[1]['firstPositiveMinuteOffset']=0.0
    elif bad=='boolOffset':rows[1]['firstPositiveMinuteOffset']=False
    elif bad=='nan':rows[0]['positiveVolumeOpen']=float('nan')
    elif bad=='pdNA':rows[0]['positiveVolumeOpen']=pd.NA
    elif bad=='partial':rows[0]['firstPositiveMinuteOffset']=0
    elif bad=='boolPrice':rows[1]['positiveVolumeOpen']=True
    else:rows[1]['volumeContracts']=float(2**53+1)
    with pytest.raises(DataError):data.canonical_rows(rows)
    if bad!='missing':
        frame=pd.DataFrame({n:pd.Series([r[n] for r in rows],dtype=object if n in data.POSITIVE else None) for n in data.COLUMNS})
        with pytest.raises(DataError):data.canonical_rows(frame)


@pytest.mark.parametrize('field,value',[('positiveVolumeOpen',float('nan')),('firstPositiveMinuteOffset',0),('positiveVolumeLow',-0.0)])
def test_physical_valid_values_cannot_masquerade_as_null(tmp_path,field,value):
    item=source(count=2);item['rows']=positive_records();root,_=published(tmp_path/'pack',item)
    path=root/data.inspect_pack(root)['manifest']['instruments'][0]['prices']
    pa,pq=data.require_pyarrow();table=pq.read_table(path);values=table[field].to_pylist();values[0]=value
    array=pa.array(values,type=data.arrow_schema().field(field).type,from_pandas=False)
    assert array[0].is_valid
    table=table.set_column(table.schema.get_field_index(field),field,array);pq.write_table(table,path)
    with pytest.raises(DataError,match='nonfinite|presence|signed zero'):data.read_prices(path)


@pytest.mark.parametrize('case',['open','close','single','adjacent','volume','nested','containment'])
def test_positive_row_implied_constraints(case):
    row=data.canonical_rows(source(count=2)['rows']).to_dict('records')[1]
    if case=='open':row['positiveVolumeOpen']+=.5
    elif case=='close':row['positiveVolumeClose']-=.5
    elif case in ('single','adjacent'):
        row['lastObservedMinuteOffset']=row['lastPositiveMinuteOffset']=0 if case=='single' else 1
        row['positiveVolumeHigh']-=.5
    elif case=='volume':row['volumeContracts']=1
    elif case=='nested':row['firstObservedMinuteOffset']=1
    else:row['positiveVolumeHigh']+=1
    with pytest.raises(DataError):data.canonical_rows([row])


def test_positive_signed_zero_publication_and_exact_mask_hash(tmp_path,monkeypatch):
    import hashlib
    import numpy as np
    rows=positive_records();rows[1]['low']=rows[1]['positiveVolumeLow']=-0.0
    item=source(count=2);item['rows']=rows;root,ident=published(tmp_path/'pack',item)
    consumed=data.read_prices(root/data.inspect_pack(root)['manifest']['instruments'][0]['prices'])
    assert not np.signbit(consumed.positiveVolumeLow.iloc[1])
    calls=[];real=hashlib.sha256
    class Capture:
        def __init__(self,body=b''):self.inner=real(body);self.chunks=[];calls.append(self.chunks)
        def update(self,body):self.chunks.append(body);self.inner.update(body)
        def hexdigest(self):return self.inner.hexdigest()
        def digest(self):return self.inner.digest()
    monkeypatch.setattr(data.hashlib,'sha256',Capture)
    data.load_slice(root,ident,start=T,end=T+H)
    chunks=next(c for c in calls if b'moex.positive-volume.v1\0' in c)
    index=chunks.index(b'moex.positive-volume.v1\0');block=chunks[index:]
    expected=[b'moex.positive-volume.v1\0',(2).to_bytes(8,'little'),b'\0\1']
    for n in data.POSITIVE:
        expected.extend([n.encode()+b'\0',np.array([consumed[n].iloc[1]],dtype='<f8' if n in data.POSITIVE_PRICES else '<i8').tobytes()])
    assert block==expected
