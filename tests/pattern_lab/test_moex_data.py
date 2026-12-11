from copy import deepcopy
from datetime import datetime, timedelta
from fractions import Fraction
import hashlib
import json
import shutil

import numpy as np
import pandas as pd
import pytest
from data_provider import moex_data as data, moex_manifest as meta
from data_provider.errors import DataError, DataProviderError, PendingError
from moex_execution import execute, validate
from ._moex_helpers import T,H,STEP,source,published,revisions,phase
from ._moex_account_helpers import minute_market, prepared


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


# Maintained provider boundaries promoted from the T03-8 independent review.
def membership(root):
    return {
        p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else None
        for p in root.rglob("*")
    }


@pytest.mark.parametrize("operation,marker", [("inspect", ".moex-update.json"), ("read", "..moex-update.json.tmp")])
def test_legacy_pending_read_preserves_membership(tmp_path, operation, marker):
    root, ident = published(tmp_path / "pack", source(count=1))
    (root / marker).write_bytes(meta.canonical({"schema": "moex.update.v2"}))
    (root / ".pack-lock").unlink()
    before = membership(root)
    with pytest.raises(DataProviderError) as err:
        if operation == "inspect":
            data.inspect_pack(root, verify=True)
        else:
            data.load_slice(root, ident, start=T, end=T + H)
    after = membership(root)
    print(operation, marker, err.value.error_code, "added", sorted(after.keys() - before.keys()))
    assert after == before, "An ordinary pending refusal changed the directory"


def test_current_and_legacy_market_controls(tmp_path):
    root, _ = published(tmp_path / "current", source(count=1))
    (root / ".pack-lock").unlink()
    assert data.inspect_pack(root, verify=True)["verified"] and (root / ".pack-lock").is_file()
    root = tmp_path / "historical"
    root.mkdir()
    (root / "manifest.json").write_bytes(meta.canonical({"schema": "merlin.moex-market-pack.v2"}))
    before = membership(root)
    with pytest.raises(DataError) as err:
        data.inspect_pack(root, verify=True)
    assert err.value.error_code == "unsupported_format" and membership(root) == before


@pytest.mark.parametrize("field", ["firstPositiveMinuteOffset", "positiveVolumeOpen"])
def test_duration_scalar_cannot_be_a_price_or_offset(tmp_path, field):
    item = source(count=1)
    records = item["rows"].to_dict("records")
    records[0][field] = np.timedelta64(int(records[0][field]), "ns")
    item["rows"] = records
    try:
        root, ident = published(tmp_path / "duration", item)
    except DataError:
        return
    with data.read_session(root) as session:
        value = session.execution_context(ident, start=T, end=T + STEP)["rows"][0][field]
    pytest.fail(f"{records[0][field]!r} published as {type(value).__name__} {value!r} in {field}")


def test_integral_record_volume_round_trip(tmp_path):
    item = source(count=2)
    records = item["rows"].to_dict("records")
    records[0]["volumeContracts"] = np.int64(1)
    records[1]["volumeContracts"] = np.uint64(2**53 + 1)
    item["rows"] = records
    root, ident = published(tmp_path / "wide", item)
    with data.read_session(root) as session:
        values = [r["volumeContracts"] for r in session.execution_context(ident, start=T, end=T + 2 * STEP)["rows"]]
    assert values == [1, 2**53 + 1] and all(type(v) is int for v in values)


def test_supported_outgoing_bracket_at_incoming_zero(tmp_path):
    item = minute_market([(0, 101, 102, 100, 101, 1), (7, 101, 121, 100, 120, 1), (10, 96, 96, 96, 96, 0)])
    account = prepared(tmp_path, item=item, end=T + 3 * STEP)
    result = execute(account)
    assert validate(account, result)
    assert [(f["phase"], f["price"], f["markSource"]) for f in result["fills"]] == [
        ("open", 2020, T + 7 * 60000), ("bucketEnd", 2400, T + 7 * 60000)
    ]
    assert result["fills"][1]["time"] == T + 2 * STEP and result["fills"][1]["reasons"] == ["target"]
    assert result["unavailable"][0]["reason"] == "zeroVolume" and result["unresolvedExposure"] == 0
    assert result["diagnostic"]["equity"] == 10130200 and result["diagnostic"]["fees"] == 2800


def test_leading_zero_observation_and_execution_same_pack(tmp_path):
    from tools.pattern_lab.moex_accounts import prepare
    from tests.pattern_lab._moex_account_helpers import policy, decision

    item = minute_market([(0, 101, 102, 100, 101, 1), (5, 101, 101, 101, 101, 0), (7, 120, 120, 120, 120, 1)])
    root, ident = published(tmp_path / "leading", item)
    window = dict(start=T + STEP, end=T + 2 * STEP, warmupStart=T)
    with data.read_session(root) as session:
        rows = session.execution_context(ident, **window)["rows"]
        row = rows[1]
        assert [row[k] for k in data.OBSERVATIONS] == [
            T + STEP, T + 2 * STEP, 101.0, 120.0, 101.0, 120.0, 1, 0, 2, "2020-01-01", T
        ]
        assert [row[k] for k in data.POSITIVE] == [120.0] * 4 + [2, 2]
        bars = session.load_slice(ident, **window).bars
        assert bars.iloc[-1].open == 101 and bars.iloc[-1].close == 120
    account = prepare(root, ident, **window, policy=policy(), decisions=[decision()])
    result = execute(account)
    assert validate(account, result) and result["completed"] and result["fills"] == []
    assert result["dispositions"][0]["reason"] == "outsideFrozenBand"
    assert result["diagnostic"]["equity"] == 10000000 and result["diagnostic"]["fees"] == 0


@pytest.mark.parametrize('representation', ['records', 'objectColumn'])
@pytest.mark.parametrize('field,value', [
    ('timestamp', np.timedelta64(T, 'ns')),
    ('end', np.datetime64('2020-01-01')),
    ('volumeContracts', np.timedelta64(1, 's')),
    ('firstObservedMinuteOffset', timedelta(0)),
    ('lastObservedMinuteOffset', np.timedelta64('NaT')),
    ('blockStart', pd.NaT),
    ('open', np.timedelta64(1, 'ns')),
    ('high', np.datetime64('NaT')),
    ('low', datetime(2020, 1, 1)),
    ('close', pd.Timedelta(1, 'ns')),
    ('positiveVolumeOpen', np.timedelta64(1, 'ns')),
    ('positiveVolumeHigh', np.timedelta64(1, 'ms')),
    ('positiveVolumeLow', np.datetime64('NaT')),
    ('positiveVolumeClose', pd.NaT),
    ('firstPositiveMinuteOffset', np.timedelta64(0, 'ns')),
    ('lastPositiveMinuteOffset', np.timedelta64('NaT')),
])
def test_temporal_publication_refusal(tmp_path, representation, field, value):
    item = source(count=1)
    if representation == 'records':
        item['rows'] = item['rows'].to_dict('records')
        item['rows'][0][field] = value
    else:
        item['rows'][field] = pd.Series([value], dtype=object)
    with pytest.raises(DataError):
        published(tmp_path/'temporal', item)


@pytest.mark.parametrize('field,value', [
    ('positiveVolumeOpen', True), ('positiveVolumeOpen', '1'),
    ('positiveVolumeOpen', 1+0j), ('positiveVolumeOpen', [1]),
    ('positiveVolumeOpen', float('inf')), ('positiveVolumeOpen', 10**400),
    ('open', 10**400), ('open', Fraction(10)), ('firstPositiveMinuteOffset', 0.0),
    ('firstPositiveMinuteOffset', np.bool_(False)),
])
def test_nonnumeric_publication_domain_errors(tmp_path, field, value):
    item = source(count=1); item['rows'] = item['rows'].to_dict('records')
    item['rows'][0][field] = value
    with pytest.raises(DataError):
        published(tmp_path/'invalid', item)


@pytest.mark.parametrize('representation', ['records', 'objectPositive'])
def test_genuine_numeric_scalar_publication(tmp_path, representation):
    item = source(count=1); rows = item['rows'].to_dict('records')
    for field in (*data.INTS, *data.POSITIVE_OFFSETS):
        rows[0][field] = np.int64(rows[0][field])
    for field in (*data.PRICES, *data.POSITIVE_PRICES):
        rows[0][field] = np.int64(rows[0][field])
    rows[0]['high'] = np.float32(rows[0]['high'])
    rows[0]['positiveVolumeHigh'] = np.float64(rows[0]['positiveVolumeHigh'])
    item['rows'] = rows if representation == 'records' else pd.DataFrame({
        n: pd.Series([rows[0][n]], dtype=object if n in data.POSITIVE else None) for n in data.COLUMNS})
    root, ident = published(tmp_path/'numeric', item)
    with data.read_session(root) as session:
        result = session.execution_context(ident, start=T, end=T+STEP)['rows'][0]
    assert result == rows[0]
    assert all(type(result[n]) is int for n in (*data.INTS, *data.POSITIVE_OFFSETS))
    assert all(type(result[n]) is float for n in (*data.PRICES, *data.POSITIVE_PRICES))


@pytest.mark.parametrize('volumes', [(1, 2**53+1), (np.int64(1), np.int64(2**53+1)),
                                     (np.uint64(1), np.uint64(2**63-1))])
def test_integer_record_controls(tmp_path, volumes):
    item = source(count=2); item['rows'] = item['rows'].to_dict('records')
    for row, volume in zip(item['rows'], volumes): row['volumeContracts'] = volume
    root, ident = published(tmp_path/'integers', item)
    with data.read_session(root) as session:
        values = [r['volumeContracts'] for r in session.execution_context(ident, start=T, end=T+2*STEP)['rows']]
    assert values == list(volumes) and all(type(v) is int for v in values)


@pytest.mark.parametrize('field', data.INTS)
@pytest.mark.parametrize('kind', ['overflow', 'float', 'bool'])
def test_original_integer_field_admission(field, kind):
    rows = source(count=1)['rows'].to_dict('records')
    limit = 2**63-1 if field == 'volumeContracts' else meta.MAX_STAMP
    rows[0][field] = np.uint64(limit+1) if kind == 'overflow' else float(rows[0][field]) if kind == 'float' else False
    with pytest.raises(DataError): data.canonical_rows(rows)


def test_integer_dataframe_provenance_and_empty_dtypes():
    frame = source(count=1)['rows']; frame['volumeContracts'] = frame.volumeContracts.astype(float)
    with pytest.raises(DataError): data.canonical_rows(frame)
    empty = data.canonical_rows([])
    assert list(empty.columns) == list(data.COLUMNS) and len(empty) == 0
    assert all(empty[n].dtype == np.dtype('int64') for n in data.INTS)
    assert all(empty[n].dtype == np.dtype('float64') for n in data.PRICES)
    assert all(empty[n].dtype == object for n in data.POSITIVE)
    assert empty.tradingDate.dtype == object


@pytest.mark.parametrize('marker,operation,existing', [
    ('.moex-update.json', 'read', False),
    ('..moex-update.json.tmp', 'inspect', False),
    ('.collection.json.tmp', 'inspect', False),
    ('.manifest.json.tmp', 'read', False),
    ('.moex-stage-partial', 'inspect', False),
    ('.moex-incomplete.json', 'read', False),
    ('.moex-update.json', 'inspect', True),
    ('.moex-stage-partial', 'read', True),
    ('.moex-incomplete.json', 'inspect', True),
])
def test_pending_barrier_membership(tmp_path, marker, operation, existing):
    root, ident = published(tmp_path/'pack', source(count=1))
    path = root/marker
    if marker.startswith('.moex-stage-'): path.mkdir()
    else: path.write_bytes(b'{partial foreign marker')
    if not existing: (root/'.pack-lock').unlink()
    before = membership(root)
    with pytest.raises(DataProviderError) as error:
        if operation == 'inspect': data.inspect_pack(root, verify=True)
        else: data.load_slice(root, ident, start=T, end=T+H)
    assert error.value.error_code == ('pending_publication' if marker == '.moex-incomplete.json' else 'pending_operation')
    assert membership(root) == before


@pytest.mark.parametrize('existing', [False, True])
def test_incomplete_without_manifest_preserves_pending_error(tmp_path, existing):
    root, _ = published(tmp_path/'pack', source(count=1))
    (root/'manifest.json').unlink()
    (root/'.moex-incomplete.json').write_bytes(b'partial')
    if not existing: (root/'.pack-lock').unlink()
    before = membership(root)
    with pytest.raises(PendingError): data.inspect_pack(root)
    assert membership(root) == before


# Original-scalar and read-entry controls promoted from the T03-9 review.
@pytest.mark.parametrize("kind", ["present", "missing"])
def test_nullable_integer_observation(tmp_path, kind):
    item = source(count=1)
    item["rows"]["volumeContracts"] = pd.Series(
        [1 if kind == "present" else pd.NA], dtype="Int64")
    if kind == "missing":
        with pytest.raises(DataError):
            published(tmp_path / "pack", item)
        return
    root, ident = published(tmp_path / "pack", item)
    with data.read_session(root) as session:
        value = session.execution_context(ident, start=T, end=T+STEP)["rows"][0]["volumeContracts"]
    assert value == 1 and type(value) is int


def test_reordered_columns_and_nondefault_index(tmp_path):
    item = source(count=2)
    item["rows"].index = pd.Index([30, 10], name="input_row")
    item["rows"] = item["rows"].loc[:, list(reversed(data.COLUMNS))]
    canonical = data.canonical_rows(item["rows"])
    assert canonical.index.equals(item["rows"].index) and canonical.index.name == "input_row"
    assert tuple(canonical.columns) == data.COLUMNS
    assert canonical.timestamp.tolist() == [T, T+STEP]
    with pytest.raises(DataError, match="unordered"):
        data.canonical_rows(item["rows"].iloc[::-1])
    root, ident = published(tmp_path / "ordered", item)
    with data.read_session(root) as session:
        assert session.execution_context(ident, start=T, end=T+2*STEP)["rows"] == canonical.to_dict("records")


def test_outgoing_saved_ledger(tmp_path):
    item = minute_market([(0, 101, 102, 100, 101, 1), (7, 101, 121, 100, 120, 1), (10, 96, 96, 96, 96, 0)])
    account = prepared(tmp_path, item=item, end=T+3*STEP)
    path = tmp_path / "outgoing.json"
    path.write_text(json.dumps(execute(account), allow_nan=False), encoding="utf-8")
    ledger = json.loads(path.read_bytes())
    assert validate(account, ledger)
    final_fill = ledger["fills"][-1]
    assert final_fill["reasons"] == ["target"] and final_fill["time"] == T+2*STEP
    assert final_fill["markSource"] == T+STEP+2*60000
    assert ledger["unavailable"][0]["reason"] == "zeroVolume"
    assert ledger["unresolvedExposure"] == 0
    assert ledger["diagnostic"]["equity"] == 10130200 and ledger["diagnostic"]["fees"] == 2800


@pytest.mark.parametrize("fill", [True, np.timedelta64(1, "ns"), 1.0], ids=["bool","duration","float"])
def test_sparse_observation_scalar_at_publication(tmp_path, fill):
    item = source(count=1)
    series = pd.Series(pd.arrays.SparseArray([fill], dtype=pd.SparseDtype("int64", fill)))
    item["rows"]["volumeContracts"] = series
    column = item["rows"]["volumeContracts"]
    value = column.iloc[0]
    assert column.array.npoints == 0 and type(value) is type(fill)
    print("input", column.dtype, type(value).__name__, repr(value))
    try:
        root, ident = published(tmp_path / "sparse", item)
    except DataError:
        return
    with data.read_session(root) as session:
        value = session.execution_context(ident, start=T, end=T+STEP)["rows"][0]["volumeContracts"]
    pytest.fail(f"{fill!r} published and read back as {value!r} ({type(value).__name__})")


def test_temporal_open_in_existing_float_column(tmp_path):
    item = source(count=1)
    column = pd.arrays.SparseArray([10.0], dtype=pd.SparseDtype("float64", 10.0))
    column.fill_value = np.timedelta64(10, "ns")
    item["rows"]["open"] = pd.Series(column)
    incoming = item["rows"]["open"].iloc[0]
    assert column.npoints == 0 and type(incoming) is np.timedelta64
    print("original observational open", repr(incoming), "dtype", item["rows"]["open"].dtype)
    try:
        root, ident = published(tmp_path / "duration-price", item)
    except DataError:
        return
    with data.read_session(root) as session:
        value = session.execution_context(ident, start=T, end=T+STEP)["rows"][0]["open"]
    pytest.fail(f"{incoming!r} published and read back as {value!r} ({type(value).__name__})")


@pytest.mark.parametrize('layout,expected', [
    ('absent', 'missing_data_root'),
    ('absent-parent', 'missing_parent_directory'),
    ('regular-file', 'missing_data_root'),
])
def test_ordinary_root_diagnostic(tmp_path, layout, expected):
    root = tmp_path/'pack'
    if layout == 'absent-parent': root = root/'child'
    if layout == 'regular-file': root.write_bytes(b'fixture')
    before = membership(tmp_path)
    with pytest.raises(DataError) as caught: data.inspect_pack(root)
    assert type(caught.value) is DataError and caught.value.error_code == expected
    assert membership(tmp_path) == before


def test_read_session_missing_root_diagnostic(tmp_path):
    before = membership(tmp_path)
    with pytest.raises(DataError) as caught:
        with data.read_session(tmp_path/'absent'): pytest.fail('missing root admitted')
    assert type(caught.value) is DataError and caught.value.error_code == 'missing_data_root'
    assert membership(tmp_path) == before


@pytest.mark.parametrize('field', data.PRICES)
def test_sparse_boolean_observation_price_refuses_before_coercion(tmp_path, field):
    item = source(count=1)
    for name in (*data.PRICES, *data.POSITIVE_PRICES): item['rows'][name] = 1.0
    column = pd.arrays.SparseArray([1.0], dtype=pd.SparseDtype('float64', 1.0))
    column.fill_value = True
    item['rows'][field] = pd.Series(column)
    incoming = item['rows'][field]
    assert incoming.array.npoints == 0 and type(incoming.iloc[0]) is bool
    assert type(next(iter(incoming))) is bool
    with pytest.raises(DataError, match='real numeric prices'):
        published(tmp_path/'boolean', item)


@pytest.mark.parametrize('field', [n for n in data.INTS if n != 'volumeContracts'] + ['high', 'low', 'close'])
def test_sparse_temporal_observation_families(tmp_path, field):
    item = source(count=1); value = item['rows'][field].iloc[0]
    primitive = 'int64' if field in data.INTS else 'float64'
    column = pd.arrays.SparseArray([value], dtype=pd.SparseDtype(primitive, value))
    column.fill_value = np.timedelta64(int(value), 'ns')
    item['rows'][field] = pd.Series(column)
    incoming = item['rows'][field]
    assert incoming.array.npoints == 0 and type(incoming.iloc[0]) is np.timedelta64
    assert type(next(iter(incoming))) is np.timedelta64
    with pytest.raises(DataError, match='exact integers|real numeric prices'):
        published(tmp_path/'temporal', item)


@pytest.mark.parametrize('field,dtype', [('end', 'Int64'), ('open', 'Float64'), ('close', 'Float64')])
def test_nullable_missing_observation_domain_error(tmp_path, field, dtype):
    item = source(count=1); item['rows'][field] = pd.Series([pd.NA], dtype=dtype)
    assert item['rows'][field].iloc[0] is pd.NA
    with pytest.raises(DataError): published(tmp_path/'missing', item)


@pytest.mark.parametrize('representation', ['sparse', 'nullable'])
@pytest.mark.parametrize('price_kind', ['integer', 'real'])
def test_genuine_extension_observation_roundtrip(tmp_path, representation, price_kind):
    item = source(count=2); frame = item['rows']
    frame['volumeContracts'] = [1, 2**53+1]
    if price_kind == 'real':
        for name in (*data.PRICES, *data.POSITIVE_PRICES): frame[name] = frame[name]+.25
    expected = frame.to_dict('records')
    for name in (*data.INTS, *data.PRICES):
        integral = name in data.INTS or price_kind == 'integer'
        values = [int(v) if integral else float(v) for v in frame[name]]
        if representation == 'sparse':
            column = pd.arrays.SparseArray(values, dtype=pd.SparseDtype('int64' if integral else 'float64', values[0]))
            assert column.npoints == (0 if values[0] == values[1] else 1)
            frame[name] = pd.Series(column)
        else: frame[name] = pd.Series(values, dtype='Int64' if integral else 'Float64')
        assert all(isinstance(v, (int, np.integer) if integral else (float, np.floating)) for v in frame[name])
    root, ident = published(tmp_path/'numeric', item)
    with data.read_session(root) as session:
        rows = session.execution_context(ident, start=T, end=T+2*STEP)['rows']
    assert rows == expected
    assert all(type(row[n]) is int for row in rows for n in data.INTS)
    assert all(type(row[n]) is float for row in rows for n in data.PRICES)


# Exact physical and guarded round trips promoted from the T03-10 review.
@pytest.mark.parametrize("stored_dtype,fill", [
    ("int64", np.int64(1)),
    ("uint64", np.uint64(1)),
    ("uint64", np.int64(1)),
    ("int64", np.uint64(1)),
], ids=["signed", "unsigned", "unsigned-storage-signed-fill", "signed-storage-unsigned-fill"])
def test_wide_sparse_contract_volume(tmp_path, stored_dtype, fill):
    _, pq = data.require_pyarrow()
    item = source(count=2)
    wide = 2**53 + 1
    stored = np.array([1, wide], dtype=stored_dtype)
    column = pd.arrays.SparseArray(stored, dtype=pd.SparseDtype(stored_dtype, fill))
    item["rows"]["volumeContracts"] = pd.Series(column)
    incoming = item["rows"]["volumeContracts"]
    assert incoming.array.npoints == 1
    first, second = incoming
    assert type(first) is type(fill) and type(second) is stored.dtype.type
    assert [int(first), int(second)] == [1, wide]
    print("original volumes", repr(first), repr(second), "sparse dtype", incoming.dtype)
    root, ident = published(tmp_path / "market", item)
    with data.read_session(root) as session:
        rows = session.execution_context(ident, start=T, end=T+2*STEP)["rows"]
        member = root / session.manifest["instruments"][0]["prices"]
        physical = pq.read_table(member, columns=["volumeContracts"]).column(0).to_pylist()
    values = [row["volumeContracts"] for row in rows]
    print("pandas dense dtype", np.asarray(incoming).dtype, "physical Parquet", physical, "guarded readback", values)
    assert physical == values
    assert all(type(value) is int for value in values)
    assert values == [1, wide]


@pytest.mark.parametrize('wide,valid', [(2**53+1, True), (2**63-1, True), (2**63, False)])
def test_mixed_sparse_volume_index_and_bounds(tmp_path, wide, valid):
    item = source(count=2)
    frame = item['rows']; frame.index = pd.Index([30, 10], name='input_row')
    stored = np.array([1, wide], dtype='uint64')
    column = pd.arrays.SparseArray(stored, dtype=pd.SparseDtype('uint64', np.int64(1)))
    frame['volumeContracts'] = pd.Series(column, index=frame.index)
    first, second = frame['volumeContracts']
    assert column.npoints == 1 and type(first) is np.int64 and type(second) is np.uint64
    assert [int(first), int(second)] == [1, wide]
    if not valid:
        with pytest.raises(DataError, match='integer range'):
            published(tmp_path/'overflow', item)
        return
    canonical = data.canonical_rows(frame)
    assert canonical.index.equals(frame.index) and canonical.index.name == 'input_row'
    assert tuple(canonical.columns) == data.COLUMNS
    for name in data.INTS:
        assert canonical[name].dtype == np.dtype('int64')
        assert canonical[name].tolist() == [int(v) for v in frame[name]]
    assert canonical.volumeContracts.tolist() == [1, wide]
    root, ident = published(tmp_path/'indexed', item)
    _, pq = data.require_pyarrow()
    with data.read_session(root) as session:
        rows = session.execution_context(ident, start=T, end=T+2*STEP)['rows']
        member = root/session.manifest['instruments'][0]['prices']
        physical = pq.read_table(member, columns=['volumeContracts']).column(0).to_pylist()
    assert rows == canonical.to_dict('records')
    values = [row['volumeContracts'] for row in rows]
    assert physical == values == [1, wide] and all(type(v) is int for v in values)
