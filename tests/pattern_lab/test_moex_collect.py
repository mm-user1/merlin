import pytest
import json
from copy import deepcopy
from ._moex_collect_helpers import request, Transport, Clock, T, H, minute
from ._moex_helpers import source, phase, revisions
from data_provider import moex_collect as collect, moex_update as managed
from data_provider import moex_data as data, moex_manifest as meta
from data_provider.errors import DataError


def state(root):return json.loads((root/managed.STATE).read_bytes())['instruments'][0]


def authoritative(root):
    manifest=json.loads((root/'manifest.json').read_bytes())
    return {n:(root/n).read_bytes() for n in (*manifest['members'],managed.STATE,managed.EVIDENCE,'manifest.json')}


def test_initial_and_exact_noop(tmp_path):
    req=request(tmp_path/'input',daily=True);root=tmp_path/'pack'
    result=collect.collect(req,root,transport=Transport(),clock=Clock())
    assert result['integrity']=='verified' and result['coverage']=='complete' and result['references']=='complete'
    before={p.relative_to(root).as_posix():p.read_bytes() for p in root.rglob('*') if p.is_file()}
    result=collect.update(req,root,transport=Transport(),clock=Clock())
    assert result['noOp'] and result['generationId']==managed.verify(root)['generationId']
    after={p.relative_to(root).as_posix():p.read_bytes() for p in root.rglob('*') if p.is_file()}
    assert all(after[name]==raw for name,raw in before.items())
    added=set(after)-set(before)
    assert len(added)==1 and next(iter(added)).startswith('.moex-success-')
    receipt=json.loads(after[next(iter(added))])
    assert receipt['schema']=='moex.success.v3' and receipt['noOp']
    managed.validate_operation(receipt['record'],receipt['operation'])


@pytest.mark.parametrize('bad',['schema','family','case','alias','shrink','zeroHash','duplicateEvidence','missingPhaseSource','badVolume','retreatingBorders','missingMinute','changedMinute','dailyConflict'])
def test_request_and_update_refusals_preserve_base(tmp_path,bad):
    req=request(tmp_path/'input',daily=True);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport(),clock=Clock());before=authoritative(root)
    value=json.loads(req.read_bytes());transport=Transport()
    if bad=='schema':value['schema']='moex.collection-request.v0'
    elif bad=='family':value['instruments'][0]['family']='si'
    elif bad=='case':value['instruments'][0]['secId']='sih0'
    elif bad=='alias':value['instruments'].append(dict(value['instruments'][0],listing='2018-01-01'))
    elif bad=='shrink':value['instruments'][0]['start']='2020-01-01T00:05:00Z'
    elif bad=='zeroHash':value['instruments'][0]['calendarSha256']='0'*64
    elif bad=='duplicateEvidence':value['evidencePolicy']['calendarEvidence']*=2
    elif bad=='missingPhaseSource':
        cal=source()['context']['calendar'];cal['dates'][0]['revisions'][0]['sourceRefs']=[]
        req=request(tmp_path/'input',calendar=cal,daily=True);value=json.loads(req.read_bytes())
    elif bad=='badVolume':transport.rows[0]['volume']=1.5
    elif bad=='retreatingBorders':transport.borders=(T+5*60000,T+4*H-60000)
    elif bad=='missingMinute':transport.rows=transport.rows[5:]
    elif bad=='changedMinute':transport.rows[0]['volume']+=1
    elif bad=='dailyConflict':
        def mutate(path,q,doc):
            if 'history' in doc:doc['history']['data'][0][-1]=1
            return doc
        transport.transform=mutate
    req.write_text(json.dumps(value),encoding='utf-8')
    with pytest.raises(DataError):collect.update(req,root,transport=transport,clock=Clock())
    assert before==authoritative(root)
    if (root/managed.JOURNAL).exists():managed.abort(root)
    assert before==authoritative(root)


def test_sparse_zero_wide_volume_and_covered_empty(tmp_path):
    req=request(tmp_path/'input',end=T+15*60000);root=tmp_path/'pack'
    transport=Transport([minute(T+2*60000,0),minute(T+3*60000,9007199254740993)])
    collect.collect(req,root,transport=transport,clock=Clock())
    s=state(root);frame=data.read_prices(root/'prices'/f"{s['instrumentId']}.parquet")
    assert len(frame)==1 and frame.iloc[0].volumeContracts==9007199254740993
    assert [int(frame.iloc[0][k]) for k in ('firstObservedMinuteOffset','lastObservedMinuteOffset')]==[2,3]
    assert [frame.iloc[0][k] for k in data.POSITIVE_OFFSETS]==[3,3]
    result=data.load_slice(root,s['instrumentId'],start=T,end=T+15*60000)
    assert result.diagnostics['coveredEmptyDuration']==600000


def test_late_owner_observation_is_withheld_not_covered_empty(tmp_path):
    item=revisions(source(count=0),[(T+300001,True,[phase()])])
    req=request(tmp_path/'input',end=T+600000,calendar=item['context']['calendar']);root=tmp_path/'pack'
    result=collect.collect(req,root,transport=Transport([minute(T)]),clock=Clock())
    s=state(root);assert result['coverage']=='incomplete' and s['rows']==0 and s['counts']['withheldMinutes']==1
    view=data.load_slice(root,s['instrumentId'],start=T,end=T+600000,strict=False)
    assert view.diagnostics['coveredEmptyDuration']==300000 and 'coverage_unavailable' in view.diagnostics['exclusions']


@pytest.mark.parametrize('announced',[False,True])
def test_mixed_940_contracts_and_later_announcement_are_distinct(tmp_path,announced):
    parts=[phase(T,T+180000),phase(T+180000,T+300000,False,'halt')]
    item=source(count=0,spans=parts,scope=(T,T+300000))
    if announced:item=revisions(item,[(T-1,True,[phase(T,T+300000)]),(T+29*60000,True,parts)])
    req=request(tmp_path/'input',end=T+300000,calendar=item['context']['calendar']);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport([minute(T+i*60000,v) for i,v in enumerate([294,291,293,62])]),clock=Clock())
    s=state(root);frame=data.read_prices(root/'prices'/f"{s['instrumentId']}.parquet")
    assert int(frame.iloc[0].volumeContracts)==940 and int(frame.iloc[0].lastObservedMinuteOffset)==3
    assert s['coverage'][0]['state']==('covered' if announced else 'mixedUnresolved')
    assert s['counts']['contradictedBuckets']==int(announced)
    assert s['counts']['ineligibleMinutes']==(0 if announced else 1)


def test_unfinished_prefix_improves_but_changes_refused(tmp_path):
    req=request(tmp_path/'input',end=T+300000);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport([minute(T),minute(T+60000)]),clock=Clock(T+120000))
    assert state(root)['rows']==0 and state(root)['counts']['withheldMinutes']==2
    before=authoritative(root)
    with pytest.raises(DataError,match='ordered minute facts changed'):
        collect.update(req,root,transport=Transport([minute(T,2),minute(T+60000),minute(T+120000)]),clock=Clock())
    assert before==authoritative(root);managed.abort(root)
    result=collect.update(req,root,transport=Transport([minute(T),minute(T+60000),minute(T+120000)]),clock=Clock())
    assert not result['noOp'] and state(root)['rows']==1 and state(root)['prefixes']=={} and state(root)['counts']['withheldMinutes']==0


def test_still_unfinished_prefix_can_grow_without_certifying_a_row(tmp_path):
    req=request(tmp_path/'input',end=T+300000);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport([minute(T)]),clock=Clock(T+60000))
    result=collect.update(req,root,transport=Transport([minute(T),minute(T+60000)]),clock=Clock(T+120000))
    assert not result['noOp'] and result['coverage']=='incomplete'
    assert state(root)['rows']==0 and state(root)['counts']['withheldMinutes']==2


def test_incomplete_noop_and_reference_only_fill(tmp_path):
    req=request(tmp_path/'input',daily=True);root=tmp_path/'pack';transport=Transport();transport.daily=False
    result=collect.collect(req,root,transport=transport,clock=Clock());assert result['references']=='incomplete'
    before=authoritative(root)
    result=collect.update(req,root,transport=transport,clock=Clock());assert result['noOp'] and result['references']=='incomplete'
    assert before==authoritative(root)
    result=collect.update(req,root,transport=Transport(),clock=Clock());assert not result['noOp'] and result['references']=='complete'
    assert state(root)['counts']['observedMinutes']==60  # a recheck is not another physical observation


def test_calendar_label_noop_and_material_old_history_refusal(tmp_path):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    before=authoritative(root);cal=source()['context']['calendar']
    cal['dates'][0]['revisions'][0]['components'][0]['reason']='equivalent wording'
    req=request(tmp_path/'input',calendar=cal)
    assert collect.update(req,root,transport=Transport(),clock=Clock())['noOp']
    assert before==authoritative(root)
    cal['dates'][0]['revisions'][0]['complete']=False
    req=request(tmp_path/'input',calendar=cal)
    with pytest.raises(DataError,match='material old-calendar'):collect.update(req,root,transport=Transport(),clock=Clock())
    assert before==authoritative(root)


def test_old_head_evidence_retained_when_only_tail_is_rechecked(tmp_path):
    day=86400000;req=request(tmp_path/'input',end=T+20*day);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport(),clock=Clock(T+30*day))
    old=state(root);req=request(tmp_path/'input',end=T+21*day)
    collect.update(req,root,transport=Transport(),clock=Clock(T+30*day))
    new=state(root)
    assert new['acquisitions'][0]==old['acquisitions'][0]
    assert new['acquisitions'][1]['start']==T+13*day
    assert new['rows']==12 and new['counts']['observedMinutes']==60
    assert managed.verify(root)['coverage']=='incomplete'


@pytest.mark.parametrize('bad',['oldEvidence','counts','daily','coverage','prefix','card'])
def test_resealed_relationship_contradictions_refused(tmp_path,bad):
    req=request(tmp_path/'input',daily=True);root=tmp_path/'pack'
    collect.collect(req,root,transport=Transport(),clock=Clock())
    state_doc=json.loads((root/managed.STATE).read_bytes());s=state_doc['instruments'][0]
    if bad=='oldEvidence':s['acquisitions'][0]['sources']=[]
    elif bad=='counts':s['counts']['observedMinutes']+=1
    elif bad=='daily':s['dailyRows']['2020-01-01']['CLOSE']=1
    elif bad=='coverage':s['acquisitions'][0]['coverage'][0]['state']='unknown'
    elif bad=='prefix':s['prefixes'][str(T)]=[[T,'10','12','9','11',1]]
    else:s['card']['dateEvidence'][0]['source']='invented'
    (root/managed.STATE).write_bytes(meta.canonical(state_doc))
    manifest=json.loads((root/'manifest.json').read_bytes())
    manifest['provenance']=[f"{managed.STATE_SCHEMA}:{(root/managed.STATE).stat().st_size}:{managed.blob(root/managed.STATE)['sha256']}"]
    if bad=='card':manifest['instruments'][0]['card']=s['card']
    manifest['generationId']=meta.digest({k:v for k,v in manifest.items() if k!='generationId'})
    (root/'manifest.json').write_bytes(meta.canonical(manifest))
    with pytest.raises(DataError):managed.verify(root)


@pytest.mark.parametrize('ambiguous',[False,True])
def test_missing_or_ambiguous_borders_are_unresolved_not_empty(tmp_path,ambiguous):
    req=request(tmp_path/'input',end=T+300000);root=tmp_path/'pack';transport=Transport([minute(T)])
    if ambiguous:
        def duplicate(path,q,doc):
            if 'borders' in doc:doc['borders']['data']*=2
            return doc
        transport.transform=duplicate
    else:transport.borders=None
    result=collect.collect(req,root,transport=transport,clock=Clock())
    assert result['coverage']=='incomplete' and state(root)['rows']==0 and state(root)['counts']['withheldMinutes']==1
    before=authoritative(root)
    assert collect.update(req,root,transport=transport,clock=Clock())['noOp']
    assert before==authoritative(root)


def test_managed_full_preflight_rejects_above_ceiling_before_price_decode_or_fetch(tmp_path,monkeypatch):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    class Parquet:
        metadata=type('Metadata',(),{'num_rows':400001})()
        def __enter__(self):return self
        def __exit__(self,*args):pass
    class Arrow:
        ParquetFile=lambda self,path:Parquet()
    monkeypatch.setattr(data,'require_pyarrow',lambda:(None,Arrow()))
    def forbidden(*args,**kwargs):raise AssertionError('decode/fetch must not happen')
    monkeypatch.setattr(data,'read_prices',forbidden)
    with pytest.raises(DataError,match='managed row ceiling'):collect.update(req,root,transport=forbidden,clock=Clock())


@pytest.mark.parametrize('kind',['overlap','lowerBorder','zero'])
def test_competing_owners_partial_border_and_zero_observation(tmp_path,kind):
    cal=source()['context']['calendar'];transport=Transport([minute(T,0)])
    if kind=='overlap':
        other=deepcopy(cal['dates'][0]);other['tradingDate']='2020-01-02';cal['dates'].append(other)
    elif kind=='lowerBorder':transport.borders=(T+180000,T+4*H-60000)
    req=request(tmp_path/'input',end=T+300000,calendar=cal);root=tmp_path/'pack'
    result=collect.collect(req,root,transport=transport,clock=Clock())
    assert state(root)['rows']==int(kind=='zero')
    assert result['coverage']==('complete' if kind=='zero' else 'incomplete')


def test_budget_failure_and_expired_validation_leave_base_bytes(tmp_path):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    before=authoritative(root);value=json.loads(req.read_bytes());value['limits']['maxRequests']=2
    req.write_text(json.dumps(value),encoding='utf-8')
    with pytest.raises(DataError,match='attempt budget'):collect.update(req,root,transport=Transport(),clock=Clock())
    assert before==authoritative(root);managed.abort(root)
    req=request(tmp_path/'input',end=T+2*H);clock=Clock()
    def expire(point):
        if point=='targetValidated':clock.elapsed=601
    with pytest.raises(DataError,match='deadline'):collect.update(req,root,transport=Transport(),clock=clock,_failpoint=expire)
    assert before==authoritative(root)
    assert json.loads((root/managed.JOURNAL).read_bytes())['phase']=='staging'
