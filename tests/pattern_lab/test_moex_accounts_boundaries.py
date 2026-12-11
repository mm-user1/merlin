"""Released T03-1 causal, balanced-forgery and boundary regression pairs."""
from copy import deepcopy
import json
import pytest
from ._moex_account_helpers import T,H,STEP,market,policy,decision,prepared,phase,revisions,published,post_fee_account
from ._moex_account_helpers import checked
from ._moex_account_helpers import reseal
from moex_execution import execute,validate,AccountError,PreparedAccount
from moex_execution.contracts import prepare_document,bounded_json,digest,MAX_BYTES
from tools.pattern_lab.moex_accounts import prepare,AccountJob,run_jobs

MINUTE=60000


@pytest.mark.parametrize('rescinded',[None,2*STEP,3*STEP])
def test_effective_frame_rescission_and_balanced_omission(tmp_path,rescinded):
    end=T+4*STEP;reopen=end+24*H
    old=[phase(T,end),phase(end,reopen,False,'planned'),phase(reopen,reopen+H)]
    notices=[(T,True,old)]
    if rescinded is not None:notices.append((T+rescinded,True,[phase(T,reopen+H)]))
    item=revisions(market([(101,102,100,101)]*2,stamp=[T,T+3*STEP],spans=old,scope=(T,reopen+H)),notices)
    account=prepared(tmp_path/'actual',item=item,end=end);result=checked(account)
    assert bool(result['trades'])==(rescinded is not None)
    if rescinded is not None:
        assert result['fills'][0]['time']==T+3*STEP
        flat=execute(prepared(tmp_path/'flat',item=item,end=end,decisions=[]))
        o={k:v for k,v in result['dispositions'][0].items() if k not in ('actualStopDistance','rewardRisk')}
        o.update(status='cancelled',reason='longBreakEmbargo',actionAt=T+3*STEP)
        flat.update(inputId=result['inputId'],dispositions=[o],cancellations=[dict(id='signal',time=T+3*STEP,reason='longBreakEmbargo')])
        flat['decisionHistory']=deepcopy(result['decisionHistory'])
        with pytest.raises(AccountError):validate(account,reseal(flat))


@pytest.mark.parametrize('notice',[3*STEP+MINUTE,4*STEP])
def test_incurred_empty_flatten_survives_rescission(tmp_path,notice):
    close=T+4*STEP;reopen=close+24*H
    old=[phase(T,close),phase(close,reopen,False,'planned'),phase(reopen,reopen+H)]
    item=market([(101,102,100,101)]*3,stamp=[T,T+STEP,T+5*STEP],spans=old,scope=(T,reopen+H))
    item=revisions(item,[(T,True,old),(T+notice,True,[phase(T,reopen+H)])])
    account=prepared(tmp_path,item=item,end=T+6*STEP);r=checked(account)
    assert r['policyFailures']==[dict(reason='missedLongBreakFlatten',time=close-STEP,phase='incoming',flatten=close-STEP,start=close,reopen=reopen)]
    assert r['fills'][-1]['reasons']==['longBreak'] and r['fills'][-1]['time']==T+5*STEP
    for changed in ([],[{**r['policyFailures'][0],'time':close}]):
        bad=deepcopy(r);bad['policyFailures']=changed
        with pytest.raises(AccountError):validate(account,reseal(bad))


@pytest.mark.parametrize('end_minute,fragmented,exit_minute,reason',[(25,False,20,'longBreak'),(20,False,20,'syntheticTerminal'),(20,True,15,'longBreak')])
def test_last_whole_opening_search(tmp_path,end_minute,fragmented,exit_minute,reason):
    close=T+26*MINUTE;reopen=close+24*H
    spans=([phase(T,T+20*MINUTE),phase(T+20*MINUTE,T+24*MINUTE,False,'pause'),phase(T+24*MINUTE,close)] if fragmented else [phase(T,close)])
    spans += [phase(close,reopen,False,'long break'),phase(reopen,reopen+H)]
    item=market([(101,102,100,101)]*(end_minute//5),spans=spans,scope=(T,reopen+H))
    r=checked(prepared(tmp_path,item=item,end=T+end_minute*MINUTE))
    assert (r['fills'][-1]['time'],r['fills'][-1]['reasons'])==(T+exit_minute*MINUTE,[reason])


@pytest.mark.parametrize('held',[False,True])
def test_late_notice_before_cutoff_records_discovery(tmp_path,held):
    end=T+25*MINUTE;reopen=end+24*H;clock=T+24*MINUTE
    spans=[phase(T,end),phase(end,reopen,False,'long'),phase(reopen,reopen+H)]
    item=revisions(market(spans=spans,scope=(T,reopen+H)),[(T,True,[phase(T,reopen+H)]),(clock,True,spans)])
    r=checked(prepared(tmp_path,item=item,decisions=[decision()] if held else []))
    assert r['policyFailures']==([dict(reason='lateKnownBreakNoOpportunity',time=clock,phase='incoming',flatten=end-STEP,start=end,reopen=reopen)] if held else [])
    if held:assert r['fills'][-1]['reasons']==['syntheticTerminal'] and r['diagnostic']['fees']==2800


@pytest.mark.parametrize('mode',['before','beforeStart','at','after','restore','unused','cutoff'])
def test_daily_origin_complete_with_empty_final_span(tmp_path,mode):
    end=T+30*MINUTE;use=T+20*MINUTE
    spans=[phase(T,T+STEP),phase(T+STEP,T+2*STEP,False,'intermission'),phase(T+2*STEP,T+3*STEP),phase(T+3*STEP,end,False,'closed')]
    item=market([(101,102,100,101)],stamp=[T],spans=spans,scope=(T,end))
    clock=T+({'before':16,'beforeStart':16,'at':20,'after':25,'restore':16,'unused':16,'cutoff':30}[mode])*MINUTE
    notices=[(T,True,spans),(clock,False,spans)]
    if mode=='restore':notices.append((T+19*MINUTE,True,spans))
    item=revisions(item,notices)
    root,key=published(tmp_path/'pack',item)
    ds=[] if mode=='unused' else [decision(targetId=f'{T}:{T+3*STEP}',originalRelease=T+3*STEP,emittedAt=use)]
    account=prepare(root,key,start=use if mode=='beforeStart' else T+3*STEP,end=end,warmupStart=T,timeframeMinutes=1440,policy=policy(),decisions=ds)
    r=checked(account)
    if mode in ('unused','cutoff'):assert not r['unavailable']
    else:
        assert r['unavailable'][0]['reason']=='releasedTargetContradiction'
        assert r['unavailable'][0]['detectedAt']==max(clock,use)
        assert r['unavailable'][0]['knownAt']==clock
        assert r['unavailable'][0]['start']==T and r['unavailable'][0]['end']==T+3*STEP


@pytest.mark.parametrize('use_kind',['entered','rejected','pending','closed','suppressed'])
def test_warmup_origin_dependency_activation(tmp_path,use_kind):
    end=T+7*STEP;clock=T+4*STEP
    old=[phase(T,T+STEP),phase(T+STEP,T+2*STEP,False,'pause'),phase(T+2*STEP,T+4*H)]
    new=[phase(T,T+2*STEP,False,'withdrawn'),phase(T+2*STEP,T+4*H)]
    stamps=[T,T+2*STEP,T+3*STEP,T+4*STEP,T+5*STEP,T+6*STEP]
    if use_kind=='pending':stamps=[T,T+5*STEP,T+6*STEP]
    item=market([(101,102,100,101)]*len(stamps),stamp=stamps,spans=old)
    item=revisions(item,[(T,True,old),(clock,True,new)])
    d=decision(emittedAt=T+2*STEP,maxHoldingMs=STEP if use_kind=='closed' else H)
    p=policy(reserve='100000') if use_kind=='rejected' else policy()
    account=prepared(tmp_path,item=item,start=T+2*STEP,end=end,decisions=[decision()] if use_kind=='suppressed' else [d],scenario=p)
    r=checked(account)
    if use_kind=='suppressed':assert not r['fills'] and not r['unavailable']
    else:assert r['unavailable'][0]['detectedAt']==clock and r['unavailable'][0]['reason']=='releasedTargetContradiction'


@pytest.mark.parametrize('forgery',['delayed','prestart'])
def test_balanced_entry_witnesses(tmp_path,forgery):
    item=market();item['rows'].loc[2,['open','high','low','close','positiveVolumeOpen','positiveVolumeHigh','positiveVolumeLow','positiveVolumeClose']]=[100,102,99,101]*2
    start=T+2*STEP if forgery=='prestart' else T+STEP
    account=prepared(tmp_path/'lawful',item=item,start=start)
    later=prepared(tmp_path/'forged',item=item,start=start,decisions=[decision(emittedAt=T+2*STEP)])
    lawful=checked(account);bad=checked(later)
    assert lawful['diagnostic']['equity']==(10000000 if forgery=='prestart' else 9997200)
    assert bad['diagnostic']['equity']==10004200
    bad.update(inputId=lawful['inputId'],dispositions=lawful['dispositions'],decisionHistory=lawful['decisionHistory'])
    with pytest.raises(AccountError):validate(account,reseal(bad))


def test_post_exit_fee_phase_all_routes(tmp_path):
    account=post_fee_account(tmp_path);r=checked(account)
    assert r['diagnostic']['equity']==-800 and r['breaches'][0]['phase']=='openAfterFee'
    assert r['fills'][-1]['reasons']==['stopGap'] and r['diagnostic']['fees']==3200
    assert run_jobs([AccountJob(account)],workers=1)==run_jobs([AccountJob(account)],workers=2)==[r]
    bad=deepcopy(r);bad['fills'][-1]['reasons'].append('liquidation');bad['trades'][-1]['reasons'].append('liquidation')
    with pytest.raises(AccountError):validate(account,reseal(bad))


@pytest.mark.parametrize('change',['extra','missing','reorder','mark','future','stale'])
def test_exact_samples_and_last_supported_phase(tmp_path,change):
    item=market();item['context']['coverage']=[dict(start=T,end=T+2*STEP,state='covered',reason='yes'),dict(start=T+2*STEP,end=T+4*H,state='unknown',reason='gap')]
    account=prepared(tmp_path,item=item);r=checked(account)
    assert (r['unavailable'][0]['lastSupportedTime'],r['unavailable'][0]['lastSupportedPhase'])==(T+2*STEP,'close')
    if change=='extra':r['states'].insert(-1,{**r['states'][1],'time':T+STEP+MINUTE,'phase':'incoming'})
    if change=='missing':r['states'].pop()
    if change=='reorder':r['states'].reverse()
    if change=='mark':r['states'][-1]['mark']+=1
    if change=='future':r['unavailable'][0]['lastSupportedTime']+=STEP
    if change=='stale':r['unavailable'][0]['lastSupportedTime']-=STEP
    with pytest.raises(AccountError):validate(account,reseal(r))


def test_excluded_provenance_and_causal_prefix(tmp_path):
    plain=prepared(tmp_path/'base');p=policy()
    p['unsupportedExecutionIntervals']=[dict(start=T+STEP+MINUTE,end=T+2*STEP,knownAt=T+5*STEP,reason='excluded',sourceRefs=['declared'])]
    altered=prepared(tmp_path/'excluded',scenario=p)
    assert plain.raw!=altered.raw and plain.document()['inputId']==altered.document()['inputId']
    assert checked(plain)==checked(altered)
    item=market();item['context']['assurance']['sourceRefs']=['ref-'+str(i) for i in range(128)]
    attributed=prepared(tmp_path/'labels',item=item)
    assert plain.document()['inputId']==attributed.document()['inputId'] and checked(plain)==checked(attributed)
    p['unsupportedExecutionIntervals'][0]['sourceRefs']=['r']*65
    with pytest.raises(AccountError):prepared(tmp_path/'bad',scenario=p)
    known=T+4*STEP
    changed=revisions(market(),[(T,True,[phase()]),(known,True,[phase(T,T+2*STEP+MINUTE),phase(T+2*STEP+MINUTE,T+4*H,True,'label')])])
    r=checked(prepared(tmp_path/'future',item=changed));base=checked(plain)
    for name in ('states','fills','decisionHistory'):
        assert [x for x in r[name] if x['time']<known]==[x for x in base[name] if x['time']<known]


@pytest.mark.parametrize('workers',[1,2])
@pytest.mark.parametrize('bad_kind',['firstNone','middleNone','lateNone','fake','subclass','forged','oversize'])
def test_coordinator_rejects_before_user_methods(tmp_path,workers,bad_kind):
    job=AccountJob(prepared(tmp_path));calls=[]
    class Fake:
        def admit(self,*args):calls.append('method')
        def __reduce__(self):calls.append('pickle');return (int,(0,))
    class Sub(AccountJob):pass
    bad=None;before=0
    if bad_kind=='middleNone':before=1
    if bad_kind=='lateNone':before=3
    if bad_kind=='fake':bad=Fake()
    if bad_kind=='subclass':bad=Sub(job.prepared)
    if bad_kind in ('forged','oversize'):
        forged=object.__new__(PreparedAccount);object.__setattr__(forged,'raw',job.prepared.raw+b' ' if bad_kind=='forged' else b' '* (MAX_BYTES+1));bad=AccountJob(forged)
    with pytest.raises(AccountError):run_jobs(iter([job]*before+[bad,job]),workers=workers)
    assert not calls


@pytest.mark.parametrize('workers',[1,2])
def test_repeated_jobs_and_empty_batch(tmp_path,workers):
    job=AccountJob(prepared(tmp_path))
    assert run_jobs([],workers=workers)==[]
    assert run_jobs(iter([job,job,job]),workers=workers)==[execute(job.prepared)]*3


@pytest.mark.parametrize('path,value',[
    (('provenance',),'text'),(('provenance','readerIdentity'),'bad'),(('provenance','timeframeMinutes'),True),
    (('provenance','coverageSourceRefs'),[]),(('provenance','cardFinancial','references'),[3]),
    (('decisions',0,'targetId'),[]),(('frames',0,'dispositions',0,'time'),True),
    (('rows',0,'end'),True),(('targets',0,'spans',0,'blockStart'),False)])
def test_prepared_field_families(tmp_path,path,value):
    doc=prepared(tmp_path).document();node=doc
    for key in path[:-1]:node=node[key]
    node[path[-1]]=value
    with pytest.raises(AccountError):prepare_document(doc)


@pytest.mark.parametrize('path,value',[
    (('states',0,'quantity'),False),(('states',0,'balance'),True),(('states',0,'mark'),False),
    (('fills',0,'decisionId'),[]),(('fills',0,'reasons'),['invented']),(('fills',0,'synthetic'),0),
    (('trades',0,'gross'),True),(('diagnostic','drawdown'),[0,False]),(('dispositions',0,'actionAt'),True)])
def test_result_field_families(tmp_path,path,value):
    account=prepared(tmp_path);r=execute(account);node=r
    for key in path[:-1]:node=node[key]
    node[path[-1]]=value
    with pytest.raises(AccountError):validate(account,reseal(r))


@pytest.mark.parametrize('raw',[b'{',b'\xff',b'[]',b'{"schema":"moex.account-input.v1"}'])
def test_wire_decode_and_version_refusal(raw):
    with pytest.raises(AccountError):PreparedAccount(raw)


def test_guarded_collector_preserves_ordinary_output(tmp_path):
    from data_provider import moex_calendar,moex_data
    import pandas as pd
    root,key=published(tmp_path/'pack',market())
    with moex_data.read_session(root) as session:
        raw=session.execution_context(key,start=T+STEP,end=T+5*STEP,warmupStart=T)
    rows=pd.DataFrame(raw['rows'],columns=moex_data.COLUMNS)
    args=dict(start=T+STEP,end=T+5*STEP,warmupStart=T,timeframeMinutes=5,strict=False)
    off=moex_calendar.evaluate(rows,raw['context'],**args);slots={f'{T}:{T+STEP}':None}
    on=moex_calendar.evaluate(rows,raw['context'],releaseEvidence=slots,**args)
    assert off==on
    assert slots[f'{T}:{T+STEP}']['spans']==[dict(start=T,end=T+STEP,blockStart=T)]


def test_fixed_initializer_closure_and_helper_mutation(tmp_path,monkeypatch):
    import sys
    from pathlib import Path
    from moex_execution import contracts
    from tools.pattern_lab.study.workers import initialize_worker,WorkerSettings
    root=Path(__file__).resolve().parents[2];seen=set();count=0
    def profile(frame,event,arg):
        nonlocal count
        if event!='call':return
        count+=1
        assert count<50000,'bounded initializer trace'
        if frame.f_code.co_filename.startswith('<'):return
        path=Path(frame.f_code.co_filename).resolve()
        if path.is_relative_to(root):seen.add(path.relative_to(root).as_posix())
    previous=sys.getprofile()
    try:
        sys.setprofile(profile);initialize_worker(WorkerSettings(extensions=(),required=(),frozen=()))
    finally:sys.setprofile(previous)
    assert 'tools/pattern_lab/study/context.py' in seen
    assert seen<=set(contracts.SOURCES)
    account=prepared(tmp_path);inventory=contracts.implementation()
    inventory['tools/pattern_lab/study/context.py']='f'*64
    monkeypatch.setattr(contracts,'implementation',lambda:inventory)
    with pytest.raises(AccountError,match='inventory'):account.document()


@pytest.mark.parametrize('phase',['flat','outgoingFee'])
def test_supported_prefix_fact_without_fictional_prices(tmp_path,phase):
    item=market();item['context']['coverage']=[dict(start=T,end=T+2*STEP,state='covered',reason='yes'),dict(start=T+2*STEP,end=T+4*H,state='unknown',reason='gap')]
    if phase=='outgoingFee':item['rows'].loc[1,['high','positiveVolumeHigh']]=121
    account=prepared(tmp_path,item=item,decisions=[] if phase=='flat' else [decision()]);r=checked(account)
    assert (r['unavailable'][0]['lastSupportedTime'],r['unavailable'][0]['lastSupportedPhase'])==(T+2*STEP,'coverageEnd' if phase=='flat' else 'bucketEndAfterFee')
    if phase=='flat':assert len(r['states'])==1 and r['states'][0]['mark'] is None


@pytest.mark.parametrize('change',['attribution','financial'])
def test_carry_samples_only_for_financial_change(tmp_path,change):
    item=market([(101,102,100,101)]*2,stamp=[T,T+STEP],spans=[phase(T,T+2*STEP),phase(T+2*STEP,T+4*H,False,'night')])
    p=policy();rule={**p['rules'][0],'effectiveAt':T+3*STEP,'attribution':'another source'}
    if change=='financial':rule['fee']='3'
    p['rules'].append(rule)
    r=checked(prepared(tmp_path,item=item,scenario=p))
    assert any(s['time']==T+3*STEP and s['phase']=='incoming' for s in r['states'])==(change=='financial')


def test_late_past_restriction_detected_on_publication(tmp_path):
    p=policy();p['unsupportedExecutionIntervals']=[dict(start=T+STEP,end=T+2*STEP,knownAt=T+3*STEP+MINUTE,reason='late notice',sourceRefs=['attributed'])]
    r=checked(prepared(tmp_path,scenario=p))
    assert r['unavailable'][0]['detectedAt']==T+3*STEP+MINUTE
    assert r['unavailable'][0]['start']==T+STEP


@pytest.mark.parametrize('status',['ignored','rejected','expired','cancelled','unprocessed'])
def test_nonentry_dispositions_cannot_authorize_balanced_trade(tmp_path,status):
    kwargs={}
    if status=='ignored':kwargs['start']=T+2*STEP
    elif status=='rejected':kwargs['scenario']=policy(reserve='100000')
    elif status=='expired':
        kwargs['item']=market([(101,102,100,101)]*2,stamp=[T,T+3*STEP],spans=[phase(T,T+2*STEP),phase(T+2*STEP,T+3*STEP,False,'night'),phase(T+3*STEP,T+4*H)])
    elif status=='cancelled':kwargs['item']=market([(101,102,100,101)],stamp=[T])
    else:
        item=market();item['context']['coverage']=[dict(start=T,end=T+STEP,state='covered',reason='warmup'),dict(start=T+STEP,end=T+4*H,state='unknown',reason='gap')];kwargs['item']=item
    account=prepared(tmp_path/'actual',**kwargs);lawful=checked(account)
    assert lawful['dispositions'][0]['status']==status and not lawful['fills']
    invented=checked(prepared(tmp_path/'invented'))
    invented.update(inputId=lawful['inputId'],policy=lawful['policy'],assurance=lawful['assurance'],dispositions=lawful['dispositions'],decisionHistory=lawful['decisionHistory'])
    with pytest.raises(AccountError):validate(account,reseal(invented))


def test_result_version_dispatch_precedes_new_fields(tmp_path):
    account=prepared(tmp_path)
    with pytest.raises(AccountError,match='re-prepare'):validate(account,dict(schema='moex.account-result.v1'))


def test_balanced_delayed_holding_exit_is_refused(tmp_path):
    required=prepared(tmp_path/'required',decisions=[decision(maxHoldingMs=STEP)])
    delayed=prepared(tmp_path/'delayed',decisions=[decision(maxHoldingMs=2*STEP)])
    lawful=checked(required);bad=checked(delayed)
    assert lawful['fills'][-1]['time']==T+2*STEP and bad['fills'][-1]['time']==T+3*STEP
    bad['inputId']=lawful['inputId']
    with pytest.raises(AccountError):validate(required,reseal(bad))
