"""Effective pending lifetimes, closure evidence and v3 publication truth."""
from copy import deepcopy
import pytest
from ._moex_account_helpers import T,STEP,H,market,phase,policy,decision,prepared,revisions
from .test_moex_accounts_execution import checked
from .test_moex_accounts_validation import reseal
from moex_execution import execute,validate,AccountError,PreparedAccount
from moex_execution.contracts import prepare_document,bounded_json
from tools.pattern_lab.moex_accounts import AccountJob,run_jobs

MINUTE=60000


def revised_pending(path,mode='extend',notice=8,print_at=15,restore=False):
    split=[phase(T,T+10*MINUTE),phase(T+10*MINUTE,T+15*MINUTE,False,'pause'),phase(T+15*MINUTE,T+4*H)]
    first,second=(split,[phase()]) if mode=='extend' else ([phase()],split)
    notices=[(T,True,first),(T+notice*MINUTE,True,second)]
    if restore:notices.append((T+11*MINUTE,True,[phase()]))
    item=market([(101,102,100,101)]*2,stamp=[T,T+print_at*MINUTE],spans=None if mode=='extend' else split)
    return prepared(path,item=revisions(item,notices))


@pytest.mark.parametrize('mode,notice,expected',[('extend',8,'entered'),('extend',10,'entered'),('extend',11,'expired'),('shorten',8,'expired')])
def test_notices_install_before_pending_deadline(tmp_path,mode,notice,expected):
    account=revised_pending(tmp_path,mode,notice);result=checked(account)
    assert result['dispositions'][0]['status']==expected
    if expected=='entered':
        assert result['fills'][0]['time']==T+15*MINUTE and result['fills'][0]['quantity']==7
        assert result['diagnostic']['fees']==2800 and result['diagnostic']['equity']==9997200
    else:assert result['dispositions'][0]['actionAt']==T+10*MINUTE and not result['fills']
    if notice==11:
        assert result['unavailable'][0]['detectedAt']==T+11*MINUTE and result['unavailable'][0]['reason']=='laterCalendarContradiction'
    if notice==8:
        assert run_jobs([AccountJob(account)],workers=1)==run_jobs([AccountJob(account)],workers=2)==[result]


def test_incurred_expiry_is_not_revived_by_restoration(tmp_path):
    r=checked(revised_pending(tmp_path,'shorten',8,restore=True))
    assert r['dispositions'][0]['status']=='expired' and not r['fills']
    assert r['unavailable'][0]['detectedAt']==T+11*MINUTE


@pytest.mark.parametrize('positive',[False,True])
@pytest.mark.parametrize('held,printed',[(True,False),(True,True),(False,False)])
def test_confirmed_closure_does_not_invent_reopening(tmp_path,positive,held,printed):
    close=T+26*MINUTE;edge=close+24*H
    spans=[phase(T,close),phase(close,edge,False,'closed')]
    if positive:spans.append(phase(edge,edge+H))
    stamps=[T,T+STEP]+([T+20*MINUTE] if printed else [])
    item=market([(101,102,100,101)]*len(stamps),stamp=stamps,spans=spans,scope=(T,edge+H),complete=positive)
    account=prepared(tmp_path,item=item,decisions=[decision()] if held else [])
    r=checked(account)
    if held and not printed:
        assert r['policyFailures']==[dict(reason='missedLongBreakFlatten',time=T+20*MINUTE,phase='incoming',flatten=T+20*MINUTE,start=close,reopen=edge if positive else None)]
        bad=deepcopy(r);bad['policyFailures'][0]['reopen']=None if positive else edge
        with pytest.raises(AccountError):validate(account,reseal(bad))
    else:assert not r['policyFailures'] and r['completed']
    if held and printed:assert r['fills'][-1]['reasons']==['longBreak']


@pytest.mark.parametrize('publication',[8,9])
@pytest.mark.parametrize('restore',[False,True])
def test_prestart_publication_survives_irrelevant_labels(tmp_path,publication,restore):
    truncated=[phase(T,T+20*MINUTE)]
    relabel=[phase(T,T+5*MINUTE,True,'other label'),phase(T+5*MINUTE,T+20*MINUTE)]
    notices=[(T,True,[phase()]),(T+publication*MINUTE,False,truncated)]
    if restore:notices.append((T+10*MINUTE,True,[phase()]))
    notices.append((T+12*MINUTE,False,relabel))
    account=prepared(tmp_path,item=revisions(market(),notices),start=T+15*MINUTE,decisions=[])
    expected=T+(12 if restore else publication)*MINUTE
    assert account.document()['calendarSupportLoss']==dict(bucket=T+20*MINUTE,reason='unknown',knownAt=expected)
    r=checked(account);assert r['unavailable'][0]['knownAt']==expected and r['unavailable'][0]['detectedAt']==T+20*MINUTE
    for wrong in (None,T+20*MINUTE,T+7*MINUTE):
        bad=deepcopy(r);bad['unavailable'][0]['knownAt']=wrong
        with pytest.raises(AccountError):validate(account,reseal(bad))


def test_different_prestart_publications_have_different_economic_ids(tmp_path):
    accounts=[]
    for clock in (8,9):
        notices=[(T,True,[phase()]),(T+clock*MINUTE,False,[phase(T,T+20*MINUTE)]),
            (T+12*MINUTE,False,[phase(T,T+STEP,True,'label'),phase(T+STEP,T+20*MINUTE)])]
        accounts.append(prepared(tmp_path/str(clock),item=revisions(market(),notices),start=T+15*MINUTE,decisions=[]))
    assert accounts[0].document()['inputId']!=accounts[1].document()['inputId']
    assert checked(accounts[0])['diagnostic']==checked(accounts[1])['diagnostic']


@pytest.mark.parametrize('clock',[0,8,15,17,25])
def test_publication_clock_zero_midbucket_and_exclusive_cutoff(tmp_path,clock):
    notices=[(T,True,[phase()]),(T+clock*MINUTE,False,[phase(T,T+15*MINUTE)])] if clock else [(0,False,[phase(T,T+15*MINUTE)])]
    item=market([(101,102,100,101)]*3) if clock==0 else market()
    account=prepared(tmp_path,item=revisions(item,notices),decisions=[])
    r=checked(account)
    if clock==25:assert account.document()['calendarSupportLoss'] is None and not r['unavailable']
    elif clock==17:
        assert account.document()['calendarSupportLoss']['knownAt']==T+17*MINUTE
        assert r['unavailable'][0]['reason']=='laterCalendarContradiction'
    else:
        assert r['unavailable'][0]['knownAt']==(T+clock*MINUTE if clock else 0)
        assert r['unavailable'][0]['detectedAt']==T+15*MINUTE


def test_static_support_gap_has_no_invented_publication(tmp_path):
    item=market();item['context']['coverage']=[dict(start=T,end=T+2*STEP,state='covered',reason='ok'),dict(start=T+2*STEP,end=T+4*H,state='unknown',reason='static')]
    account=prepared(tmp_path,item=item);r=checked(account)
    assert account.document()['calendarSupportLoss']['knownAt'] is None and r['unavailable'][0]['knownAt'] is None
    assert r['unavailable'][0]['lastSupportedPhase']=='close'
    bad=deepcopy(r);bad['unavailable'][0]['knownAt']=0
    with pytest.raises(AccountError):validate(account,reseal(bad))


@pytest.mark.parametrize('bucket',[T+STEP,T+100*STEP])
def test_terminal_fill_requires_null_bucket(tmp_path,bucket):
    account=prepared(tmp_path);r=checked(account);r['fills'][-1]['bucket']=bucket
    with pytest.raises(AccountError,match='null bucket'):validate(account,reseal(r))


@pytest.mark.parametrize('family',['financial','schedule','coverage','restriction','excluded'])
@pytest.mark.parametrize('reference',[' ',' leading','trailing ','valid reference','источник'])
def test_provider_reference_rules_are_local(tmp_path,family,reference):
    doc=prepared(tmp_path).document()
    if family=='financial':doc['provenance']['cardFinancial']['references']=[reference]
    elif family=='schedule':doc['frames'][0]['schedule'][0]['sourceRefs']=[reference]
    elif family=='coverage':doc['provenance']['coverageSourceRefs']=[reference]
    else:
        r=dict(start=T+STEP,end=T+2*STEP,knownAt=T,reason='free form',sourceRefs=[reference])
        if family=='restriction':doc['restrictions']=[r]
        else:r['start']=T;r['end']=T+STEP;doc['provenance']['excludedRestrictions']=[r]
    if reference!=reference.strip():
        with pytest.raises(AccountError,match='trimmed'):prepare_document(doc)
    else:assert prepare_document(doc).document()['instrument']['attribution']==doc['instrument']['attribution']


@pytest.mark.parametrize('version',[1,2])
def test_old_account_versions_refuse_before_new_fields(version):
    with pytest.raises(AccountError,match='unsupported account version'):
        PreparedAccount(bounded_json(dict(schema=f'moex.account-input.v{version}')))


def multiple_origins(path,mode='reverse'):
    initial=[phase(T,T+2*STEP),phase(T+2*STEP,T+3*STEP,False,'pause'),phase(T+3*STEP,T+4*H)]
    withdrawn=[phase(T,T+3*STEP,False,'withdrawn'),phase(T+3*STEP,T+4*H)]
    stamps=[T,T+STEP,T+3*STEP,T+4*STEP,T+5*STEP]
    item=revisions(market([(101,102,100,101)]*len(stamps),stamp=stamps,spans=initial),[(T,True,initial),(T+5*STEP,True,withdrawn)])
    newer=decision(id='newer',targetId=f'{T+STEP}:{T+2*STEP}',originalRelease=T+2*STEP,emittedAt=T+3*STEP)
    older=decision(id='older',emittedAt=T+4*STEP)
    ds=[newer,older]
    if mode=='forward':older['emittedAt'],newer['emittedAt']=newer['emittedAt'],older['emittedAt'];ds=[older,newer]
    if mode=='newerOnly':ds=[newer]
    if mode=='olderOnly':ds=[older]
    if mode=='unused':ds=[]
    return prepared(path,item=item,start=T+3*STEP,end=T+6*STEP,decisions=ds,scenario=policy(reserve='100000'))


@pytest.mark.parametrize('mode',['reverse','forward','newerOnly','olderOnly','unused'])
def test_active_origin_witness_order_and_unused_controls(tmp_path,mode):
    account=multiple_origins(tmp_path,mode);r=checked(account)
    if mode=='unused':assert not r['unavailable'];return
    target=f'{T+STEP}:{T+2*STEP}' if mode=='newerOnly' else f'{T}:{T+STEP}'
    assert r['unavailable'][0]['targetId']==target
    assert r['unavailable'][0]['detectedAt']==T+5*STEP
    if mode=='reverse':assert run_jobs([AccountJob(account)],workers=1)==run_jobs([AccountJob(account)],workers=2)==[r]
    bad=deepcopy(r)
    bad['unavailable'][0].update(targetId=f'{T+STEP}:{T+2*STEP}' if target==f'{T}:{T+STEP}' else f'{T}:{T+STEP}',
        start=T+STEP if target==f'{T}:{T+STEP}' else T,end=T+2*STEP if target==f'{T}:{T+STEP}' else T+STEP)
    with pytest.raises(AccountError):validate(account,reseal(bad))


@pytest.mark.parametrize('change',['missing','bucket','reason','futureClock'])
def test_applicable_calendar_witness_is_checked(tmp_path,change):
    item=revisions(market(),[(T,True,[phase()]),(T+8*MINUTE,False,[phase(T,T+15*MINUTE)])])
    doc=prepared(tmp_path,item=item).document()
    if change=='missing':doc['calendarSupportLoss']=None
    elif change=='bucket':doc['calendarSupportLoss']['bucket']-=STEP
    elif change=='reason':doc['calendarSupportLoss']['reason']='mixed'
    else:doc['calendarSupportLoss']['knownAt']=T+20*MINUTE
    wrong=prepare_document(doc)
    with pytest.raises(AccountError,match='calendar'):execute(wrong)


def test_higher_priority_stop_keeps_unused_calendar_fact(tmp_path):
    item=revisions(market(),[(T,True,[phase()]),(T+8*MINUTE,False,[phase(T,T+15*MINUTE)])])
    scenario=policy(unsupportedExecutionIntervals=[dict(start=T+10*MINUTE,end=T+20*MINUTE,knownAt=T,reason='restriction',sourceRefs=['reference'])])
    account=prepared(tmp_path,item=item,scenario=scenario);r=checked(account)
    assert account.document()['calendarSupportLoss']['bucket']==T+15*MINUTE
    assert r['unavailable'][0]['reason']=='unsupportedExecution:restriction' and r['unavailable'][0]['knownAt']==T


@pytest.mark.parametrize('announced',[False,True])
def test_implicit_gap_and_reconstructed_calendar_clock(tmp_path,announced):
    spans=[phase(T,T+15*MINUTE),phase(T+20*MINUTE,T+4*H)]
    item=market([(101,102,100,101)]*2,stamp=[T,T+STEP],spans=spans,complete=False)
    if announced:item=revisions(item,[(T,True,[phase()]),(T+8*MINUTE,False,spans)])
    account=prepared(tmp_path,item=item,decisions=[]);r=checked(account)
    assert r['unavailable'][0]['reason']=='unsupported'
    assert r['unavailable'][0]['knownAt']==(T+8*MINUTE if announced else None)
    assert r['unavailable'][0]['detectedAt']==T+15*MINUTE


def test_harmless_label_splits_do_not_restart_current_cause(tmp_path):
    spans=[phase(T,T+16*MINUTE),phase(T+16*MINUTE,T+18*MINUTE,False,'pause'),phase(T+18*MINUTE,T+4*H)]
    labels=[phase(T,T+16*MINUTE),phase(T+16*MINUTE,T+17*MINUTE,False,'a'),phase(T+17*MINUTE,T+18*MINUTE,False,'b'),phase(T+18*MINUTE,T+4*H)]
    item=revisions(market([(101,102,100,101)]*3),[(T,True,[phase()]),(T+8*MINUTE,True,spans),(T+12*MINUTE,True,labels)])
    account=prepared(tmp_path,item=item,decisions=[]);r=checked(account)
    assert r['unavailable'][0]['knownAt']==T+8*MINUTE
    assert r['unavailable'][0]['reason']=='unsupported' and r['unavailable'][0]['detectedAt']==T+15*MINUTE


@pytest.mark.parametrize('inside',[False,True])
def test_unproven_reopening_only_stops_when_unknown_is_encountered(tmp_path,inside):
    close=T+25*MINUTE;edge=close+24*H
    spans=[phase(T,close),phase(close,edge,False,'closed')]
    item=market([(101,102,100,101)]*3,stamp=[T,T+STEP,T+20*MINUTE],spans=spans,complete=False,scope=(T,edge+H))
    account=prepared(tmp_path,item=item,end=edge+STEP if inside else close);r=checked(account)
    assert not r['policyFailures'] and r['fills'][-1]['reasons']==['longBreak']
    if inside:assert r['unavailable'][0]['detectedAt']==edge and r['unavailable'][0]['knownAt'] is None
    else:assert r['completed'] and not r['unavailable']
