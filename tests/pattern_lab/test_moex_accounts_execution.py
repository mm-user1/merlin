"""Hand arithmetic, clocks, calendar and supported-prefix financial execution."""
from copy import deepcopy
from decimal import Decimal
import pickle
import pytest
from ._moex_account_helpers import T,H,STEP,market,policy,decision,prepared,phase,revisions
from moex_execution import execute,validate,AccountError
from moex_execution.contracts import prepare_document,scaled


from ._moex_account_helpers import checked


@pytest.mark.parametrize('direction',[1,-1])
def test_frozen_size_and_fee_math(tmp_path,direction):
    prices=[(101,102,100,101)]*5
    prices[2]=(120,122,90,110) if direction==1 else (82,110,80,100)
    r=checked(prepared(tmp_path,item=market(prices),decisions=[decision(direction)]))
    assert r['diagnostic']['equity']==10130200
    assert r['fills'][-1]['reasons']==['targetGap'] and r['fills'][-1]['phase']=='open'
    assert r['states'][1]['balance']==9998600 and r['states'][1]['initialReserved']==8400000


@pytest.mark.parametrize('same_clock',[False,True])
def test_rule_change_sizes_now_or_rejects_frozen_order(tmp_path,same_clock):
    p=policy();p['rules'].append({**p['rules'][0],'effectiveAt':T+2*STEP,'longInitial':'13000'})
    item=market(stamp=[T,T+2*STEP,T+3*STEP,T+4*STEP,T+5*STEP])
    d=decision(emittedAt=T+2*STEP if same_clock else T+STEP)
    r=checked(prepared(tmp_path,item=item,scenario=p,decisions=[d]))
    o=r['dispositions'][0]
    assert o['quantity']==(6 if same_clock else 7)
    assert o['reason']==('filled' if same_clock else 'currentAffordability')


@pytest.mark.parametrize('kind',['zero','reserve','shortMargin','equality'])
def test_funds_reserve_asymmetry_and_equality(tmp_path,kind):
    p=policy();d=decision(-1 if kind=='shortMargin' else 1)
    if kind=='zero':p['reserve']='100000'
    if kind=='reserve':p['reserve']='90000'
    if kind=='shortMargin':p['rules'][0]['shortInitial']='15000'
    if kind=='equality':p.update(capital='94028',reserve='10000');p['rules'][0]['fee']='4'
    r=checked(prepared(tmp_path,scenario=p,decisions=[d]))
    assert r['completed']
    assert r['dispositions'][0]['quantity']=={'zero':0,'reserve':0,'shortMargin':5,'equality':7}[kind]


@pytest.mark.parametrize('offset',[0,2])
def test_inside_bucket_emission_cannot_enter_earlier_open(tmp_path,offset):
    item=market();item['rows'].loc[1,['firstObservedMinuteOffset','firstPositiveMinuteOffset']]=offset
    r=checked(prepared(tmp_path,item=item,decisions=[decision(emittedAt=T+STEP+120000)]))
    assert r['fills'][0]['time']==T+2*STEP


def test_delayed_first_print_keeps_bucket_open_convention(tmp_path):
    item=market();item['rows'].loc[1,['firstObservedMinuteOffset','firstPositiveMinuteOffset']]=2
    r=checked(prepared(tmp_path,item=item))
    assert r['fills'][0]['time']==T+STEP and r['fills'][0]['markSource']==T+STEP+120000
    assert r['states'][1]['markAge']==0


@pytest.mark.parametrize('holding',[False,True])
def test_supported_short_closure_carry_terminal_or_next_open(tmp_path,holding):
    reopen=T+H;end=reopen+STEP if holding else T+5*STEP
    item=market([(101,102,100,101)]*3,stamp=[T,T+STEP,reopen],spans=[phase(T,T+2*STEP),phase(T+2*STEP,reopen,False,'short night'),phase(reopen,reopen+H)],scope=(T,reopen+H))
    r=checked(prepared(tmp_path,item=item,end=end,decisions=[decision(maxHoldingMs=STEP+1)]))
    assert r['fills'][-1]['reasons']==(['holdingLimit'] if holding else ['syntheticTerminal'])
    assert r['fills'][-1]['time']==(reopen if holding else end) and r['diagnostic']['fees']==2800


def test_midbucket_decision_sees_held_not_future_touch(tmp_path):
    item=market();item['rows'].loc[2,['high','close','positiveVolumeHigh','positiveVolumeClose']]=[121,120]*2
    d2=decision(id='second',targetId=f'{T+STEP}:{T+2*STEP}',originalRelease=T+2*STEP,emittedAt=T+2*STEP+60000)
    r=checked(prepared(tmp_path,item=item,decisions=[decision(),d2]))
    assert r['dispositions'][1]['reason']=='held' and r['fills'][-1]['time']==T+3*STEP


@pytest.mark.parametrize('case',['empty','bad','replace','warmup','blockExpiry'])
def test_one_attempt_lifetime(tmp_path,case):
    item=market(stamp=[T,T+2*STEP,T+3*STEP,T+4*STEP,T+5*STEP]);decisions=[decision()]
    if case=='bad':item['rows'].loc[1,['open','high','low','close','positiveVolumeOpen','positiveVolumeHigh','positiveVolumeLow','positiveVolumeClose']]=[103,104,102,103]*2
    if case=='replace':
        # A second valid target was released before emission, while no order was filled.
        item=market();decisions=[decision(emittedAt=T+STEP+1),decision(id='second',targetId=f'{T+STEP}:{T+2*STEP}',originalRelease=T+2*STEP,emittedAt=T+2*STEP)]
    if case=='warmup':return_value=checked(prepared(tmp_path,item=item,start=T+2*STEP,decisions=decisions));assert not return_value['fills'];return
    if case=='blockExpiry':
        item=market(stamp=[T,T+3*STEP,T+4*STEP,T+5*STEP,T+6*STEP],spans=[phase(T,T+2*STEP),phase(T+2*STEP,T+3*STEP,False,'night'),phase(T+3*STEP,T+4*H)])
    r=checked(prepared(tmp_path,item=item,decisions=decisions))
    if case=='empty':assert r['fills'][0]['time']==T+2*STEP
    elif case=='bad':assert not r['fills'] and r['dispositions'][0]['reason']=='outsideFrozenBand'
    elif case=='replace':assert r['dispositions'][0]['reason']=='replaced' and r['fills'][0]['decisionId']=='second'
    else:assert not r['fills'] and r['dispositions'][0]['reason']=='emptyFirstBlock'


@pytest.mark.parametrize('kind',['stopGap','targetGap','double','entryProtection','holding','shortDouble'])
def test_exit_priority_and_protection(tmp_path,kind):
    values=[(101,102,100,101)]*5;d=decision(-1 if kind=='shortDouble' else 1)
    if kind=='stopGap':values[2]=(90,125,89,101)
    if kind=='targetGap':values[2]=(125,126,90,101)
    if kind=='double':values[2]=(101,121,94,101)
    if kind=='shortDouble':values[2]=(101,108,81,101)
    if kind=='entryProtection':values[1]=(101,121,94,101)
    if kind=='holding':d['maxHoldingMs']=1
    r=checked(prepared(tmp_path,item=market(values),decisions=[d]))
    expected={'stopGap':('stopGap',90),'targetGap':('targetGap',125),'double':('stop',95),'shortDouble':('stop',107),'entryProtection':('stop',95),'holding':('holdingLimit',101)}
    reason,price=expected[kind];assert r['fills'][-1]['reasons']==[reason] and r['fills'][-1]['price']==price*20
    assert len(r['fills'])==2


@pytest.mark.parametrize('covered',[False,True])
@pytest.mark.parametrize('prior_breach',[False,True])
def test_gap_never_restores_authoritative_exposure(tmp_path,covered,prior_breach):
    values=[(101,102,100,101),(101,102,96,96),(80,81,79,80)]
    item=market(values,stamp=[T,T+STEP,T+3*STEP]);p=policy()
    if prior_breach:p['rules'][0].update(longInitial='14280',longMaintenance='14280');p['reserve']='0'
    item['context']['coverage']=[dict(start=T,end=T+2*STEP,state='covered',reason='declared'),dict(start=T+2*STEP,end=T+3*STEP,state='covered' if covered else 'unknown',reason='declared omission' if covered else 'gap'),dict(start=T+3*STEP,end=T+4*H,state='covered',reason='declared')]
    r=checked(prepared(tmp_path,item=item,scenario=p))
    if covered:assert r['fills'][-1]['price']==1600 and len(r['fills'])==2
    else:assert len(r['fills'])==1 and r['unavailable'] and r['unresolvedExposure']>0
    assert r['economicFailure']==prior_breach


@pytest.mark.parametrize('kind',['zero','restriction','unknownFlat','partial','mixed'])
def test_unsupported_is_not_empty_success(tmp_path,kind):
    item=market();p=policy();ds=[decision()]
    if kind=='zero':item['rows'].loc[2,'volumeContracts']=0;item['rows'].loc[2,['positiveVolumeOpen','positiveVolumeHigh','positiveVolumeLow','positiveVolumeClose','firstPositiveMinuteOffset','lastPositiveMinuteOffset']]=None
    if kind=='restriction':p['unsupportedExecutionIntervals']=[dict(start=T+2*STEP,end=T+3*STEP,knownAt=T,reason='attributed sale lock',sourceRefs=['synthetic'])]
    if kind in ('unknownFlat','partial'):
        item['context']['coverage'][0]['state']='unknown' if kind=='unknownFlat' else 'partialTail';ds=[]
    if kind=='mixed':
        item=market(spans=[phase(T,T+2*STEP+60000),phase(T+2*STEP+60000,T+3*STEP,False,'halt'),phase(T+3*STEP,T+4*H)]);ds=[]
    r=checked(prepared(tmp_path,item=item,scenario=p,decisions=ds))
    assert r['unavailable'] and not r['completed'] and r['performance'] is None


@pytest.mark.parametrize('cutoff',[True,False])
def test_calendar_withdrawal_preserves_prefix_and_exclusive_cutoff(tmp_path,cutoff):
    item=market();clock=T+5*STEP if cutoff else T+2*STEP+60000
    later=[phase(T,T+STEP),phase(T+STEP,T+4*H,False,'withdrawn')]
    changed=revisions(item,[(T,True,[phase()]),(clock,True,later)])
    first=prepared(tmp_path/'a',item=revisions(item,[(T,True,[phase()])]))
    second=prepared(tmp_path/'b',item=changed)
    a,b=checked(first),checked(second)
    if cutoff:assert first.document()['inputId']==second.document()['inputId'] and a==b
    else:assert b['fills'][0]==a['fills'][0] and b['unavailable'][0]['reason']=='laterCalendarContradiction' and len(b['fills'])==1


@pytest.mark.parametrize('minutes',[1439,1440])
@pytest.mark.parametrize('notice_at_end',[False,True])
def test_preannounced_postend_break_threshold(tmp_path,minutes,notice_at_end):
    end=T+5*STEP;reopen=end+minutes*60000;scope=(T,reopen+H)
    spans=[phase(T,end),phase(end,reopen,False,'closed'),phase(reopen,reopen+H)]
    item=market(spans=spans,scope=scope)
    if notice_at_end:item=revisions(item,[(T,True,[phase(T,reopen+H)]),(end,True,spans)])
    r=checked(prepared(tmp_path,item=item,end=end))
    assert r['fills'][-1]['reasons']==(['longBreak'] if minutes==1440 and not notice_at_end else ['syntheticTerminal'])


@pytest.mark.parametrize('held',[False,True])
def test_empty_flatten_obligation_depends_on_exposure(tmp_path,held):
    close=T+4*STEP;reopen=close+24*H;end=reopen+2*STEP
    item=market([(101,102,100,101)]*4,stamp=[T,T+STEP,reopen,reopen+STEP],spans=[phase(T,close),phase(close,reopen,False,'long break'),phase(reopen,end)],scope=(T,end))
    r=checked(prepared(tmp_path,item=item,end=end,decisions=[decision()] if held else []))
    assert r['policyFailures']==([dict(reason='missedLongBreakFlatten',time=close-STEP,phase='incoming',flatten=close-STEP,start=close,reopen=reopen)] if held else [])
    assert r['completed']==(not held)
    if held:assert r['fills'][-1]['time']==reopen and 'longBreak' in r['fills'][-1]['reasons']


@pytest.mark.parametrize('during_closure',[False,True])
def test_incoming_rule_uses_new_open_or_supported_carry(tmp_path,during_closure):
    p=policy(capital='1000',reserve='0',risk=dict(numerator=1,denominator=1));p['rules'][0].update(longInitial='1000',longMaintenance='800',fee='0')
    p['rules'].append({**p['rules'][0],'effectiveAt':T+2*STEP,'longMaintenance':'950'})
    prices=[(100,101,99,100),(100,101,90,90),(100,101,99,100),(100,101,99,100),(100,101,99,100)]
    item=market(prices)
    if during_closure:
        item=market(prices[:4],stamp=[T,T+STEP,T+3*STEP,T+4*STEP],spans=[phase(T,T+2*STEP),phase(T+2*STEP,T+3*STEP,False,'night'),phase(T+3*STEP,T+4*H)])
    d=decision(bandLow='100',bandHigh='100',stop='1',target='200')
    r=checked(prepared(tmp_path,item=item,scenario=p,decisions=[d]))
    assert r['economicFailure']==during_closure
    assert r['dispositions'][0]['quantity']==1


def test_terminal_outgoing_fee_and_flat_without_prices(tmp_path):
    p=policy();p['rules'].append({**p['rules'][0],'effectiveAt':T+5*STEP,'fee':'99999'})
    r=checked(prepared(tmp_path/'held',scenario=p));assert r['diagnostic']['fees']==2800
    empty=market();empty['rows']=empty['rows'].iloc[:0]
    r=checked(prepared(tmp_path/'flat',item=empty,decisions=[]));assert r['completed'] and not r['fills'] and r['diagnostic']['equity']==10000000


def test_owned_input_pickle_and_decimal_normalization(tmp_path):
    p=policy();ds=[decision()];account=prepared(tmp_path,scenario=p,decisions=ds)
    before=account.raw;p['rules'][0]['fee']='999';ds[0]['target']='999'
    copy=account.document();copy['capital']=0
    assert account.raw==before and pickle.loads(pickle.dumps(account)).raw==before
    assert scaled(.30,Decimal('.05'),'ticks')==6
    for bad in ('.301','1e99','9'*33,'NaN'):
        with pytest.raises(AccountError):scaled(bad,Decimal('.05'),'ticks')


def test_normalization_is_independent_of_decimal_context():
    from decimal import localcontext
    with localcontext() as context:
        context.prec=3
        with pytest.raises(AccountError):scaled('100.01',Decimal('.05'),'off grid')
        assert scaled('100.05',Decimal('.05'),'ticks')==2001


def test_tick_multiplier_cannot_round_a_fractional_kopeck(tmp_path):
    item=market();item['rows']=item['rows'].iloc[:0]
    p=policy(tick='99999999.99999999',multiplier='100000000.00000001')
    with pytest.raises(AccountError):prepared(tmp_path,item=item,scenario=p,decisions=[])


def test_maintenance_equality_and_reserve_are_different(tmp_path):
    p=policy(capital='1000',reserve='0',risk=dict(numerator=1,denominator=1));p['rules'][0].update(longInitial='1000',longMaintenance='900',fee='0')
    values=[(100,101,99,100),(100,101,90,90),(95,96,94,95),(95,96,94,95),(95,96,94,95)]
    d=decision(bandLow='100',bandHigh='100',stop='1',target='200')
    r=checked(prepared(tmp_path/'equality',item=market(values),scenario=p,decisions=[d]))
    assert r['completed'] and any(s['headroom']==0 for s in r['states'])
    p['capital']='11000';p['reserve']='1000';p['rules'][0].update(longInitial='10000',longMaintenance='9000')
    r=checked(prepared(tmp_path/'reserve',item=market(values),scenario=p,decisions=[d]))
    assert r['completed'] and any(s['quantity'] and s['equity']<s['initialReserved']+100000 for s in r['states'])


def test_closing_fee_nonpositive_even_when_now_flat(tmp_path):
    p=policy(capital='1014',reserve='0',risk=dict(numerator=1,denominator=1));p['rules'][0].update(longInitial='1000',longMaintenance='0')
    p['rules'].append({**p['rules'][0],'effectiveAt':T+2*STEP,'fee':'30'})
    values=[(100,101,99,100),(100,101,99,100),(1,2,1,1),(1,2,1,1),(1,2,1,1)]
    r=checked(prepared(tmp_path,item=market(values),scenario=p,decisions=[decision(bandLow='100',bandHigh='100',stop='.05',target='200')]))
    assert r['economicFailure'] and r['breaches'][0]['phase']=='terminalAfterFee' and r['unresolvedExposure']==0
    assert r['diagnostic']['equity']==-800 and r['performance'] is None


def test_all_opening_reasons_one_fee_and_no_future_entry(tmp_path):
    close=T+3*STEP;reopen=close+24*H
    item=market([(1000,1001,999,1000),(1000,1001,789,790),(1,2,1,1)],spans=[phase(T,close),phase(close,reopen,False,'break'),phase(reopen,reopen+H)],scope=(T,reopen+H))
    p=policy(risk=dict(numerator=40,denominator=100));p['rules'][0].update(longInitial='8000',longMaintenance='7000')
    d=decision(bandLow='999',bandHigh='1000',stop='700',target='1200',maxHoldingMs=STEP)
    d2=decision(id='second',targetId=f'{T+2*STEP}:{T+3*STEP}',originalRelease=T+3*STEP,emittedAt=T+3*STEP)
    r=checked(prepared(tmp_path,item=item,scenario=p,decisions=[d,d2]))
    assert r['fills'][-1]['reasons']==['stopGap','liquidation','longBreak','holdingLimit']
    assert r['diagnostic']['fees']==4400 and r['dispositions'][-1]['reason']=='economicFailure'


def test_no_same_open_reentry_but_next_bucket_release_can_enter(tmp_path):
    item=market();item['rows'].loc[2,['open','high','low','close','positiveVolumeOpen','positiveVolumeHigh','positiveVolumeLow','positiveVolumeClose']]=[120,121,119,120]*2
    d2=decision(id='second',targetId=f'{T+STEP}:{T+2*STEP}',originalRelease=T+2*STEP,emittedAt=T+2*STEP)
    r=checked(prepared(tmp_path/'opening',item=item,decisions=[decision(),d2]))
    assert r['dispositions'][1]['reason']=='held' and len(r['fills'])==2
    item=market();item['rows'].loc[1,['high','positiveVolumeHigh']]=121
    r=checked(prepared(tmp_path/'completed',item=item,decisions=[decision(),d2]))
    assert r['dispositions'][1]['reason']=='filled' and len(r['fills'])==4


def test_absent_financial_rule_and_two_reset_periods(tmp_path):
    r=checked(prepared(tmp_path/'missing',scenario=policy(rules=[])))
    assert r['unavailable'][0]['reason']=='financialRuleUnavailable' and not r['fills']
    first=checked(prepared(tmp_path/'first',end=T+3*STEP))
    second=checked(prepared(tmp_path/'second',start=T+3*STEP))
    assert first['fills'][-1]['synthetic'] and not second['fills'] and second['diagnostic']['balance']==10000000


@pytest.mark.parametrize('change',['expiry','money','risk','family','source','version','lateRule','ruleConflict'])
def test_invalid_contracts_raise_typed_errors(tmp_path,change):
    doc=prepared(tmp_path).document()
    if change=='expiry':doc['instrument']['supportedUntil']=doc['period']['end']
    if change=='money':doc['capital']=10**18+1
    if change=='risk':doc['risk']['denominator']=10**9+1
    if change=='family':doc['instrument']['family']='Si'
    if change=='source':doc['sources']={}
    if change=='version':doc['schema']='moex.account-input.v999'
    if change=='lateRule':doc['rules'][0]['knownAt']+=1
    if change=='ruleConflict':doc['rules'].append(deepcopy(doc['rules'][0]))
    with pytest.raises(AccountError):prepare_document(doc)
