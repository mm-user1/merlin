"""Observation-only quotes cannot supply an executable price or source minute."""
from copy import deepcopy
import pytest
from ._moex_account_helpers import (T,H,STEP,minute_market,prepared,decision,policy,
    checked,reseal,routes,leading_zero_account)
from ._moex_helpers import published
from moex_execution import execute,validate,AccountError
from moex_execution.contracts import prepare_document
from data_provider import moex_data as data


def rebound(result,account):
    result=deepcopy(result);doc=account.document()
    result.update(inputId=doc['inputId'],sources=doc['sources'])
    return reseal(result)


def test_leading_zero_public_parquet_rejection_and_coherent_old_ledger(tmp_path):
    account=leading_zero_account(tmp_path/'mixed');r=checked(account)
    row=account.document()['rows'][1]
    assert (row['open'],row['firstOffset'],row['lastOffset'])==(2400,2,2)
    assert r['completed'] and not r['fills'] and r['diagnostic']['fees']==0
    assert r['diagnostic']['equity']==10000000 and r['dispositions'][0]['reason']=='outsideFrozenBand'
    assert r['dispositions'][0]['actionAt']==T+STEP
    pure=minute_market([(0,101,102,100,101,1),(7,120,120,120,120,1)])
    control=checked(prepared(tmp_path/'positive-only',item=pure,end=T+2*STEP))
    assert control['dispositions']==r['dispositions'] and control['diagnostic']==r['diagnostic']
    # Generate an internally coherent version-4 old-price ledger, then bind it
    # to the same corrected input. Failure must be economic, not an old seal.
    wrong=account.document();wrong['rows'][1].update(open=2020,high=2400,low=2020,close=2400,firstOffset=0,lastOffset=2,volume=2)
    prior=execute(prepare_document(wrong))
    assert prior['diagnostic']['equity']==10130200
    with pytest.raises(AccountError,match='opening support/price'):
        validate(account,rebound(prior,account))
    routes(account,r)


@pytest.mark.parametrize('direction',[1,-1])
@pytest.mark.parametrize('positive_touch',[False,True])
def test_interior_zero_extrema_cannot_touch_brackets(tmp_path,direction,positive_touch):
    item=minute_market([(0,101,102,100,101,1),(5,101,101,101,101,1),
        (7,101,130,70,101,int(positive_touch)),(9,101,101,101,101,1)])
    account=prepared(tmp_path,item=item,decisions=[decision(direction)],end=T+2*STEP)
    r=checked(account)
    assert len(r['fills'])==2 and r['fills'][0]['quantity']==direction*7
    assert r['diagnostic']['fees']==2800
    if positive_touch:
        assert r['fills'][-1]['phase']=='bucketEnd' and r['fills'][-1]['reasons']==['stop']
        assert r['diagnostic']['equity']==9955200  # 100000 - 7*6*10 - 2*7*2 RUB.
    else:
        assert r['fills'][-1]['phase']=='terminal' and r['fills'][-1]['synthetic']
        assert r['diagnostic']['equity']==9997200 and r['fills'][-1]['price']==2020


def test_trailing_zero_mark_collateral_and_resealed_wrong_ledger(tmp_path):
    item=minute_market([(0,101,102,100,101,1),(5,101,101,101,101,1),
        (7,104,104,104,104,1),(9,96,96,96,96,0)])
    p=policy(reserve='0',risk=dict(numerator=1,denominator=1))
    p['rules'][0].update(longInitial='14280',shortInitial='14280',longMaintenance='14280',shortMaintenance='14280')
    account=prepared(tmp_path,item=item,scenario=p,end=T+2*STEP,
        decisions=[decision(stop='90',target='130')])
    r=checked(account)
    assert r['dispositions'][0]['quantity']==7 and r['fills'][0]['fee']==1400
    held=next(s for s in r['states'] if s['phase']=='close')
    assert (held['equity'],held['maintenance'],held['mark'],held['markSource'])==(10019600,9996000,2080,T+7*60000)
    assert r['diagnostic']['equity']==10018200 and r['diagnostic']['fees']==2800 and not r['breaches']
    assert r['fills'][-1]['price']==2080 and r['fills'][-1]['markSource']==T+7*60000
    wrong=account.document();wrong['rows'][1].update(low=1920,close=1920,lastOffset=4)
    alternative=execute(prepare_document(wrong))
    assert alternative['economicFailure']
    with pytest.raises(AccountError,match='supported sampled mark/source|intrabar source|terminal'):
        validate(account,rebound(alternative,account))


@pytest.mark.parametrize('offset',[0,2,4])
def test_one_positive_minute_and_observation_only_perturbation(tmp_path,offset):
    def item(zero):
        minutes=[(0,101,102,100,101,1)]
        minutes.extend((5+i,*( (101,102,100,101) if i==offset else (zero,zero,zero,zero)),int(i==offset)) for i in range(5))
        return minute_market(minutes)
    a=prepared(tmp_path/'a',item=item(99.013),end=T+2*STEP)
    b=prepared(tmp_path/'b',item=item(103.027),end=T+2*STEP)
    ar,br=checked(a),checked(b)
    assert a.document()['inputId']==b.document()['inputId']
    assert ar==br and ar['diagnostic']['equity']==9997200
    assert ar['fills'][0]['time']==T+STEP and ar['fills'][0]['markSource']==T+(5+offset)*60000


def test_zero_warmup_completed_fill_refuses_before_null_arithmetic(tmp_path):
    item=minute_market([(0,101,102,100,101,0),(5,101,101,101,101,1),(10,100,100,100,100,0)])
    account=prepared(tmp_path,item=item,end=T+3*STEP);r=checked(account)
    assert not r['completed'] and r['unavailable'][0]['reason']=='zeroVolume'
    assert r['unresolvedExposure']==7
    # Existing lawful outgoing completion at incoming loss is retained.
    assert any(s['phase']=='close' and s['time']==T+2*STEP for s in r['states'])
    fake=deepcopy(r['fills'][0]);fake.update(kind='exit',phase='bucketEnd',bucket=T,
        markSource=T,price=2020,reasons=['stop'])
    r['fills'].insert(0,fake)
    with pytest.raises(AccountError,match='completed bucket chronology'):
        validate(account,reseal(r))


def test_observation_identity_pair_preserves_signal_bars_and_changes_execution(tmp_path):
    results=[]
    for selected in (6,7):
        item=minute_market([(0,101,102,100,101,1),(5,100,100,100,100,0),
            (6,105,105,105,105,int(selected==6)),(7,110,110,110,110,int(selected==7)),(9,120,120,120,120,0)])
        root,ident=published(tmp_path/str(selected),item)
        slices=[data.load_slice(root,ident,start=T+STEP,end=T+H,warmupStart=T,timeframeMinutes=tf) for tf in (5,60)]
        from tools.pattern_lab.moex_accounts import prepare
        account=prepare(root,ident,start=T+STEP,end=T+2*STEP,warmupStart=T,policy=policy(),
            decisions=[decision(bandLow='100',bandHigh='120',stop='90',target='130')])
        results.append((slices,account,checked(account)))
    a,b=results
    for left,right in zip(a[0],b[0]):
        assert left.base[list(data.OBSERVATIONS)].equals(right.base[list(data.OBSERVATIONS)])
        assert left.bars.equals(right.bars) and not left.bars.empty
        assert left.inputIdentity!=right.inputIdentity
    assert a[1].document()['inputId']!=b[1].document()['inputId']
    assert a[2]['fills'][0]['price']==2100 and b[2]['fills'][0]['price']==2200


@pytest.mark.parametrize('positive_price,expected',[(120,10000000),(101,9997200)])
def test_consistent_mxi_fake_iss_to_account(tmp_path,positive_price,expected):
    from ._moex_collect_helpers import Clock,Transport,request,minute
    from data_provider import moex_collect as collect,moex_update as managed,moex_manifest as meta
    from tools.pattern_lab.moex_accounts import prepare
    minutes=[dict(minute(T,1),open=101,high=102,low=100,close=101),
        dict(minute(T+STEP,0),open=99.013,high=99.013,low=99.013,close=99.013),
        dict(minute(T+7*60000,1),open=positive_price,high=positive_price,low=positive_price,close=positive_price)]
    req=request(tmp_path/'input',end=T+2*STEP,family='MXI',secId='MMH0',daily=True)
    feed=Transport(minutes,family='MXI',secId='MMH0');root=tmp_path/'pack'
    result=collect.collect(req,root,transport=feed,clock=Clock())
    assert result['references']=='complete' and managed.verify(root)['integrity']=='verified'
    assert all('/MMH0' in path for path,_ in feed.calls)
    account=prepare(root,meta.dated_id(feed.card),start=T+STEP,end=T+2*STEP,warmupStart=T,policy=policy(),decisions=[decision()])
    r=checked(account)
    assert r['completed'] and r['diagnostic']['equity']==expected
    assert r['dispositions'][0]['reason']==('outsideFrozenBand' if positive_price==120 else 'filled')
    if positive_price==101:
        assert len(r['fills'])==2 and r['fills'][0]['markSource']==T+7*60000
        routes(account,r)


@pytest.mark.parametrize('change',['nullPositive','zeroPresent','floatOffset','boolOffset','distinctOneContract','oldInput','oldResult'])
def test_v4_admission_before_execution(tmp_path,change):
    account=leading_zero_account(tmp_path);doc=account.document()
    if change=='oldResult':
        r=execute(account);r['schema']='moex.account-result.v3'
        with pytest.raises(AccountError,match='re-prepare'):validate(account,reseal(r))
        return
    row=doc['rows'][1]
    if change=='oldInput':doc['schema']='moex.account-input.v3'
    elif change=='nullPositive':row['open']=None
    elif change=='zeroPresent':row['volume']=0
    elif change=='floatOffset':row['firstOffset']=2.0
    elif change=='boolOffset':row['firstOffset']=True
    else:row['lastOffset']=4
    with pytest.raises(AccountError):prepare_document(doc)
