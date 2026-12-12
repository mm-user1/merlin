import pytest
from ._moex_chain import Case, T, S, M, break_case
from moex_execution import AccountError
from moex_execution.chain_finance import costs, fee, size, endpoint, CAP


@pytest.mark.parametrize('mode,expected,values',[('perOrder',2,[400,801,1201]),('perContract',3,[400,800,1200])])
def test_nonlinear(tmp_path,mode,expected,values):
    p = Case()
    p.ds[0]['stop'] = 96
    p.rules[0].update(longInitial=1000,longMaintenance=500)
    p.rules[0]['entry'].update(aggregation=mode,rateNumerator=1,rateDenominator=25000)
    p.policy['risk'] = dict(numerator=3,denominator=25)
    doc = p.prepare(tmp_path).document()
    assert [costs(doc,doc['rules'][0],doc['decisions'][0],q)[0] for q in (1,2,3)] == values
    assert p.run(tmp_path)['fills'][0]['quantity'] == expected
    assert fee(p.rules[0]['entry'],1,12500) == 1


def test_fees_short_and_cap(tmp_path):
    p = Case()
    p.ds[0]['stop'] = 96
    p.rules[0].update(longInitial=1,longMaintenance=0)
    p.rules[0]['entry']['fixed'] = 40
    p.rules[0]['ordinary']['fixed'] = 100
    p.policy['risk'] = dict(numerator=1,denominator=10)
    r = p.run(tmp_path)
    assert (r['dispositions'][0]['quantity'],r['dispositions'][0]['riskCost']) == (1,540)
    doc = p.prepare(tmp_path).document()
    d,rule = doc['decisions'][0],doc['rules'][0]
    doc['risk']['numerator'] = 10
    assert size(doc,rule,d,CAP*540)['quantity'] == CAP
    with pytest.raises(AccountError):
        size(doc,rule,d,(CAP+1)*540)
    rule['longInitial'] = 1040
    assert size(doc,rule,d,CAP*1080)['quantity'] == CAP
    rule['entry'].update(rateNumerator=1,rateDenominator=10)
    d.update(direction=-1,stop=105,bandHigh=103,target=80)
    assert costs(doc,rule,d,1) == (1670,9070)
    doc['reserve'] = 11000
    assert size(doc,rule,d,10000) == dict(quantity=0,riskCost=0,fundingCost=11000)


@pytest.mark.parametrize('timing,why,q',[('at','filled',1),('before','currentAffordability',3),
                                          ('stop','filled',3),('entry','currentAffordability',3)])
def test_frozen_size(tmp_path,timing,why,q):
    p = Case()
    p.extend()
    p.ds[0].update(stop=96,emittedAt=T+(10 if timing == 'at' else 6)*M)
    p.policy['risk'] = dict(numerator=3,denominator=25)
    p.rules[0].update(longInitial=3000,longMaintenance=2000)
    p.change(T+2*S,longInitial=3000 if timing in ('stop','entry') else 6000)
    if timing in ('stop','entry'):
        p.rules[1]['ordinary' if timing == 'stop' else 'entry']['fixed'] = 2000
    p.rows[2]['firstPositiveMinuteOffset'] = 2
    r = p.run(tmp_path)
    d = r['dispositions'][0]
    assert (d['quantity'],d['reason'],d['actionAt']) == (q,why,T+2*S)
    if r['fills']:
        assert r['fills'][0]['markSource'] == T+12*M


@pytest.mark.parametrize('replacement,old,failed',[(True,5000,False),(False,5000,True),(True,7000,True)])
def test_incoming_pair(tmp_path,replacement,old,failed):
    p = Case()
    p.extend()
    p.rules[0]['longMaintenance'] = old
    p.change(T+2*S,longMaintenance=7000)
    p.bar(1,100,100,60,60)
    p.bar(2,80,80,80,80)
    if not replacement:
        p.rows.pop(2)
    p.ds[0]['maxHoldingMs'] = S
    r = p.run(tmp_path)
    assert r['economicFailure'] == failed
    assert r['trades'][0]['reasons'] == (['liquidation'] if failed else [])+['holdingLimit']
    if failed:
        assert r['breaches'][0]['equity'] == 6000


def test_seams_and_fresh_signals(tmp_path):
    p = Case(3)
    r = p.run(tmp_path)
    assert [x['gross'] for x in r['trades']] == [1000,0,0]
    assert r['finalEquity'] == 11000
    del p.ds[1:]  # run lengths eight and nine, no supplied exact-three event
    r = p.run(tmp_path)
    assert len(r['fills']) == 1 and len(r['activations']) == 3 and r['finalEquity'] == 11000


def test_replacement_retirement_and_empty(tmp_path):
    p = Case()
    p.extend()
    p.ds[0]['emittedAt'] += M
    p.ds.append(dict(p.ds[0],id='new',targetId=f'{T+S}:{T+2*S}',originalRelease=T+2*S,emittedAt=T+2*S))
    del p.rows[2:]
    r = p.run(tmp_path)
    assert [x['reason'] for x in r['cancellations']] == ['replaced','retired']
    assert not r['fills']


@pytest.mark.parametrize('family,bad',[('MXI','1.0005'),('CR','1.000005'),('Si','1.005'),('BR','1')])
def test_individual_endpoint(family,bad):
    with pytest.raises(AccountError):
        endpoint(family,bad)


def test_failed_liquidation_break_and_holding(tmp_path):
    p = break_case(1440)
    p.bar(1,100,100,60,60)
    p.rules[0]['longMaintenance'] = 7000
    p.rules[0]['liquidation']['fixed'] = 120
    p.rules[0]['ordinary']['fixed'] = 30
    p.ds[0]['maxHoldingMs'] = S
    r = p.run(tmp_path)
    assert r['economicFailure'] and r['breaches'][0]['equity'] == 6000
    assert r['trades'][0]['reasons'] == ['liquidation','longBreak','holdingLimit']
    assert r['fills'][-1]['fee'] == 120 and r['finalEquity'] == 9880


def test_short_and_open_gap(tmp_path):
    p = Case()
    p.extend()
    p.ds[0].update(direction=-1,stop=110,target=80)
    p.bar(2,118,120,70,100)
    r = p.run(tmp_path)
    assert r['trades'][0]['reasons'] == ['stopGap']
    assert r['trades'][0]['gross'] == -1800 and r['fills'][-1]['quantity'] == -1


def test_idle_financial_absence(tmp_path):
    p = Case()
    p.rules.clear()
    r = p.run(tmp_path)
    assert r['unavailable'][0]['reason'] == 'financialRuleUnavailable'
    assert r['dispositions'][0]['status'] == 'unprocessed'
    p.ds.clear()
    assert p.run(tmp_path)['completed']


def test_reject_outside_band_once(tmp_path):
    p = Case()
    p.extend()
    p.bar(1,101,110,100,101)
    r = p.run(tmp_path)
    assert r['dispositions'][0]['reason'] == 'outsideFrozenBand' and not r['fills']
    assert [h['disposition']['status'] for h in r['decisionHistory']] == ['pending','rejected']
