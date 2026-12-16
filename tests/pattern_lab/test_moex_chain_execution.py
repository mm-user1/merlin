from copy import deepcopy
import pytest
from ._moex_chain import Case, T, S, M, break_case
from ._moex_helpers import phase, revisions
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


def _edge(edge, length, end=15, listing=12, known=0):
    from ._moex_chain import phase, revisions
    p = break_case(20)
    p.request['end'] = T+end*M
    p.slots[0]['snapshotAt'] = p.x[0]['completionAt'] = T+12*M
    p.slots[1]['eligibleAt'] = T+listing*M
    def hours(n):
        return [phase(T,T+listing*M,False),phase(T+listing*M,T+edge*M),
                phase(T+edge*M,T+(edge+n)*M,False),phase(T+(edge+n)*M,T+2880*M)]
    changes = [(T,True,hours(20))] if known else []
    p.items[1] = revisions(p.items[1],changes+[(T+known*M,True,hours(length))])
    return p


@pytest.mark.parametrize('end,edge',[(15,15),(20,15),(15,16),(15,19),(15,20)])
def test_f1_cutoff_and_displacement(tmp_path,end,edge):
    from moex_execution import execute_chain,validate_chain
    ids = []
    for length in (1439,1440,1441):
        p = _edge(edge,length,end)
        prepared = p.prepare(tmp_path/str(length))
        doc = prepared.document()
        ids.append(doc['inputId'])
        assert [(m['readStart'],m['readEnd']) for m in doc['slices']] == [(T-S,T+2*S),(T,T+end*M)]
        r = execute_chain(prepared)
        sale = length >= 1440 and edge < 20
        assert r['completed'] and r['finalEquity'] == (10000 if sale else 11000)
        assert len(r['claims']) == int(not sale)
        trade, = r['trades']
        assert trade['exitTime'] == (T+S if sale else T+12*M)
        assert trade['reasons'] == (['longBreak'] if sale else ['expiry'])
        assert validate_chain(prepared,r)
    assert (ids[0] == ids[1]) == (edge == 20)
    if edge == 20:
        assert len(set(ids)) == 1


@pytest.mark.parametrize('variant',['gap','noWarm','missing','farListing','price','late','terminal'])
def test_f1_calendar_scope(tmp_path,variant):
    from moex_execution import execute_chain,validate_chain
    p = _edge(19,1440,listing=16) if variant == 'farListing' else _edge(15,1440,known=7 if variant=='late' else 0)
    b = p.items[1]['context']
    if variant == 'gap':
        rev = b['calendar']['dates'][0]['revisions'][0]
        rev['complete'] = False
        rev['components'][1]['end'] = T+14*M
    elif variant in ('noWarm','missing'):
        p.slots[1]['support'] = 'missingWarmup' if variant=='noWarm' else 'missingSeries'
    elif variant == 'price':
        before = p.prepare(tmp_path/'base').document()
        b['coverage'][0]['end'] = T+15*M
    elif variant == 'farListing':
        p.slots[1]['warmupStart'] = T+15*M
    elif variant == 'terminal':
        p.request['end'] = T+2*S
    prepared = p.prepare(tmp_path/'case')
    doc = prepared.document()
    r = execute_chain(prepared)
    assert (r['trades'][0]['reasons']==['longBreak']) == (variant in ('noWarm','farListing','price'))
    if variant == 'price':
        assert doc['inputId'] == before['inputId']
    if variant == 'farListing':
        assert doc['slices'][1]['readStart'] is doc['slices'][1]['readEnd'] is None
    if variant == 'gap':
        assert r['supportedThrough'] == T+14*M
    if variant in ('noWarm','missing'):
        assert r['supportedThrough'] == T+12*M and r['unavailable'][0]['reason'] == p.slots[1]['support']
    if variant == 'late':
        assert r['policyFailures'][0]['time'] == T+7*M
    if variant == 'terminal':
        assert len(doc['slices']) == 1 and not r['claims']
    assert validate_chain(prepared,r)


@pytest.mark.parametrize('minutes',[1439,1440])
@pytest.mark.parametrize('challenge',[False,True])
def test_f1_shortest_proof(tmp_path,minutes,challenge):
    from ._moex_chain import phase,revisions
    from moex_execution import execute_chain,validate_chain
    p = _edge(15,1440)
    snap = T+(10+minutes)*M
    p.request['end'] = T+1460*M
    p.ds[0]['maxHoldingMs'] = 2*86400000
    p.slots[0]['snapshotAt'] = p.x[0]['completionAt'] = p.slots[1]['eligibleAt'] = snap
    p.items[1] = revisions(p.items[1],[(T,True,[phase(T,T+1460*M,False),phase(T+1460*M,T+2880*M)])])
    if challenge:
        p.notice('roster',T+4*M,T+4*M)
        p.bundle['amendments'][0]['seriesId'] = p.slots[1]['seriesId']
    prepared = p.prepare(tmp_path)
    r = execute_chain(prepared)
    essential = minutes == 1439
    assert not r['claims'] and r['diagnostic']['fees'] == 0
    assert len(r['fills']) == (1 if challenge and essential else 2)
    if r['trades']:
        assert r['trades'][0]['exitTime'] == T+S and r['trades'][0]['reasons'] == ['longBreak']
    if challenge:
        u, = r['unavailable']
        assert (u['seriesId'],u['knownAt'],u['dependency']) == (p.slots[1]['seriesId'],T+4*M,'roster')
        assert (u['detectedAt'],u['detectedPhase']) == ((T+S,'incoming') if essential else (snap,'activation'))
        assert r['finalEquity'] is None and r['exposureKnown'] != essential
    else:
        assert r['completed'] and r['finalEquity'] == 10000
    assert validate_chain(prepared,r)


def _handover(length=1440,edge=15*M,notice=0,positive=False):
    from ._moex_chain import phase,revisions
    p = break_case(20)
    p.request['end'] = T+3*S
    p.rules[0]['expiry']['fixed'] = 275
    p.rules[0]['ordinary']['fixed'] = 47
    def spans(at,n):
        end = T+at+n*M
        return [phase(T,T+at),phase(T+at,end,False),phase(end,T+2880*M)]
    changes = [(T,True,spans(15*M,20))] if notice else []
    p.items[1] = revisions(p.items[1],changes+[(T+notice,True,spans(edge,length))])
    if positive:
        p.items[1]['rows'] = [dict(p.rows[2],timestamp=T+2*S,end=T+3*S,blockStart=T)]
    return p


def _dispute_b(p,when):
    if when:
        p.notice('roster',T+when*M,min(T+when*M,p.slots[1]['eligibleAt']))
        p.bundle['amendments'][-1]['seriesId'] = p.slots[1]['seriesId']


@pytest.mark.parametrize('length',[1439,1440,1441])
@pytest.mark.parametrize('notice,positive',[(0,True),(10,True),(0,False),(10,False)])
def test_h2_incoming(tmp_path,length,notice,positive):
    from moex_execution import execute_chain,validate_chain
    p = _handover(length,positive=positive)
    p.items[1]['context']['calendar']['dates'][0]['revisions'][0]['knownAt'] = T+notice*M
    prepared = p.prepare(tmp_path)
    r = execute_chain(prepared)
    assert r['completed'] and r['performance']==r['diagnostic'] and r['finalEquity']==10725
    assert len(r['fills'])==len(r['claims'])==len(r['trades'])==1 and not r['policyFailures']
    assert r['claims'][0]['reasons']==r['trades'][0]['reasons']==['expiry']
    assert r['activations'][1]['firstOpenAt']==(T+2*S if positive else None)
    assert validate_chain(prepared,r)


@pytest.mark.parametrize('mode',['early','before','tie','after','dispute','earned','prior'])
def test_h2_ownership(tmp_path,mode):
    from moex_execution import execute_chain,validate_chain
    from ._moex_chain import phase,revisions
    at = {'early':0,'before':2*S-1,'after':2*S+1}.get(mode,2*S)
    p = _handover(edge=3*S-1,notice=at)
    if mode=='dispute':
        p = _handover(positive=True)
        _dispute_b(p,4)
    if mode=='earned':
        p.bar(2,100,100,50,100)
        p.rules[0]['ordinary']['fixed'] = 30
    if mode=='prior':
        p = _handover()
        p.rows.pop(2)
        rev = p.items[1]['context']['calendar']['dates'][0]['revisions'][0]
        p.items[1] = revisions(p.items[1],[(T,True,[phase(T,T+2*S),phase(T+2*S,T+1455*M,False),
                                     phase(T+1455*M,T+2880*M)]),(T+2*S,True,rev['components'])])
    prepared = p.prepare(tmp_path)
    r = execute_chain(prepared)
    assert r['states'][-1]['balance']=={'early':9953,'earned':4970}.get(mode,10725)
    missed = mode in ('before','tie','prior')
    assert len(r['policyFailures'])==int(missed)
    if missed:
        miss, = r['policyFailures']
        assert miss['time']==(T+S if mode=='prior' else T+at)
        assert miss['phase']==('support' if mode=='tie' else 'incoming')
        assert miss['flatten']==T+S and miss['seriesId']==p.slots[0]['seriesId']
    if mode=='prior':
        assert r['finalEquity']==10725 and not r['completed']
    else:
        u, = r['unavailable']
        assert u['detectedAt']==T+max(at,2*S)
        assert (u['reason'],u['detectedPhase'])==(
            ('contraryNotice','activation') if mode=='dispute' else ('unsupported','incoming'))
    assert r['trades'][0]['reasons']=={'early':['longBreak'],'earned':['stop']}.get(mode,['longBreak']*missed+['expiry'])
    assert len(r['claims'])==int(mode not in ('early','earned'))
    assert validate_chain(prepared,r)


def _long_wait(mode,when,length=1440):
    from ._moex_chain import phase,revisions
    p = break_case(20)
    p.request['end'] = T+1460*M
    snap = T+(1449 if mode.startswith('essential') else 1450)*M
    p.slots[0]['snapshotAt'] = p.slots[1]['eligibleAt'] = snap
    p.x[0].update(observedAt=snap,usableAt=snap,completionAt=snap)
    p.rules[0]['expiry']['fixed'] = 275
    p.rules[0]['ordinary']['fixed'] = 47
    if mode!='short':
        p.rules[0]['maxMarkAgeMs'] = 2*86400000
    p.ds[0]['maxHoldingMs'] = S if mode=='essentialLimit' else 2*86400000
    if mode=='essentialIdle':
        p.ds.clear()
    if mode in ('pending','essentialPending'):
        p.ds[0]['emittedAt'] = T+M
    if mode in ('empty','edge','extension','short'):
        p.rows.pop(2)
    last = T+4000*M
    p.slots[1].update(lastTradeEnd=last,snapshotAt=last)
    b = p.items[1]['context']
    b['coverage'][0]['end'] = b['assurance']['requestEnd'] = last
    b['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = last
    hours = [phase(T,T+1455*M,False),phase(T+1455*M,last)]
    if mode=='edge':
        hours = [phase(T,last)]
    if mode in ('sale','pending','empty'):
        a = T+1451*M
        hours = [phase(T,a),phase(a,a+length*M,False),phase(a+length*M,last)]
    p.items[1] = revisions(p.items[1],[(T,True,hours)])
    _dispute_b(p,when)
    return p


@pytest.mark.parametrize('when',[4,6,None])
@pytest.mark.parametrize('length',[1439,1440,1441])
def test_h3_sale(tmp_path,when,length):
    from moex_execution import execute_chain,validate_chain
    prepared = _long_wait('sale',when,length).prepare(tmp_path)
    r = execute_chain(prepared)
    assert len(r['fills'])==2 and not r['policyFailures'] and not r['claims']
    trade, = r['trades']
    assert (trade['exitTime'],trade['exitPrice'],trade['fees'],trade['reasons'])==(T+S,100,47,['longBreak'])
    assert r['exposureKnown'] and r['diagnostic']['balance']==9953 and r['finalEquity'] is None
    u, = r['unavailable']
    assert u['detectedAt']==T+1450*M
    assert (u['reason'],u['detectedPhase'])==(
        ('contraryNotice','activation') if when else ('unsupported','incoming'))
    assert validate_chain(prepared,r)


@pytest.mark.parametrize('mode',['empty','extension','edge','short','pending'])
@pytest.mark.parametrize('when',[4,6,None])
def test_h3_misses(tmp_path,mode,when):
    from moex_execution import execute_chain,validate_chain
    prepared = _long_wait(mode,when).prepare(tmp_path)
    r = execute_chain(prepared)
    misses = r['policyFailures']
    blocked = when==6 or mode=='empty' and when==4
    if mode=='pending':
        assert not misses and not r['fills'] and r['diagnostic']['fees']==0
        assert r['cancellations']==[dict(id='SiH0',time=T+S,reason='longBreakEmbargo')]
        assert r['unavailable'][0]['detectedAt']==T+1450*M
    else:
        first = 1450 if mode in ('edge','empty') else 1455
        assert [(d['start'],d['reopen']) for d in misses]==[(T+10*M,None if when==4 else T+first*M)]+[
            (T+1451*M,T+2891*M)]*(mode=='empty' and when!=4)
        assert all(d['time']==d['flatten']==T+S and d['phase']=='incoming' for d in misses)
        if blocked or mode=='short':
            u, = r['unavailable']
            assert not r['claims'] and r['unresolvedExposure']==1 and not r['exposureKnown']
            assert r['diagnostic']['balance']==10000 and r['diagnostic']['fees']==0
            if blocked:
                assert (u['start'],u['end'],u['affectedPhase'])==(T+S,T+S,'incoming')
                assert (u['reason'],u['detectedAt'],u['detectedPhase'])==(
                    'contraryNotice',T+max(when,5)*M,'support' if when==6 else 'incoming')
            else:
                assert (u['reason'],u['detectedAt'])==('staleMark',T+1444*M+1)
        else:
            c, = r['claims']
            assert c['reasons']==['longBreak','expiry'] and c['fee']==275
            assert r['states'][-1]['balance']==10725 and len(r['trades'])==1
            if when or mode=='empty':
                u, = r['unavailable']
                assert u['detectedAt']==T+1450*M and u['detectedPhase']==('activation' if when else 'incoming')
    assert r['finalEquity']==(10725 if not when and mode in ('extension','edge') else None)
    assert r['performance'] is None and validate_chain(prepared,r)


@pytest.mark.parametrize('mode',['essential','essentialIdle','essentialPending','essentialLimit'])
def test_h3_essential(tmp_path,mode):
    from moex_execution import execute_chain,validate_chain
    prepared = _long_wait(mode,4).prepare(tmp_path)
    r = execute_chain(prepared)
    u, = r['unavailable']
    assert (u['reason'],u['detectedAt'],u['detectedPhase'])==('contraryNotice',T+S,'incoming')
    assert r['diagnostic']['balance']==10000 and not r['trades']
    assert r['unresolvedExposure']==int(mode in ('essential','essentialLimit'))
    if mode=='essentialPending':
        assert r['cancellations']==[dict(id='SiH0',time=T+S,reason='unavailablePrefix')]
    assert validate_chain(prepared,r)


@pytest.mark.parametrize('frozen',[False,True])
def test_j1_reached_readiness(tmp_path,frozen):
    from ._moex_chain import phase,revisions
    from moex_execution import execute_chain,validate_chain
    p = Case(3)
    p.ds.pop()
    p.x.pop()
    p.x[0].update(usableAt=T+6*S,completionAt=T+6*S)
    p.change(T+2*S,maxMarkAgeMs=M if frozen else 172800000)
    p.rules[1]['expiry']['fixed'] = 275
    end = T+1500*M
    p.slots[2].update(eligibleAt=T+4*S,lastTradeEnd=end,snapshotAt=end)
    c = p.items[2]['context']
    c['coverage'][0]['end'] = c['assurance']['requestEnd'] = end
    c['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = end
    p.items[2]['rows'] = []
    p.items[2] = revisions(p.items[2],[(T,True,[phase(T,T+4*S),phase(T+4*S,end,False)])])
    p.notice('roster',T+3*S,T+3*S)
    p.bundle['amendments'][0]['seriesId'] = p.slots[2]['seriesId']
    prepared = p.prepare(tmp_path)
    r = execute_chain(prepared)
    assert r['activations'][1]['firstReadyAt']==(None if frozen else T+3*S)
    assert r['activations'][1]['firstOpenAt']==T+2*S
    assert r['supportedThrough']==(T+2*S+1 if frozen else T+3*S)
    w = r['unavailable'][-1]
    assert (w['reason'],w['start'],w['detectedPhase'])==('contraryNotice',T+3*S,'incoming')
    assert r['dispositions'][-1]['status']=='unprocessed' and len(r['fills'])==1
    assert r['states'][-1]['balance']==10725 and not r['policyFailures']
    assert validate_chain(prepared,r)


def _seed_case(mode):
    """CR switch with hourly observations at 0, 2 and 3, then an executable row."""
    from data_provider.moex_manifest import dated_id
    from ._moex_helpers import phase, revisions, H
    p = Case(2)
    x,y,a,end = T+H,T+2*H,T+3*H,T+5*H+S
    p.request.update(end=end,timeframeMinutes=60)
    p.policy.update(capital=200000,reserve=10000,risk=dict(numerator=1,denominator=5))
    p.bundle['family'] = 'CR'
    for i,(item,slot) in enumerate(zip(p.items,p.slots)):
        card = item['card']
        card.update(family='CR',secId=('CRH0','CRM0')[i])
        card['units']['price'] = 'RUBPerCNY'
        finish = end+S if i else a
        slot.update(seriesId=dated_id(card),secId=card['secId'],tick='0.001',multiplier=1000,tickValue=100,
                    snapshotAt=finish,lastTradeEnd=finish)
        ctx = item['context']
        rev = ctx['calendar']['dates'][0]['revisions'][0]
        ctx['assurance']['requestEnd'] = ctx['coverage'][0]['end'] = rev['dateScope']['end'] = end
        rev['components'] = [phase(T,end)]
        item['rows'] = item['rows'][:1]
    sid = slot['seriesId']
    p.rules.pop()
    p.rules[0].update(seriesId=sid,longInitial=80000,shortInitial=80000,longMaintenance=40000,shortMaintenance=40000)
    for charge in ('entry','synthetic'):
        p.rules[0][charge]['fixed'] = 25
    p.x[:] = [dict(p.x[0],seriesId=p.slots[0]['seriesId'],finalToken='12',observedAt=a,usableAt=a,completionAt=a)]
    p.ds.pop()
    p.ds[0].update(instrumentId=sid,targetId=f'{a}:{a+H}',originalRelease=a+H,emittedAt=a+H,
                   bandLow=12,bandHigh=12,stop='11.9',target='12.1')
    slot['readiness'] = [dict(feature='recursive',seedAt=T,lookback=3)]
    if mode=='initial':
        p.request['start'] = a
        p.items.pop(0)
        p.slots.pop(0)
        p.x.clear()
    if mode in ('short','shortGap','fourth'):
        slot['readiness'][0]['lookback'] = 4
        if mode=='fourth':
            p.ds.append(dict(p.ds[0],id='later',targetId=f'{a+H}:{a+2*H}',originalRelease=a+2*H,emittedAt=a+2*H))
        else:
            p.request['end'] = a+H+S
    if mode in ('cross','none'):
        p.ds.clear()
    if mode=='reseed':
        slot['readiness'][0].update(seedAt=y,lookback=2)
    if mode=='multi':
        slot['readiness'][0].update(seedAt=y,lookback=2)
        slot['readiness'].append(dict(feature='z',seedAt=x+37,lookback=2))
    if mode=='featuresOff':
        slot['readiness'].clear()
    if mode=='explicit':
        slot['support'] = 'missingWarmup'
        p.ds.clear()
    if mode=='emptyWindow':
        slot['lastTradeEnd'] = a
        p.ds.clear()
    if mode in ('closed','tail','hole','bothClosed'):
        edge = x+S if mode=='tail' else x
        rev.update(components=[phase(T,edge),phase(edge,y,False),phase(y,end)])
        if mode=='hole':
            rev.update(complete=False,components=[phase(T,x),phase(y-S,y,False),phase(y,end)])
    def candle(t,price=12,block=T):
        return dict(p.rows[0],timestamp=t,end=t+S,blockStart=block,open=12,low=12,close=price,high=price,
                    positiveVolumeOpen=12,positiveVolumeLow=12,positiveVolumeHigh=price,positiveVolumeClose=price)
    p.items[0]['rows'] = [candle(T)]
    anchor = y if len(rev['components'])>1 else T
    item['rows'] = [candle(T),candle(y,block=anchor),candle(a,block=anchor),
                    candle(a+H,12 if mode=='fourth' else 12.01,anchor),candle(a+2*H,12.01,anchor)]
    if mode=='observed':
        item['rows'].insert(1,candle(x+S))
    if mode in ('mask','maskPart','bothClosed','coveredMask','oneOwner','collision'):
        other = deepcopy(rev)
        other.update(components=[phase(x,y,mode not in ('bothClosed','oneOwner'))])
        other['dateScope'].update(start=x,end=y)
        ctx['calendar']['dates'].append(dict(tradingDate='2020-01-02',revisions=[other]))
    if mode.startswith('convert'):
        from decimal import Decimal
        from data_provider.moex_collect import convert
        clock = dict(convertOpen=x-S,convertEmpty=x-S,convertLate=x+1,convertAt=a,convertBeyond=end)[mode]
        def hours(edge):
            return [phase(T,edge),phase(edge,y,False),phase(y,end)]
        item = p.items[-1] = revisions(item,[(T,True,hours(x-S)),(clock,True,hours(x))])
        ctx = item['context']
        ctx['assurance']['kind'] = 'providerRelativeReconstructed'
        ticks = [(T,'12',5),(x-M,'12.50',13),(y,'12',5),(a,'12',5),(a+H,'12',5),(end-M,'12.01',5)]
        if mode=='convertEmpty':
            ticks.pop(1)
        minutes = [(t,*(Decimal(price),)*4,v) for t,price,v in ticks]
        item['rows'],ctx['coverage'],counts,*_ = convert(minutes,ctx['calendar'],card,T,end,(T,end),end+86400000)
        assert counts['excludedVolume']==(0 if mode in ('convertOpen','convertEmpty') else 13)
        return p
    if mode in ('ms','maskPart'):
        x = y-1
    if mode=='cross':
        x,y = a-1,a+1
    state = 'covered' if mode in ('empty','observed','short','fourth','coveredMask','collision','static') else 'unknown'
    if mode in ('partialTail','mixedUnresolved'):
        state = mode
    def span(l,r,s='covered',why='basis'):
        return dict(start=l,end=r,state=s,reason=why)
    ctx['coverage'] = [span(T,x),span(x,y,state),span(y,end)]
    if mode=='omit':
        ctx['coverage'].pop(1)
    if mode=='split':
        ctx['coverage'][1:2] = [span(x,x+1,'unknown'),span(x+1,x+2,'partialTail'),span(x+2,y-1),span(y-1,y,'unknown')]
    if mode=='collision':
        ctx['coverage'][0]['reason'] = 'n2MaskedGap'
        ctx['coverage'][-1]['reason'] = 'n2PhysicalClosure'
    if mode=='static':
        ctx['coverage'][0]['reason'] = 'calendarClosed'
        ctx['assurance']['kind'] = 'providerRelativeReconstructed'
    return p


@pytest.mark.parametrize('mode',[
    'full','ms','omit','partialTail','mixedUnresolved','initial','none','cross','multi','shortGap','tail',
    'mask','maskPart','oneOwner','split','convertLate','convertAt','convertOpen','convertEmpty','convertBeyond',
    'empty','observed','closed','hole','bothClosed','coveredMask','collision','static','reseed','featuresOff',
    'emptyWindow','explicit','short','fourth'])
def test_n2_required_interval(tmp_path,mode):
    from ._moex_helpers import H
    from moex_execution import PreparedChain,execute_chain,validate_chain
    from tools.pattern_lab.configuration_study.codec import encode,decode
    p = _seed_case(mode)
    prepared = p.prepare(tmp_path)
    assert prepared.raw==p.prepare(tmp_path).raw
    m = prepared.document()['slices'][-1]
    r = execute_chain(prepared)
    restored = PreparedChain(prepared.raw)
    assert r==execute_chain(restored) and validate_chain(restored,decode(*encode(r)))
    x,y,a = T+H,T+2*H,T+3*H
    if mode in ('short','fourth'):
        assert r['dispositions'][0]['reason']=='notReady'
        assert m['readiness'][0]['observed']==(4 if mode=='fourth' else 3)
    if mode.startswith('convert'):
        from data_provider.moex_data import load_slice
        bars = load_slice(tmp_path/'chain',m['seriesId'],start=a,end=p.request['end'],warmupStart=T,timeframeMinutes=60).bars
        if mode!='convertBeyond':
            first = bars.iloc[0]
            assert (first.volumeContracts,first.close)==((18,12.5) if mode=='convertOpen' else (5,12))
    if mode in ('short','emptyWindow','convertBeyond'):
        assert r['completed'] and not r['fills'] and r['finalEquity']==200000
    elif mode in ('empty','observed','closed','hole','bothClosed','coveredMask','collision','static','reseed',
                  'featuresOff','fourth','convertOpen','convertEmpty'):
        assert r['completed'] and r['finalEquity']==201900
        assert (r['trades'][0]['quantity'],r['trades'][0]['gross'],r['trades'][0]['fees'])==(2,2000,100)
    else:
        w, = r['unavailable']
        assert w['reason']=='missingWarmup' and w['seriesId']==m['seriesId']
        assert (w['detectedAt'],w['detectedPhase'],w['affectedPhase'])==(a,'activation','activation')
        assert not r['fills'] and not r['diagnostic']['fees'] and r['finalEquity'] is None
        assert all(v['seriesId']!=m['seriesId'] for v in r['activations'])
        if mode=='explicit':
            assert w['knownAt'] is None and w['start']==w['end']==a
            return
        assert m['support']=='present'
        left,right = dict(ms=(y-1,y),maskPart=(y-1,y),cross=(a-1,a),multi=(x+37,y),
                          tail=(x,x+S),split=(x,x+2),convertLate=(x-S,x),convertAt=(x-S,x)).get(mode,(x,y))
        assert (w['start'],w['end'],w['knownAt'])==(left,right,dict(convertLate=x+1,convertAt=a).get(mode,0))
        assert all(w[k] is None for k in ('decisionId','targetId','dependency'))


def _notice_case(mode):
    from ._moex_helpers import phase, revisions
    x,y,z,end = T+S,T+2*S,T+3*S,T+8*S
    retired = mode in ('retired','snapshot')
    p = Case(3 if retired else 2)
    p.request['end'] = end
    p.policy['capital'] = 12000
    for i,(item,slot,rule,expiry,d) in enumerate(zip(p.items,p.slots,p.rules,p.x,p.ds)):
        finish = z if not i else T+6*S if i==1 and retired else end+S
        slot.update(lastTradeEnd=finish,snapshotAt=finish)
        expiry.update(finalToken='116',usableAt=finish,completionAt=finish,observedAt=finish)
        for k in ('entry','expiry','ordinary','synthetic'):
            rule[k]['fixed'] = 25
        d.update(bandLow=112,bandHigh=112,stop=85,target=140)
        ctx = item['context']
        rev = ctx['calendar']['dates'][0]['revisions'][0]
        ctx['assurance']['requestEnd'] = ctx['coverage'][0]['end'] = rev['dateScope']['end'] = end
        rev['components'][0]['end'] = end
        item['rows'] = [dict(p.rows[0],timestamp=t,end=t+S,blockStart=z if i==1 and t>=z else T,
                             open=112,high=112,low=112,close=112,positiveVolumeOpen=112,positiveVolumeHigh=112,
                             positiveVolumeLow=112,positiveVolumeClose=112)
                        for t in range(T,min(end,finish),S) if i!=1 or t==T or t>=z and (t!=z+S or mode!='pending')]
    p.x.pop()
    p.ds[:] = p.ds[:2]
    p.ds[1].update(targetId=f'{z}:{z+S}',originalRelease=z+S,emittedAt=z+S)
    b = p.slots[1]
    b['readiness'] = [dict(feature='seed',seedAt=T,lookback=2)]
    private = mode in ('hold','holdOK','holdLater','payTie','public','stopped')
    if private or mode in ('settled','blocked'):
        if mode!='settled':
            due = z+2*M if mode=='payTie' else end
            p.x[0].update(observedAt=due,usableAt=due,completionAt=due)
        if private:
            p.rules.insert(1,dict(p.rules[0],id='snapshot',effectiveAt=z,maxMarkAgeMs=M))
            if mode!='public':
                b['eligibleAt'] = z+M
            p.ds.pop()
    else:
        p.ds.pop(0)
    if mode=='roster':
        p.bundle['amendments'] = [dict(seriesId=b['seriesId'],kind='roster',ruleId=None,
                                       discoveredAt=z,affectedAt=T,refs=[])]
    if mode=='unreached':
        p.items[0]['context']['coverage'][0]['start'] = x
    if mode in ('stopped','frozen'):
        b['restrictions'] = [dict(start=b['eligibleAt']+1 if private else z+1,end=end,knownAt=T,reason='test',sourceRefs=['fixture'])]
    clock = dict(before=z-1,tie=z,after=z+1,restore=z-1,holdOK=end,hold=z,roster=z,
                 settled=z,blocked=z,cutoff=end,retired=T+6*S+1,snapshot=T+6*S,entry=z+S,
                 damagedMask=z,coveredMask=z,n1=y,repair=z-1).get(mode,z+2*M if private else z+S+1)
    def hours(opened):
        return [phase(T,x,not (opened and mode=='joint')),phase(x,y,opened),phase(y,z,False),phase(z,end)]
    changes = [(T,True,hours(mode=='n1')),(clock,True,hours(mode!='n1'))]
    if mode in ('restore','repair','retired','damagedMask','coveredMask'):
        changes.append((clock+1,True,hours(False)))
    p.items[1] = revisions(p.items[1],changes)
    ctx = p.items[1]['context']
    if mode in ('masked','damagedMask','coveredMask'):
        dates = ctx['calendar']['dates']
        rev = deepcopy(dates[0]['revisions'][0])
        rev.update(knownAt=clock,components=[phase(x,y,False)])
        rev['dateScope'].update(start=x,end=y)
        extra = [rev]
        if mode!='masked':
            extra.append(dict(rev,revisionId='r1',supersedes='r0',knownAt=clock+1,
                              components=[phase(end,end+S)],dateScope=dict(start=end,end=end+S,sourceRefs=['local'])))
        dates.append(dict(tradingDate='2020-01-02',revisions=extra))
    if mode in ('closure','withoutPrint','n1','repair'):
        from decimal import Decimal
        from data_provider.moex_collect import convert
        ctx['assurance']['kind'] = 'providerRelativeReconstructed'
        ticks = [(T,5),(z,5),(z+S,5),(end-M,7)]
        if mode!='withoutPrint':
            ticks.insert(1,(x+M,13))
        item = p.items[1]
        item['rows'],ctx['coverage'],*_ = convert([(t,*(Decimal(112),)*4,v) for t,v in ticks],
                                                   ctx['calendar'],item['card'],T,end,(T,end),end+86400000)
    else:
        ctx['coverage'] = [dict(start=T,end=x,state='covered',reason='ok'),
                           dict(start=x,end=y,state='covered' if mode=='coveredMask' else 'unknown',reason='basis'),
                           dict(start=y,end=end,state='covered',reason='ok')]
    return p,clock


@pytest.mark.parametrize('mode',[
    'before','tie','after','restore','entry','pending','joint','retired','snapshot','settled','blocked',
    'hold','holdOK','holdLater','payTie','public','stopped','unreached','frozen','roster','cutoff',
    'masked','damagedMask','coveredMask','closure','withoutPrint','repair','n1'])
def test_n2_discovery(tmp_path,mode):
    from data_provider.errors import DataError
    p,clock = _notice_case(mode)
    if mode=='n1':
        with pytest.raises(DataError) as exc:
            p.prepare(tmp_path)
        assert exc.value.error_code=='moex_causal_price_support'
        return
    r = p.run(tmp_path)
    z,end = T+3*S,T+8*S
    sid = p.slots[1]['seriesId']
    gaps = [u for u in r['unavailable'] if u['reason']=='missingWarmup']
    if mode in ('restore','cutoff','holdOK','roster','unreached','coveredMask','repair'):
        assert not gaps
        if mode in ('roster','unreached'):
            assert r['unavailable'][0]['reason']==('contraryNotice' if mode=='roster' else 'unsupported')
        elif mode=='holdOK':
            assert not r['performance'] and r['finalEquity']==12350
        else:
            assert r['completed']
        return
    w, = gaps
    begin = max(z,p.slots[1]['eligibleAt'])
    assert (w['start'],w['end'],w['knownAt'],w['seriesId'])==(T+S,T+2*S,clock,sid)
    assert (w['detectedAt'],w['detectedPhase'],w['affectedPhase'])==(
        max(begin,clock),'activation' if clock<=begin else 'support','activation')
    assert r['finalEquity'] is None and r['performance'] is None
    if mode in ('hold','holdLater','payTie','public','stopped','settled','blocked','retired'):
        claim, = r['claims']
        due = dict(payTie=clock,settled=z,retired=T+6*S).get(mode,end)
        assert claim['recognizedAt']==due and claim['gross']==400 and r['trades'][0]['fees']==50
        if mode not in ('settled','blocked','retired'):
            assert r['supportedThrough']==z+1 and r['unavailable'][0]['reason']=='staleMark'
            assert len(r['activations'])==(2 if mode=='public' else 1)
    if mode=='joint':
        assert any(u['reason']=='releasedTargetContradiction' and u['detectedAt']==clock for u in r['unavailable'])
    if mode=='pending':
        assert r['cancellations'][0]['time']==clock
    if mode in ('snapshot','joint','closure','frozen'):
        assert not r['claims']
    if mode in ('entry','tie','before','after','damagedMask'):
        assert not r['fills']


def test_n2_resealed_short_and_worker_parity(tmp_path,monkeypatch):
    from moex_execution import execute_chain,validate_chain
    from moex_execution.contracts import bounded_json,digest
    from tools.pattern_lab.configuration_study.codec import encode,decode
    from tools.pattern_lab.moex_accounts import ChainAccountJob,run_jobs
    good,bad = [_seed_case(k).prepare(tmp_path/k) for k in ('short','shortGap')]
    assert good.document()['slices'][1]['readiness']==bad.document()['slices'][1]['readiness']
    jobs = [ChainAccountJob(good),ChainAccountJob(bad)]
    direct = run_jobs(jobs,workers=1)
    assert bounded_json(direct)==bounded_json(run_jobs(iter(jobs),workers=2))
    intact,damaged = execute_chain(good),execute_chain(bad)
    assert intact['completed'] and intact['finalEquity']==200000
    monkeypatch.setattr('moex_execution.chain_execution._Account.run',lambda *_:pytest.fail('redispatched'))
    assert validate_chain(bad,decode(*encode(damaged)))
    forged = dict(intact,inputId=damaged['inputId'],bundleId=damaged['bundleId'])
    forged['resultId'] = digest({k:v for k,v in forged.items() if k!='resultId'})
    with pytest.raises(AccountError,match='chain replay mismatch'):
        validate_chain(bad,decode(*encode(forged)))
    assert not damaged['completed']


@pytest.mark.parametrize('mode',['outside','wrongState','assurance','unowned','differentView','physical','pairs','opening','closedOverlap'])
def test_n2_marker_integrity(tmp_path,mode):
    from moex_execution import PreparedChain
    from moex_execution.contracts import digest,economic,bounded_json
    if mode=='pairs':
        ok,bad = [_notice_case(k)[0].prepare(tmp_path/k).document() for k in ('coveredMask','damagedMask')]
        assert ok['inputId']!=bad['inputId']
        return
    p = _seed_case('convertAt' if mode in ('assurance','physical') else 'full')
    if mode=='opening':
        p = _seed_case('convertOpen')
    if mode=='closedOverlap':
        p = _seed_case('bothClosed')
    if mode=='differentView':
        p,_ = _notice_case('masked')
        ctx = p.items[1]['context']
        ctx['calendar']['dates'].pop()
        from ._moex_helpers import phase
        extra = deepcopy(ctx['calendar']['dates'][0]['revisions'][0])
        extra.update(knownAt=T+5*S,components=[phase(T+S,T+2*S)])
        extra['dateScope'].update(start=T+S,end=T+2*S)
        ctx['calendar']['dates'].append(dict(tradingDate='2020-01-02',revisions=[extra]))
    doc = p.prepare(tmp_path).document()
    m = doc['slices'][1]
    parts = m['frames'][-1]['segments']
    if mode in ('assurance','physical'):
        marked = next(s for s in parts if s['reason']=='n2PhysicalClosure')
        if mode=='assurance':
            m['assurance']['kind'] = 'syntheticDeclared'
        else:
            marked['reason'] = 'n2MaskedGap'
    elif mode=='differentView':
        next(s for s in parts if s['state']=='ambiguous')['reason'] = 'calendarOwnership'
    elif mode=='opening':
        parts[0]['reason'] = 'n2PhysicalClosure'
    elif mode=='closedOverlap':
        next(s for s in parts if s['state']=='ambiguous')['reason'] = 'n2MaskedGap'
    elif mode=='unowned':
        parts[0]['reason'] = 'n2MaskedGap'
    elif mode=='outside':
        m['assurance'].update(kind='providerRelativeReconstructed',calendarMode='evidencedAnnouncements')
        parts[-1]['reason'] = 'n2PhysicalClosure'
    else:
        parts[1]['reason'] = 'n2MaskedGap'
    doc['inputId'] = digest(economic(doc))
    with pytest.raises(AccountError,match='warmup|static coverage'):
        PreparedChain(bounded_json(doc))


def test_n2_physical_pair(tmp_path):
    """Align the first retained view and isolate the converter's excluded print."""
    from ._moex_helpers import phase, revisions
    from data_provider.moex_collect import convert
    from decimal import Decimal
    from moex_execution import execute_chain
    x,y,z,end = T+S,T+2*S,T+3*S,T+8*S
    docs = []
    for excluded in (False,True):
        p,_ = _notice_case('closure')
        p.request['start'] = z
        p.slots.pop(0)
        p.rules.pop(0)
        p.x.clear()
        def hours(opened,label):
            return [phase(T,x),phase(x,y,opened,label),phase(y,z,False),phase(z,end)]
        item = revisions(p.items[1],[(T,True,hours(not excluded,'initial')),(z,True,hours(True,'extended'))])
        p.items[:] = [item]
        ctx = item['context']
        ticks = [(T,5),(z,5),(z+S,5),(end-M,7)]
        if excluded:
            ticks.insert(1,(x+M,13))
        item['rows'],ctx['coverage'],counts,*_ = convert([(t,*(Decimal(112),)*4,v) for t,v in ticks],
            ctx['calendar'],item['card'],T,end,(T,end),end+86400000)
        assert counts['excludedVolume']==13*excluded
        prepared = p.prepare(tmp_path/str(excluded))
        docs.append(prepared.document())
        r = execute_chain(prepared)
        if excluded:
            w, = r['unavailable']
            assert (w['reason'],w['start'],w['end'],w['knownAt'])==('missingWarmup',x,y,z)
            assert not r['fills'] and r['finalEquity'] is None
        else:
            assert r['completed'] and r['finalEquity']==11950
    good,bad = docs
    assert good['inputId']!=bad['inputId']
    from moex_execution.schedule import normalized
    a,b = [doc['slices'][0]['frames'][0] for doc in docs]
    assert a['knownAt']==b['knownAt']==z and a['schedule']==b['schedule']
    assert normalized(b['segments'])==a['segments']


def _opening_case(delta=0,state='unknown',closure=False):
    from ._moex_helpers import phase, revisions
    p = Case()
    x,y,a,end = T+S,T+2*S,T+3*S,T+8*S
    seed = x+delta
    p.request.update(start=a,end=end)
    p.slots[0].update(lastTradeEnd=end+S,snapshotAt=end+S,
                      readiness=[dict(feature='path',seedAt=seed,lookback=1)])
    p.x.clear()
    p.policy.update(capital=12000,reserve=500)
    for charge in ('entry','synthetic'):
        p.rules[0][charge]['fixed'] = 25
    p.ds[0].update(targetId=f'{a}:{a+S}',originalRelease=a+S,emittedAt=a+S,
                   bandLow=112,bandHigh=112,stop=84,target=140)
    p.rows[:] = p.rows[3:5]
    p.bar(0,112,112,112,112)
    p.bar(1,112,116,112,116)
    ctx = p.items[0]['context']
    ctx['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = end
    ctx['assurance'].update(kind='providerRelativeReconstructed',requestEnd=end)
    covered = dict(start=T,end=x,state='covered',reason='basis')
    ctx['coverage'] = [covered]
    if delta:
        ctx['coverage'].append(dict(covered,start=x,end=seed,state=state))
    ctx['coverage'].extend([dict(covered,start=seed,end=y,reason='calendarClosed' if closure else 'basis'),
                            dict(covered,start=y,end=end)])
    p.items[0] = revisions(p.items[0],[(T,True,[phase(T,end)])])
    return p


def _restore_opening(p,path):
    from moex_execution import PreparedChain,execute_chain,validate_chain
    from tools.pattern_lab.configuration_study.codec import encode,decode
    prepared = p.prepare(path)
    restored = PreparedChain(prepared.raw)
    r = execute_chain(prepared)
    assert execute_chain(restored)==r and validate_chain(restored,decode(*encode(r)))
    return restored.document(),r


def _reject_opening_edit(doc,message):
    from moex_execution import PreparedChain
    from moex_execution.contracts import bounded_json,digest,economic
    new_id = digest(economic(doc))
    assert new_id!=doc['inputId']
    with pytest.raises(AccountError):
        PreparedChain(bounded_json(doc))
    doc['inputId'] = new_id
    with pytest.raises(AccountError,match=message):
        PreparedChain(bounded_json(doc))


@pytest.mark.parametrize('delta,state',[(0,'covered'),(1,'unknown'),(13,'mixedUnresolved'),(S-1,'partialTail')])
def test_opening_price_split(tmp_path,delta,state):
    from data_provider.errors import DataError
    doc,r = _restore_opening(_opening_case(delta,state),tmp_path)
    assert r['completed'] and r['finalEquity']==12350
    assert [(f['price'],abs(f['quantity'])) for f in r['fills']]==[(112,1),(116,1)]
    assert (r['trades'][0]['gross'],r['trades'][0]['fees'])==(400,50)
    with pytest.raises(DataError) as error:
        _opening_case(delta,state,True).prepare(tmp_path/'physical')
    assert error.value.error_code=='moex_causal_price_support'
    # The prefix lies outside the seed but still belongs to the same calendar run.
    parts = doc['slices'][0]['frames'][0]['segments']
    tail = parts.pop()
    seed = T+S+delta
    if tail['start']<seed:
        parts.append(dict(tail,end=seed))
    parts.extend([dict(tail,start=seed,end=T+2*S,reason='n2PhysicalClosure'),dict(tail,start=T+2*S)])
    _reject_opening_edit(doc,'warmup closure on eligible opening')


@pytest.mark.parametrize('kind',['closed','ambiguous'])
def test_opening_interrupted(tmp_path,kind):
    from ._moex_helpers import phase
    p = _opening_case(1,closure=True)
    p.ds.clear()
    p.items[0]['rows'] = []
    dates = p.items[0]['context']['calendar']['dates']
    x,seed = T+S,T+S+1
    rev = dates[0]['revisions'][0]
    if kind=='closed':
        rev['components'] = [phase(T,x),phase(x,seed,False),phase(seed,p.request['end'])]
    else:
        other = deepcopy(rev)
        other['dateScope'].update(start=x,end=seed)
        other['components'] = [phase(x,seed)]
        dates.append(dict(tradingDate='2020-01-02',revisions=[other]))
    doc,r = _restore_opening(p,tmp_path)
    parts = doc['slices'][0]['frames'][0]['segments']
    assert parts[1]['state']==kind and parts[2]['reason']=='n2PhysicalClosure'
    w, = r['unavailable']
    assert (w['reason'],w['start'],w['end'])==('missingWarmup',seed,T+2*S)


@pytest.mark.parametrize('extra',[0,1])
def test_ownership_late_marker(tmp_path,extra):
    from ._moex_helpers import phase, revisions
    p = _opening_case(closure=True)
    p.ds.clear()
    y = T+2*S
    p.items[0]['rows'] = []
    p.items[0] = revisions(p.items[0],[(y+1,False,[phase(T,y+extra)])])
    doc,r = _restore_opening(p,tmp_path)
    w, = r['unavailable']
    assert r['finalEquity'] is None and not r['fills']
    assert (w['reason'],w['start'],w['end'],w['knownAt'])==('missingWarmup',T+S,y,y+1)
    assert (w['detectedPhase'],w['detectedAt'])==('activation',T+3*S)
    frame, = doc['slices'][0]['frames']
    assert frame['segments'][1]['reason']=='n2PhysicalClosure'
    assert frame['segments'][-1]['end']==y+extra
    frame['schedule'][0]['end'] = T+S
    _reject_opening_edit(doc,'schedule and segment ownership')


@pytest.mark.parametrize('mode',['only','partial','last'])
def test_ownership_unmarked(tmp_path,mode):
    doc,r = _restore_opening(_opening_case(int(mode=='last')),tmp_path)
    assert r['completed'] and len(r['fills'])==2 and r['finalEquity']==12350
    frame, = doc['slices'][0]['frames']
    parts = frame['segments']
    assert len(parts)==(3 if mode=='last' else 1)
    assert frame['schedule'][0]['end']==parts[-1]['end']
    if mode=='only':
        frame['schedule'].clear()
    else:
        frame['schedule'][0]['end'] = parts[-1]['start'] if mode=='last' else parts[0]['end']-1
    _reject_opening_edit(doc,'schedule and segment ownership')


def test_ownership_unknown_suffix(tmp_path):
    from ._moex_helpers import phase
    p = _opening_case()
    p.ds.clear()
    p.items[0]['rows'] = []
    edge,end = T+4*S,p.request['end']
    # Clip the next declared component at the last trading boundary.
    p.slots[0]['lastTradeEnd'] = end
    rev = p.items[0]['context']['calendar']['dates'][0]['revisions'][0]
    rev['dateScope']['end'] = end+S
    rev.update(complete=False,components=[phase(T,edge),phase(end,end+S)])
    doc,r = _restore_opening(p,tmp_path)
    frame, = doc['slices'][0]['frames']
    last = frame['segments'][-1]
    assert frame['schedule'][-1]['end']==edge
    assert (last['start'],last['end'],last['state'])==(edge,end,'unknown')
    assert not last['eligible'] and last['blockStart'] is last['tradingDate'] is None
    w, = r['unavailable']
    assert (w['reason'],w['detectedPhase'],w['detectedAt'])==('unsupported','incoming',edge)


# Synthetic calendars and costs, Wednesday 20 March 2024 at 13:00 Moscow.
F = 1710928800000
H = F+6*S
A = F-2*S
DAY = 1440*M
TAIL = H+2*DAY


def _print_at(item,t,price=10000,offset=0):
    row = dict(timestamp=t,end=t+S,volumeContracts=2,tradingDate='2024-03-20',blockStart=A,
               firstObservedMinuteOffset=offset,lastObservedMinuteOffset=4,
               firstPositiveMinuteOffset=offset,lastPositiveMinuteOffset=4)
    for k in ('open','high','low','close'):
        row[k] = row['positiveVolume'+k.title()] = price
    item['rows'].append(row)
    return row


def _signal(p,index,a,b,emission,name):
    return dict(p.signal,id=name,instrumentId=p.slots[index]['seriesId'],targetId=f'{a}:{b}',
                originalRelease=b,emittedAt=emission)


def _early(start=A,end=H+3*S,family='GL',opening=0,direction=1):
    from data_provider.moex_manifest import dated_id, UNITS
    from moex_execution.chain_finance import PROFILES
    p = Case(3)
    p.request.update(start=start,end=end)
    p.policy.update(capital=22000,reserve=1000)
    p.x.clear()
    p.signal = dict(p.ds[0],bandLow='10000',bandHigh='10000',direction=direction,
                    stop=str(10000-direction*10),target=str(10000+direction*10))
    p.ds.clear()
    p.bundle.pop('priorSnapshotAt')
    dates = ['2024-03-20','2024-06-19','2024-09-18']
    for i,(item,s,r) in enumerate(zip(p.items,p.slots,p.rules)):
        card = item['card']
        sec = ('MM' if family=='MXI' else family)+'HMU'[i]+'4'
        card.update(family=family,secId=sec,maturity=['2024-03-21','2024-06-20','2024-09-19'][i])
        card['units']['price'] = UNITS[family]
        card['dateEvidence'][1]['value'] = card['maturity']
        sid = dated_id(card)
        tick,mult,value = PROFILES[family]
        snap = F+[1,92,183][i]*DAY+6*60*M
        s.update(seriesId=sid,secId=sec,maturity=card['maturity'],eligibleAt=A,knownAt=A,
                 lastTradeEnd=snap,snapshotAt=snap,tick=tick,multiplier=mult,tickValue=value,warmupStart=A)
        r.update(id=sec,seriesId=sid,effectiveAt=A,knownAt=A,longInitial=10000,shortInitial=10000)
        for k,v in zip(('entry','ordinary','liquidation','synthetic','expiry'),(17,23,113,37,311)):
            r[k]['fixed'] = v
        ctx = item['context']
        ctx['assurance'].update(requestStart=A,requestEnd=TAIL)
        ctx['coverage'][0].update(start=A,end=TAIL)
        day = ctx['calendar']['dates'][0]
        day['tradingDate'] = dates[0]
        rev = day['revisions'][0]
        rev['components'] = [phase(A,TAIL)]
        rev['dateScope'].update(start=A,end=TAIL)
        item['rows'].clear()
    def edge(i):
        return dict(family=family,**{k:v for k,v in p.slots[i].items()
                    if k not in ('warmupStart','readiness','restrictions','support')})
    first,last = int(start>=H),int(end>H)
    pairs = [dict(oldId=p.slots[i]['seriesId'],nextId=p.slots[i+1]['seriesId'],knownAt=A,
                  firstDate=dates[i],main=[[True,True]],oldWindow=True,nextOpening=True)
             for i in range(last+1)]
    p.bundle.update(schema='moex.fixed-rub.v2',family=family,transitionPolicy='previousMainDay',pairs=pairs,
                    firstRoster=not first,predecessor=edge(0) if first else None,successor=edge(last+1))
    for group in (p.items,p.rules,p.slots):
        group[:] = group[first:last+1]
    if not first:
        for t in (A,F-S):
            _print_at(p.items[0],t)
        if opening is not None:
            _print_at(p.items[0],F+opening*S,10001.2 if family=='GL' else 10001,2 if opening==5 else 0)
        if start<F:
            p.ds.append(_signal(p,0,A,F-S,F-S,'old'))
    if last:
        for t in (H,H+S,H+2*S):
            _print_at(p.items[-1],t)
    return p


@pytest.mark.parametrize('family',['Si','MXI','CR','GL'])
def test_c1_calendar(tmp_path,family):
    p = _early(family=family,opening=None)
    p.ds.clear()
    p.slots[1]['eligibleAt'] = p.bundle['successor']['eligibleAt'] = H
    d = p.prepare(tmp_path).document()
    assert [s['readEnd'] for s in d['slices']]==[H,H+3*S]
    assert d['slots'][0]['snapshotAt']==F+DAY+6*60*M
    assert (d['pairs'][0]['freezeAt'],d['pairs'][0]['handoverAt'])==(F,H)
    r = p.run(tmp_path)
    assert r['completed'] and not r['fills'] and r['finalEquity']==22000
    assert r['activations'][1]['activatedAt']==H


def test_c1_latest_common_day(tmp_path):
    p = _early(end=F)
    pair, = p.bundle['pairs']
    old = p.slots[0]
    # Tuesday expiry, unequal schedules and no common weekend main session.
    card = p.items[0]['card']
    from data_provider.moex_manifest import dated_id
    old['maturity'] = card['maturity'] = card['dateEvidence'][1]['value'] = '2024-03-26'
    old['seriesId'] = p.rules[0]['seriesId'] = pair['oldId'] = dated_id(card)
    old['snapshotAt'] = old['lastTradeEnd'] = F+6*DAY
    p.ds.clear()
    pair.update(firstDate='2024-03-22',main=[[True,True],[False,False],[False,True],[True,False]])
    assert p.run(tmp_path)['transitions'][0]['handoverAt']==H+2*DAY
    for flags in ([],pair['main'][:-1],pair['main']+[[False,False]],[[False,False]]*4,
                  [[True,True]]*4,[[True,True]]+[[None,False]]*3,[[True,True]]+[[0,False]]*3):
        pair['main'] = flags
        with pytest.raises(AccountError):
            p.prepare(tmp_path)
    pair.update(firstDate='2024-03-24',main=[[True,True],[False,True]])
    assert p.run(tmp_path)['transitions'][0]['freezeAt']==F+4*DAY
    for key in ('oldWindow','nextOpening'):
        pair[key] = False
        with pytest.raises(AccountError,match='scheduled transition'):
            p.prepare(tmp_path)
        pair[key] = True


def test_c1_closed_plan(tmp_path):
    p = _early(F+3*S,H)
    for change in (dict(priorSnapshotAt=None),dict(firstRoster=1),dict(successor=None),dict(pairs=[]),
                   dict(transitionPolicy='auto'),dict(transitionPolicy='expiry')):
        q = deepcopy(p)
        q.bundle.update(change)
        with pytest.raises(AccountError):
            q.prepare(tmp_path)
    for key,value in [('family','Si'),('eligibleAt',H+1),('knownAt',F+1),('listing','2024-03-21')]:
        q = deepcopy(p)
        q.bundle['successor'][key] = value
        with pytest.raises(AccountError):
            q.prepare(tmp_path)
    for change in [dict(nextId='a'*64),dict(knownAt=F+1),dict(firstDate='20240320'),dict(freezeAt=F)]:
        q = deepcopy(p)
        q.bundle['pairs'][0].update(change)
        with pytest.raises(AccountError):
            q.prepare(tmp_path)
    p.slots[0]['lastTradeEnd'] = H-1
    with pytest.raises(AccountError,match='transition clocks'):
        p.prepare(tmp_path)


@pytest.mark.parametrize('opening',range(6))
@pytest.mark.parametrize('direction,gross,equity,net,cash,dd',[
    (1,240,22206,160,22160,[23,11103]),(-1,-240,21726,-320,21680,[4,275])])
def test_c2_first_open(tmp_path,opening,direction,gross,equity,net,cash,dd):
    p = _early(opening=opening,direction=direction)
    t = F+opening*S
    _print_at(p.items[0],t+S,10000+direction*5)
    p.rules[0]['expiry']['fixed'] += opening
    p.items[1]['rows'].clear()
    _print_at(p.items[1],H+S,10100+opening)
    r = p.run(tmp_path)
    assert r['completed'] and not r['claims'] and r['transitionPolicy']=='previousMainDay'
    d, = r['dispositions']
    assert (d['riskCost'],d['fundingCost'])==(2080,21034)
    entry,exit_fill = r['fills']
    assert r['activations'][1]['firstOpenAt']==H+S
    assert (entry['time'],entry['quantity'],entry['fee'])==(F-S,2*direction,34)
    assert (exit_fill['time'],exit_fill['markSource'],exit_fill['price'])==(t,t+(2*M if opening==5 else 0),100012)
    assert (exit_fill['fee'],exit_fill['reasons'],exit_fill['quantity'])==(46,['switch'],2*direction)
    trade, = r['trades']
    assert (trade['gross'],trade['net'],trade['fees'])==(gross,net,80)
    initial,held,close,opening_mark,released = r['states']
    assert (held['balance'],held['initialReserved'],held['maintenance'])==(21966,20000,10000)
    assert (close['time'],opening_mark['time'],opening_mark['equity'])==(F,t,equity)
    assert (released['initialReserved'],released['balance'],released['maintenance'])==(0,cash,0)
    assert r['finalEquity']==cash and r['performance']['drawdown']==dd


@pytest.mark.parametrize('protection',[None,'stop','target'])
def test_c2_freeze_order(tmp_path,protection):
    p = _early()
    p.ds.append(_signal(p,0,F-S,F,F,'atF'))
    if protection:
        p.bar(1,10000,10011,9989 if protection=='stop' else 10000,10000)
    else:
        p.ds[0]['emittedAt'] += 1
    r = p.run(tmp_path)
    assert r['dispositions'][-1]['reason']=='switchFreeze'
    if protection:
        assert r['trades'][0]['reasons']==[protection] and r['fills'][1]['phase']=='bucketEnd'
    else:
        assert r['cancellations']==[dict(id='old',time=F,reason='switchFreeze')] and not r['fills']


@pytest.mark.parametrize('direction',[-1,1])
@pytest.mark.parametrize('delta',[-1,0,1])
def test_c3_deadline(tmp_path,direction,delta):
    p = _early(opening=None,direction=direction)
    _print_at(p.items[0],H)
    p.rules[0]['maxMarkAgeMs'] = H-(F-M)+delta-1
    r = p.run(tmp_path)
    assert not r['completed'] and r['finalEquity'] is r['performance'] is None
    assert len(r['activations'])==1 and r['activations'][0]['retiredAt'] is None
    assert r['unresolvedExposure']==2*direction and r['lastSupportedTime']==F
    assert r['diagnostic']['balance']==21966 and r['diagnostic']['fees']==34
    assert not r['claims'] and not r['trades'] and len(r['fills'])==1
    if delta<0:
        assert not r['exposureKnown'] and r['supportedThrough']==H-1 and not r['policyFailures']
        assert r['unavailable'][0]['reason']=='staleMark'
    else:
        assert r['exposureKnown'] and r['supportedThrough']==H and not r['unavailable']
        assert r['policyFailures']==[dict(reason='missedSwitchDeadline',time=H,phase='support',
                                         seriesId=p.slots[0]['seriesId'],decisionId='old')]


@pytest.mark.parametrize('mode',['stopGap','targetGap','held','postFee','embargo'])
def test_c3_priority(tmp_path,mode):
    p = _early(opening=None if mode=='held' else 0)
    p.ds[0]['maxHoldingMs'] = S
    if mode=='embargo':
        p.ds[0]['emittedAt'] += 1
    if mode=='postFee':
        p.change(F)
        p.rules[1]['ordinary']['fixed'] = 11103
    else:
        p.change(F,longInitial=15000,longMaintenance=13000)
        if mode in ('stopGap','targetGap'):
            price = 9989 if mode=='stopGap' else 10011
            p.bar(2,price,price,price,price)
        _closure(p,1415)
    r = p.run(tmp_path)
    if mode=='embargo':
        assert r['cancellations']==[dict(id='old',time=F,reason='longBreakEmbargo')]
        return
    assert r['economicFailure'] and not r['completed']
    assert r['breaches'][0]['phase']==('openAfterFee' if mode=='postFee' else 'incoming')
    if mode=='held':
        assert r['exposureKnown'] and r['unresolvedExposure']==2 and r['supportedThrough']==H
    elif mode=='postFee':
        assert r['finalEquity']==0 and r['fills'][-1]['fee']==22206
    else:
        fill = r['fills'][-1]
        assert fill['ruleId']=='changed'+str(F) and fill['fee']==226
        reasons = ['liquidation','longBreak','holdingLimit']
        reasons.insert(0 if mode=='stopGap' else 3,mode)
        assert fill['reasons']==reasons+['switch']


def _closure(p,minutes,known=A,displace=False):
    old = [phase(A,F+S),phase(F+S,TAIL,False)]
    p.items[0] = revisions(p.items[0],[(A,True,old)])
    if len(p.items)>1:
        edge = H+minutes*M
        p.items[1]['rows'].clear()
        start = H+S if displace else H
        new = [phase(A,start),phase(start,edge,False),phase(edge,TAIL)]
        before = [] if known==A else [(A,True,[phase(A,TAIL)])]
        p.items[1] = revisions(p.items[1],before+[(known,True,new)])


@pytest.mark.parametrize('minutes,known,end,displace,miss',[
    (1414,A,H+S,False,None),(1415,A,H+S,False,F),(1416,A,H+S,False,F),
    (1415,H-1,H+S,False,H-1),(1415,H,H+S,False,H),(1415,H+1,H+S,False,None),
    (1415,A,H,False,None),(1445,A,H+S,True,None)])
def test_c4_cross_owner_duty(tmp_path,minutes,known,end,displace,miss):
    p = _early(end=end,opening=None)
    _closure(p,minutes,known,displace)
    r = p.run(tmp_path)
    assert r['exposureKnown'] and not r['unavailable'] and len(r['activations'])==1
    *duties,deadline = r['policyFailures']
    assert deadline['reason']=='missedSwitchDeadline'
    assert [d['time'] for d in duties]==([] if miss is None else [miss])
    if duties:
        d, = duties
        assert d['flatten']==F and d['start']==F+S and d['reopen']==H+minutes*M
        assert d['phase']==('support' if known==H else 'incoming')
        assert d['reason']==('missedLongBreakFlatten' if miss==F else 'lateKnownBreakNoOpportunity')


@pytest.mark.parametrize('mode',['zero','unknown','split','flat','closed'])
def test_c3_market(tmp_path,mode):
    p = _early(opening=4)
    t = F+2*S
    if mode=='zero':
        row = p.rows[-1]
        row.update(volumeContracts=0)
        for k in row:
            if k.startswith('positiveVolume') or 'PositiveMinuteOffset' in k:
                row[k] = None
        t = F+4*S
    elif mode in ('unknown','flat'):
        if mode=='flat':
            p.ds.clear()
        ctx = p.items[0]['context']
        span, = ctx['coverage']
        ctx['coverage'] = [dict(span,end=t),dict(span,start=t+S)]
    else:
        edge = t+S if mode=='closed' else t+M
        p.rows[-1]['blockStart'] = edge
        p.items[0] = revisions(p.items[0],[(A,True,[phase(A,TAIL)]),
            (F,True,[phase(A,t),phase(t,edge,False),phase(edge,TAIL)])])
    r = p.run(tmp_path)
    if mode=='closed':
        assert r['completed'] and r['fills'][-1]['time']==F+4*S
    else:
        assert not r['completed'] and r['supportedThrough']==t and not r['policyFailures']
        assert r['unavailable'][0]['reason']==('zeroVolume' if mode=='zero' else 'unsupported')
        assert not r['trades']


@pytest.mark.parametrize('start,end',[(A,F-S),(A,F),(A,F+3*S),(A,H),(A,H+S),(F-S,H+S),
                                    (F,H+S),(F+S,H-S),(F+3*S,H+S),(H,H+S),(H+S,H+3*S),
                                    (H+2*DAY-S,H+2*DAY)])
def test_c4_stage(tmp_path,start,end):
    p = _early(start,end,opening=3)
    if end==F-S:
        p.ds.clear()
    r = p.run(tmp_path)
    assert r['completed'] and not r['claims']
    assert [a['activatedAt'] for a in r['activations']]==[start]+([H] if start<H<end else [])
    assert r['activations'][0]['retiredAt']==(H if start<H<=end else None)
    if start>=F or end<=F-S:
        assert not r['fills']
    else:
        exit_fill = r['fills'][-1]
        assert exit_fill['time']==min(end,F+3*S) and exit_fill['synthetic']==(end<=F+3*S)
        assert exit_fill['fee']==(74 if end<=F+3*S else 46)


@pytest.mark.parametrize('discovery',[H,H+1,H+3*S])
def test_c4_consumption(tmp_path,discovery):
    p = _early(H)
    p.slots[0]['eligibleAt'] = p.bundle['successor']['eligibleAt'] = H
    p.notice('roster',discovery,A)
    p.bundle['amendments'][0]['seriesId'] = p.bundle['predecessor']['seriesId']
    u, = p.run(tmp_path)['unavailable']
    assert (u['start'],u['detectedAt'],u['affectedPhase'])==(H,discovery,'activation')
    p = _early(opening=None)
    p.notice('roster',discovery,A)
    p.bundle['amendments'][0]['seriesId'] = p.slots[1]['seriesId']
    r = p.run(tmp_path/'deadline')
    assert r['unavailable'][0]['start']==A and r['exposureKnown']==(discovery>H)
    assert bool(r['policyFailures'])==(discovery>H) and r['supportedThrough']==H


def test_c4_consecutive(tmp_path):
    p = _early()
    f2 = F+91*DAY
    h2 = f2+6*S
    p.request['end'] = h2+S
    boundary = p.bundle['successor']
    slot = dict(deepcopy(p.slots[-1]),**{k:v for k,v in boundary.items() if k!='family'})
    p.slots.append(slot)
    p.rules.append(dict(p.rules[-1],id='GLU4',seriesId=slot['seriesId']))
    item = deepcopy(p.items[-1])
    item['card'].update(secId='GLU4',maturity='2024-09-19')
    item['card']['dateEvidence'][1]['value'] = '2024-09-19'
    item['rows'].clear()
    p.items.append(item)
    from data_provider.moex_manifest import dated_id
    card = dict(item['card'],secId='GLZ4',maturity='2024-12-19')
    p.bundle['successor'] = dict(boundary,secId='GLZ4',maturity=card['maturity'],seriesId=dated_id(card),
                                  lastTradeEnd=F+275*DAY,snapshotAt=F+275*DAY)
    p.bundle['pairs'].append(dict(p.bundle['pairs'][0],oldId=slot['seriesId'],nextId=dated_id(card),
                                  firstDate='2024-09-18'))
    for item in p.items[1:]:
        ctx = item['context']
        rev = ctx['calendar']['dates'][0]['revisions'][0]
        ctx['assurance']['requestEnd'] = ctx['coverage'][0]['end'] = h2+S
        rev['components'][0]['end'] = rev['dateScope']['end'] = h2+S
    for t in (f2-2*S,f2-S,f2):
        _print_at(p.items[1],t)
    p.ds.append(_signal(p,1,f2-2*S,f2-S,f2-S,'second'))
    r = p.run(tmp_path)
    assert r['completed'] and [x['exitTime'] for x in r['trades']]==[F,f2]
    assert [a['activatedAt'] for a in r['activations']]==[A,H,h2]
    assert not r['claims'] and r['performance']['fees']==160 and r['finalEquity']==22080
    p.bundle['pairs'][1].update(firstDate='2024-03-20',main=[[True,True]]+[[True,False]]*91)
    with pytest.raises(AccountError,match='transition clocks'):
        p.prepare(tmp_path)


@pytest.mark.parametrize('mode',['short','gap','withdraw','unused','last','tail','cutoff'])
def test_c5_tail(tmp_path,mode):
    p = _early()
    item = p.items[0]
    ctx = item['context']
    ctx['coverage'][0]['end'] = H-int(mode=='gap')
    if mode in ('withdraw','unused','cutoff'):
        edge = H-int(mode!='unused')
        known = p.request['end'] if mode=='cutoff' else H+1
        p.items[0] = revisions(item,[(A,True,[phase(A,TAIL)]),
                                    (known,True,[phase(A,edge),phase(edge,TAIL,False)])])
    if mode in ('last','tail'):
        p.slots[0]['restrictions'] = [dict(start=H-int(mode=='last'),end=H+S,knownAt=H+1,
                                          reason='halt',sourceRefs=['scenario'])]
    r = p.run(tmp_path)
    assert r['completed']==(mode in ('short','unused','tail','cutoff'))
    if mode=='short':
        for k in ('pairs','firstRoster','predecessor','successor'):
            del p.bundle[k]
        p.bundle.update(transitionPolicy='expiry',priorSnapshotAt=None)
        r = p.run(tmp_path)
        assert not r['completed'] and r['supportedThrough']==H
    elif mode in ('withdraw','last'):
        u, = r['unavailable']
        assert u['detectedAt']==H+1 and u['end']==H and u['affectedPhase']=='incoming'


@pytest.mark.parametrize('start',[H,H+S,H+2*S])
def test_c5_origin(tmp_path,start):
    p = _early(start)
    _print_at(p.items[0],H-S)
    p.items[0]['rows'].sort(key=lambda row:row['timestamp'])
    p.slots[0]['readiness'] = [dict(seedAt=H-S,feature='ma',lookback=2)]
    p.ds.extend([_signal(p,0,H-S,H,start+1,'early'),_signal(p,0,H,H+S,max(start,H+S),'fresh')])
    r = p.run(tmp_path)
    assert {d['id']:d['reason'] for d in r['dispositions']}==dict(early='preActivation',fresh='filled')
    assert r['activations'][0]['firstReadyAt']==r['fills'][0]['time']==max(start,H+S)
    p.ds[0]['instrumentId'] = p.bundle['predecessor']['seriesId']
    with pytest.raises(AccountError,match='foreign'):
        p.prepare(tmp_path)


@pytest.mark.parametrize('tf',[60,240,1440])
@pytest.mark.parametrize('start',[H,H+S])
def test_c5_spanning(tmp_path,tf,start):
    a,b = (F-180*M if tf==240 else F),F+60*M
    p = _early(start,b+2*S)
    p.request['timeframeMinutes'] = tf
    p.slots[0]['warmupStart'] = a
    item = p.items[0]
    ctx = item['context']
    ctx['assurance']['requestStart'] = ctx['coverage'][0]['start'] = a
    day, = ctx['calendar']['dates']
    rev, = day['revisions']
    rev['dateScope']['start'] = rev['components'][0]['start'] = a
    item['rows'].clear()
    _print_at(item,H)['blockStart'] = a
    _print_at(item,b)['blockStart'] = a
    p.ds.append(_signal(p,0,a,b,b,'spanning'))
    if tf==1440:
        rev['dateScope']['end'] = rev['components'][0]['end'] = b
        for i in range(2):
            t = b+i*S
            ctx['calendar']['dates'].append(dict(tradingDate=f'2024-03-{21+i}',revisions=[
                dict(rev,dateScope=dict(rev['dateScope'],start=t,end=t+S),components=[phase(t,t+S)])]))
            if i:
                _print_at(item,t)
            item['rows'][-1].update(blockStart=t,tradingDate=f'2024-03-{21+i}')
        p.ds.append(_signal(p,0,b,b+S,b+S,'daily'))
    r = p.run(tmp_path)
    assert r['dispositions'][0]['reason']=='preActivation'
    assert r['activations'][0]['firstReadyAt']==(b+S if tf==1440 else None)
    assert [x['time'] for x in r['fills'] if x['kind']=='entry']==([b+S] if tf==1440 else [])


@pytest.mark.parametrize('mode',['gap','short','delayed','unused','seed'])
def test_c5_history(tmp_path,mode):
    p = _early(start=F)
    p.ds.clear()
    new = p.items[1]
    if mode in ('gap','short'):
        p.slots[1]['readiness'] = [dict(seedAt=H-S,feature='ma',lookback=5)]
        if mode=='gap':
            ctx = new['context']
            span, = ctx['coverage']
            ctx['coverage'] = [dict(span,end=H-1),dict(span,start=H)]
        r = p.run(tmp_path)
        assert r['completed']==(mode=='short')
        if mode=='short':
            assert r['activations'][1]['firstReadyAt'] is None
        else:
            assert r['unavailable'][0]['reason']=='missingWarmup'
        return
    if mode=='delayed':
        new['rows'].pop(1)
        p.ds.extend([_signal(p,1,H,H+S,H+S,'new'),_signal(p,0,A,F-S,H+S+M,'late')])
        r = p.run(tmp_path)
        assert [x['reason'] for x in r['dispositions']]==['filled','retired']
        assert not r['cancellations'] and r['fills'][0]['time']==H+2*S
        p.ds[1].update(targetId=f'{H}:{H+S}',originalRelease=H+S)
        with pytest.raises(AccountError,match='unknown or duplicate release'):
            p.prepare(tmp_path)
        return
    # Separate the withdrawn origin from the trading block and its anchor.
    a = A-2*S
    p.request['start'] = F-S
    p.slots[0]['warmupStart'] = a
    item = p.items[0]
    ctx = item['context']
    ctx['assurance']['requestStart'] = ctx['coverage'][0]['start'] = a
    ctx['calendar']['dates'][0]['revisions'][0]['dateScope']['start'] = a
    _print_at(item,a)['blockStart'] = a
    p.rows.sort(key=lambda r:r['timestamp'])
    parts = [phase(a+S,A,False),phase(A,TAIL)]
    p.items[0] = revisions(item,[(a,True,[phase(a,a+S),*parts]),(H+1,True,[phase(a,a+S,False),*parts])])
    if mode=='seed':
        p.slots[0]['readiness'] = [dict(seedAt=a,feature='ma',lookback=2)]
        p.ds.append(_signal(p,0,A,F-S,F-S,'used'))
    p.ds.append(_signal(p,0,a,a+S,F,'ignored'))
    r = p.run(tmp_path)
    assert r['dispositions'][-1]['reason']=='switchFreeze'
    assert bool(r['unavailable'])==(mode=='seed')
    if mode=='seed':
        assert r['unavailable'][0]['reason']=='releasedTargetContradiction'


def test_c6_transport(tmp_path):
    from tools.pattern_lab.moex_accounts import ChainAccountJob,run_jobs
    from tools.pattern_lab.configuration_study.codec import encode,decode
    from moex_execution import execute_chain,validate_chain,PreparedChain
    cases = [_early(),_early(opening=None),_early(opening=None)]
    cases[-1].ds.clear()
    inputs = [p.prepare(tmp_path/str(i)) for i,p in enumerate(cases)]
    direct = [execute_chain(q) for q in inputs]
    assert [r['completed'] for r in direct]==[True,False,True]
    spawned = run_jobs([ChainAccountJob(q) for q in inputs],workers=2)
    assert sorted(spawned,key=lambda r:r['inputId'])==sorted(direct,key=lambda r:r['inputId'])
    for q,r in zip(inputs,direct):
        assert validate_chain(PreparedChain(q.raw),decode(*encode(r)))


def test_c6_resealed(tmp_path,monkeypatch):
    from moex_execution import execute_chain,validate_chain,PreparedChain,chain_execution
    from moex_execution.contracts import digest,economic,bounded_json
    p = _early()
    cases = [p,_early(opening=None),_early(H)]
    inputs = [case.prepare(tmp_path/str(i)) for i,case in enumerate(cases)]
    normal,missed,_ = inputs
    good,bad = map(execute_chain,inputs[:2])
    for q in inputs:
        for field in ('policy','gap','owner','clock','edge'):
            d = q.document()
            if field=='policy':
                d['transitionPolicy'] = 'expiry'
            elif field=='gap':
                d['pairs'][0]['main'].clear()
            elif field=='owner':
                d['slices'][0]['readEnd'] += S
            elif field=='clock':
                d['pairs'][0]['handoverAt'] += S
            else:
                (d['predecessor'] or d['successor'])['seriesId'] = 'c'*64
            d['inputId'] = digest(economic(d))
            with pytest.raises(AccountError):
                PreparedChain(bounded_json(d))
    p.bundle['pairs'][0]['knownAt'] -= 1
    other = p.prepare(tmp_path/'0')
    assert other.document()['inputId']!=normal.document()['inputId']
    monkeypatch.setattr(chain_execution._Account,'run',lambda self:pytest.fail('executor called'))
    for q,r in [(normal,good),(missed,bad)]:
        assert validate_chain(q,r)
    with pytest.raises(AccountError):
        validate_chain(other,good)
    for field in ('policy','owner','fill','fee','ledger','erase','exposure','fake'):
        q,r = (missed,deepcopy(bad)) if field in ('erase','exposure','fake') else (normal,deepcopy(good))
        if field=='policy':
            r['transitionPolicy'] = 'expiry'
        elif field=='owner':
            r['activations'][0]['retiredAt'] += S
        elif field=='fill':
            r['fills'][-1]['time'] = H
        elif field=='fee':
            r['fills'][-1]['fee'] *= 2
        elif field=='ledger':
            r['states'][-1]['balance'] += 1
        elif field=='erase':
            r['policyFailures'].clear()
        elif field=='exposure':
            r['exposureKnown'] = False
        else:
            r['trades'].append(dict(good['trades'][0],seriesId=p.slots[1]['seriesId'],entryTime=H,exitTime=H+S))
        r.pop('resultId')
        r['resultId'] = digest(r)
        with pytest.raises(AccountError):
            validate_chain(q,r)


def test_c6_expiry_and_projection(tmp_path):
    p = Case()
    v1 = p.prepare(tmp_path).document()
    p.bundle.update(schema='moex.fixed-rub.v2',transitionPolicy='expiry')
    v2 = p.prepare(tmp_path).document()
    assert v1['inputId']==v2['inputId'] and v1['provenance']!=v2['provenance']
    assert p.run(tmp_path)['claims']
    q = _early()
    original = q.prepare(tmp_path/'early').document()
    q.change(H)
    q.notice('rule',H,H,q.rules[1]['id'])
    changed = q.prepare(tmp_path/'early').document()
    assert original['inputId']==changed['inputId'] and original['provenance']!=changed['provenance']
    q.rules[1]['expiry']['fixed'] = -1
    with pytest.raises(AccountError):
        q.prepare(tmp_path/'early')


def test_c1_boundary_proof(tmp_path):
    from data_provider.moex_manifest import dated_id
    p = _early(end=F)
    p.bundle['pairs'].clear()
    with pytest.raises(AccountError,match='transition pairs'):
        p.prepare(tmp_path)
    q = _early(end=F)
    edge = q.bundle['successor']
    card = dict(q.items[0]['card'],secId=edge['secId'],listing='2024-03-21',maturity=edge['maturity'])
    edge.update(listing=card['listing'],seriesId=dated_id(card))
    q.bundle['pairs'][0]['nextId'] = edge['seriesId']
    with pytest.raises(AccountError,match='transition lifetimes'):
        q.prepare(tmp_path)
    q = _early(end=F)
    q.notice('roster',F,A)
    q.bundle['amendments'][0]['seriesId'] = q.bundle['successor']['seriesId']
    u, = q.run(tmp_path)['unavailable']
    assert (u['dependency'],u['start'],u['detectedAt'])==('roster',A,F)


def test_c4_stage_inside_attempts(tmp_path):
    p = _early(start=F+S,end=F+4*S,opening=2)
    p.ds.append(_signal(p,0,A,F-S,F+S,'old'))
    r = p.run(tmp_path)
    assert r['completed'] and not r['fills'] and r['dispositions'][0]['reason']=='switchFreeze'
    p = _early(end=F+3*S,opening=2)
    assert p.run(tmp_path/'before')['fills'][-1]['reasons']==['switch']
    p = _early(end=H,opening=5)
    assert p.run(tmp_path/'last')['fills'][-1]['markSource']==H-3*M
