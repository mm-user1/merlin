from copy import deepcopy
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
