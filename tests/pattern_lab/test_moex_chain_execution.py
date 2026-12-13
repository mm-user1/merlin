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
