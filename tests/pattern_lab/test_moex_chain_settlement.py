import pytest
from ._moex_chain import Case, T, S, M

SNAP = T+2*S
END = T+4*S


@pytest.mark.parametrize('price,complete,equity,failed',[
    (SNAP,END,7700,False),(SNAP+1,END,5700,True),(SNAP,SNAP,5700,False)])
def test_atomic_claim(tmp_path,price,complete,equity,failed):
    p = Case(2)
    p.ds.pop()
    p.bar(1,100,100,60,60)
    p.change(SNAP,longMaintenance=7000)
    p.rules[1]['expiry']['fixed'] = 300
    p.x[0].update(usableAt=price,completionAt=complete,finalToken='60' if complete == SNAP else '80')
    r = p.run(tmp_path)
    assert r['states'][3]['equity'] == equity and r['economicFailure'] == failed
    assert len(r['fills']) == 1 and r['claims'][0]['fee'] == 300
    assert r['finalEquity'] == (5700 if complete == SNAP else 7700)
    assert r['states'][-1]['maintenance'] == 0


def test_debt_and_single_difference(tmp_path):
    p = Case()
    p.x[0]['finalToken'] = '70'
    p.bar(1,100,100,70,70)
    r = p.run(tmp_path)
    assert [s['equity'] for s in r['states']] == [10000,10000,7000,7000]
    p.x[0]['finalToken'] = '2'
    p.change(SNAP)
    p.rules[1]['expiry']['fixed'] = 300
    r = p.run(tmp_path)
    assert r['finalEquity'] == -100 and r['economicFailure'] and r['performance'] is None


@pytest.mark.parametrize('offset',[-1,0,1,None])
@pytest.mark.parametrize('fact',['price','completion'])
def test_end_clocks(tmp_path,offset,fact):
    p = Case(2)
    p.ds.pop()
    clock = END+offset if offset is not None else None
    if fact == 'price':
        p.x[0].update(usableAt=clock)
    else:
        p.x[0].update(completionAt=clock)
        if clock is None:
            p.x[0]['completionAuthority'] = None
    r = p.run(tmp_path)
    pending = offset in (None,1)
    assert (r['finalEquity'] is None) == pending
    assert r['completed'] != pending and len(r['claims']) == 1
    if pending:
        assert r['unavailable'][0]['reason'] == 'settlementPending' and not r['trades']
    else:
        assert r['trades'][0]['recognizedAt'] == clock and r['trades'][0]['exitTime'] == SNAP


@pytest.mark.parametrize('delay',[0,1,2,2*S])
def test_age_and_completion_first(tmp_path,delay):
    p = Case(2)
    p.ds.pop()
    p.change(SNAP,maxMarkAgeMs=M)
    p.x[0]['usableAt'] = SNAP+delay
    r = p.run(tmp_path)
    assert r['claims'][0]['completionUsedAt'] == SNAP
    assert r['completed'] == (delay <= 1)
    if delay > 1:
        assert r['supportedThrough'] == SNAP+1 and r['exposureKnown']
        assert r['diagnostic']['trades'] == 0 and r['states'][-1]['equity'] == 11000
        assert r['finalEquity'] == (11000 if delay == 2*S else None)


def test_missing_successor_settles(tmp_path):
    p = Case(2)
    p.ds.pop()
    p.slots[1]['support'] = 'missingSeries'
    p.x[0]['completionAt'] = END
    r = p.run(tmp_path)
    assert r['trades'][0]['recognizedAt'] == END and r['finalEquity'] is None
    assert r['diagnostic']['balance'] == 10000 and r['states'][-1]['balance'] == 11000


@pytest.mark.parametrize('when',[SNAP-1,END,END+1])
def test_disputed_final(tmp_path,when):
    p = Case(2)
    p.ds.pop()
    p.notice('price',when,min(SNAP,when))
    r = p.run(tmp_path)
    assert r['completed'] == (when > END)
    if when <= END:
        assert r['unavailable'][0]['dependency'] == 'price'
        assert r['finalEquity'] is None
        if when < SNAP:
            assert not r['trades'] and r['claims'][0]['priceUsedAt'] is None
            assert r['unavailable'][-1]['reason'] == 'settlementPending'


def test_superseded_rule(tmp_path):
    p = Case(2)
    p.ds[0]['emittedAt'] += M
    p.change(SNAP)
    p.notice('rule',END,T,p.rules[0]['id'])
    r = p.run(tmp_path)
    assert r['unavailable'][0]['start'] == T+S+M and r['unavailable'][0]['affectedPhase'] == 'decision'


def test_stop_at_end_and_outgoing_tariff(tmp_path):
    p = Case()
    p.bar(1,100,160,40,120)
    p.rules[0]['ordinary']['fixed'] = 100
    p.change(SNAP)
    p.rules[1]['ordinary']['fixed'] = 200
    p.rules[1]['expiry']['fixed'] = 300
    r = p.run(tmp_path)
    assert not r['claims'] and r['trades'][0]['reasons'] == ['stop']
    assert r['finalEquity'] == 4900 and r['fills'][-1]['phase'] == 'bucketEnd'


def test_synthetic_closed_carry(tmp_path):
    p = Case()
    p.slots[0]['snapshotAt'] = END
    p.x[0]['completionAt'] = END
    p.request['end'] = SNAP+S
    p.rules[0]['synthetic']['fixed'] = 100
    p.change(SNAP+S)
    p.rules[1]['synthetic']['fixed'] = 500
    r = p.run(tmp_path)
    assert r['trades'][0]['synthetic'] and r['finalEquity'] == 9900
    p.change(SNAP,maxMarkAgeMs=2*M)
    r = p.run(tmp_path)
    assert r['unavailable'][0]['detectedAt'] == SNAP+M+1
    assert not r['exposureKnown'] and r['unresolvedExposure'] == 1


@pytest.mark.parametrize('release,reason',[(0,'pendingSettlement'),(1,'staleAfterSettlement'),(2,'filled')])
def test_block_and_freshness(tmp_path,release,reason):
    p = Case(2)
    p.slots[1].update(lastTradeEnd=END+S,snapshotAt=END+S)
    p.x[1].update(completionAt=END+S)
    p.request['end'] = END+S
    p.x[0]['completionAt'] = END
    if release:
        p.ds[1]['emittedAt'] = END
    if release == 2:
        p.ds[1]['originalRelease'] = END
    assert p.run(tmp_path)['dispositions'][1]['reason'] == reason


def test_held_unknown_path(tmp_path):
    p = Case()
    p.extend()
    p.items[0]['context']['coverage'][0]['end'] = SNAP
    r = p.run(tmp_path)
    assert r['supportedThrough'] == SNAP and r['lastSupportedTime'] == SNAP
    assert not r['exposureKnown'] and r['finalEquity'] is None
    assert not r['claims'] and r['unresolvedExposure'] == 1


def test_obsolete_and_shortened_timer(tmp_path):
    p = Case()
    p.extend()
    p.rules[0]['maxMarkAgeMs'] = S
    assert p.run(tmp_path)['completed']
    p.change(SNAP,maxMarkAgeMs=M-1)
    p.rows.pop(2)
    r = p.run(tmp_path/'short')
    assert r['unavailable'][0]['detectedAt'] == SNAP
    assert r['unavailable'][0]['detectedPhase'] == 'incoming'


def test_missed_break_and_pending_expiry(tmp_path):
    from ._moex_chain import break_case
    p = break_case(1440)
    p.rows.pop(2)
    p.ds[0]['maxHoldingMs'] = S
    p.x[0].update(completionAt=None,completionAuthority=None)
    r = p.run(tmp_path)
    assert r['policyFailures'][0]['reason'] == 'missedLongBreakFlatten'
    assert r['claims'][0]['reasons'] == ['longBreak','holdingLimit','expiry']
    assert not r['trades'] and r['unavailable'][0]['reason'] == 'settlementPending'


def test_flat_retirement_during_earlier_hold(tmp_path):
    p = Case(3)
    del p.ds[1:]
    p.x[0].update(completionAt=T+6*S)
    p.rules[1]['expiry']['fixed'] = 100
    r = p.run(tmp_path)
    assert r['completed'] and len(r['claims']) == len(r['trades']) == 1
    assert r['claims'][0]['recognizedAt'] == T+6*S and r['diagnostic']['fees'] == 0


def test_first_release_after_settlement_at_open(tmp_path):
    p = Case(2)
    p.x[0]['completionAt'] = T+3*S
    r = p.run(tmp_path)
    assert r['fills'][1]['time'] == r['trades'][0]['recognizedAt'] == T+3*S
    assert r['states'][-3]['phase'] == 'entryAfterFee'


def test_disputed_completion_before_use(tmp_path):
    p = Case(2)
    p.x[0]['completionAt'] = END
    p.notice('completion',END-1,SNAP)
    r = p.run(tmp_path)
    assert r['claims'][0]['completionUsedAt'] is None and not r['trades']
    assert [u['reason'] for u in r['unavailable']] == ['contraryNotice','settlementPending']


def test_simultaneous_dependencies(tmp_path):
    p = Case(2)
    p.notice('price',END,SNAP)
    p.notice('rule',END,T,p.rules[0]['id'])
    u = p.run(tmp_path)['unavailable']
    assert [x['dependency'] for x in u] == ['price','rule/SiH0']
    assert [x['affectedPhase'] for x in u] == ['snapshot','decision']


def test_two_missed_duties_one_expiry_fee(tmp_path):
    from ._moex_chain import break_case,phase,revisions
    p = break_case(1440)
    p.rows.pop(2)
    p.rules[0]['expiry']['fixed'] = 250
    successor = p.items[1]
    edge = SNAP+1440*M
    end = edge+1445*M
    successor['context']['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = end
    successor['context']['coverage'][0]['end'] = successor['context']['assurance']['requestEnd'] = end
    p.slots[1].update(snapshotAt=end,lastTradeEnd=end)
    p.items[1] = revisions(successor,[(T,True,[phase(T,SNAP),phase(SNAP,edge,False),
                                  phase(edge,edge+M),phase(edge+M,end,False)])])
    r = p.run(tmp_path)
    assert [x['start'] for x in r['policyFailures']] == [SNAP,edge+M]
    assert r['claims'][0]['reasons'] == ['longBreak','expiry']
    assert r['diagnostic']['fees'] == 250 and r['performance'] is None


def _checked(p,path,check):
    from moex_execution import execute_chain,validate_chain
    prepared = p.prepare(path)
    result = execute_chain(prepared)
    check(result)
    assert validate_chain(prepared,result)


@pytest.mark.parametrize('case',[5,7,10,'shift8','shift10','fee','stop','empty','dispute','end','flat'])
def test_f2_retirement_duty(tmp_path,case):
    from ._moex_chain import break_case,phase,revisions
    clock = case if type(case) is int else 10
    p = break_case(20,clock,1440)
    shifted = case in ('shift8','shift10')
    if shifted:
        def hours(a,b):
            return [phase(T,T+a*M),phase(T+a*M,T+b*M,False),phase(T+b*M,T+2880*M)]
        p.items[1] = revisions(p.items[1],[(T,True,hours(10,30)),(T+7*M,True,hours(11,1451)),
                                          (T+int(case[5:])*M,True,hours(10,1451))])
    if case in ('fee','stop'):
        p.rules[0]['expiry']['fixed'] = 250
        p.rules[0]['ordinary']['fixed'] = 30
    if case == 'stop':
        p.bar(2,100,100,50,100)
    if case == 'empty':
        p = break_case(1440)
        p.rows.pop(2)
    if case == 'dispute':
        p.notice('rule',SNAP,T,p.rules[0]['id'])
    if case == 'end':
        p.request['end'] = SNAP
    if case == 'flat':
        p.ds.clear()
    def check(r):
        if case in (5,'stop','dispute','end','flat'):
            assert not r['policyFailures']
            if case == 'dispute':
                assert r['states'][-1]['phase']=='close' and r['supportedThrough']==SNAP and not r['claims']
            else:
                assert r['completed'] and r['finalEquity'] == {'stop':4970,'end':11000}.get(case,10000)
                assert len(r['claims']) == int(case=='end')
                if case == 5:
                    assert r['fills'][-1]['time']==T+S and r['fills'][-1]['reasons']==['longBreak']
            return
        miss, = r['policyFailures']
        when = 5 if case=='empty' else 7 if shifted else clock
        assert miss == dict(time=T+when*M,seriesId=p.slots[0]['seriesId'],flatten=T+S,
            phase='support' if when==10 else 'incoming',start=SNAP+shifted*M,reopen=T+(1450+shifted)*M,
            reason='missedLongBreakFlatten' if case=='empty' else 'lateKnownBreakNoOpportunity')
        claim, = r['claims']
        trade, = r['trades']
        assert trade['reasons']==claim['reasons']==['longBreak','expiry']
        assert claim['fee']==r['diagnostic']['fees']==(250 if case=='fee' else 0)
        assert len(r['fills'])==1 and r['finalEquity']==11000-claim['fee']
        assert not r['economicFailure'] and not r['completed'] and r['performance'] is None
    _checked(p,tmp_path,check)


@pytest.mark.parametrize('extra',[False,True])
@pytest.mark.parametrize('delay',[1,120000,600000,600001])
def test_f3_late_rule(tmp_path,extra,delay):
    p = Case()
    p.extend()
    p.items[0]['context']['coverage'][0]['end'] = SNAP
    p.notice('rule',SNAP+delay,T,p.rules[0]['id'])
    if extra:
        p.ds.append(dict(p.ds[0],id='later',targetId=f'{T+S}:{SNAP}',originalRelease=SNAP,emittedAt=SNAP+M))
    def check(r):
        u = r['unavailable']
        assert u[0]['reason']=='unsupported' and u[0]['detectedAt']==r['supportedThrough']==SNAP
        assert r['unresolvedExposure']==1 and not r['exposureKnown'] and len(r['fills'])==1 and not r['claims']
        assert r['performance'] is r['finalEquity'] is None and r['lastSupportedTime']==SNAP
        if extra:
            assert r['dispositions'][-1]['status']=='unprocessed' and r['dispositions'][-1]['actionAt']==SNAP
        assert len(u)==1+int(delay<=600000)
        if delay<=600000:
            w = u[1]
            assert (w['detectedAt'],w['detectedPhase'],w['knownAt'])==(SNAP+delay,'support',SNAP+delay)
            assert (w['reason'],w['dependency'],w['start'],w['end'])==('contraryNotice','rule/SiH0',T+S,T+S)
            assert (w['affectedPhase'],w['lastSupportedTime'],w['lastSupportedPhase'])==('decision',SNAP,'close')
    _checked(p,tmp_path,check)


@pytest.mark.parametrize('mode',['try5','try11','withdraw','extra','unused','superseded'])
def test_f3_consumed_dependencies(tmp_path,mode):
    from ._moex_chain import phase,revisions
    p = Case()
    p.extend()
    p.items[0]['context']['coverage'][0]['end'] = SNAP
    if mode in ('unused','superseded'):
        p.change(SNAP)
        if mode=='superseded':
            p.ds[0]['emittedAt'] += M
            p.change(T+S)
            p.notice('rule',T+13*M,T+S,p.rules[1]['id'])
        else:
            p.notice('rule',T+12*M,SNAP,p.rules[1]['id'])
    else:
        hours = [phase(T,T+6*S)]
        closed = [phase(T,T+6*S,False)]
        p.items[0] = revisions(p.items[0],[(T,True,hours),(T+12*M,True,closed),
                                          (T+13*M,True,hours),(T+14*M,True,closed)])
        if mode.startswith('try'):
            p.notice('rule',T+4*M,T,p.rules[0]['id'])
            p.ds[0]['emittedAt'] = T+int(mode[3:])*M
        if mode=='extra':
            p.ds.append(dict(p.ds[0],id='later',targetId=f'{T+S}:{SNAP}',originalRelease=SNAP,emittedAt=SNAP+M))
    def check(r):
        u = r['unavailable']
        if mode in ('unused','superseded'):
            assert len(u)==1+(mode=='superseded')
            if mode=='superseded':
                assert u[-1]['start']==T+6*M and u[-1]['detectedAt']==T+13*M
            return
        if mode.startswith('try'):
            assert not r['fills'] and r['dispositions'][0]['status']=='unprocessed'
        if mode=='try5':
            assert (u[0]['knownAt'],u[0]['detectedAt'],u[0]['affectedPhase'])==(T+4*M,T+S,'decision')
        else:
            assert u[0]['reason']=='unsupported'
        assert [x['reason'] for x in u[1:]]==['laterCalendarContradiction']+['releasedTargetContradiction']*(mode!='try11')
        assert all(x['detectedAt']==T+12*M for x in u[1:])
        if mode!='try11':
            assert u[-1]['targetId']==p.ds[0]['targetId']
    _checked(p,tmp_path,check)


def _hold(age=M,support='present'):
    p = Case(2)
    p.ds.pop()
    p.slots[1].update(eligibleAt=T+12*M,support=support)
    p.change(SNAP,maxMarkAgeMs=age)
    p.x[0].update(usableAt=END,completionAt=END)
    return p


@pytest.mark.parametrize('support',['present','missingSeries','missingWarmup'])
@pytest.mark.parametrize('age',[M,20*M])
def test_f4_hold_proof(tmp_path,support,age):
    p = _hold(age,support)
    def check(r):
        stale = age==M
        ok = support=='present'
        assert [(u['reason'],u['detectedAt']) for u in r['unavailable']]==(
            [('staleMark',SNAP+1)]*stale+[(support,T+12*M)]*(not ok))
        assert r['finalEquity']==(11000 if ok else None)
        assert r['completed']==(ok and not stale) and bool(r['performance'])==r['completed']
        assert len(r['trades'])==1 and r['states'][-1]['balance']==11000 and r['unresolvedExposure']==0
        if stale:
            assert r['diagnostic']['equity']==10000 and r['supportedThrough']==SNAP+1
            assert len(r['activations'])==1 and r['coverage'][-1]['end']==SNAP+1
    _checked(p,tmp_path,check)


@pytest.mark.parametrize('mode',['zero','halt','calendar','postuse','postuseLong','empty','emptyRun','roster',
                                  'before','exact','after','pending','afterDischarge','waitpre','waitused','replace'])
def test_f4_independent_suffix(tmp_path,mode):
    from ._moex_chain import phase,revisions
    p = _hold(20*M if mode=='postuseLong' else M)
    b = p.items[1]
    x = p.x[0]
    due = T+12*M
    if mode=='zero':
        row = b['rows'][3]
        row.update(volumeContracts=0)
        for k in row:
            if 'positive' in k.lower():
                row[k] = None
    elif mode=='halt':
        p.slots[1]['restrictions'] = [dict(start=T+3*S,end=END,knownAt=T+16*M,reason='halt',sourceRefs=['news'])]
    elif mode=='calendar':
        b['context']['coverage'][0]['end'] = T+3*S
    elif mode.startswith('postuse'):
        b['rows'] = []
        def hours(edge):
            return [phase(T,edge),phase(edge,T+3*S,False),phase(T+3*S,T+6*S)]
        p.items[1] = revisions(b,[(T,True,hours(T+14*M)),(T+17*M,True,hours(due))])
    elif mode in ('empty','emptyRun'):
        b['rows'] = []
        if mode=='emptyRun':
            # No incidental clock at 15. One continuous supported run
            # covers both empty bins during the private proof.
            p.slots[1]['eligibleAt'] = SNAP
    elif mode=='roster':
        p.slots.pop()
        p.rules.pop()
        p.x.pop()
    elif mode in ('before','exact','after'):
        p.slots[1]['support'] = 'missingSeries'
        x['usableAt'] = x['completionAt'] = due+{'before':-1,'exact':0,'after':1}[mode]
    elif mode=='pending':
        x['completionAt'] = END
        p.notice('price',T+16*M,SNAP)
    elif mode=='afterDischarge':
        x['usableAt'] = x['completionAt'] = T+3*S
        for t in (T+18*M,END):
            p.notice('price',t,SNAP)
    elif mode.startswith('wait'):
        at = T+(9 if mode=='waitpre' else 11)*M
        p.notice('roster',at,at)
        p.bundle['amendments'][0]['seriesId'] = p.slots[1]['seriesId']
    else:
        x['usableAt'] = SNAP+1
    def check(r):
        u = r['unavailable']
        gaps = [(w['reason'],w['detectedAt']) for w in u if w['reason']!='staleMark']
        expected = {'zero':('zeroVolume',15),'halt':('unsupportedExecution:halt',16),'calendar':('unsupported',15),
            'postuse':('laterCalendarContradiction',17),'postuseLong':('laterCalendarContradiction',17),
            'roster':('rosterGap',10),'after':('missingSeries',12),'afterDischarge':('contraryNotice',18),
            'waitpre':('contraryNotice',10),'waitused':('contraryNotice',11)}
        if mode=='pending':
            assert gaps==[('contraryNotice',END),('settlementPending',END)] and not r['trades']
            assert u[-2]['knownAt']==T+16*M and r['claims'][0]['priceUsedAt'] is None
            assert r['claims'][0]['completionUsedAt']==END
        else:
            assert gaps==([(expected[mode][0],T+expected[mode][1]*M)] if mode in expected else [])
            assert r['states'][-1]['balance']==11000 and len(r['trades'])==1
        if mode.startswith('postuse'):
            assert (u[-1]['start'],u[-1]['end'])==(due,T+14*M)
            assert len(r['activations'])==(2 if mode=='postuseLong' else 1)
        if mode=='roster':
            assert u[0]['seriesId'] is None
        if mode.startswith('wait'):
            dispute, = [w for w in u if w['reason']=='contraryNotice']
            assert (dispute['start'],dispute['affectedPhase'],dispute['dependency'])==(SNAP,'activation','roster')
            assert dispute['knownAt']==T+(9 if mode=='waitpre' else 11)*M
            assert [(w['detectedAt'],w['reason']) for w in u if w!=dispute]==[(SNAP+1,'staleMark')]
        if mode=='afterDischarge':
            w = u[-1]
            assert (w['start'],w['affectedPhase'],w['lastSupportedPhase'])==(T+3*S,'claimMark','settlement')
            assert r['lastSupportedTime']==SNAP and r['diagnostic']['equity']==10000
        assert r['finalEquity']==(11000 if mode in ('empty','emptyRun','replace') else None)
        assert r['completed']==(mode=='replace')
    _checked(p,tmp_path,check)


def _halt(p,owner,a,b,known):
    p.slots[owner]['restrictions'] = [dict(start=T+a*M,end=T+b*M,knownAt=known,reason='halt',sourceRefs=['local'])]


@pytest.mark.parametrize('pay',[10,20])
@pytest.mark.parametrize('delta',[-1,0,1])
@pytest.mark.parametrize('bounds',[(10,11),(6,12)],ids=['new','clip'])
def test_h1_halt(tmp_path,pay,delta,bounds):
    p = Case(2)
    p.ds.pop()
    p.rules[0]['expiry']['fixed'] = 275
    p.x[0]['completionAt'] = T+pay*M
    _halt(p,1,*bounds,SNAP+delta)
    def check(r):
        c, = r['claims']
        trade, = r['trades']
        assert c['snapshotAt']==trade['exitTime']==SNAP and c['fee']==trade['fees']==275
        assert trade['recognizedAt']==T+pay*M and trade['gross']==1000 and trade['reasons']==['expiry']
        assert r['states'][-1]['balance']==10725 and r['exposureKnown'] and not r['unresolvedExposure']
        diag = r['diagnostic']
        assert (diag['balance'],diag['equity'],diag['fees'],diag['trades'])==(
            10725 if pay==10 else 9725,10725,275,int(pay==10))
        u, = r['unavailable']
        assert (u['reason'],u['seriesId'],u['knownAt'])==('unsupportedExecution:halt',p.slots[1]['seriesId'],SNAP+delta)
        assert (u['start'],u['end'],u['affectedPhase'])==(SNAP,T+bounds[1]*M,'incoming')
        assert u['detectedAt']==r['coverage'][-1]['end']==SNAP+max(0,delta)
        assert u['detectedPhase']==('support' if delta>0 else 'incoming')
        assert u['lastSupportedPhase']==('settlement' if pay==10 else 'snapshot')
        assert r['activations'][1]['firstOpenAt']==(SNAP if delta>0 else None)
        assert not r['completed'] and r['performance'] is r['finalEquity'] is None
    _checked(p,tmp_path,check)


@pytest.mark.parametrize('mode', ['before','tie','after','past','last','end','same','cancelA','cancelB','noHalt'])
def test_h1_elapsed(tmp_path,mode):
    p = Case(2)
    p.ds.pop()
    p.rules[0]['expiry']['fixed'] = 275
    p.x[0]['completionAt'] = END
    at = {'before':SNAP-1,'after':SNAP+1,'last':END-1,'end':END,'same':T+S}.get(mode,SNAP)
    if mode.startswith('cancel'):
        p.ds[0]['emittedAt'] = T+6*M
    if mode!='noHalt':
        _halt(p,int(mode=='cancelB'),5 if mode=='same' else 6,7 if mode=='past' else 12,at)
    def check(r):
        if mode in ('noHalt','end'):
            assert r['completed'] and r['finalEquity']==10725 and not r['unavailable']
            return
        u, = r['unavailable']
        assert u['detectedAt']==at and u['affectedPhase']=='incoming' and r['finalEquity'] is None
        assert u['detectedPhase']==('incoming' if mode in ('same','cancelB') else 'support')
        if mode.startswith('cancel'):
            reason = 'retired' if mode=='cancelB' else 'unavailablePrefix'
            assert r['cancellations']==[dict(id='SiH0',reason=reason,time=SNAP)]
            assert r['decisionHistory'][-1]['phase']=='support' and not r['fills']
        elif mode=='same':
            assert not r['fills'] and r['dispositions'][0]['status']=='unprocessed'
        else:
            assert (u['start'],u['end'])==(T+6*M,T+7*M if mode=='past' else SNAP)
            if at<=SNAP:
                assert u['lastSupportedPhase']==('close' if at==SNAP else 'entryAfterFee')
                assert not r['claims'] and r['unresolvedExposure']==1 and not r['exposureKnown']
            else:
                assert r['trades'][0]['recognizedAt']==END and r['states'][-1]['balance']==10725
                assert u['lastSupportedPhase']=='snapshot'
    _checked(p,tmp_path,check)


@pytest.mark.parametrize('delta',[-1,0,1])
def test_h1_hold(tmp_path,delta):
    p = _hold()
    pay = T+12*M+delta
    p.x[0].update(usableAt=pay,completionAt=pay)
    _halt(p,1,12,13,T+9*M)
    def check(r):
        assert [(u['detectedAt'],u['detectedPhase'],u['reason']) for u in r['unavailable']]==[
            (SNAP+1,'claimMark','staleMark')]+[(T+12*M,'incoming','unsupportedExecution:halt')]*(delta>0)
        assert r['finalEquity'] is None and r['states'][-1]['balance']==11000
        assert r['coverage'][-1]['end']==SNAP+1 and len(r['activations'])==1
    _checked(p,tmp_path,check)


@pytest.mark.parametrize('a,b,notice',[(12,16,15),(12,16,17),(12,13,17),(15,16,15),(16,17,14),(16,17,17)])
def test_h1_private(tmp_path,a,b,notice):
    p = _hold()
    p.x[0].update(usableAt=T+3*S,completionAt=T+3*S)
    _halt(p,1,a,b,T+notice*M)
    def check(r):
        u = r['unavailable']
        assert len(u)==1+(a<15) and u[0]['reason']=='staleMark'
        assert r['diagnostic']['equity']==10000 and r['states'][-1]['balance']==11000 and r['finalEquity'] is None
        if a<15:
            assert (u[1]['start'],u[1]['end'],u[1]['detectedPhase'])==(T+a*M,T+b*M,'support')
            assert u[1]['detectedAt']==T+notice*M and u[1]['lastSupportedPhase']==('snapshot' if notice==15 else 'settlement')
    _checked(p,tmp_path,check)


def _private_break(pay,notice,length=1440,age=M,halt=None,zero=False,price=None):
    from ._moex_chain import phase,revisions
    p = Case(3)
    del p.ds[1:]
    p.change(SNAP,maxMarkAgeMs=age)
    p.rules[1]['expiry']['fixed'] = 275
    p.x[0].update(usableAt=price or pay,completionAt=pay)
    p.x.pop()
    end,edge = T+2000*M,END+length*M
    p.slots[2].update(eligibleAt=END,lastTradeEnd=end,snapshotAt=end)
    c = p.items[2]['context']
    c['coverage'][0]['end'] = c['assurance']['requestEnd'] = end
    c['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = end
    p.items[2]['rows'] = []
    p.items[2] = revisions(p.items[2],[(T,True,[phase(T,END),phase(END,edge,False),phase(edge,end)])])
    if notice:
        p.notice('roster',notice,min(END,notice))
        p.bundle['amendments'][0]['seriesId'] = p.slots[2]['seriesId']
    if halt:
        _halt(p,1,halt,halt+1,T+14*M)
    if zero:
        bar = p.items[1]['rows'][3]
        bar['volumeContracts'] = 0
        for key in bar:
            if 'positive' in key.lower():
                bar[key] = None
    return p


def _check_private(p,tmp_path,expected):
    from moex_execution import execute_chain,validate_chain,PreparedChain
    prepared = p.prepare(tmp_path)
    assert PreparedChain(prepared.raw).document()==prepared.document()
    r = execute_chain(prepared)
    pay = p.x[0]['completionAt']
    stale = p.rules[1]['maxMarkAgeMs']==M
    claim, = r['claims']
    trade, = r['trades']
    assert (claim['priceUsedAt'],claim['completionUsedAt'],claim['signedQuantity'])==(p.x[0]['usableAt'],pay,1)
    assert (trade['gross'],trade['fees'],trade['recognizedAt'],trade['reasons'])==(1000,275,pay,['expiry'])
    assert len(r['fills'])==1 and not r['policyFailures'] and r['states'][-1]['balance']==10725
    assert r['exposureKnown'] and r['unresolvedExposure']==0 and not r['completed'] and r['performance'] is None
    assert r['finalEquity']==(10725 if pay==T+6*S and not expected else None)
    if stale:
        assert r['supportedThrough']==r['coverage'][-1]['end']==SNAP+1 and r['lastSupportedTime']==SNAP
        assert [x['firstOpenAt'] for x in r['activations']]==[T,SNAP] and r['activations'][1]['retiredAt'] is None
        assert [r['diagnostic'][k] for k in ('balance','equity','fees','trades')]==[9725,9725,275,0]
    assert [(u['reason'],u['detectedAt'],u['detectedPhase']) for u in r['unavailable']]==[
        ('staleMark',SNAP+1,'claimMark')]*stale+expected
    for u in r['unavailable'][int(stale):]:
        if u['reason']!='contraryNotice':
            assert u['seriesId']==p.slots[1]['seriesId']
            continue
        first = END if u['detectedPhase']=='activation' else T+3*S
        assert u['start']==u['end']==first and u['affectedPhase']==('activation' if first==END else 'incoming')
        assert u['seriesId']==p.slots[2]['seriesId'] and u['dependency']=='roster' and u['decisionId'] is None
        assert u['knownAt']==p.bundle['amendments'][0]['discoveredAt']
        when = u['detectedAt']
        prior = (SNAP,'snapshot')
        if claim['priceUsedAt'] < when:
            prior = (claim['priceUsedAt'],'claimMark')
        if pay < when:
            prior = (pay,'settlement')
        assert (u['lastSupportedTime'],u['lastSupportedPhase'])==prior
    assert validate_chain(prepared,r)
    return prepared,r


@pytest.mark.parametrize('age',[M,172800000])
@pytest.mark.parametrize('length',[1439,1440,1441])
@pytest.mark.parametrize('delta',[-1,0,1])
def test_j1_embargo(tmp_path,age,length,delta):
    at = T+3*S
    p = _private_break(T+18*M,at+delta,length,age)
    expected = [('contraryNotice',at+max(0,delta),'support' if delta>0 else 'incoming')]
    if length==1439:
        expected = [('contraryNotice',END,'activation')] if age!=M else []
    _check_private(p,tmp_path,expected)


@pytest.mark.parametrize('notice',[14,16])
@pytest.mark.parametrize('pay',[3*S-1,3*S,3*S+1,18*M,6*S])
@pytest.mark.parametrize('halt',[False,True])
def test_j1_cutoff(tmp_path,monkeypatch,notice,pay,halt):
    from moex_execution import validate_chain,chain_execution,AccountError
    from moex_execution.contracts import digest
    from tools.pattern_lab.configuration_study.codec import encode,decode
    p = _private_break(T+pay,T+notice*M,halt=17 if halt else None)
    expected = [('contraryNotice',T+max(15,notice)*M,'support' if notice==16 else 'incoming')]*(pay>3*S)
    prepared,r = _check_private(p,tmp_path,expected)
    if not expected:
        return
    monkeypatch.setattr(chain_execution._Account,'run',lambda self:pytest.fail('executor called'))
    assert validate_chain(prepared,decode(*encode(r)))
    u = r['unavailable'].pop()
    if halt and pay==6*S:
        # Without the use at 15, proof used to reach the prospective halt.
        u.update(seriesId=p.slots[1]['seriesId'],reason='unsupportedExecution:halt',dependency=None,
                 detectedAt=T+17*M,detectedPhase='incoming',knownAt=T+14*M,start=T+17*M,end=T+18*M)
        r['unavailable'].append(u)
    r.pop('resultId')
    r['resultId'] = digest(r)
    with pytest.raises(AccountError,match='replay'):
        validate_chain(prepared,decode(*encode(r)))


@pytest.mark.parametrize('mode',['same','next','price','halt','haltZero','zero','later','early','end',
                                 'short','long','atEnd','outside'])
def test_j1_priority(tmp_path,mode):
    x,end = T+3*S,T+6*S
    pay = dict(same=x,next=x+1,early=T+18*M).get(mode,end)
    notice = dict(same=x,next=x+1,price=T+16*M,later=T+18*M,early=None,end=None,
                  atEnd=end,outside=end+1).get(mode,T+14*M)
    halt = dict(halt=15,haltZero=15,later=17).get(mode)
    p = _private_break(pay,notice,dict(short=1439,long=1441).get(mode,1440),halt=halt,
                       zero=mode in ('zero','haltZero'),price=x if mode=='price' else None)
    expected = []
    if halt:
        expected.append(('unsupportedExecution:halt',T+halt*M,'incoming'))
    if mode=='zero':
        expected.append(('zeroVolume',x,'incoming'))
    if mode in ('later','next','price','atEnd'):
        expected.append(('contraryNotice',notice,'support'))
    if mode in ('short','long'):
        expected.append(('contraryNotice',END,'activation') if mode=='short' else ('contraryNotice',x,'incoming'))
    _check_private(p,tmp_path,expected)
