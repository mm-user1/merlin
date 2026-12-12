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
