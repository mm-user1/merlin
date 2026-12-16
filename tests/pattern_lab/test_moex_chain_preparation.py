from copy import deepcopy
import pytest
from ._moex_chain import Case, T, S, M, phase, revisions, break_case
from moex_execution import AccountError


@pytest.mark.parametrize('initial,clock,new,exit,miss',[
    (1440,7,15,True,False),(20,7,15,False,False),(1440,5,15,False,False),
    (20,7,1440,False,True)])
def test_switch_notice(tmp_path,initial,clock,new,exit,miss):
    p = break_case(initial,clock,new)
    r = p.run(tmp_path)
    assert r['trades'][0]['expiry'] != exit
    if exit:
        assert r['fills'][-1]['reasons'] == ['longBreak'] and r['fills'][-1]['time'] == T+S
    assert bool(r['policyFailures']) == miss
    if miss:
        assert r['policyFailures'][0]['time'] == T+7*M
        assert r['claims'][0]['reasons'] == ['longBreak','expiry']


def test_exclude_successor_at_end(tmp_path):
    p = break_case(1440)
    p.request['end'] = T+2*S
    assert p.run(tmp_path)['trades'][0]['expiry']
    assert len(p.prepare(tmp_path).document()['slices']) == 1


@pytest.mark.parametrize('mode',['used','zero','ignored','seed'])
def test_withdrawal_after_retirement(tmp_path,mode):
    p = Case(2)
    a = p.items[0]
    day = a['context']['calendar']['dates'][0]['revisions'][0]
    complete = day['components']
    # Withdrawing only daily completeness preserves all consumed base coverage.
    p.items[0] = revisions(a,[(T,True,complete),(T+12*M,False,complete),(T+13*M,True,complete)])
    p.ds.pop()
    p.request['timeframeMinutes'] = 1440
    for rev in p.items[0]['context']['calendar']['dates'][0]['revisions']:
        rev['components'] = [phase(T,T+S),phase(T+S,T+6*S,False)]
    p.items[0]['rows'] = p.rows[:1]
    if mode == 'zero':
        p.policy['reserve'] = 12000
    if mode == 'ignored':
        p.ds[0].update(emittedAt=T+2*S)
    if mode == 'seed':
        p.slots[0]['readiness'] = [dict(feature='seed',lookback=1,seedAt=T)]
    doc = p.prepare(tmp_path).document()
    assert len(doc['provenance']['readers']) == 2
    assert doc['slices'][0]['targets'][0]['contradiction']['knownAt'] == T+12*M
    r = p.run(tmp_path)
    if mode == 'ignored':
        assert not r['unavailable']
    else:
        assert r['unavailable'][0]['reason'] == 'releasedTargetContradiction'
        assert r['supportedThrough'] == T+12*M


@pytest.mark.parametrize('when',[0,4,5,6,None])
def test_split(tmp_path,when):
    p = Case(2)
    p.retire(T+7*M)
    p.ds.pop()
    if when in (0,4):
        p = break_case(20)
        p.retire(T+7*M)
        p.ds[0]['emittedAt'] = T+when*M
    elif when is None:
        p.ds.clear()
    else:
        p.ds[0]['emittedAt'] = T+when*M
    p.rows[1]['firstPositiveMinuteOffset'] = 2
    r = p.run(tmp_path)
    if when in (0,4,5):
        assert r['unavailable'][0]['reason'] == 'mixedBoundary'
        assert r['supportedThrough'] == T+S and not r['claims']
        assert r['exposureKnown'] == (when != 0)
    else:
        assert any(x['state'] == 'boundaryFragment' for x in r['coverage'])
        assert not r['fills']
        if when:
            assert r['dispositions'][0]['reason'] == 'retired'


def test_split_does_not_hide_loss(tmp_path):
    p = Case(2)
    p.retire(T+7*M)
    p.ds.clear()
    p.items[1]['context']['coverage'][0]['end'] = T+2*S
    r = p.run(tmp_path)
    assert r['supportedThrough'] == T+2*S and r['unavailable'][0]['reason'] == 'unsupported'


@pytest.mark.parametrize('support',['missingSeries','missingWarmup','unreadable','rosterGap'])
def test_missing(tmp_path,support):
    p = Case(3)
    p.ds.clear()
    if support == 'rosterGap':
        del p.slots[1:],p.x[1:],p.rules[1:]
    elif support == 'unreadable':
        del p.items[1]
        with pytest.raises(AccountError):
            p.prepare(tmp_path)
        return
    else:
        p.slots[1]['support'] = support
    r = p.run(tmp_path)
    assert r['unavailable'][0]['reason'] == support and len(r['activations']) == 1


def test_predecessor_and_delayed_listing(tmp_path):
    p = Case(2)
    p.request['start'] = T+2*S
    p.ds.pop(0)
    p.slots[1]['eligibleAt'] = T+12*M
    r = p.run(tmp_path)
    assert r['activations'][0]['activatedAt'] == T+12*M
    assert r['coverage'][0]['state'] == 'closed' and r['dispositions'][0]['reason'] == 'preActivation'
    assert r['activations'][0]['firstOpenAt'] == T+3*S


@pytest.mark.parametrize('lookback,equal',[(2,False),(2,True),(3,False)])
def test_ordered_readiness(tmp_path,lookback,equal):
    p = Case()
    p.extend()
    p.slots[0]['readiness'] = [dict(feature='MA',seedAt=T,lookback=lookback)]
    p.ds[0].update(emittedAt=T+11*M)
    if equal:
        p.items[0] = revisions(p.items[0],[(T+2*S,True,[phase(T,T+6*S)])])
        p.ds[0]['originalRelease'] = T+2*S
        p.request['start'] = T+2*S
    p.ds.append(dict(p.ds[0],targetId=f'{T+S}:{T+2*S}',id='second',originalRelease=T+2*S,emittedAt=T+12*M))
    r = p.run(tmp_path)
    assert r['dispositions'][0]['reason'] == 'notReady'
    assert r['activations'][0]['firstReadyAt'] == T+lookback*S
    assert r['dispositions'][1]['reason'] == ('filled' if lookback == 2 else 'notReady')


def test_shared_target_and_forged_origin(tmp_path):
    p = Case(2)
    p.ds[1].update(targetId=p.ds[0]['targetId'])
    r = p.run(tmp_path)
    assert r['dispositions'][1]['reason'] == 'preActivation'
    p.ds[1]['targetId'] = 'fake'
    with pytest.raises(AccountError):
        p.prepare(tmp_path)


def test_late_coverage_correction(tmp_path):
    p = Case(2)
    p.items[0] = revisions(p.items[0],[(T,True,[phase(T,T+6*S)]),
                         (T+12*M,True,[phase(T,T+6*S,False)])])
    r = p.run(tmp_path)
    assert {u['reason'] for u in r['unavailable']} == {'laterCalendarContradiction','releasedTargetContradiction'}


@pytest.mark.parametrize('seed',[False,True])
def test_restored_warmup_first_use(tmp_path,seed):
    p = Case()
    p.extend()
    p.request['start'] = T+2*S
    p.ds[0].update(emittedAt=T+2*S)
    if seed:
        p.slots[0]['readiness'] = [dict(feature='ma',seedAt=T,lookback=2)]
        p.ds[0].update(targetId=f'{T+S}:{T+2*S}',originalRelease=T+2*S)
    original = [phase(T,T+6*S)]
    withdrawn = [phase(T,T+S,False),phase(T+S,T+6*S)]
    p.items[0] = revisions(p.items[0],[(T,True,original),(T+6*M,True,withdrawn),(T+7*M,True,original)])
    r = p.run(tmp_path)
    u = r['unavailable'][0]
    assert (u['reason'],u['knownAt'],u['detectedAt']) == ('releasedTargetContradiction',T+6*M,T+2*S)
    assert u['targetId'] == f'{T}:{T+S}' and u['detectedPhase'] == 'decision'
    assert r['dispositions'][0]['status'] == 'unprocessed' and not r['fills']


def test_restriction_after_retirement(tmp_path):
    p = Case(2)
    p.slots[0]['restrictions'] = [dict(start=T+S,end=T+2*S,knownAt=T+12*M,reason='halt',sourceRefs=['news'])]
    r = p.run(tmp_path)
    assert r['supportedThrough'] == T+12*M and r['unavailable'][0]['reason'] == 'unsupportedExecution:halt'
    assert r['trades'][0]['gross'] == 1000 and r['finalEquity'] is None


def test_cross_slot_geometry_and_reset(tmp_path):
    from moex_execution.chain_schedule import Timeline
    p = break_case(1440,revision=12,new=1440)
    p.retire(T+7*M)
    # A's two minutes plus B's three cannot provide an opening at minute five.
    doc = p.prepare(tmp_path).document()
    duties,_ = Timeline(doc).geometry(T)
    assert duties[0][0] == dict(flatten=T,start=T+10*M,reopen=T+1450*M)
    assert len(duties[0][1]) == 2
    assert p.run(tmp_path)['dispositions'][0]['reason'] == 'longBreakEmbargo'


def test_warming_empty_and_missing_origin(tmp_path):
    p = Case()
    p.extend()
    del p.rows[:2]
    p.ds.clear()
    p.slots[0]['readiness'] = [dict(feature='ma',seedAt=T,lookback=3)]
    m = p.prepare(tmp_path).document()['slices'][0]
    assert m['readiness'][0]['observed'] == 1
    r = p.run(tmp_path)
    assert r['activations'][0]['firstReadyAt'] is None
    assert r['activations'][0]['firstOpenAt'] == T+2*S and r['completed']


def test_successor_hour_overlaps_activation(tmp_path):
    p = Case(2)
    p.retire(T+2*M)
    p.request.update(end=T+3*60*M,timeframeMinutes=60)
    p.slots[1].update(lastTradeEnd=T+4*60*M,snapshotAt=T+4*60*M)
    p.x.pop()
    p.ds.pop(0)
    p.ds[0].update(targetId=f'{T}:{T+60*M}',originalRelease=T+60*M,emittedAt=T+60*M)
    rec = p.items[1]
    ctx = rec['context']
    rev = ctx['calendar']['dates'][0]['revisions'][0]
    for part in (rev['components'][0],rev['dateScope'],ctx['coverage'][0]):
        part['end'] = T+4*60*M
    ctx['assurance']['requestEnd'] = T+4*60*M
    rec['rows'].append(dict(rec['rows'][0],timestamp=T+60*M,end=T+65*M))
    p.slots[1]['readiness'] = [dict(feature='ma',seedAt=T,lookback=2)]
    r = p.run(tmp_path)
    assert r['dispositions'][0]['reason'] == 'preActivation'
    assert r['activations'][1]['firstReadyAt'] == T+120*M and not r['fills']


@pytest.mark.parametrize('kind',['zero','empty','gap','closed'])
def test_whole_support(tmp_path,kind):
    p = Case()
    p.extend()
    if kind == 'zero':
        p.rows[1]['volumeContracts'] = 0
        for key in list(p.rows[1]):
            if 'Positive' in key or 'positive' in key:
                p.rows[1][key] = None
    elif kind == 'closed':
        p.slots[0]['lastTradeEnd'] = T+2*S
        p.request['start'] = T+2*S
        p.slots[0]['warmupStart'] = T+2*S
        p.ds.clear()
    else:
        p.rows.pop(1)
        if kind == 'gap':
            p.items[0]['context']['coverage'][0]['end'] = T+S
    r = p.run(tmp_path)
    if kind in ('zero','gap'):
        assert r['unavailable'][0]['reason'] == ('zeroVolume' if kind == 'zero' else 'unsupported')
    elif kind == 'empty':
        assert r['fills'][0]['time'] == T+2*S
    else:
        assert r['completed'] and r['coverage'][0]['state'] == 'closed'
        assert p.prepare(tmp_path).document()['slices'][0]['readStart'] is None


def test_pending_block_deadline(tmp_path):
    p = Case()
    p.extend()
    p.rows.pop(1)
    p.rows.pop(1)
    p.rows[1]['blockStart'] = T+3*S
    for r in p.rows[2:]:
        r['blockStart'] = T+3*S
    p.items[0] = revisions(p.items[0],[(T,True,[
        phase(T,T+2*S),phase(T+2*S,T+3*S,False),phase(T+3*S,T+6*S)])])
    r = p.run(tmp_path)
    assert r['dispositions'][0]['reason'] == 'emptyFirstBlock' and not r['fills']
    assert r['dispositions'][0]['actionAt'] == T+2*S


def test_closures_join_across_switch(tmp_path):
    p = break_case(1435,revision=12,new=1435)
    p.slots[0]['lastTradeEnd'] = T+S
    # Five closed minutes on A plus B's 1,435 reach a full day.
    r = p.run(tmp_path)
    assert r['dispositions'][0]['reason'] == 'longBreakEmbargo' and not r['fills']
    assert [x['seriesId'] for x in r['coverage'] if x['state'] == 'closed'][:2] == [
        s['seriesId'] for s in p.slots]
    p.slots[0]['lastTradeEnd'] = T+2*S
    assert p.run(tmp_path)['trades'][0]['expiry']


def test_retired_origin_delivery_and_pending_cancel(tmp_path):
    p = Case(2)
    p.ds[0]['emittedAt'] += M
    p.ds.insert(1,dict(p.ds[0],id='retired',targetId=f'{T+S}:{T+2*S}',originalRelease=T+2*S,emittedAt=T+12*M))
    r = p.run(tmp_path)
    assert [d['reason'] for d in r['dispositions']] == ['retired','retired','filled']
    assert r['cancellations'] == [dict(id='SiH0',time=T+2*S,reason='retired')]
    assert r['fills'][0]['seriesId'] == p.slots[1]['seriesId']


def test_first_active_warm_origin_and_empty_predecessor(tmp_path):
    p = Case()
    p.request['start'] = T+S
    p.bundle['priorSnapshotAt'] = T
    assert p.run(tmp_path)['dispositions'][0]['reason'] == 'filled'
    p.bundle['priorSnapshotAt'] = T+S
    with pytest.raises(AccountError,match='predecessor'):
        p.prepare(tmp_path)


@pytest.mark.parametrize('when,eligible',[(t,e) for t in (9,10,11) for e in (0,10,12)]+[(None,0),('B',0),('only',0)])
def test_f6_start_boundary(tmp_path,when,eligible):
    from moex_execution import execute_chain,validate_chain
    p = Case(2)
    start = p.request['start'] = T+2*S
    p.ds.pop(0)
    p.ds[0].update(targetId=f'{T+S}:{start}',originalRelease=start,emittedAt=start)
    p.slots[1]['eligibleAt'] = T+eligible*M
    if when=='only':
        for seq in (p.slots,p.rules,p.x,p.items):
            seq.pop(0)
    elif when:
        p.notice('roster',T+(11 if when=='B' else when)*M,T)
        if when=='B':
            p.bundle['amendments'][0]['seriesId'] = p.slots[1]['seriesId']
    prepared = p.prepare(tmp_path)
    doc = prepared.document()
    assert len(doc['slices'])==len(doc['provenance']['readers'])==1
    r = execute_chain(prepared)
    if when=='only':
        assert r['fills'][0]['time']==start and r['completed']
    elif eligible or when is None:
        assert r['completed'] and not r['fills']
        assert r['dispositions'][0]['reason']==('inactiveSeries' if eligible==12 else 'preActivation')
    else:
        u, = r['unavailable']
        early = when in (9,10)
        assert u['seriesId']==p.slots[int(when=='B')]['seriesId']
        assert (u['dependency'],u['start'],u['affectedPhase'])==('roster',start,'activation')
        assert u['knownAt']==T+(when if early else 11)*M
        assert (u['detectedAt'],u['detectedPhase'])==((start,'activation') if early else (T+11*M,'support'))
        assert len(r['activations'])==int(not early) and not r['fills']
        assert r['dispositions'][0]['reason']==('unavailablePrefix' if early else 'preActivation')
        assert r['finalEquity'] is r['performance'] is None
    assert validate_chain(prepared,r)


def _fragment(mode):
    p = Case(2)
    p.retire(T+7*M)
    p.ds.clear()
    b = p.items[1]
    b['rows'] = []
    cov = b['context']['coverage']
    whole = mode.startswith('whole_')
    if whole:
        p.slots[1]['eligibleAt'] = T+2*S
    first = T+(2 if mode=='static2' else 1)*M
    full = [phase(T,T+6*S)]
    changes = [(first,True,full)]
    if mode.startswith('static') or mode=='whole_static':
        cov[0]['start'] = T+(15 if whole else 10)*M
    if mode.startswith('close'):
        cov[0]['start'] = T+2*S
        cov.insert(0,dict(cov[0],start=T,end=T+8*M))
        changes.append((T+int(mode[-1])*M,True,[phase(T,T+8*M),phase(T+8*M,T+2*S,False),phase(T+2*S,T+6*S)]))
    if mode in ('removed4','removed6','restored','whole_removed','whole_restored'):
        a,bound = (T+2*S,T+3*S) if whole else (T+7*M,T+2*S)
        if mode!='removed6':
            changes.append((T+4*M,False,[phase(T,a),phase(bound,T+6*S)]))
        changes.append((T+6*M,False,[phase(T,a),phase(bound,T+4*S),phase(T+4*S,T+6*S,False)]))
        if mode.endswith('restored'):
            changes.append((a,True,full))
    if mode=='wholeLater':
        cov[0]['end'] = T+2*S
    if mode.startswith('pre'):
        changes = [(T-2*M,True,full)] if mode=='preWithdraw' else []
        changes.append((T-M,False,[phase(T,T+2*M),phase(T+12*M,T+6*S)]))
    p.items[1] = revisions(b,changes)
    if mode.startswith('pre'):
        p.items[1]['context']['calendar']['dates'][0]['revisions'][-1]['dateScope'] = None
    return p


@pytest.mark.parametrize('mode,detect,known',[
    ('static1',7,None),('static2',7,None),('removed4',7,4),('removed6',7,6),
    ('restored',None,None),('intact',None,None),('close8',None,None),('close9',8,None),
    ('wholeLater',10,None),('whole_static',10,None),('whole_removed',10,4),
    ('whole_restored',None,None),('whole_intact',None,None),('preStatic',7,None),('preWithdraw',7,-1)])
def test_f7_fragment_witness(tmp_path,mode,detect,known):
    from moex_execution import execute_chain,validate_chain,PreparedChain
    from moex_execution.contracts import digest,economic,bounded_json
    p = _fragment(mode)
    prepared = p.prepare(tmp_path)
    doc = prepared.document()
    m = doc['slices'][1]
    r = execute_chain(prepared)
    if detect is None:
        assert r['completed'] and not r['unavailable'] and m['calendarSupportLoss'] is None
    else:
        u, = r['unavailable']
        anchor = T+(10 if detect==10 else 5)*M
        at = T+detect*M
        expected = T+known*M if known is not None else None
        assert (u['detectedAt'],u['start'],u['end'],u['knownAt'])==(at,at,anchor+S,expected)
        assert u['reason']=='unsupported'
        assert m['calendarSupportLoss']==dict(bucket=anchor,reason=u['reason'],knownAt=expected)
        if mode=='preStatic':
            assert _fragment('preWithdraw').prepare(tmp_path/'other').document()['inputId']!=doc['inputId']
        for field,bad in [('bucket',anchor+S),('knownAt',at+1),('reason','mixed')]:
            altered = deepcopy(doc)
            altered['slices'][1]['calendarSupportLoss'][field] = bad
            altered['inputId'] = digest(economic(altered))
            with pytest.raises(AccountError):
                PreparedChain(bounded_json(altered))
    assert not r['fills'] and validate_chain(prepared,r)


def _second_date(p,clock,a,b,eligible,slot=0,day='2020-01-02',scope=None):
    dates = p.items[slot]['context']['calendar']['dates']
    rev = dict(knownAt=clock,revisionId='r0',supersedes=None,complete=scope is None,
               components=[phase(a,b,eligible)],sourceRefs=['local'],
               dateScope=dict(start=a,end=scope or b,sourceRefs=['local']))
    dates.append(dict(tradingDate=day,revisions=[rev]))
    dates.sort(key=lambda x:x['tradingDate'])


def _restored(p,path):
    from moex_execution import PreparedChain
    prepared = p.prepare(path)
    doc = PreparedChain(prepared.raw).document()
    assert doc==prepared.document()
    return prepared,doc


def _refuse_change(prepared,doc,reason):
    from moex_execution import PreparedChain
    from moex_execution.contracts import bounded_json,digest,economic
    before = prepared.document()
    doc['inputId'] = digest(economic(doc))
    assert doc['sources']==before['sources'] and doc['inputId']!=before['inputId']
    assert doc['provenance']==before['provenance']
    with pytest.raises(AccountError,match=reason):
        PreparedChain(bounded_json(doc))


def _released_five(mode):
    p = Case()
    p.extend()
    p.request['start'] = T+S
    p.ds[0]['emittedAt'] = T+2*S
    p.rows.pop(1)
    for row in p.rows[1:]:
        row['blockStart'] = T+2*S
    def hours(edge):
        return [phase(T,edge),phase(edge,T+2*S,False),phase(T+2*S,T+6*S)]
    full = hours(T+S)
    changes = [(T,True,full)]
    if mode.startswith('rounded'):
        p.slots[0]['lastTradeEnd'] = T+4*M
        other = hours(T+4*M) if mode=='roundedLoss' else full
    else:
        other = [phase(T,T+2*S,False),phase(T+2*S,T+6*S)]
    if not mode.startswith('stable'):
        changes.extend([(T+6*M,True,other),(T+7*M,True,full)])
    p.items[0] = revisions(p.items[0],changes)
    return p


@pytest.mark.parametrize('mode',['withdrawal','erase','delay','early','wrong','stable5','stableDefinition','stableSupport'])
def test_h4_visible(tmp_path,mode):
    from moex_execution import execute_chain,validate_chain
    prepared,doc = _restored(_released_five(mode),tmp_path)
    target, = doc['slices'][0]['targets']
    r = execute_chain(prepared)
    fact = dict(start=T,end=T+S,knownAt=T+6*M,reason='definitionChanged')
    if mode.startswith('stable'):
        assert target['contradiction'] is None and r['finalEquity']==11000
    else:
        assert target['contradiction']==fact and not r['fills']
        loss, = r['unavailable']
        assert (loss['reason'],loss['knownAt'],loss['detectedAt'])==('releasedTargetContradiction',T+6*M,T+2*S)
    assert validate_chain(prepared,r)
    if mode in ('withdrawal','stable5'):
        return
    if mode in ('wrong','stableSupport'):
        fact['reason'] = 'constituentsUnsupported'
    if mode in ('delay','early'):
        fact['knownAt'] = T+11*M if mode=='delay' else T+6*M-1
    target['contradiction'] = None if mode=='erase' else fact
    _refuse_change(prepared,doc,'target contradiction')


def test_h4_omitted_tail(tmp_path):
    pair = []
    for mode in ('rounded','roundedLoss'):
        _,doc = _restored(_released_five(mode),tmp_path/mode)
        m = doc['slices'][0]
        pair.append(m['frames'])
        loss = m['targets'][0]['contradiction']
        assert (loss and loss['knownAt'])==(T+6*M if mode=='roundedLoss' else None)
    assert pair[0]==pair[1]


def _daily(mode):
    p = Case()
    p.extend(6)
    p.request['timeframeMinutes'] = 1440
    p.ds[0].update(targetId=f'{T}:{T+5*S}',emittedAt=T+5*S,originalRelease=T+5*S)
    del p.rows[1:]
    hours = [phase(T+i*S,T+(i+1)*S,i%2==0) for i in range(6)]
    changes = [(T,True,hours)]
    clock = T+26*M
    if mode in ('both','earlier','gapAfter','extraRun'):
        other = deepcopy(hours)
        if mode=='gapAfter':
            other.pop(1)
        if mode=='extraRun':
            other[-1]['eligible'] = True
        changes.append((clock-int(mode=='earlier'),mode=='extraRun',other))
    p.items[0] = revisions(p.items[0],changes)
    if mode in ('both','earlier','overlap'):
        _second_date(p,clock,T,T+S,True)
    if mode in ('gapAfter','gapOverlap'):
        _second_date(p,T if mode=='gapOverlap' else clock,T+S,T+2*S,False)
    return p


@pytest.mark.parametrize('mode',['threeSpans','omit','dateHole','gapOverlap','gapAfter','extraRun'])
def test_h45_day(tmp_path,mode):
    from moex_execution import execute_chain,validate_chain
    prepared,doc = _restored(_daily(mode),tmp_path)
    m = doc['slices'][0]
    target, = m['targets']
    assert [s['start'] for s in target['spans']]==[T,T+2*S,T+4*S] and len(m['rows'])==1
    r = execute_chain(prepared)
    if mode in ('gapAfter','extraRun'):
        assert target['contradiction']==dict(start=T,end=T+5*S,reason='definitionChanged',knownAt=T+26*M)
    else:
        assert target['contradiction'] is None
        if mode=='gapOverlap':
            assert r['unavailable'][0]['detectedAt']==T+S
        else:
            assert r['completed'] and r['finalEquity']==10000
    assert validate_chain(prepared,r)
    if mode in ('gapOverlap','threeSpans'):
        return
    if mode=='omit':
        target['spans'].pop(1)
    elif mode=='dateHole':
        f = m['frames'][0]
        for k in ('segments','schedule'):
            next(x for x in f[k] if x['start']==T+S)['tradingDate'] = '2020-01-02'
        f['schedule'].sort(key=lambda x:(x['tradingDate'],x['start']))
    else:
        target['contradiction'] = None
    _refuse_change(prepared,doc,'daily membership|target contradiction')


def test_h4_hidden_completeness(tmp_path):
    frames = []
    for mode in ('overlap','both','earlier'):
        _,doc = _restored(_daily(mode),tmp_path/mode)
        m = doc['slices'][0]
        frames.append(m['frames'])
        assert m['targets'][0]['contradiction']==dict(start=T,end=T+5*S,knownAt=T+26*M-int(mode=='earlier'),
                    reason='constituentsUnsupported' if mode=='overlap' else 'definitionChanged')
    assert frames[0]==frames[1]==frames[2]


@pytest.mark.parametrize('mode',['closed','visible','hidden','partial','later'])
@pytest.mark.parametrize('covered',[True,False])
def test_h5_ambiguous(tmp_path,mode,covered):
    p = Case()
    p.ds.clear()
    hours = [phase(T,T+6*S)]
    changes = [(T-M,True,hours)]
    if mode=='closed':
        changes.append((T,True,[phase(T,T+6*S,False)]))
    p.items[0] = revisions(p.items[0],changes)
    if not covered:
        p.items[0]['context']['coverage'][0]['start'] = T+S
    _second_date(p,T+2*M if mode=='visible' else T,T,T+2*M if mode=='partial' else T+6*S,False)
    if mode=='later':
        rev = p.items[0]['context']['calendar']['dates'][1]['revisions']
        rev.append(dict(rev[0],revisionId='r1',supersedes='r0',knownAt=T+3*M,complete=False,
                        components=[phase(T+S,T+6*S,False)]))
    prepared,doc = _restored(p,tmp_path)
    status = doc['slices'][0]['frames'][int(mode=='visible')]['dispositions'][0]
    ref,cov = 'calendar_reference_unavailable','coverage_unavailable'
    assert status['status']==(ref if covered or mode=='closed' else cov)
    if mode=='hidden' or mode=='partial' and covered:
        return
    status['status'] = cov if status['status']==ref else ref
    _refuse_change(prepared,doc,'row disposition')


def _hole(mode,remote=None):
    p = _fragment('intact')
    full = [phase(T,T+6*S)]
    hole = [phase(T,T+7*M),phase(T+2*S,T+6*S)]
    changes = [(T+3*M,True,full),(T+4*M,False,hole)]
    if mode in ('restored','again','prior'):
        changes.append((T+5*M,True,full))
        if mode!='restored':
            changes.append((T+6*M,False,hole))
    if mode=='refs':
        changes.append((T+6*M,False,hole))
    p.items[1] = revisions(p.items[1],changes)
    if mode=='refs':
        p.items[1]['context']['calendar']['dates'][0]['revisions'][-1]['sourceRefs'] = ['different']
    if remote:
        _second_date(p,remote,T-2*S,T-S,True,1,'2019-12-31',T+2*S)
    return p


@pytest.mark.parametrize('mode',['visible','restored','again','refs','prior','null','two','three','early','future'])
def test_h6_episode(tmp_path,mode):
    from moex_execution import execute_chain,validate_chain
    prepared,doc = _restored(_hole(mode),tmp_path)
    gap = doc['slices'][1]['calendarSupportLoss']
    r = execute_chain(prepared)
    if mode=='restored':
        assert gap is None and r['completed']
    else:
        clock = T+(6 if mode in ('again','prior') else 4)*M
        assert gap==dict(bucket=T+S,knownAt=clock,reason='unsupported')
        assert (r['unavailable'][0]['knownAt'],r['supportedThrough'])==(clock,T+7*M)
    assert validate_chain(prepared,r)
    mutations = dict(prior=T+4*M,null=None,two=T+2*M,three=T+3*M,early=T+4*M-1,future=T+7*M+1)
    if mode in mutations:
        gap['knownAt'] = mutations[mode]
        _refuse_change(prepared,doc,'calendar witness')


def test_h6_hidden_winner(tmp_path,monkeypatch):
    from moex_execution import execute_chain,validate_chain,chain_execution
    from moex_execution.contracts import digest
    from tools.pattern_lab.configuration_study.codec import encode,decode
    frames = []
    for i,remote in enumerate([None,T+4*M+1,T+5*M,T+7*M,T+7*M+1]):
        prepared,doc = _restored(_hole('visible',remote),tmp_path/str(i))
        m = doc['slices'][1]
        frames.append(m['frames'])
        expected = remote if remote and remote<=T+7*M else T+4*M
        assert m['calendarSupportLoss']['knownAt']==expected
        r = execute_chain(prepared)
        assert r['unavailable'][0]['knownAt']==expected and r['supportedThrough']==T+7*M
        with monkeypatch.context() as mp:
            mp.setattr(chain_execution._Account,'run',lambda self:pytest.fail('executor called'))
            assert validate_chain(prepared,decode(*encode(r)))
            if remote==T+5*M:
                r['unavailable'][0]['knownAt'] = T+4*M
                r.pop('resultId')
                r['resultId'] = digest(r)
                with pytest.raises(AccountError,match='replay'):
                    validate_chain(prepared,decode(*encode(r)))
    assert all(f==frames[0] for f in frames)


@pytest.mark.parametrize('bad',[None,2,4,6])
def test_h6_nonempty_owners(tmp_path,bad):
    p = _fragment('intact')
    _second_date(p,T+4*M,T+7*M,T+9*M,False,1)
    _second_date(p,T+6*M,T+9*M,T+2*S,True,1,'2020-01-03')
    prepared,doc = _restored(p,tmp_path)
    gap = doc['slices'][1]['calendarSupportLoss']
    assert gap==dict(bucket=T+S,knownAt=T+4*M,reason='unsupported')
    if bad!=4:
        gap['knownAt'] = T+bad*M if bad else None
        _refuse_change(prepared,doc,'calendar witness')


@pytest.mark.parametrize('mode',['unchanged','futureRun'])
def test_h45_schedule_only(tmp_path,mode):
    p = _daily('threeSpans')
    p.retire(T+7*S)
    ctx = p.items[0]['context']
    rev = ctx['calendar']['dates'][0]['revisions'][0]
    rev['dateScope']['end'] = T+7*S
    hours = rev['components']+[phase(T+6*S,T+7*S,False)]
    other = deepcopy(hours)
    other[-1]['eligible'] = mode=='futureRun'
    p.items[0] = revisions(p.items[0],[(T,True,hours),(T+26*M,True,other)])
    prepared,doc = _restored(p,tmp_path)
    target, = doc['slices'][0]['targets']
    if mode=='futureRun':
        assert target['contradiction']['knownAt']==T+26*M
        target['contradiction'] = None
    else:
        assert target['contradiction'] is None
        target['contradiction'] = dict(start=T,end=T+5*S,knownAt=T+26*M,reason='constituentsUnsupported')
    _refuse_change(prepared,doc,'target contradiction')


@pytest.mark.parametrize('mode',['mixed','closed','reference'])
def test_h6_local_pair(tmp_path,mode):
    p = _fragment('whole_intact')
    a,b = T+2*S,T+12*M
    first = [phase(T,T+6*S)]
    other = [phase(T,b),phase(b,T+6*S,False)]
    if mode=='mixed':
        other.pop()
    if mode=='reference':
        other = [phase(T,a,False),phase(a,T+6*S)]
        p.items[1]['rows'] = [dict(p.rows[2],blockStart=T)]
    p.items[1] = revisions(p.items[1],[(T,True,first),(T+4*M,mode!='mixed',other),
                                      (T+6*M,mode!='mixed',other)])
    p.items[1]['context']['calendar']['dates'][0]['revisions'][-1]['sourceRefs'] = ['later']
    if mode=='mixed':
        _second_date(p,T+4*M,b,T+6*S,True,1)
    prepared,doc = _restored(p,tmp_path)
    gap = doc['slices'][1]['calendarSupportLoss']
    reason = dict(mixed='mixed',closed='unsupported',reference='calendar_reference_unavailable')[mode]
    assert gap==dict(bucket=a,knownAt=T+4*M,reason=reason)
    gap['knownAt'] = T+6*M
    _refuse_change(prepared,doc,'calendar witness')


def _derived(length,count=1,anchor=T+S):
    p = Case()
    y = anchor+count*length*M
    end = y+2*S
    p.extend((end-T)//S)
    p.request.update(start=y,timeframeMinutes=length)
    p.ds[0].update(targetId=f'{y-length*M}:{y}',originalRelease=y,emittedAt=y+S)
    p.rows[:] = [dict(p.rows[0],timestamp=a,end=a+S,blockStart=anchor)
                 for a in [*(anchor+i*length*M for i in range(count)),y+S]]
    ctx = p.items[0]['context']
    rev = ctx['calendar']['dates'][0]['revisions'][0]
    ctx['assurance']['requestEnd'] = ctx['coverage'][0]['end'] = rev['dateScope']['end'] = end
    if count==2:
        p.slots[0]['readiness'] = [dict(feature='seed',seedAt=T,lookback=1)]
    return p


def _change_origin(prepared,index,clock,reason='definitionChanged',possible=False,match='target contradiction'):
    from moex_execution import PreparedChain
    from moex_execution.contracts import bounded_json,digest,economic
    doc = prepared.document()
    target = doc['slices'][0]['targets'][index]
    target['contradiction'] = None if clock is None else dict(start=target['start'],end=target['end'],
                                                               knownAt=clock,reason=reason)
    if possible:
        doc['inputId'] = digest(economic(doc))
        assert doc['inputId']!=prepared.document()['inputId'] and PreparedChain(bounded_json(doc)).document()==doc
    else:
        _refuse_change(prepared,doc,match)


@pytest.mark.parametrize('length',[60,120,240])
@pytest.mark.parametrize('mode',['stable','gap','cut','refs','rename','overlap','both','latefirst','earlyUnknown',
                                 'reconstruction','hiddenStart','hiddenNoStart'])
def test_j2_definition(tmp_path,length,mode):
    from moex_execution import execute_chain,validate_chain
    p = _derived(length)
    x,y,end = T+S,p.request['start'],p.request['end']
    u = y+M
    full = [phase(T,x,False),phase(x,end)]
    other = deepcopy(full)
    if mode in ('gap','cut','both','latefirst'):
        other[0]['end'] -= M if mode=='cut' else 1
    if mode.startswith('hidden'):
        other.pop(0)
    if mode=='latefirst':
        p.request['start'] = y+S
    if mode=='reconstruction':
        p.items[0]['context']['calendar']['dates'][0]['revisions'][0]['components'] = full
    else:
        seq = [(T,True,full),(u,False,other),(u+M,True,full)]
        if mode=='earlyUnknown':
            seq = [(T,False,full[1:]),(u,True,full)]
        p.items[0] = revisions(p.items[0],seq)
        rs = p.items[0]['context']['calendar']['dates'][0]['revisions']
        if mode in ('earlyUnknown','hiddenStart'):
            rs[int(mode=='hiddenStart')]['dateScope']['start'] = x
        if mode in ('refs','rename'):
            rs[1]['sourceRefs'] = [] if mode=='refs' else ['new']
        if mode in ('overlap','both'):
            _second_date(p,u,x,x+M,False)
    prepared,doc = _restored(p,tmp_path)
    target, = doc['slices'][0]['targets']
    lost = mode in ('gap','cut','refs','overlap','both','latefirst','hiddenNoStart')
    why = 'constituentsUnsupported' if mode=='overlap' else 'definitionChanged'
    assert target['contradiction']==(dict(start=x,end=y,knownAt=u,reason=why) if lost else None)
    r = execute_chain(prepared)
    assert len(r['fills'])==int(not lost) and r['finalEquity']==(None if lost else 11000)
    if lost:
        w, = r['unavailable']
        assert (w['detectedAt'],w['knownAt'],w['reason'])==(y+S,u,'releasedTargetContradiction')
    assert validate_chain(prepared,r)
    if mode in ('earlyUnknown','latefirst'):
        boundary = u+M if mode=='latefirst' else u
        if mode=='earlyUnknown':
            _change_origin(prepared,0,u-1,possible=True)
        for t in (boundary,boundary+1):
            _change_origin(prepared,0,t)
    elif mode.startswith('hidden'):
        _change_origin(prepared,0,None if lost else u,possible=True)
    elif lost:
        _change_origin(prepared,0,None)
        _change_origin(prepared,0,u+1)
        _change_origin(prepared,0,u,'definitionChanged' if mode=='overlap' else 'constituentsUnsupported')
    else:
        _change_origin(prepared,0,u)


@pytest.mark.parametrize('index',[0,1])
def test_j2_revision_refs(tmp_path,index):
    p = _derived(60)
    p.items[0] = revisions(p.items[0],[(T,True,[phase(T,T+S,False),phase(T+S,p.request['end'])])])
    prepared,doc = _restored(p,tmp_path)
    doc['slices'][0]['frames'][0]['schedule'][index]['sourceRefs'] = []
    _refuse_change(prepared,doc,'schedule refs')


@pytest.mark.parametrize('length',[60,120,240])
@pytest.mark.parametrize('mode',['refs','gap','unknown'])
def test_j2_release(tmp_path,length,mode):
    from moex_execution import PreparedChain
    from moex_execution.contracts import bounded_json,digest,economic
    p = _derived(length)
    y = p.request['start']
    p.ds[0]['originalRelease'] = y+M
    base = [phase(T,T+S,False),phase(T+S,p.request['end'])]
    other = deepcopy(base)
    if mode=='gap':
        other[0]['end'] -= 1
    if mode=='unknown':
        other.pop(0)
    p.items[0] = revisions(p.items[0],[(T,True,base),(y,False,other),(y+M,True,base)])
    if mode=='refs':
        p.items[0]['context']['calendar']['dates'][0]['revisions'][1]['sourceRefs'] = []
    prepared,doc = _restored(p,tmp_path)
    target, = doc['slices'][0]['targets']
    assert target['availableAt']==y+M and target['contradiction'] is None
    target['availableAt'] = y
    if mode=='unknown':
        doc['inputId'] = digest(economic(doc))
        assert PreparedChain(bounded_json(doc)).document()==doc
    else:
        _refuse_change(prepared,doc,'target membership')


@pytest.mark.parametrize('length',[60,120,240])
@pytest.mark.parametrize('mode',['stable','before','after','shorten','support'])
def test_j2_shared(tmp_path,length,mode):
    from moex_execution import execute_chain,validate_chain
    p = _derived(length,2,T)
    y,end = p.request['start'],p.request['end']
    t = y-1 if mode=='before' else y+1
    full = [phase(T,end)]
    changes = [(T,True,full)]
    if mode in ('before','after'):
        changes.extend([(t,False,full),(t+1,True,full)])
    if mode=='shorten':
        changes.extend([(t,True,[phase(T,y-1),phase(y-1,y,False),phase(y,end)]),(t+1,True,full)])
    p.items[0] = revisions(p.items[0],changes)
    if mode in ('before','after'):
        p.items[0]['context']['calendar']['dates'][0]['revisions'][1]['dateScope'] = None
    if mode=='support':
        _second_date(p,t,T+length*M,T+length*M+M,False)
    prepared,doc = _restored(p,tmp_path)
    m = doc['slices'][0]
    assert [v['availableAt'] for v in m['targets']]==[T+length*M,y]
    assert [v['contradiction'] and v['contradiction']['knownAt'] for v in m['targets']]=={
        'before':[t,None],'after':[t,t],'shorten':[None,t],'stable':[None,None],'support':[None,t]}[mode]
    r = execute_chain(prepared)
    assert len(r['fills'])==int(mode=='stable') and r['finalEquity']==(11000 if mode=='stable' else None)
    if mode!='stable':
        w, = r['unavailable']
        assert (w['reason'],w['detectedAt'])==(
            ('laterCalendarContradiction',t) if mode=='shorten' else ('releasedTargetContradiction',y+S))
    assert validate_chain(prepared,r)
    if mode=='stable':
        _change_origin(prepared,0,y-1,possible=True)
        _change_origin(prepared,0,y)
        for i in (0,1):
            _change_origin(prepared,i,y+1)
    if mode=='after':
        for i in (0,1):
            _change_origin(prepared,i,None)
    if mode=='support':
        assert m['targets'][1]['contradiction']['reason']=='constituentsUnsupported'
        _change_origin(prepared,0,t)
        _change_origin(prepared,0,t+1,possible=True)


@pytest.mark.parametrize('side',['left','right'])
def test_j2_clipped(tmp_path,side):
    frames = []
    for mode in (['stable','missing'] if side=='left' else ['stable','missing','overlap']):
        x = T if side=='left' else T+S
        p = _derived(60,anchor=x)
        p.extend(15)
        anchor = T-60*M if side=='left' else x
        y,end = x+60*M,T+75*M
        for row in p.rows:
            row['blockStart'] = anchor
        ctx = p.items[0]['context']
        rev = ctx['calendar']['dates'][0]['revisions'][0]
        ctx['assurance'].update(requestStart=anchor-S,requestEnd=end)
        rev['dateScope'].update(start=anchor-S,end=end)
        ctx['coverage'][0].update(start=anchor-S,end=end)
        if side=='left':
            cov = ctx['coverage'][0]
            ctx['coverage'] = [dict(cov,end=T-1),dict(cov,start=T)]
        else:
            p.slots[0]['lastTradeEnd'] = y-M
        base = [phase(anchor-S,anchor,False),phase(anchor,end)]
        other = deepcopy(base)
        if mode=='missing':
            other[int(side=='right')]['end'] = anchor-1 if side=='left' else y-M
        p.items[0] = revisions(p.items[0],[(T,True,base),(y+M,False,other),(y+M+1,True,base)])
        if mode=='overlap':
            _second_date(p,y+M,y-M,y,False)
        prepared,doc = _restored(p,tmp_path/mode)
        m = doc['slices'][0]
        frames.append(m['frames'])
        loss = m['targets'][0]['contradiction']
        assert (loss and loss['reason'])==dict(stable=None,missing='definitionChanged',
                                              overlap='constituentsUnsupported')[mode]
        if loss:
            _change_origin(prepared,0,None,possible=True)
    assert all(f==frames[0] for f in frames)


def _fixed_witness(prepared,monkeypatch,reason,known):
    from moex_execution import chain_execution,execute_chain,validate_chain
    from moex_execution.contracts import digest
    from tools.pattern_lab.configuration_study.codec import encode,decode
    r = execute_chain(prepared)
    w, = r['unavailable']
    assert (w['reason'],w['knownAt'])==(reason,known)
    with monkeypatch.context() as mp:
        mp.setattr(chain_execution._Account,'run',lambda self:pytest.fail('executor called'))
        assert validate_chain(prepared,decode(*encode(r)))
        alt = deepcopy(r)
        if reason=='unsupported' and w['detectedAt']==T:
            alt['unavailable'].clear()
        else:
            alt['unavailable'][0]['knownAt'] = (known+1 if reason=='releasedTargetContradiction'
                                                 else T+4*M if known!=T+4*M else T+6*M)
        alt.pop('resultId')
        alt['resultId'] = digest(alt)
        with pytest.raises(AccountError,match='replay'):
            validate_chain(prepared,decode(*encode(alt)))
    return {k:x for k,x in r.items() if k not in ('inputId','bundleId','resultId')}


@pytest.mark.parametrize('mode',['shift','partial','expanded'])
def test_j3_true_start(tmp_path,mode,monkeypatch):
    p = _daily('threeSpans')
    p.request['start'] = T+5*S
    p.ds[0]['emittedAt'] = T+27*M
    t = T+26*M
    base = [phase(T,T+5*S),phase(T+5*S,T+6*S,False)]
    if mode=='expanded':
        base = p.items[0]['context']['calendar']['dates'][0]['revisions'][0]['components']
    new = deepcopy(base)
    new[0]['start'] -= 1
    p.items[0] = revisions(p.items[0],[(T,True,base),(t,True,new)])
    p.items[0]['context']['calendar']['dates'][0]['revisions'][1]['dateScope']['start'] = T-1
    if mode=='partial':
        _second_date(p,t,T,T+24*M,False)
    prepared,doc = _restored(p,tmp_path)
    assert doc['slices'][0]['targets'][0]['contradiction']['reason']=='definitionChanged'
    _fixed_witness(prepared,monkeypatch,'releasedTargetContradiction',t)
    _change_origin(prepared,0,t,'constituentsUnsupported')


@pytest.mark.parametrize('minutes',[5,1440])
def test_j3_hidden_reason(tmp_path,minutes,monkeypatch):
    frames,ledgers,ids = [],[],set()
    for mode in (['plain','shift'] if minutes==5 else ['plain','shift','incomplete','early']):
        p = _released_five('stable5') if minutes==5 else _daily('threeSpans')
        end = T+(S if minutes==5 else 5*S)
        p.request['start'] = end
        t = end+M
        if minutes==1440:
            p.ds[0]['emittedAt'] = T+27*M
        base = [phase(T,end),phase(end,T+6*S,False)]
        if minutes==5:
            base = p.items[0]['context']['calendar']['dates'][0]['revisions'][0]['components']
        other = deepcopy(base)
        other[0]['start'] -= int(mode=='shift')
        when = t-int(mode=='early')
        p.items[0] = revisions(p.items[0],[(T,True,base),(when,mode not in ('incomplete','early'),other)])
        p.items[0]['context']['calendar']['dates'][0]['revisions'][1]['dateScope']['start'] = other[0]['start']
        _second_date(p,t,T,end,False)
        prepared,doc = _restored(p,tmp_path/mode)
        m = doc['slices'][0]
        frames.append(m['frames'])
        ids.add(doc['inputId'])
        why = 'constituentsUnsupported' if mode=='plain' else 'definitionChanged'
        assert m['targets'][0]['contradiction']['reason']==why
        ledgers.append(_fixed_witness(prepared,monkeypatch,'releasedTargetContradiction',when))
        if mode=='plain':
            _change_origin(prepared,0,t,possible=True)
    assert all(f==frames[0] for f in frames) and len(ids)>=2 and ledgers[0]==ledgers[1]


def _pieces(keys,missing):
    p = Case()
    del p.rows[1:]
    p.ds.clear()
    if missing:
        p.items[0]['context']['coverage'][0]['end'] = T+4*M
    changes = []
    for i,key in enumerate(keys):
        parts = [phase(T,T+2*M,'L' in key),phase(T+2*M,T+4*M,'M' in key),
                 phase(T+4*M,T+S,'R' in key),phase(T+S,T+6*S)]
        if 'X' in key:
            parts.pop(2)
        changes.append((T+i*3*M,'X' not in key,parts))
    p.items[0] = revisions(p.items[0],changes)
    for i,r in enumerate(p.items[0]['context']['calendar']['dates'][0]['revisions']):
        r['sourceRefs'] = [str(i)]
    _second_date(p,T,T,T+(4*M if any('X' in k for k in keys) else S),False)
    return p


@pytest.mark.parametrize('keys,missing,index,refuse',[
    (['LMR','LMR'],False,1,True),(['LMR','LMR'],True,1,True),
    (['LMR','L'],False,1,True),(['L','LMR'],False,0,True),
    (['LR','M','LMR'],False,2,True),(['LMR','M','LR'],False,0,True),
    (['L','LR','M'],True,1,False),(['M','LR','L'],True,1,False),
    (['LM','LMR'],False,1,False),(['LM','LMR'],True,1,False),
    (['','LR'],True,0,True),(['L','LX'],False,1,True),(['L','L'],False,0,True)],
    ids=['twinTrue','twinFalse','subset','reverseSubset','union','reverseUnion','remainder','reverseRemainder',
         'covered','missing','closed','unowned','tail'])
def test_j4_prices(tmp_path,keys,missing,index,refuse):
    from moex_execution import PreparedChain
    from moex_execution.contracts import bounded_json,digest,economic
    p = _pieces(keys,missing)
    if keys==['L','L']:
        p.retire(T+6*S)
        p.x.clear()
    prepared,doc = _restored(p,tmp_path)
    ref,cov = 'calendar_reference_unavailable','coverage_unavailable'
    rows = [f['dispositions'][0] for f in doc['slices'][0]['frames']]
    assert [r['status'] for r in rows]==[cov if missing and 'R' in k or 'X' in k else ref for k in keys]
    rows[index]['status'] = cov if rows[index]['status']==ref else ref
    if refuse:
        _refuse_change(prepared,doc,'row disposition')
    else:
        doc['inputId'] = digest(economic(doc))
        assert PreparedChain(bounded_json(doc)).document()==doc


def test_j4_private_alternatives(tmp_path,monkeypatch):
    ids,ledgers = set(),[]
    for missing in (False,True):
        prepared,doc = _restored(_pieces(['LMR'],missing),tmp_path/str(missing))
        ids.add(doc['inputId'])
        row = doc['slices'][0]['frames'][0]['dispositions'][0]
        assert row['status']==('coverage_unavailable' if missing else 'calendar_reference_unavailable')
        ledgers.append(_fixed_witness(prepared,monkeypatch,'unsupported',T))
    assert len(ids)==2 and ledgers[0]==ledgers[1]


def _edge_case(mode):
    whole = mode in ('whole','trailing')
    p = _fragment('whole_intact' if whole else 'intact')
    x,y = (T+2*S,T+3*S) if whole else (T+7*M,T+2*S)
    if mode.startswith('clipped'):
        p.slots[1]['lastTradeEnd'] = y
    left = x-int(mode in ('right','none','moved','clippedEdge','clippedMiss'))
    right = y+int(mode in ('left','none','moved','clippedMiss','pre'))
    full = [phase(T,T+6*S)]
    gap = [phase(T,left),phase(right,T+6*S)]
    changes = [(T+(-1 if mode=='pre' else 4)*M,False,gap)]
    if mode in ('partial','millisecond'):
        edge = x+(1 if mode=='millisecond' else M)
        changes = [(T+2*M,True,full),(T+3*M,False,[phase(T,x),phase(edge,T+6*S)]),(T+6*M,False,gap)]
    if mode=='renew':
        changes = [(T+2*M,True,full),(T+3*M,False,gap),(T+5*M,True,full),(T+6*M,False,gap)]
    if mode=='moved':
        changes.insert(0,(T+2*M,False,[phase(T,x),phase(y,T+6*S)]))
    if mode=='trailing':
        changes = [(T+4*M,False,[phase(T,x+M)])]
    if mode=='restore':
        changes.append((x,True,full))
    if mode=='static':
        changes = [(T+4*M,True,full)]
        p.items[1]['context']['coverage'][0]['start'] = y
    p.items[1] = revisions(p.items[1],changes)
    ctx = p.items[1]['context']
    for rev in ctx['calendar']['dates'][0]['revisions']:
        if not rev['complete']:
            rev['dateScope'] = None
    if mode=='reconstruct':
        ctx['calendar']['mode'] = 'reconstructedZeroLatency'
        ctx['calendar']['dates'][0]['revisions'][0]['knownAt'] = None
    if mode in ('earlier','later'):
        _second_date(p,T+(2 if mode=='earlier' else 6)*M,T-2*S,T-S,True,1,'2019-12-31',y)
    if mode=='split':
        cov = ctx['coverage'][0]
        ctx['coverage'] = [dict(cov,end=x+1),dict(cov,start=x+1,reason='other')]
    return p


@pytest.mark.parametrize('mode,known',[
    ('both',4),('left',4),('right',4),('pre',-1),('earlier',2),('later',6),('none',None),('moved',None),
    ('split',4),('partial',3),('millisecond',3),('renew',6),('restore',None),('whole',4),('trailing',4),
    ('static',None),('reconstruct',None),('clippedEdge',4),('clippedMiss',None)])
def test_j5_publication(tmp_path,mode,known,monkeypatch):
    from moex_execution import PreparedChain,execute_chain
    from moex_execution.contracts import bounded_json,digest,economic
    prepared,doc = _restored(_edge_case(mode),tmp_path)
    m = doc['slices'][1]
    gap = m['calendarSupportLoss']
    if mode=='restore':
        assert gap is None and execute_chain(prepared)['completed']
        return
    when = T+known*M if known is not None else None
    why = 'unknown' if mode=='trailing' else 'unsupported'
    assert gap['reason']==why and gap['knownAt']==when
    ledger = _fixed_witness(prepared,monkeypatch,why,when)
    assert ledger['supportedThrough']==T+(10 if mode in ('whole','trailing') else 7)*M
    if mode in ('earlier','later','clippedMiss'):
        other = _edge_case('clippedEdge' if mode=='clippedMiss' else 'both').prepare(tmp_path/'other')
        assert other.document()['slices'][1]['frames']==m['frames']
    if known is not None:
        gap['knownAt'] = None
        if mode=='clippedEdge':
            doc['inputId'] = digest(economic(doc))
            assert PreparedChain(bounded_json(doc)).document()==doc
        else:
            _refuse_change(prepared,doc,'calendar witness')
    if mode in ('partial','millisecond','renew'):
        gap['knownAt'] = when-1
        _refuse_change(prepared,doc,'calendar witness')
    gap['knownAt'] = T+7*M
    if mode in ('static','reconstruct'):
        _refuse_change(prepared,doc,'reconstructed calendar publication' if mode=='reconstruct' else 'calendar witness')
    else:
        doc['inputId'] = digest(economic(doc))
        assert PreparedChain(bounded_json(doc)).document()==doc


_DEFINITION = 'definitionChanged'
_SUPPORT = 'constituentsUnsupported'


def _calendar(p,*changes,day='2020-01-01'):
    """Each revision spans its outer components unless the scope is hidden."""
    cal = p.items[0]['context']['calendar']
    if day=='2020-01-01':
        cal.update(mode='evidencedAnnouncements',dates=[])
    records = []
    for i,(t,complete,hours) in enumerate(changes):
        scope = dict(start=hours[0]['start'],end=hours[-1]['end'],sourceRefs=['local'])
        records.append(dict(revisionId=str(i),supersedes=str(i-1) if i else None,knownAt=t,
                            complete=bool(complete),components=hours,sourceRefs=['local'],
                            dateScope=None if complete is None else scope))
    cal['dates'].append(dict(tradingDate=day,revisions=records))


def _calendar_result(p,path,releases,losses,equity,elapsed=None):
    from moex_execution import execute_chain,validate_chain
    prepared,doc = _restored(p,path)
    m = doc['slices'][0]
    assert [v['availableAt'] for v in m['targets']]==releases
    assert [c and (c['knownAt'],c['reason']) for c in (v['contradiction'] for v in m['targets'])]==losses
    r = execute_chain(prepared)
    assert [f['quantity'] for f in r['fills']]==([1] if equity==11000 else [])
    assert r['finalEquity']==equity
    if equity is None:
        w, = r['unavailable']
        if elapsed is not None:
            assert (w['reason'],w['knownAt'],w['detectedAt'],w['detectedPhase'])==(
                'laterCalendarContradiction',elapsed,elapsed,'support')
        else:
            assert (w['reason'],w['knownAt'],w['detectedAt'],w['detectedPhase'])==(
                'releasedTargetContradiction',next(c[0] for c in losses if c),p.ds[0]['emittedAt'],'decision')
    assert validate_chain(prepared,r)
    return prepared,m['frames'],{k:v for k,v in r.items() if k not in ('inputId','bundleId','resultId')}


def _before_view(path,length,mode):
    p = _derived(length,2,T)
    x,y,end = T+length*M,p.request['start'],p.request['end']
    p.request['start'] = y+S
    full = [phase(T,end)]
    cut = [phase(T,y-1),phase(y-1,y,False),phase(y,end)]
    changes = [(T,True,full)]
    releases,losses = [x,y],[None,None]
    if mode in ('prior','joint','delay'):
        t = {'prior':y-1,'joint':y+1,'delay':y}[mode]
        changes.extend([(t,None,full),(t+1,True,full)])
        losses[0] = (t,_DEFINITION)
        if mode=='joint':
            losses[1] = losses[0]
        if mode=='delay':
            releases[1] = p.ds[0]['originalRelease'] = t+1
    if mode=='truncate':
        changes.extend([(y+1,True,cut),(y+2,True,full)])
        losses[1] = (y+1,_DEFINITION)
    if mode=='first':
        changes.append((y+M,True,cut))
        p.rows[-1]['blockStart'] = y
        losses[1] = (y+M,_DEFINITION)
    else:
        changes.append((y+M,True,[phase(T,end,True,'restored')]))
    _calendar(p,*changes)
    prepared,frames,_ = _calendar_result(p,path,releases,losses,None if any(losses) else 11000)
    assert frames[0]['knownAt']==y+M
    return prepared,frames


@pytest.mark.parametrize('length',[60,120,240])
@pytest.mark.parametrize('delta',[-1,0,1,30000,59999,60000])
def test_k1_reach(tmp_path,length,delta):
    prepared,_ = _before_view(tmp_path,length,'intact')
    _change_origin(prepared,0,T+2*length*M+delta,possible=delta<0,match='target contradiction on shared run')


@pytest.mark.parametrize('length',[60,120,240])
def test_k1_prestart_pairs(tmp_path,length):
    prepared,frames = _before_view(tmp_path/'intact',length,'intact')
    for mode in ('prior','joint','truncate'):
        assert _before_view(tmp_path/mode,length,mode)[1]==frames
    _change_origin(prepared,1,T+2*length*M+1,possible=True)


@pytest.mark.parametrize('mode',['delay','first','reverse','reverseCut','date','start'])
def test_k1_publication_order(tmp_path,mode):
    x,y,end = T+60*M,T+120*M,T+130*M
    if mode in ('delay','first'):
        prepared,_ = _before_view(tmp_path,60,mode)
        if mode=='delay':
            _change_origin(prepared,0,y+1,match='target contradiction on shared run')
        else:
            _change_origin(prepared,1,None,match='target contradiction missing or delayed')
        return
    p = _derived(60,2,T)
    p.request['start'] = y+S
    final = (y+M,True,[phase(T,end,True,'restored')])
    if mode.startswith('reverse'):
        p.ds[0].update(targetId=f'{T}:{x}',originalRelease=y+1)
        full = [phase(T,end)]
        cut = [phase(T,y-1),phase(y-1,end,False)]
        lost = mode=='reverseCut'
        _calendar(p,(T,True,full),(y+1,True,cut if lost else full),(y+2,True,full),final)
        _calendar(p,(T,True,[phase(T,x,False)]),(y+1,True,[phase(end,end+1,False)]),day='2020-01-02')
        prepared,_,_ = _calendar_result(p,tmp_path,[y,y+1],[(y+1,_DEFINITION) if lost else None,None],
                                       None if lost else 11000)
        assert [v['end'] for v in prepared.document()['slices'][0]['targets']]==[y,x]
        if not lost:
            _change_origin(prepared,1,y+2,match='target contradiction on shared run')
        return
    if mode=='date':
        for row in p.rows[1:]:
            row['tradingDate'] = '2020-01-02'
        _calendar(p,(T,True,[phase(T,x)]),(y,True,[phase(T-1,T,False)]))
        _calendar(p,(y,True,[phase(T,end)]),final,day='2020-01-02')
    else:
        for row in p.rows[1:]:
            row['blockStart'] = x
        hours = [phase(T,x,False),phase(x,end)]
        _calendar(p,(T,True,[phase(T,x)]),(y,True,hours),(y+M,True,[hours[0],phase(x,end,True,'restored')]))
    _,frames,_ = _calendar_result(p,tmp_path,[x,y],[(y,_DEFINITION),None],None)
    assert frames[0]['knownAt']==y+M


@pytest.mark.parametrize('mode',['tied','survivor','joint'])
def test_k1_expiry(tmp_path,mode):
    p = _derived(60,4,T)
    p.slots[0]['readiness'] = [dict(feature='seed',seedAt=T,lookback=1)]
    z,end = p.request['start'],p.request['end']
    p.request['start'] = z+S
    u = z+1
    v = u if mode=='joint' else u+1
    full = [phase(T,end)]
    cut = [phase(T,z-60*M-1),phase(z-60*M-1,end,False)]
    _calendar(p,(T,True,full),(v,True,cut),(v+1,True,full),(z+M,True,[phase(T,end,True,'restored')]))
    if mode!='joint':
        _calendar(p,(u,True,[phase(z-60*M,z,False)]),(v,True,[phase(end,end+1,False)]),day='2020-01-02')
    losses = [None,None,(v,_DEFINITION),(u,_DEFINITION if mode=='joint' else _SUPPORT)]
    prepared,frames,_ = _calendar_result(p,tmp_path,[T+i*60*M for i in range(1,5)],losses,None)
    assert frames[0]['knownAt']==z+M
    if mode!='joint':
        index,clock = (2,u) if mode=='tied' else (0,v)
        _change_origin(prepared,index,clock,match='target contradiction on shared run')


def _masked(path,length,mode):
    p = _derived(length,2,T)
    x,y,end = T+length*M,p.request['start'],p.request['end']
    u = y+1
    clip = mode.startswith('clipped')
    prior = mode.startswith('previous')
    anchor = T-60*M if mode.startswith('hidden') else T
    p.rows[0]['blockStart'] = p.rows[1]['blockStart'] = anchor
    p.rows[-1]['blockStart'] = y+S
    if clip:
        p.request['start'] = y-S
        p.slots[0]['lastTradeEnd'] = y-1
    hours = [phase(anchor,y),phase(y,y+S,False),phase(y+S,end)]
    changes = [(T,True,hours)]
    if mode in ('short','clippedShort'):
        changes.append((u,True,[phase(T,y-1),phase(y-1,y+S,False),hours[2]]))
    if mode in ('shift','previousShift'):
        changes.append((u+int(prior),True,[phase(T-1,y),*hours[1:]]))
    if mode=='scope':
        changes.append((u,None,hours))
    if mode=='hiddenBreak':
        changes.append((u,False,[phase(anchor,T-1),phase(T,y),*hours[1:]]))
    _calendar(p,*changes)
    mask = [(u+int(prior),True,[phase(T,y,False)])]
    if prior:
        mask.insert(0,(u,True,[phase(T,x,False)]))
    _calendar(p,*mask,day='2020-01-02')
    first = _DEFINITION if mode in ('shift','scope','hiddenBreak') else _SUPPORT
    second = _DEFINITION if mode in ('short','clippedShort','previousShift') else first
    return _calendar_result(p,path,[x,y],[(u,first),(u+int(prior),second)],None,u if clip else None)


@pytest.mark.parametrize('length',[60,120,240])
@pytest.mark.parametrize('index',[0,1])
def test_k1_masked(tmp_path,length,index):
    prepared,frames,ledger = _masked(tmp_path/'opaque',length,'opaque')
    assert _masked(tmp_path/'shift',length,'shift')[1:]==(frames,ledger)
    assert _masked(tmp_path/'scope',length,'scope')[1:]==(frames,ledger)
    _change_origin(prepared,index,T+2*length*M+1,match='target contradiction on shared run')


@pytest.mark.parametrize('mode',['previous','clipped','hidden','short'])
def test_k1_distinct_losses(tmp_path,mode):
    prepared,frames,_ = _masked(tmp_path/mode,60,mode)
    u = T+120*M+1
    if mode=='short':
        _change_origin(prepared,1,u,_SUPPORT,match='target contradiction definition')
        return
    other = dict(previous='previousShift',clipped='clippedShort',hidden='hiddenBreak')[mode]
    assert _masked(tmp_path/other,60,other)[1]==frames
    _change_origin(prepared,1,u+int(mode=='previous'),possible=mode!='hidden',
                   match='target contradiction on shared run')


def _flank(path,mode):
    a,b,u = T+S,T+5*S,T+26*M
    right = mode in ('right','adjacent','omitRight','omitRightFull','clipped','clippedGap')
    close = b+(2 if right else 1)*S
    emit,end = close+S,close+2*S
    delayed = mode in ('delayed','omitLate')
    release = u if delayed else b
    p = Case()
    p.extend((end-T)//S)
    p.request.update(start=b,timeframeMinutes=1440)
    p.ds[0].update(targetId=f'{a}:{b}',originalRelease=u if mode=='omitAdvance' else release,emittedAt=emit)
    p.rows[:] = [dict(p.rows[0],timestamp=a,end=a+S,blockStart=a),
                 dict(p.rows[0],timestamp=emit,end=end,blockStart=close,tradingDate='2020-01-02')]
    ctx = p.items[0]['context']
    ctx['assurance']['requestEnd'] = ctx['coverage'][0]['end'] = end
    full = [phase(T,a,False),phase(a,b),phase(b,close,False)]
    alt = deepcopy(full)
    complete = mode in ('adjacent','elsewhere','mask','omitFull','omitRightFull','clipped','omitAdvance','omitDelay')
    if mode.startswith('omit'):
        alt.pop(-1 if right else 0)
    elif mode in ('right','adjacent','clippedGap'):
        edge = T+32*M
        alt[-1:] = [phase(b,edge,False),phase(edge+int(mode!='adjacent'),close,False,'pause')]
    elif not complete:
        alt[0]['end'] -= 1
    t = b if delayed or mode=='omitAdvance' else u
    changes = [(T,True,full)]
    if mode=='early':
        changes.append((u-1,False,full))
    changes.append((t,complete,alt))
    if mode=='omitDelay':
        changes.append((u+1,False,alt))
    _calendar(p,*changes,(t+M,True,full))
    if mode.startswith('clipped'):
        p.slots[0]['lastTradeEnd'] = T+6*S
        p.rows.pop()
    else:
        _second_date(p,T,close,end,True)
    if mode in ('tie','mask'):
        _second_date(p,u,a,a+S,False,day='2020-01-03')
    if mode=='filled':
        _second_date(p,u,a-1,a,False,day='2020-01-03')
    if mode=='elsewhere':
        _calendar(p,(u,False,[phase(T,T+1,False),phase(T+2,T+3,False)]),day='2020-01-03')
    loss = None if complete or delayed else (u,_DEFINITION)
    if mode in ('early','mask','omitDelay'):
        loss = dict(early=(u-1,_DEFINITION),mask=(u,_SUPPORT),omitDelay=(u+1,_DEFINITION))[mode]
    elapsed = u if mode.startswith('omitRight') else None
    equity = 10000 if mode.startswith('clipped') else None if loss or elapsed else 11000
    return _calendar_result(p,path,[release],[loss],equity,elapsed)


@pytest.mark.parametrize('mode',['erase','delay','reason','early','right','filled','tie','adjacent','elsewhere'])
def test_k2_flanks(tmp_path,mode):
    u = T+26*M
    base = 'left' if mode in ('erase','delay','reason','early') else mode
    prepared,frames,_ = _flank(tmp_path/base,base)
    if mode=='early':
        assert _flank(tmp_path/'early','early')[1]==frames
        _change_origin(prepared,0,u-1,possible=True)
    elif mode in ('reason','tie'):
        if mode=='tie':
            _flank(tmp_path/'mask','mask')
        _change_origin(prepared,0,u,_SUPPORT,match='target contradiction definition' if mode=='tie'
                       else 'target contradiction (definition|support)')
    elif mode in ('erase','delay','right','filled'):
        _change_origin(prepared,0,u+1 if mode=='delay' else None,match='target contradiction missing or delayed')


@pytest.mark.parametrize('mode',['delayed','omitLate'])
def test_k2_release(tmp_path,mode):
    from moex_execution import PreparedChain
    from moex_execution.contracts import bounded_json,digest,economic
    prepared,frames,ledger = _flank(tmp_path/mode,mode)
    assert ledger['activations'][0]['firstReadyAt']==T+26*M
    doc = prepared.document()
    doc['slices'][0]['targets'][0]['availableAt'] = T+5*S
    if mode=='delayed':
        _refuse_change(prepared,doc,'daily membership')
    else:
        other = _flank(tmp_path/'advance','omitAdvance')
        doc['inputId'] = digest(economic(doc))
        assert other[1]==frames and other[0].document()['inputId']==doc['inputId']
        assert PreparedChain(bounded_json(doc)).document()==doc


@pytest.mark.parametrize('mode',['omit','omitRight','clipped'])
def test_k2_omission(tmp_path,mode):
    prepared,frames,_ = _flank(tmp_path/mode,mode)
    other = 'clippedGap' if mode=='clipped' else mode+'Full'
    assert _flank(tmp_path/other,other)[1]==frames
    if mode=='omit':
        assert _flank(tmp_path/'later','omitDelay')[1]==frames
        _change_origin(prepared,0,None,possible=True)
        _change_origin(prepared,0,T+26*M+1,possible=True)
    if mode=='clipped':
        assert frames[0]['segments'][-1]['end']==T+6*S


def _five_pair(mode,offset=0):
    p = _derived(5,2,T)
    x,y,z,end = T+S,T+2*S,T+3*S,T+5*S
    p.request['end'] = end
    p.slots[0].update(lastTradeEnd=end+S,snapshotAt=end+S)
    p.x.clear()
    p.policy.update(capital=12000,reserve=500)
    for charge in ('entry','synthetic'):
        p.rules[0][charge]['fixed'] = 25
    p.ds[0].update(bandLow=112,bandHigh=112,stop=85,target=140)
    p.slots[0]['readiness'][0]['lookback'] = 2
    for i,price in enumerate((109,111,112)):
        p.bar(i,price,116 if i==2 else price,price,116 if i==2 else price)
        p.rows[i]['blockStart'] = T-offset
    ctx = p.items[0]['context']
    ctx['assurance']['requestEnd'] = ctx['coverage'][0]['end'] = end
    run = [phase(T-offset,end)]
    hidden = mode not in ('mask','shift','clip','clipCut','priorMask','lone')
    if hidden:
        p.request['start'] = z
        changes = [(T,None,run)]
        if mode in ('early','joint','truncate'):
            t = y-1 if mode=='early' else y+1
            right = x if mode=='truncate' else T+M
            changes += [(t,None,[phase(T-offset,right),phase(right,end,False)]),(t+1,None,run)]
        if mode=='scope':
            changes.append((y+1,True,run))
        if mode in ('date','start'):
            changes = [(T,None,[phase(T,x)])]
            if mode=='start':
                run = [phase(T,x,False),phase(x,end)]
                for r in p.rows[1:]:
                    r['blockStart'] = x
            else:
                for r in p.rows[1:]:
                    r['tradingDate'] = '2020-01-02'
                run = [phase(end,end+S,False)]
            changes.append((y,None,run))
        _calendar(p,*changes,(y+413,None,[dict(q,reason='restated') for q in run]))
        if mode=='date':
            _second_date(p,y,T,end,True)
        if mode in ('delay','expiry'):
            a,b = (T,y+9) if mode=='delay' else (y+1,y+2)
            _calendar(p,(a,True,[phase(x,y,False)]),(b,True,[phase(end,end+1,False)]),day='2020-01-02')
            if mode=='delay':
                p.ds[0]['originalRelease'] = b
    else:
        p.rows[-1]['blockStart'] = z
        if mode.startswith('clip'):
            p.slots[0]['lastTradeEnd'] = y-1
        if mode=='lone':
            p.rows.pop(0)
            p.slots[0]['readiness'][0]['lookback'] = 1
        def spans(left,right):
            return [phase(left,right),phase(right,z,False),phase(z,end)]
        prior = mode=='priorMask'
        clock = y+1+int(prior)
        alt = spans(T-317 if mode=='shift' else T,y-int(mode=='clipCut'))
        _calendar(p,(T,True,spans(T,y)),(clock,None,alt))
        mask = [(y+1,True,[phase(T,x,False)])] if prior else []
        _calendar(p,*mask,(clock,True,[phase(T,y,False)]),day='2020-01-02')
    return p


@pytest.mark.parametrize('offset',[0,83])
@pytest.mark.parametrize('delta',[-1,0,1,412,413])
def test_k5a_prefix(tmp_path,offset,delta):
    from moex_execution import PreparedChain
    from moex_execution.contracts import bounded_json
    p = _five_pair('stable',offset)
    prepared,doc = _restored(p,tmp_path)
    r = p.run(tmp_path)
    y = T+2*S
    assert doc['slices'][0]['frames'][0]['knownAt']==y+413
    assert [(f['price'],abs(f['quantity'])) for f in r['fills']]==[(112,1),(116,1)]
    assert r['trades'][0]['gross']==400 and r['diagnostic']['fees']==50 and r['finalEquity']==12350
    doc['slices'][0]['targets'][0]['contradiction'] = dict(start=T,end=T+S,knownAt=y+delta,reason=_DEFINITION)
    with pytest.raises(AccountError):
        PreparedChain(bounded_json(doc))
    _change_origin(prepared,0,y+delta,possible=delta<0)


@pytest.mark.parametrize('mode',['early','joint','truncate','delay','expiry','date','start','scope'])
def test_k5a_requirement(tmp_path,mode):
    p = _five_pair(mode)
    prepared,doc = _restored(p,tmp_path)
    y = T+2*S
    a,b = doc['slices'][0]['targets']
    r = p.run(tmp_path)
    if mode in ('early','joint','truncate','date','start','expiry'):
        assert r['finalEquity'] is None and not r['fills']
        assert r['unavailable'][0]['reason']=='releasedTargetContradiction'
    else:
        assert r['finalEquity']==12350
    if mode=='delay':
        assert b['availableAt']==y+9
        _change_origin(prepared,0,y+8,possible=True)
        _change_origin(prepared,0,y+9)
    elif mode=='expiry':
        assert b['contradiction']['reason']==_SUPPORT
        _change_origin(prepared,0,y+2,possible=True)
        _change_origin(prepared,0,y+1)
    elif mode=='joint':
        _change_origin(prepared,1,y+1,_SUPPORT)
        _change_origin(prepared,0,y+1,_SUPPORT,possible=True)
    elif mode=='scope':
        assert not a['contradiction'] and not b['contradiction']
        _change_origin(prepared,1,y+1,possible=True)


@pytest.mark.parametrize('mode,index',[('mask',0),('mask',1),('shift',0),('shift',1),
                                       ('clip',0),('clip',1),('clipCut',1),('priorMask',1),('lone',0)])
def test_k5b_masked_start(tmp_path,mode,index):
    p = _five_pair(mode)
    prepared,doc = _restored(p,tmp_path)
    loss = doc['slices'][0]['targets'][index]['contradiction']
    assert loss['reason']==(_DEFINITION if mode in ('shift','clipCut') else _SUPPORT)
    assert all(w['reason']!='missingWarmup' for w in p.run(tmp_path)['unavailable'])
    possible = mode in ('priorMask','lone','clipCut') or mode=='clip' and index==1
    _change_origin(prepared,index,loss['knownAt'],_SUPPORT if loss['reason']==_DEFINITION else _DEFINITION,possible)


def gold_case(n=1,family='GL'):
    from data_provider.moex_manifest import dated_id, UNITS
    p = Case(n)
    p.bundle['family'] = family
    for i,item in enumerate(p.items):
        card = item['card']
        sec = 'GL'+card['secId'][2:]
        card.update(family=family,secId=sec)
        card['units']['price'] = UNITS[family]
        sid = dated_id(card)
        p.slots[i].update(secId=sec,seriesId=sid)
        if family == 'GL':
            p.slots[i].update(tick='0.1',tickValue=10)
        p.rules[i]['seriesId'] = p.x[i]['seriesId'] = p.ds[i]['instrumentId'] = sid
    return p


@pytest.mark.parametrize('support',['present','missingSeries'])
def test_b1_rekeyed_gl_month_on_raw_and_restored_roster(tmp_path,support):
    import json
    from data_provider.moex_manifest import dated_id
    from moex_execution import PreparedChain
    from moex_execution.contracts import bounded_json,digest,economic
    p = gold_case(2)
    p.slots[0]['support'] = support
    if support == 'missingSeries':
        p.items.pop(0)
        p.ds.pop(0)
        assert p.run(tmp_path)['unavailable'][0]['reason'] == support
    doc = p.prepare(tmp_path).document()
    wrong = dated_id(dict(p.items[-1]['card'],secId='GLZ0',maturity=p.slots[0]['maturity']))
    old = p.slots[0]['seriesId']
    for bundle in (p.request,doc):
        raw = bounded_json(bundle).replace(old.encode(),wrong.encode()).replace(b'GLH0',b'GLZ0')
        updated = json.loads(raw)
        if bundle is p.request:
            p.request = updated
            with pytest.raises(AccountError,match='GL maturity'):
                p.prepare(tmp_path)
        else:
            updated['inputId'] = digest(economic(updated))
            with pytest.raises(AccountError,match='GL maturity'):
                PreparedChain(bounded_json(updated))


@pytest.mark.parametrize('family,other',[('GL','Si'),('Si','GL')])
@pytest.mark.parametrize('mode',['boundary','present','missingSeries','missingWarmup'])
def test_b5_retained_card_family_under_guard(tmp_path,family,other,mode):
    p = gold_case(2,family)
    p.ds.clear()
    if mode == 'boundary':
        p.request['start'] = T+2*S
    else:
        p.slots[0]['support'] = mode
    p.items[0]['card'] = gold_case(1,other).items[0]['card']
    with pytest.raises(AccountError,match='mismatched dated card family'):
        p.prepare(tmp_path)
    p.items[0]['card'] = gold_case(1,family).items[0]['card']
    result = p.run(tmp_path/'same')
    if mode.startswith('missing'):
        assert result['unavailable'][0]['reason'] == mode
    if mode in ('boundary','missingSeries'):
        p.items.pop(0)
        absent = p.prepare(tmp_path/'absent').document()
        assert len(absent['provenance']['readers']) == 1


@pytest.mark.parametrize('financial',[False,True])
def test_b5_synthetic_duplicates_refused(tmp_path,financial):
    p = gold_case()
    if financial:
        p.items[0]['card']['financial'].update(availability='referenceOnly',references=['x','x'])
    else:
        p.items[0]['context']['assurance']['sourceRefs'] *= 2
    with pytest.raises(AccountError,match='duplicate reader reference'):
        p.prepare(tmp_path)


def test_b5_gl_scenario_authority(tmp_path):
    from hashlib import sha256
    p = gold_case()
    p.request['evidence'] = {sha256(b'inert').hexdigest():b'inert'}
    for part,change in [(p.slots[0],dict(authority='reconstructed')), (p.slots[0],dict(refs=['MMU6/card'])),
                        (p.x[0],dict(priceAuthority='sourceBacked')), (p.x[0],dict(completionAuthority='reconstructed')),
                        (p.x[0],dict(priceRefs=['MMU6/notice']))]:
        original = {k:part[k] for k in change}
        part.update(change)
        with pytest.raises(AccountError):
            p.prepare(tmp_path)
        part.update(original)
    prepared = p.prepare(tmp_path)
    borrowed = dict(id='MMU6/card',seriesId=p.slots[0]['seriesId'],digest=sha256(b'inert').hexdigest(),
                    recordKey='MMU6',field='identity',edition='sep2026-v1')
    p.bundle['selections'] = [borrowed]
    with pytest.raises(AccountError,match='invalid or duplicate selection'):
        p.prepare(tmp_path)
    _refuse_change(prepared,dict(prepared.document(),selections=[borrowed]),'invalid or duplicate selection')
    p.bundle['selections'].clear()
    p.notice('price',T+2*S,T+2*S)
    assert p.run(tmp_path)['unavailable'][0]['reason'] == 'contraryNotice'


@pytest.mark.parametrize('direction,q,entry,final,gross,cash',[
    (1,2,'6427.50','6426.76',-148,19838),(-1,3,'11669.30','11671.68',-714,29265)])
def test_b4_whole_size_fees_and_exact_expiry(tmp_path,direction,q,entry,final,gross,cash):
    p = gold_case()
    price = float(entry)
    p.bar(1,price,price,price,price)
    p.policy['capital'] = q*10003
    rule = p.rules[0]
    rule.update(longInitial=10000,shortInitial=10000)
    rule['entry']['fixed'],rule['expiry']['fixed'] = 3,7
    p.ds[0].update(direction=direction,bandLow=entry,bandHigh=entry,
                   stop=str(price-direction*10),target=str(price+direction*10))
    p.x[0]['finalToken'] = final
    result = p.run(tmp_path)
    trade, = result['trades']
    assert (trade['quantity'],trade['gross'],trade['fees']) == (q,gross,10*q)
    assert result['finalEquity'] == cash and result['states'][-1]['initialReserved'] == 0
    p.policy['capital'] -= 1
    assert p.run(tmp_path)['trades'][0]['quantity'] == q-1
    p.policy['capital'] = 100030
    p.x[0]['finalToken'] = '11671.681'
    with pytest.raises(AccountError,match='fractional per-contract kopeck'):
        p.prepare(tmp_path)
    p.x[0]['finalToken'] = final
    p.ds[0]['target'] = '11671.68'
    with pytest.raises(AccountError,match='not exactly on grid'):
        p.prepare(tmp_path)


@pytest.mark.parametrize('direction',[1,-1])
def test_b4_ordinary_one_tick(tmp_path,direction):
    p = gold_case()
    p.policy['capital'] = 16000
    goal = 100+direction*0.1
    p.ds[0].update(direction=direction,stop=str(100-direction),target=str(goal))
    p.bar(1,100,max(100,goal),min(100,goal),100)
    result = p.run(tmp_path)
    assert not result['claims'] and result['trades'][0]['gross'] == 20
    assert result['finalEquity'] == 16020


def test_b4_gl_claim_retains_collateral_until_completion(tmp_path):
    p = gold_case(2)
    p.ds.pop()
    p.x[0].update(finalToken='102.38',completionAt=T+4*S)
    p.rules[0]['entry']['fixed'],p.rules[0]['expiry']['fixed'] = 3,7
    result = p.run(tmp_path)
    held,paid = result['states'][-2:]
    assert (held['phase'],held['initialReserved'],held['balance']) == ('snapshot',8000,9990)
    assert (paid['phase'],paid['initialReserved'],result['finalEquity']) == ('settlement',0,10228)
    assert len(result['trades']) == 1 and result['trades'][0]['recognizedAt'] == T+4*S
    p.x[0]['completionAt'] += 1
    unresolved = p.run(tmp_path)
    assert unresolved['finalEquity'] is None and not unresolved['trades']
    assert unresolved['states'][-1]['initialReserved'] == 8000


def test_b5_gl_successor_warmup_and_independent_replay(tmp_path,monkeypatch):
    from moex_execution import chain_execution,validate_chain
    from tools.pattern_lab.configuration_study.codec import encode,decode
    from tools.pattern_lab.moex_accounts import ChainAccountJob,run_jobs

    p = gold_case(2)
    p.slots[1]['readiness'] = [dict(feature='seed',seedAt=T,lookback=2)]
    p.ds.append(dict(p.ds[1],id='older',targetId=f'{T+S}:{T+2*S}',
                     originalRelease=T+2*S,emittedAt=T+2*S+1))
    prepared = p.prepare(tmp_path)
    job = ChainAccountJob(prepared)
    direct, = run_jobs([job])
    assert run_jobs([job,job],workers=2) == [direct,direct]
    assert [d['reason'] for d in direct['dispositions']] == ['filled','preActivation','filled']
    assert direct['finalEquity'] == 11000
    restored = decode(*encode(direct))
    with monkeypatch.context() as patch:
        patch.setattr(chain_execution._Account,'run',lambda *a: pytest.fail('redispatched'))
        assert restored == direct and validate_chain(prepared,restored)
    incoming = p.items[1]
    incoming['rows'].pop(0)
    incoming['context']['coverage'][0]['start'] += S
    lost = p.run(tmp_path/'gap')
    assert lost['unavailable'][0]['reason'] == 'missingWarmup' and lost['finalEquity'] is None


@pytest.mark.parametrize('mode',['valid','duplicate','mixed','malformed','synthetic','financial'])
def test_c7_collection_binding(tmp_path,mode):
    from data_provider import moex_update
    from data_provider.errors import DataError
    from tools.pattern_lab.moex_accounts.chain_example import prepare_chain, publish_pack
    p = Case()
    item = p.items[0]
    tag = 'moex.collection.v3:1:'+'b'*64
    tags = dict(duplicate=[tag,tag],mixed=[tag,'moex.collection.broken'],malformed=[tag+'x'])
    assurance = item['context']['assurance']
    if mode!='synthetic':
        assurance['kind'] = 'providerRelativeReconstructed'
    assurance['sourceRefs'] = ['s','r','s']
    if mode=='financial':
        item['card']['financial'].update(availability='referenceOnly',references=['f','f'])
    root = tmp_path/'unmanaged'
    publish_pack(root,[item],provenance=tags.get(mode,['plain',tag]))
    if mode=='valid':
        doc = prepare_chain(root,**p.request).document()
        assert doc['provenance']['readers'][0]['coverageSourceRefs']==['r','s']
    else:
        with pytest.raises(AccountError,match='duplicate reader reference'):
            prepare_chain(root,**p.request)
    with pytest.raises(DataError):
        moex_update.verify(root)
