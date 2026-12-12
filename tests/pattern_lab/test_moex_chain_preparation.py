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
