from copy import deepcopy
from hashlib import sha256
import pytest
from ._moex_chain import Case, T, M, S, break_case
from tools.pattern_lab.configuration_study.codec import encode,decode
from moex_execution import AccountError,PreparedChain,validate_chain
from moex_execution.contracts import digest,bounded_json,economic,MAX_BYTES


@pytest.mark.parametrize('change',['calendar','skip','fakeSale','final','fee','release','revive','debt','prefix','readiness','masked'])
def test_resealed_alternative(tmp_path,change):
    p = Case(2)
    if change == 'calendar':
        p = break_case(1440)
        other = break_case(20)
    else:
        other = deepcopy(p)
        if change == 'skip':
            p = Case(3)
            other = deepcopy(p)
            for seq in (other.slots,other.rules,other.ds,other.x):
                seq.pop(1)
        elif change == 'fakeSale':
            other.ds[0]['target'] = '110'
            other.bar(1,100,110,100,110)
        elif change == 'final':
            other.x[0]['finalToken'] = '120'
        elif change == 'fee':
            other.rules[0]['expiry']['fixed'] = 250
        elif change == 'release':
            p.x[0]['completionAt'] = T+3*S
        elif change == 'revive':
            p.x[0]['completionAt'] = T+3*S+1
        elif change == 'debt':
            p.x[0]['finalToken'] = '2'
            p.rules[0]['expiry']['fixed'] = 300
        elif change == 'readiness':
            p.slots[0]['readiness'] = [dict(feature='ma',seedAt=T,lookback=2)]
        elif change == 'masked':
            for case in (p,other):
                case.ds.clear()
                case.retire(T+7*M)
            p.items[1]['context']['coverage'][0]['end'] = T+2*S
    prepared = p.prepare(tmp_path/'fixed')
    alt = other.run(tmp_path/'other')
    alt.update(inputId=prepared.document()['inputId'],bundleId=prepared.document()['provenance']['bundleId'])
    if change == 'prefix':
        alt['lastSupportedTime'] -= 1
    alt.pop('resultId')
    alt['resultId'] = digest(alt)
    assert alt != p.run(tmp_path/'fixed')
    with pytest.raises(AccountError):
        validate_chain(prepared,decode(*encode(alt)))


@pytest.mark.parametrize('key',['inventory','schema','seal','bool','units','origin','readiness','reader','extra','rows','targets','frames'])
def test_malformed_restore(tmp_path,key):
    doc = Case().prepare(tmp_path).document()
    if key in ('rows','targets','frames'):
        # Empty objects must never substitute for JSON collections, even
        # when the corresponding empty array would admit no decisions.
        doc['decisions'] = []
        m = doc['slices'][0]
        m.update(rows=[],targets=[])
        for frame in m['frames']:
            frame['dispositions'] = []
        doc['inputId'] = digest(economic(doc))
        PreparedChain(bounded_json(doc))
        m[key] = {}
        doc['inputId'] = digest(economic(doc))
        with pytest.raises(AccountError,match=key+': bounded list'):
            PreparedChain(bounded_json(doc))
        return
    if key == 'inventory':
        doc['sources'].popitem()
    elif key == 'schema':
        doc['schema'] = 'moex.account-input.v4'
    elif key == 'units':
        doc['slots'][0]['multiplier'] = 1000
    elif key == 'bool':
        doc['rules'][0]['entry']['fixed'] = False
    elif key == 'origin':
        doc['decisions'][0]['targetId'] = 'false'
    elif key == 'readiness':
        doc['slices'][0]['readiness'] = [dict(feature='new',seedAt=T,lookback=2,observed=2,firstReadyTargetId='fake')]
    elif key == 'reader':
        doc['provenance']['readers'] *= 2
    else:
        doc['extra'] = 0
    doc['inputId'] = digest(economic(doc)) if key != 'seal' else '0'*64
    with pytest.raises(AccountError):
        PreparedChain(bounded_json(doc))


def test_identity_projection(tmp_path):
    p = Case()
    def ids(path):
        d = p.prepare(tmp_path/path).document()
        return d['inputId'],d['provenance']['bundleId']
    a,b = ids('original')
    p.request['evidence'] = {sha256(b'x').hexdigest():b'x'}
    same,changed = ids('original')
    assert same == a and changed != b
    p.rows[1]['high'] = 110
    same,again = ids('observed')
    assert same == a and again != changed
    p.rows[1]['positiveVolumeHigh'] = 110
    assert ids('positive')[0] != a
    p.x[0]['usableAt'] += 1
    first = ids('original')
    p.x[0]['finalToken'] = '111'
    assert ids('original')[0] == first[0] and ids('original')[1] != first[1]


@pytest.mark.parametrize('bad',['count','length','total','digest','mutable','duplicate','cap','aggregate'])
def test_bounds(tmp_path,bad):
    p = Case()
    if bad == 'duplicate':
        p.rules *= 2
    elif bad == 'cap':
        p.rules[0]['attribution'] = 'a'*MAX_BYTES
    elif bad == 'aggregate':
        p = Case(2)
        for s in p.slots:
            s['warmupStart'] = T-1100000*S
        p.extend(1100000)
    else:
        count = {'count':65,'total':9}.get(bad,1)
        length = {'total':1024**2,'length':1024**2+1}.get(bad,1)
        for i in range(count):
            b = bytes([i])*length
            p.request['evidence'][sha256(b).hexdigest()] = bytearray(b) if bad == 'mutable' else b
        if bad == 'digest':
            p.request['evidence']['0'*64] = b'x'
    with pytest.raises(AccountError):
        p.prepare(tmp_path)


def test_scaling(tmp_path):
    for n in (2,3):
        p = Case(n)
        prepared = p.prepare(tmp_path/str(n))
        r = p.run(tmp_path/str(n))
        print('series/input/result/decoded',n,len(prepared.raw),len(bounded_json(r)),encode(r)[1]['decodedBytes'])
    with pytest.raises(AccountError):
        PreparedChain(b' '*(MAX_BYTES+1))
    print('first oversized input bytes',MAX_BYTES+1)


@pytest.mark.parametrize('bad',['rate','float','negative','token','premature','duplicate','risk','late','vm','date'])
def test_invalid_bundle(tmp_path,bad):
    p = Case()
    r = p.rules[0]
    if bad == 'rate':
        r['expiry'].update(rateNumerator=1,rateDenominator=2)
    elif bad == 'float':
        r['entry']['fixed'] = 1.0
    elif bad == 'negative':
        r['entry']['fixed'] = -1
    elif bad == 'token':
        p.x[0]['finalToken'] = '0110.00'
    elif bad == 'premature':
        p.x[0]['completionAt'] -= 1
    elif bad == 'duplicate':
        p.x.append(deepcopy(p.x[0]))
    elif bad == 'risk':
        p.policy['risk'].update(numerator=2,denominator=2)
    elif bad == 'late':
        r['knownAt'] += 1
    elif bad == 'vm':
        p.bundle['interimCredit'] = 100
    else:
        p.slots[0]['listing'] = '2019-01-02'
    with pytest.raises(AccountError):
        p.prepare(tmp_path)


def test_larger_bounded_chain_and_refusal(tmp_path):
    p = Case()
    n = 96
    p.extend(n)
    end = p.request['end']
    ctx = p.items[0]['context']
    rev = ctx['calendar']['dates'][0]['revisions'][0]
    for part in (rev['components'][0],rev['dateScope'],ctx['coverage'][0]):
        part['end'] = end
    ctx['assurance']['requestEnd'] = end
    for i in range(len(p.rows),n):
        p.rows.append(dict(p.rows[0],timestamp=T+i*S,end=T+(i+1)*S))
    p.slots[0]['readiness'] = [dict(feature='window',lookback=n,seedAt=T)]
    p.ds.clear()
    prepared = p.prepare(tmp_path)
    r = p.run(tmp_path)
    assert len(prepared.document()['slices'][0]['targets']) == n-1 and r['completed']
    print('96 rows/input/result/decoded',len(prepared.raw),len(bounded_json(r)),encode(r)[1]['decodedBytes'])
    # Shared Python references must still pay for every encoded occurrence.
    for count in (2047,2048):
        items = ['x'*4093]*count
        if count == 2047:
            assert len(bounded_json(items)) == 4096*count+1
        else:
            with pytest.raises(AccountError,match='limit'):
                bounded_json(items)
            print('first tested repeated scalar refusal',4096*count+1)


def test_fixed_input_does_not_dispatch_executor(tmp_path,monkeypatch):
    from moex_execution import chain_execution
    p = Case(2)
    prepared = p.prepare(tmp_path)
    result = p.run(tmp_path)
    monkeypatch.setattr(chain_execution._Account,'run',lambda self:pytest.fail('executor called'))
    assert validate_chain(prepared,result)
    result['states'][0]['quantity'] = False
    result.pop('resultId')
    result['resultId'] = digest(result)
    with pytest.raises(AccountError):
        validate_chain(prepared,result)


@pytest.mark.parametrize('bad,reason',[
    ('emptyOrigin','target observation'),('wrongBlock','row block'),('wrongRowOwner','row disposition'),
    ('wrongTargetBlock','target membership'),('falseSchedule','schedule'),('sparse','target observation')])
def test_f5_resealed_input(tmp_path,bad,reason):
    p = _hour('sparse') if bad=='sparse' else Case()
    prepared = p.prepare(tmp_path)
    doc = PreparedChain(prepared.raw).document()
    m = doc['slices'][0]
    if bad in ('emptyOrigin','sparse'):
        del m['rows'][0],m['frames'][0]['dispositions'][0]
    elif bad=='wrongBlock':
        m['rows'][1]['blockStart'] = T+2*S
    elif bad=='wrongRowOwner':
        m['rows'][1]['tradingDate'] = '2020-01-02'
    elif bad=='wrongTargetBlock':
        m['targets'][0]['spans'][0]['blockStart'] = T-S
    else:
        m['frames'][0]['schedule'][0]['eligible'] = False
    doc['inputId'] = digest(economic(doc))
    assert doc['sources']==prepared.document()['sources'] and doc['inputId']!=prepared.document()['inputId']
    with pytest.raises(AccountError,match=reason):
        PreparedChain(bounded_json(doc))


def _hour(mode):
    p = Case()
    p.extend(13)
    p.request['timeframeMinutes'] = 60
    p.ds[0].update(originalRelease=T+60*M,emittedAt=T+60*M,targetId=f'{T}:{T+60*M}')
    ctx = p.items[0]['context']
    rev = ctx['calendar']['dates'][0]['revisions'][0]
    for part in (rev['components'][0],rev['dateScope'],ctx['coverage'][0]):
        part['end'] = T+65*M
    ctx['assurance']['requestEnd'] = T+65*M
    del p.rows[1:]
    if mode=='crossing':
        p.slots[0]['eligibleAt'] = T+2*M
    if mode=='clippedAnchor':
        rev['components'][0]['start'] = rev['dateScope']['start'] = p.rows[0]['blockStart'] = T-60*M
    if mode=='zeroSignal':
        p.rows[0]['volumeContracts'] = 0
        for key in p.rows[0]:
            if 'positive' in key.lower():
                p.rows[0][key] = None
    return p


@pytest.mark.parametrize('mode',['sparse','crossing','clippedAnchor','zeroSignal','warm','retired','quarantined','absentRaw'])
def test_f5_retained_scope(tmp_path,mode):
    from ._moex_chain import phase,revisions
    from moex_execution import execute_chain
    p = Case()
    if mode=='absentRaw':
        p.rows.pop(0)
        with pytest.raises(AccountError,match='unknown or duplicate release'):
            p.prepare(tmp_path)
        return
    if mode=='warm':
        p.request['start'] = T+S
        p.ds[0].update(originalRelease=T+6*M,emittedAt=T+6*M)
    elif mode=='retired':
        p = Case(2)
        p.retire(T+7*M)
        p.ds.pop()
        p.ds[0].update(targetId=f'{T+S}:{T+2*S}',originalRelease=T+2*S,emittedAt=T+2*S)
    elif mode=='quarantined':
        p.ds.clear()
        for row in p.rows:
            row['blockStart'] = T+2*M
        p.items[0] = revisions(p.items[0],[(T,True,[phase(T,T+2*M,False),phase(T+2*M,T+6*S)])])
    else:
        p = _hour(mode)
    prepared = p.prepare(tmp_path)
    m = PreparedChain(prepared.raw).document()['slices'][0]
    r = execute_chain(prepared)
    if mode=='quarantined':
        assert m['frames'][0]['dispositions'][0]['status']=='eligibilityBoundary'
    elif mode=='zeroSignal':
        assert m['targets'] and r['unavailable'][0]['reason']=='zeroVolume'
    elif mode=='retired':
        assert m['readEnd']==T+2*S and m['frames'][0]['segments'][-1]['end']==T+7*M
        assert r['dispositions'][0]['reason']=='retired' and not r['fills']
    elif mode=='crossing':
        assert not m['rows'] and r['dispositions'][0]['reason']=='preActivation'
    else:
        assert len(m['rows'])==1 and r['completed']
    assert validate_chain(prepared,r)


def test_f5_daily_history(tmp_path):
    from ._moex_chain import phase,revisions
    frames = []
    for mode in ('onTime','delayed','rescinded'):
        p = Case()
        p.request['timeframeMinutes'] = 1440
        p.ds[0].update(originalRelease=T+8*M,emittedAt=T+8*M)
        del p.rows[1:]
        hours = [phase(T,T+S),phase(T+S,T+6*S,False)]
        p.items[0] = revisions(p.items[0],[(T,mode!='delayed',hours),(T+7*M,mode!='rescinded',hours)])
        m = p.prepare(tmp_path/mode).document()['slices'][0]
        frames.append(m['frames'])
        target, = m['targets']
        assert target['availableAt']==T+(7 if mode=='delayed' else 5)*M
        assert bool(target['contradiction'])==(mode=='rescinded')
        assert p.run(tmp_path/mode)['completed']==(mode!='rescinded')
    assert frames[0]==frames[1]==frames[2]


@pytest.mark.parametrize('fault',['exit','duplicate','collapsed','phase','hidden','misdated','amount','owner'])
def test_f12346_fixed_pair(tmp_path,monkeypatch,fault):
    from ._moex_chain import phase,revisions
    from moex_execution import execute_chain,chain_execution
    p = Case(2)
    if fault in ('exit','duplicate','collapsed','phase'):
        p = break_case(20,10,1440)
        if fault=='collapsed':
            p.rows.pop(2)
            p.slots[1].update(lastTradeEnd=T+2891*M,snapshotAt=T+2891*M)
            p.items[1] = revisions(p.items[1],[(T,True,[phase(T,T+2*S),phase(T+2*S,T+1450*M,False),
                phase(T+1450*M,T+1451*M),phase(T+1451*M,T+2891*M,False)])])
            ctx = p.items[1]['context']
            ctx['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = T+2891*M
            ctx['coverage'][0]['end'] = ctx['assurance']['requestEnd'] = T+2891*M
        if fault=='exit':
            p = break_case(1440)
    elif fault=='amount':
        p.ds.pop()
        p.change(T+2*S,maxMarkAgeMs=M)
        p.slots[1].update(eligibleAt=T+12*M,support='missingSeries')
        p.x[0].update(usableAt=T+4*S,completionAt=T+4*S)
    elif fault=='owner':
        p.request['start'] = T+2*S
        p.ds.clear()
        p.notice('roster',T+11*M,T)
    else:
        p = Case()
        p.extend()
        p.items[0]['context']['coverage'][0]['end'] = T+2*S
        p.notice('rule',T+12*M,T,p.rules[0]['id'])
    prepared = p.prepare(tmp_path)
    result = execute_chain(prepared)
    alt = deepcopy(result)
    if fault=='exit':
        alt = execute_chain(break_case(20).prepare(tmp_path/'other'))
        assert result['trades'][0]['reasons']==['longBreak'] and alt['claims']
    elif fault=='duplicate':
        alt['policyFailures'].append(deepcopy(alt['policyFailures'][0]))
    elif fault=='collapsed':
        assert len(alt['policyFailures'])==2
        alt['policyFailures'].pop()
    elif fault=='phase':
        alt['policyFailures'][0]['phase'] = 'incoming'
    elif fault=='amount':
        p.slots[1]['support']='present'
        alt = execute_chain(p.prepare(tmp_path/'other'))
        assert result['finalEquity'] is None and alt['finalEquity']==11000
    elif fault=='hidden':
        assert alt['unavailable'].pop()['reason']=='contraryNotice'
    elif fault=='misdated':
        alt['unavailable'][-1].update(start=T+S+1,end=T+S+1)
    else:
        alt['unavailable'][0]['seriesId'] = p.slots[1]['seriesId']
    alt.update(inputId=result['inputId'],bundleId=result['bundleId'])
    alt.pop('resultId')
    alt['resultId'] = digest(alt)
    assert alt!=result
    monkeypatch.setattr(chain_execution._Account,'run',lambda self:pytest.fail('executor called'))
    assert validate_chain(prepared,decode(*encode(result)))
    with pytest.raises(AccountError,match='required fill' if fault=='exit' else 'replay'):
        validate_chain(prepared,decode(*encode(alt)))


def test_h4_anchor_history(tmp_path):
    from ._moex_chain import phase,revisions
    frames = []
    for hidden in (False,True):
        p = _hour('sparse')
        full = [phase(T,T+65*M)]
        changes = [(T,True,full)]
        if hidden:
            changes.extend([(T+61*M,False,full),(T+62*M,True,full)])
        changes.append((T+63*M,True,[phase(T,T+65*M,False)]))
        p.items[0] = revisions(p.items[0],changes)
        if hidden:
            p.items[0]['context']['calendar']['dates'][0]['revisions'][1]['dateScope'] = None
        prepared = p.prepare(tmp_path/str(hidden))
        doc = PreparedChain(prepared.raw).document()
        m = doc['slices'][0]
        frames.append(m['frames'])
        loss = m['targets'][0]['contradiction']
        assert loss['knownAt']==T+(61 if hidden else 63)*M and loss['reason']=='definitionChanged'
        loss['reason'] = 'constituentsUnsupported'
        doc['inputId'] = digest(economic(doc))
        with pytest.raises(AccountError,match='target contradiction'):
            PreparedChain(bounded_json(doc))
    assert frames[0]==frames[1]


@pytest.mark.parametrize('bad',['earned10','earned20','whole','oneSale4','oneSale6','falseReopen','recordedUse'])
def test_h123_fixed_pair(tmp_path,monkeypatch,bad):
    from ._moex_chain import phase,revisions
    from moex_execution import execute_chain,chain_execution
    if bad.startswith('earned'):
        p = Case(2)
        p.ds.pop()
        p.rules[0]['expiry']['fixed'] = 275
        p.x[0]['completionAt'] = T+int(bad[6:])*M
        halt = dict(start=T+2*S,end=T+11*M,knownAt=T+2*S,reason='halt',sourceRefs=['local'])
        p.slots[1]['restrictions'] = [halt]
        prepared = p.prepare(tmp_path)
        r = execute_chain(prepared)
        assert r['trades'][0]['net']==725 and r['unavailable'][0]['detectedPhase']=='incoming'
        p.slots[1]['restrictions'] = []
        p.slots[0]['restrictions'] = [dict(halt,start=T+6*M)]
        alt = execute_chain(p.prepare(tmp_path))
        assert not alt['claims'] and alt['unresolvedExposure']==1
    elif bad=='whole':
        p = break_case(20)
        p.request['end'] = T+3*S
        p.rules[0]['expiry']['fixed'] = 275
        def build(edge,name):
            hours = [phase(T,T+edge*M),phase(T+edge*M,T+1455*M,False),phase(T+1455*M,T+2880*M)]
            p.items[1] = revisions(p.items[1],[(T,True,hours)])
            return p.prepare(tmp_path/name)
        prepared = build(15,'whole')
        r = execute_chain(prepared)
        assert r['completed'] and r['trades'][0]['reasons']==['expiry']
        p.rows.pop(2)
        alt = execute_chain(build(10,'miss'))
        assert alt['policyFailures'] and alt['claims'][0]['reasons']==['longBreak','expiry']
    else:
        p = break_case(20)
        p.request['end'] = T+1460*M
        p.slots[0]['snapshotAt'] = p.slots[1]['eligibleAt'] = T+1450*M
        p.x[0].update(usableAt=T+1450*M,completionAt=T+1450*M)
        p.rules[0]['maxMarkAgeMs'] = p.ds[0]['maxHoldingMs'] = 2*86400000
        p.rules[0]['expiry']['fixed'] = 275
        p.rules[0]['ordinary']['fixed'] = 47
        at = T+(4 if bad in ('oneSale4','falseReopen') else 6)*M
        p.notice('roster',at,at)
        p.bundle['amendments'][0]['seriesId'] = p.slots[1]['seriesId']
        last = T+3000*M
        p.slots[1].update(lastTradeEnd=last,snapshotAt=last)
        ctx = p.items[1]['context']
        ctx['coverage'][0]['end'] = ctx['assurance']['requestEnd'] = last
        ctx['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = last
        if bad.startswith('oneSale'):
            hours = [phase(T,T+1451*M),phase(T+1451*M,T+2891*M,False),phase(T+2891*M,last)]
        else:
            p.rows.pop(2)
            hours = [phase(T,T+1455*M,False),phase(T+1455*M,last)]
        p.items[1] = revisions(p.items[1],[(T,True,hours)])
        prepared = p.prepare(tmp_path)
        r = execute_chain(prepared)
        alt = deepcopy(r)
        if bad.startswith('oneSale'):
            assert r['diagnostic']['balance']==9953 and r['trades'][0]['exitTime']==T+S
            assert r['unavailable'][0]['detectedAt']==T+1450*M and r['trades'][0]['fees']==47
            p.slots[0]['snapshotAt'] = p.slots[1]['eligibleAt'] = T+1449*M
            p.items[1] = revisions(p.items[1],[(T,True,[phase(T,T+1455*M,False),phase(T+1455*M,last)])])
            alt = execute_chain(p.prepare(tmp_path/'other'))
            if bad=='oneSale4':
                assert not alt['trades'] and alt['unresolvedExposure']==1
            else:
                assert alt['trades']==r['trades'] and alt['unavailable'][0]['detectedAt']==at
        elif bad=='falseReopen':
            assert r['policyFailures'][0]['reopen'] is None
            alt['policyFailures'][0]['reopen'] = T+1455*M
        else:
            assert r['unavailable'][0]['start']==T+S and not r['claims']
            alt['unavailable'][0].update(start=at,end=at,affectedPhase='support')
    alt.update(inputId=r['inputId'],bundleId=r['bundleId'])
    alt.pop('resultId')
    alt['resultId'] = digest(alt)
    assert r!=alt and decode(*encode(alt))==alt
    monkeypatch.setattr(chain_execution._Account,'run',lambda self:pytest.fail('executor called'))
    assert validate_chain(prepared,decode(*encode(r)))
    with pytest.raises(AccountError,match='required fill|replay'):
        validate_chain(prepared,decode(*encode(alt)))


@pytest.mark.parametrize('bad',['removed','delayed','wrongTarget','spurious'])
def test_j2_fixed_origin(tmp_path,bad,monkeypatch):
    from ._moex_chain import phase,revisions
    from moex_execution import chain_execution,execute_chain
    p = _hour('sparse')
    p.request['start'] = T+60*M
    p.ds[0]['emittedAt'] = T+63*M
    full = [phase(T,T+65*M)]
    p.items[0] = revisions(p.items[0],[(T,True,full),(T+61*M,False,full),(T+62*M,True,full)])
    p.items[0]['context']['calendar']['dates'][0]['revisions'][1]['dateScope'] = None
    prepared = p.prepare(tmp_path)
    assert PreparedChain(prepared.raw).document()==prepared.document()
    r = execute_chain(prepared)
    w, = r['unavailable']
    assert (w['reason'],w['knownAt'],w['detectedAt'])==('releasedTargetContradiction',T+61*M,T+63*M)
    assert not r['fills'] and r['finalEquity'] is None
    monkeypatch.setattr(chain_execution._Account,'run',lambda self:pytest.fail('executor called'))
    assert validate_chain(prepared,decode(*encode(r)))
    if bad=='removed':
        r['unavailable'].clear()
    elif bad=='delayed':
        w['knownAt'] += 1
    elif bad=='wrongTarget':
        w['targetId'] = f'{T}:{T+S}'
    else:
        r['unavailable'].append(dict(w,reason='laterCalendarContradiction',targetId=None))
    r.pop('resultId')
    r['resultId'] = digest(r)
    with pytest.raises(AccountError,match='replay'):
        validate_chain(prepared,decode(*encode(r)))
