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
