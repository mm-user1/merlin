from hashlib import sha256
import pytest
from ._moex_chain import Case
from ._moex_account_helpers import leading_zero_account
from tools.pattern_lab.moex_accounts import AccountJob,ChainAccountJob,run_jobs
from tools.pattern_lab.moex_accounts.chain_example import run_chain_example
from tools.pattern_lab.configuration_study.codec import encode,decode
from tools.pattern_lab.study.workers import SpawnJobPool
from moex_execution import AccountError,PreparedChain,validate_chain
from moex_execution.contracts import bounded_json


def test_mixed_and_compact(tmp_path):
    p = Case(2)
    first = p.prepare(tmp_path)
    p.request['evidence'] = {sha256(b'extra').hexdigest():b'extra'}
    second = p.prepare(tmp_path)
    jobs = [ChainAccountJob(first),AccountJob(leading_zero_account(tmp_path/'old')),ChainAccountJob(second)]
    direct = run_jobs(jobs)
    spawned = run_jobs(iter(jobs),workers=2)
    assert bounded_json(direct) == bounded_json(spawned)
    chains = [r for r in direct if 'bundleId' in r]
    assert len(chains) == 2 and chains[0]['inputId'] == chains[1]['inputId']
    assert chains[0]['bundleId'] != chains[1]['bundleId']
    for prepared,r in zip((first,second),chains):
        packed = encode(r)
        assert encode(decode(*packed)) == packed
        assert validate_chain(prepared,decode(*packed))
    assert run_chain_example(tmp_path/'example',workers=2)['finalEquity'] == 11000


@pytest.mark.parametrize('workers',[1,2])
def test_pre_pickle_refusal(tmp_path,workers):
    p = Case().prepare(tmp_path)
    touched = []
    class Spoof:
        __module__ = ChainAccountJob.__module__
        def admit(self,*args):
            touched.append('admit')
        def __reduce__(self):
            touched.append('pickle')
        def document(self):
            touched.append('document')
    class Derived(ChainAccountJob):
        pass
    class Wrapped(PreparedChain):
        pass
    for bad in (Spoof(),Derived(p),AccountJob(p),ChainAccountJob(Spoof()),ChainAccountJob(Wrapped(p.raw))):
        with pytest.raises(AccountError):
            run_jobs([bad],workers=workers)
    assert not touched


def test_substitution_teardown(tmp_path,monkeypatch):
    p = Case()
    j = ChainAccountJob(p.prepare(tmp_path))
    p.request['evidence'] = {sha256(b'x').hexdigest():b'x'}
    other = run_jobs([ChainAccountJob(p.prepare(tmp_path))])[0]
    take,shutdown = SpawnJobPool.take,SpawnJobPool.shutdown
    aborted = []
    def substitute(pool,**kw):
        kind,key,_ = take(pool,**kw)
        return kind,key,other
    def close(pool,*,abort):
        aborted.append(abort)
        return shutdown(pool,abort=abort)
    monkeypatch.setattr(SpawnJobPool,'take',substitute)
    monkeypatch.setattr(SpawnJobPool,'shutdown',close)
    with pytest.raises(AccountError,match='binding'):
        run_jobs([j],workers=2)
    assert aborted == [True]


def test_f34_mixed_jobs(tmp_path):
    from ._moex_chain import T,S,M
    jobs = [AccountJob(leading_zero_account(tmp_path/'old'))]
    for extra in (False,True):
        for delay in (1,120000,600000):
            p = Case()
            p.extend()
            p.items[0]['context']['coverage'][0]['end'] = T+2*S
            p.notice('rule',T+2*S+delay,T,p.rules[0]['id'])
            if extra:
                p.ds.append(dict(p.ds[0],id='later',targetId=f'{T+S}:{T+2*S}',originalRelease=T+2*S,emittedAt=T+11*M))
            jobs.append(ChainAccountJob(p.prepare(tmp_path/'gap')))
    p = Case(2)
    p.ds.pop()
    p.change(T+2*S,maxMarkAgeMs=M)
    p.slots[1].update(eligibleAt=T+12*M,support='missingWarmup')
    p.x[0].update(usableAt=T+4*S,completionAt=T+4*S)
    jobs.append(ChainAccountJob(p.prepare(tmp_path/'hold')))
    p = Case()
    jobs.append(ChainAccountJob(p.prepare(tmp_path/'good')))
    p.request['evidence'] = {sha256(b'extra').hexdigest():b'extra'}
    jobs.append(ChainAccountJob(p.prepare(tmp_path/'good')))
    direct = run_jobs(jobs,workers=1)
    spawned = run_jobs(iter(jobs),workers=2)
    assert bounded_json(direct)==bounded_json(spawned)
    assert [r['inputId'] for r in direct]==sorted(j.prepared.document()['inputId'] for j in jobs)
    assert [r['bundleId'] for r in direct if r.get('bundleId') and r['completed']]==[j.admit()[1] for j in jobs[-2:]]
    bad = [r for r in direct if not r['completed']]
    assert len(bad)==7 and all(r['finalEquity'] is None for r in bad)
    assert sorted(r['unavailable'][-1]['detectedAt'] for r in bad if r['unresolvedExposure'])==sorted(
        [T+2*S+d for d in (1,120000,600000)]*2)
    assert [r['states'][-1]['balance'] for r in bad if r['claims']]==[11000]


def test_h123_mixed_jobs(tmp_path):
    from ._moex_chain import break_case,phase,revisions,T,S,M
    jobs = [AccountJob(leading_zero_account(tmp_path/'v4'))]
    for mode in ('halt','whole','sale','endpoint'):
        p = Case(2) if mode=='halt' else break_case(20)
        p.rules[0]['expiry']['fixed'] = 275
        if mode=='halt':
            p.ds.pop()
            p.slots[1]['restrictions'] = [dict(start=T+2*S,end=T+11*M,knownAt=T+2*S,reason='halt',sourceRefs=['local'])]
        elif mode=='whole':
            p.request['end'] = T+3*S
            p.items[1] = revisions(p.items[1],[(T,True,[phase(T,T+3*S),phase(T+3*S,T+1455*M,False),
                                              phase(T+1455*M,T+2880*M)])])
        else:
            p.request['end'] = T+1460*M
            p.slots[0]['snapshotAt'] = p.slots[1]['eligibleAt'] = p.x[0]['completionAt'] = T+1450*M
            p.rules[0]['maxMarkAgeMs'] = p.ds[0]['maxHoldingMs'] = 2*86400000
            p.rules[0]['ordinary']['fixed'] = 47
            p.notice('roster',T+6*M,T+6*M)
            p.bundle['amendments'][0]['seriesId'] = p.slots[1]['seriesId']
            if mode=='endpoint':
                p.rows.pop(2)
            p.items[1] = revisions(p.items[1],[(T,True,[phase(T,T+1455*M,False),phase(T+1455*M,T+2880*M)])])
        jobs.append(ChainAccountJob(p.prepare(tmp_path/mode)))
    direct = run_jobs(jobs,workers=1)
    assert bounded_json(direct)==bounded_json(run_jobs(iter(jobs),workers=2))
    assert [r['inputId'] for r in direct]==sorted(j.prepared.document()['inputId'] for j in jobs)
    by_id = {r['inputId']:r for r in direct}
    halt,whole,sale,endpoint = [by_id[j.prepared.document()['inputId']] for j in jobs[1:]]
    assert halt['states'][-1]['balance']==whole['finalEquity']==10725 and whole['completed']
    assert halt['finalEquity'] is None and sale['diagnostic']['balance']==9953
    assert sale['supportedThrough']==T+1450*M and endpoint['supportedThrough']==T+6*M


def test_j12_mixed_workers(tmp_path):
    from ._moex_chain import T,S,M,phase,revisions
    jobs = [AccountJob(leading_zero_account(tmp_path/'v4'))]
    for dispute in (False,True):
        p = Case(3)
        del p.ds[1:]
        p.change(T+2*S,maxMarkAgeMs=M)
        p.rules[1]['expiry']['fixed'] = 275
        p.x[0].update(usableAt=T+6*S,completionAt=T+6*S)
        p.x.pop()
        end = T+2000*M
        p.slots[2].update(eligibleAt=T+4*S,lastTradeEnd=end,snapshotAt=end)
        p.items[2]['rows'] = []
        ctx = p.items[2]['context']
        ctx['coverage'][0]['end'] = ctx['assurance']['requestEnd'] = end
        ctx['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = end
        p.items[2] = revisions(p.items[2],[(T,True,[phase(T,T+4*S),phase(T+4*S,end,False)])])
        if dispute:
            p.notice('roster',T+14*M,T+14*M)
            p.bundle['amendments'][0]['seriesId'] = p.slots[2]['seriesId']
        jobs.append(ChainAccountJob(p.prepare(tmp_path/str(dispute))))
    p = Case()
    p.extend(15)
    p.request.update(timeframeMinutes=60,start=T+65*M)
    p.ds[0].update(targetId=f'{T+S}:{T+65*M}',originalRelease=T+65*M,emittedAt=T+70*M)
    p.rows[:] = [dict(p.rows[0],timestamp=a,end=a+S,blockStart=T+S) for a in (T+S,T+70*M)]
    ctx = p.items[0]['context']
    ctx['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = T+75*M
    ctx['coverage'][0]['end'] = ctx['assurance']['requestEnd'] = T+75*M
    p.items[0] = revisions(p.items[0],[(T,True,[phase(T,T+S,False),phase(T+S,T+75*M)])])
    jobs.append(ChainAccountJob(p.prepare(tmp_path/'hour')))
    direct = run_jobs(jobs,workers=1)
    assert bounded_json(direct)==bounded_json(run_jobs(iter(jobs),workers=2))
    ids = [j.prepared.document()['inputId'] for j in jobs]
    assert [r['inputId'] for r in direct]==sorted(ids)
    ok,failed,hour = [direct[sorted(ids).index(i)] for i in ids[1:]]
    assert ok['finalEquity']==10725 and failed['finalEquity'] is None
    assert failed['unavailable'][-1]['detectedAt']==T+3*S and hour['finalEquity']==11000
