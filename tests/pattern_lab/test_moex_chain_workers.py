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
