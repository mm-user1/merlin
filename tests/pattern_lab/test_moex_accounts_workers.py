"""Published fixture through causal preparation, real spawn, codec and validation."""
from ._moex_account_helpers import canary_jobs
from tools.pattern_lab.moex_accounts import run_jobs
from tools.pattern_lab.configuration_study.codec import encode,decode
from moex_execution import validate


def test_shared_path_canary(tmp_path,monkeypatch):
    from tools.pattern_lab.study.workers import SpawnJobPool
    submit,take,shutdown=SpawnJobPool.submit,SpawnJobPool.take,SpawnJobPool.shutdown
    outstanding=0;peak=0;observations=[]
    def checked_submit(self,*args):
        nonlocal outstanding,peak
        outstanding+=1;peak=max(peak,outstanding);assert outstanding<=2
        return submit(self,*args)
    def checked_take(self,**kwargs):
        nonlocal outstanding
        result=take(self,**kwargs);outstanding-=1;return result
    def checked_shutdown(self,**kwargs):
        observations.extend(self.thread_evidence)
        result=shutdown(self,**kwargs)
        assert all(not worker.is_alive() for worker in self._workers)
        return result
    monkeypatch.setattr(SpawnJobPool,'submit',checked_submit);monkeypatch.setattr(SpawnJobPool,'take',checked_take);monkeypatch.setattr(SpawnJobPool,'shutdown',checked_shutdown)
    jobs=canary_jobs(tmp_path)
    direct=run_jobs(jobs,workers=1,limit=1024**2)
    spawned=run_jobs(iter(reversed(jobs)),workers=2,limit=1024**2)
    assert direct==spawned
    assert peak==2 and outstanding==0 and len(observations)==2
    assert all(o['pyarrow']==dict(cpu_count=1,io_thread_count=1) and set(o['environment'].values())=={'1'} for o in observations)
    by_id={j.admit():j.prepared for j in jobs}
    for result in direct:
        packed,metadata=encode(result)
        restored=decode(packed,metadata)
        assert restored==result and validate(by_id[result['inputId']],restored)
    results={r['inputId']:r for r in direct}
    for job in jobs[:2]:
        r=results[job.admit()]
        assert r['completed'] and r['diagnostic']['equity']==10130200
        assert r['diagnostic']['fees']==2800 and r['trades'][0]['gross']==133000
        assert (r['dispositions'][0]['qRisk'],r['dispositions'][0]['qFunds'])==(27,7)
    r=results[jobs[2].admit()]
    assert r['economicFailure'] and r['diagnostic']['equity']==-993400
    assert r['fills'][-1]['reasons']==['stopGap','liquidation'] and r['diagnostic']['fees']==4400
    r=results[jobs[3].admit()]
    assert r['unavailable'] and not r['completed'] and r['unresolvedExposure']==7
    r=results[jobs[4].admit()]
    assert r['economicFailure'] and r['diagnostic']['equity']==-800 and r['fills'][-1]['reasons']==['stopGap']


def test_documented_offline_example(tmp_path):
    from tools.pattern_lab.moex_accounts.example import run_example
    result=run_example(tmp_path/'example')
    assert result['completed'] and result['diagnostic']['equity']==10130200
