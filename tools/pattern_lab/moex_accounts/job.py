"""Same admitted job under direct execution or the existing two-credit spawn pool."""
from dataclasses import dataclass
from moex_execution import PreparedAccount,execute,validate
from moex_execution.contracts import require,bounded_json,MAX_BYTES


@dataclass(frozen=True)
class AccountJob:
    prepared: PreparedAccount

    def admit(self,limit=MAX_BYTES):
        require(type(limit) is int and 0<limit<=MAX_BYTES,'bounded transport limit')
        require(type(self.prepared) is PreparedAccount,'actual PreparedAccount required')
        require(len(self.prepared.raw)<=limit,'job byte limit before transport')
        return self.prepared.document()['inputId']


def run_account_job(job):
    require(type(job) is AccountJob,'actual MOEX AccountJob required');job.admit()
    result=execute(job.prepared);validate(job.prepared,result);bounded_json(result)
    return result


def run_jobs(jobs,*,workers=1,limit=MAX_BYTES):
    """Lazy input, at most two submitted/running/undrained jobs; canonical result order."""
    require(type(workers) is int and workers in (1,2),'one or two MOEX workers required')
    from ..study.workers import SpawnJobPool,WorkerSettings,single_threaded_children
    output=[];seen=set();iterator=iter(jobs)
    if workers==1:
        for job in iterator:
            key=job.admit(limit);require(key not in seen,'duplicate input job');seen.add(key)
            result=run_account_job(job);bounded_json(result,limit);output.append(result)
    else:
        with single_threaded_children():
            pool=SpawnJobPool(2,WorkerSettings(extensions=(),required=(),frozen=()))
            complete=False
            try:
                pool.start();pending=0;exhausted=False
                while pending or not exhausted:
                    while pending<2 and not exhausted:
                        job=next(iterator,None)
                        if job is None:exhausted=True;break
                        key=job.admit(limit);require(key not in seen,'duplicate input job');seen.add(key)
                        pool.submit(key,job);pending+=1
                    if pending:
                        kind,key,result=pool.take(timeout=120);pending-=1
                        require(kind=='result','MOEX worker failed: '+str(result))
                        require(result['inputId']==key,'worker result identity');bounded_json(result,limit);output.append(result)
                complete=True
            finally:pool.shutdown(abort=not complete)
    return sorted(output,key=lambda r:r['inputId'])
