"""Same admitted job under direct execution or the existing two-credit spawn pool."""
from dataclasses import dataclass
from moex_execution import PreparedAccount,execute,validate
from moex_execution.contracts import require,bounded_json,MAX_BYTES


@dataclass(frozen=True)
class AccountJob:
    prepared: PreparedAccount

    def admit(self,limit=MAX_BYTES):
        return admit_job(self,limit)[1]


def admit_job(job,limit=MAX_BYTES):
    """Check concrete ownership before calling methods or exposing pickle hooks."""
    require(type(limit) is int and 0<limit<=MAX_BYTES,'bounded transport limit')
    require(type(job) is AccountJob,'actual MOEX AccountJob required')
    prepared=getattr(job,'prepared',None)
    require(type(prepared) is PreparedAccount,'actual PreparedAccount required')
    raw=getattr(prepared,'raw',None)
    require(type(raw) is bytes and len(raw)<=limit,'job byte limit before transport')
    owned=PreparedAccount(raw)
    return AccountJob(owned),owned.document()['inputId']


def run_account_job(job):
    job,_=admit_job(job)
    result=execute(job.prepared);validate(job.prepared,result);bounded_json(result)
    return result


def run_jobs(jobs,*,workers=1,limit=MAX_BYTES):
    """Lazy input, at most two submitted/running/undrained jobs; canonical result order."""
    require(type(workers) is int and workers in (1,2),'one or two MOEX workers required')
    from ..study.workers import SpawnJobPool,WorkerSettings,single_threaded_children
    require(type(limit) is int and 0<limit<=MAX_BYTES,'bounded transport limit')
    output=[];iterator=iter(jobs);sequence=0
    if workers==1:
        for job in iterator:
            job,key=admit_job(job,limit)
            result=run_account_job(job);bounded_json(result,limit);output.append((key,sequence,result));sequence+=1
    else:
        with single_threaded_children():
            pool=SpawnJobPool(2,WorkerSettings(extensions=(),required=(),frozen=()))
            complete=False
            try:
                pool.start();pending=0;exhausted=False;submitted={}
                while pending or not exhausted:
                    while pending<2 and not exhausted:
                        try:job=next(iterator)
                        except StopIteration:exhausted=True;break
                        job,key=admit_job(job,limit)
                        token=str(sequence);submitted[token]=(key,sequence);sequence+=1
                        pool.submit(token,job);pending+=1
                    if pending:
                        kind,key,result=pool.take(timeout=120);pending-=1
                        require(kind=='result','MOEX worker failed: '+str(result))
                        identity,index=submitted.pop(key)
                        require(result['inputId']==identity,'worker result identity');bounded_json(result,limit);output.append((identity,index,result))
                complete=True
            finally:pool.shutdown(abort=not complete)
    return [result for _,_,result in sorted(output,key=lambda r:r[:2])]
