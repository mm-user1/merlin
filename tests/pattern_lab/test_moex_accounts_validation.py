"""Resealed corruption must fail independent admission, not merely a hash check."""
from copy import deepcopy
import pytest
from ._moex_account_helpers import prepared,canary_jobs,T,STEP,decision,market
from moex_execution import execute,validate,AccountError
from moex_execution.contracts import digest,bounded_json,prepare_document
from tools.pattern_lab.configuration_study.codec import encode,decode
from tools.pattern_lab.moex_accounts import AccountJob,run_jobs


def reseal(result):
    result['resultId']=digest({k:v for k,v in result.items() if k!='resultId'});return result


@pytest.mark.parametrize('kind',['fill','quantity','fee','price','clock','duplicate','terminalSource','identity','disposition','states','wholeTrade','prematureExit'])
def test_resealed_forgeries(tmp_path,kind):
    account=prepared(tmp_path);result=execute(account)
    if kind=='fill':result['fills'].pop(0)
    if kind=='quantity':result['fills'][0]['quantity']+=1
    if kind=='fee':result['fills'][0]['fee']+=1
    if kind=='price':result['fills'][0]['price']+=1
    if kind=='clock':result['fills'][0]['time']+=1
    if kind=='duplicate':result['fills'].append(deepcopy(result['fills'][-1]))
    if kind=='terminalSource':result['fills'][-1]['markSource']+=60000
    if kind=='identity':result['inputId']='0'*64
    if kind=='disposition':result['dispositions']=[]
    if kind=='states':result['states']=[result['states'][0]]
    if kind=='wholeTrade':
        # All money balances and hashes are self-consistent. The input still
        # requires the omitted entry; checking just the saved ledger would miss it.
        result['fills']=[];result['trades']=[];result['states']=[result['states'][0]]
        result['dispositions'][0].update(status='cancelled',reason='periodEnd',actionAt=T+5*STEP)
        result['cancellations']=[dict(id='signal',time=T+5*STEP,reason='periodEnd')]
        facts=dict(balance=10000000,equity=10000000,fees=0,trades=0,maxExposure=0,minimumHeadroom=10000000,drawdown=[0,1],returnFraction=[0,10000000])
        result['diagnostic']=facts;result['performance']=facts
    if kind=='prematureExit':result['fills'][-1].update(time=T+3*STEP,phase='open',synthetic=False,bucket=T+3*STEP,reasons=['holdingLimit'],markSource=T+3*STEP)
    with pytest.raises(AccountError):validate(account,reseal(result))


@pytest.mark.parametrize('case',[2,3])
def test_resealed_fake_completion_cannot_erase_failure_or_gap(tmp_path,case):
    job=canary_jobs(tmp_path)[case];r=execute(job.prepared)
    r.update(completed=True,economicFailure=False,unavailable=[],breaches=[],unresolvedExposure=0,performance=deepcopy(r['diagnostic']))
    with pytest.raises(AccountError):validate(job.prepared,reseal(r))


def test_codec_corruption_and_executor_independence(tmp_path,monkeypatch):
    import moex_execution.execution as execution
    account=prepared(tmp_path);r=execute(account)
    monkeypatch.setattr(execution,'execute',lambda _:(_ for _ in ()).throw(AssertionError('validator called executor')))
    assert validate(account,r)
    packed,meta=encode(r);damaged=bytearray(packed);damaged[len(damaged)//2]^=1
    with pytest.raises(Exception):decode(bytes(damaged),meta)


@pytest.mark.parametrize('workers',[1,2])
def test_same_pretransport_limit(tmp_path,workers,monkeypatch):
    from tools.pattern_lab.study.workers import SpawnJobPool
    called=[];original=SpawnJobPool.submit
    def submit(self,*args):called.append(True);return original(self,*args)
    monkeypatch.setattr(SpawnJobPool,'submit',submit)
    job=AccountJob(prepared(tmp_path))
    with pytest.raises(AccountError,match='byte limit'):run_jobs([job],workers=workers,limit=100)
    assert not called


def test_streamed_size_limit_and_nonempty_sources(tmp_path):
    with pytest.raises(AccountError,match='byte limit'):bounded_json(['a'*1024]*9000)
    doc=prepared(tmp_path).document();doc['sources']={}
    with pytest.raises(AccountError,match='inventory'):prepare_document(doc)


def test_programmer_errors_are_visible(tmp_path,monkeypatch):
    import tools.pattern_lab.moex_accounts.job as module
    job=AccountJob(prepared(tmp_path))
    def broken(_):raise RuntimeError('deliberate unexpected error')
    monkeypatch.setattr(module,'execute',broken)
    with pytest.raises(RuntimeError,match='unexpected'):module.run_account_job(job)
