"""Tiny explicit account scenarios, all built through real publication/preparation."""
from copy import deepcopy
from ._moex_helpers import T,H,STEP,source,phase,published,revisions
from tools.pattern_lab.moex_accounts import prepare
from data_provider.moex_data import POSITIVE_PRICES, POSITIVE


def market(prices=None, **kwargs):
    values=prices or [(101,102,100,101)]*5
    item=source(family='MXI',secId='MMH0',count=len(values),**kwargs)
    # These financial fixtures explicitly assume positive endpoints at 0 and 4.
    # Two contracts make that support possible, preserving the original clocks.
    item['rows']['volumeContracts']=item['rows']['volumeContracts'].clip(lower=2)
    item['rows']['lastPositiveMinuteOffset']=item['rows']['lastObservedMinuteOffset'].astype(object)
    for index,price in enumerate(values):
        item['rows'].loc[index,['open','high','low','close']]=price
        item['rows'].loc[index,list(POSITIVE_PRICES)]=[float(v) for v in price]
    return item


def minute_market(recipes):
    """Explicit synthetic minutes: (minute, open, high, low, close, contracts)."""
    from decimal import Decimal
    from data_provider.moex_collect import convert
    item=source(family='MXI',secId='MMH0',count=0)
    minutes=[(T+m*60000,*(Decimal(str(v)) for v in prices),volume) for m,*prices,volume in recipes]
    item['rows']=convert(iter(minutes),item['context']['calendar'],item['card'],T,T+H,(T,T+H),T+2*H)[0]
    return item


def leading_zero_account(tmp_path):
    item=minute_market([(0,101,102,100,101,1),(5,101,101,101,101,0),(7,120,120,120,120,1)])
    return prepared(tmp_path,item=item,end=T+2*STEP)


def policy(**changes):
    result=dict(capital='100000',reserve='10000',risk=dict(numerator=2,denominator=100),tick='.05',multiplier='10',
        supportedUntil=T+60*24*H,attribution='explicit synthetic pre-expiry scenario',unsupportedExecutionIntervals=[],
        rules=[dict(effectiveAt=T,knownAt=T,longInitial='12000',shortInitial='12000',longMaintenance='9000',shortMaintenance='9000',fee='2',attribution='synthetic hand ledger',kind='scenario')])
    result.update(deepcopy(changes));return result


def decision(direction=1, **changes):
    value=dict(id='signal',targetId=f'{T}:{T+STEP}',originalRelease=T+STEP,emittedAt=T+STEP,direction=direction,
        bandLow='100',bandHigh='102',stop='95' if direction==1 else '107',target='120' if direction==1 else '82',maxHoldingMs=H,formula='explicit synthetic decision')
    value.update(changes);return value


def prepared(tmp_path, *, item=None, decisions=None, scenario=None,start=T+STEP,end=T+5*STEP):
    root,key=published(tmp_path/'pack',item or market())
    return prepare(root,key,start=start,end=end,warmupStart=T,policy=scenario or policy(),decisions=[decision()] if decisions is None else decisions)


def canary_jobs(tmp_path):
    from tools.pattern_lab.moex_accounts import AccountJob
    long=market([(101,102,100,101),(101,121,100,120),(120,121,119,120),(120,121,119,120),(120,121,119,120)])
    short=market([(101,102,100,101),(101,102,81,82),(82,83,81,82),(82,83,81,82),(82,83,81,82)])
    failure=market([(1000,1001,999,1000),(1000,1001,789,790),(1,2,1,1),(1,2,1,1),(1,2,1,1)])
    p=policy(risk=dict(numerator=40,denominator=100));p['rules'][0].update(longInitial='8000',shortInitial='8000',longMaintenance='7000',shortMaintenance='7000')
    unavailable=market();unavailable['context']['coverage']=[dict(start=T,end=T+2*STEP,state='covered',reason='declared'),dict(start=T+2*STEP,end=T+4*H,state='unknown',reason='synthetic gap')]
    return [AccountJob(prepared(tmp_path/'long',item=long)),AccountJob(prepared(tmp_path/'short',item=short,decisions=[decision(-1)])),
        AccountJob(prepared(tmp_path/'failed',item=failure,scenario=p,decisions=[decision(bandLow='999',bandHigh='1000',stop='700',target='1200')])),
        AccountJob(prepared(tmp_path/'unavailable',item=unavailable)),AccountJob(post_fee_account(tmp_path/'postfee'))]


def post_fee_account(tmp_path):
    p=policy(capital='1014',reserve='0',risk=dict(numerator=1,denominator=1))
    p['rules'][0].update(longInitial='1000',longMaintenance='0')
    p['rules'].append({**p['rules'][0],'effectiveAt':T+2*STEP,'fee':'30'})
    return prepared(tmp_path,item=market([(100,101,99,100)]*2+[(1,2,1,1)]*3),scenario=p,
        decisions=[decision(bandLow='100',bandHigh='100',stop='50',target='200')])


def reseal(result):
    from moex_execution.contracts import digest
    result['resultId']=digest({k:v for k,v in result.items() if k!='resultId'})
    return result


def routes(account,result):
    from tools.pattern_lab.moex_accounts import AccountJob, run_jobs
    from tools.pattern_lab.configuration_study.codec import encode, decode
    from moex_execution import validate
    for workers in (1,2):assert run_jobs([AccountJob(account)],workers=workers)==[result]
    packed,metadata=encode(result)
    decoded=decode(packed,metadata)
    assert decoded==result and validate(account,decoded)


def checked(account):
    from moex_execution import execute, validate
    result=execute(account)
    assert validate(account,result)
    return result
