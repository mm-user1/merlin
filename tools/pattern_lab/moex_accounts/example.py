"""One tiny published synthetic account; all numbers are illustrative scenarios."""
from pathlib import Path
import pandas as pd
from data_provider.moex_manifest import dated_id
from data_provider.moex_publication import publish_pack
from . import prepare,AccountJob,run_jobs
from moex_execution.contracts import require


def run_example(root, *, workers=1):
    """Publish into a new explicit directory, return the compact-friendly result."""
    root=Path(root)
    require(not root.exists(),'offline example requires a new task-owned directory')
    t=1577836800000;step=300000;end=t+3*step
    card=dict(venue='MOEX',engine='futures',market='forts',board='RFUD',secId='MMH0',family='MXI',listing='2019-01-01',maturity='2020-03-19',
        dateEvidence=[dict(kind=k,value=v,precision='date',source='synthetic') for k,v in (('listing','2019-01-01'),('maturity','2020-03-19'))],
        units=dict(price='indexPoints',volume='contracts'),financial=dict(availability='unavailable',references=[]))
    context=dict(calendar=dict(mode='reconstructedZeroLatency',dates=[dict(tradingDate='2020-01-01',revisions=[dict(revisionId='example',supersedes=None,knownAt=None,complete=True,
        components=[dict(start=t,end=end,eligible=True,reason='continuous synthetic session')],sourceRefs=['synthetic'],dateScope=dict(start=t,end=end,sourceRefs=['synthetic']))])]),
        coverage=[dict(start=t,end=end,state='covered',reason='declared')],assurance=dict(kind='syntheticDeclared',provider='fixture',requestStart=t,requestEnd=end,
        overlapChecked=True,tailChecked=True,omissionAssumption='All eligible synthetic observations are declared.',sourceRefs=['synthetic']))
    # Synthetic positive endpoint minutes; two contracts support offsets 0/4.
    rows=pd.DataFrame([dict(timestamp=t+i*step,end=t+(i+1)*step,open=101.,high=121. if i==1 else 102.,low=100.,close=101.,volumeContracts=2,
        firstObservedMinuteOffset=0,lastObservedMinuteOffset=4,tradingDate='2020-01-01',blockStart=t,
        positiveVolumeOpen=101.,positiveVolumeHigh=121. if i==1 else 102.,positiveVolumeLow=100.,positiveVolumeClose=101.,
        firstPositiveMinuteOffset=0,lastPositiveMinuteOffset=4) for i in range(3)])
    publish_pack(root,[dict(card=card,context=context,rows=rows)],provenance=['synthetic offline account example'])
    policy=dict(capital='100000',reserve='10000',risk=dict(numerator=2,denominator=100),tick='.05',multiplier='10',supportedUntil=t+86400000,
        attribution='explicit synthetic pre-expiry scenario',unsupportedExecutionIntervals=[],rules=[dict(effectiveAt=t,knownAt=t,longInitial='12000',shortInitial='12000',
        longMaintenance='9000',shortMaintenance='9000',fee='2',attribution='synthetic hand ledger',kind='scenario')])
    decisions=[dict(id='example',targetId=f'{t}:{t+step}',originalRelease=t+step,emittedAt=t+step,direction=1,bandLow='100',bandHigh='102',stop='95',target='120',maxHoldingMs=3600000,formula='explicit synthetic release')]
    account=prepare(root,dated_id(card),start=t+step,end=end,warmupStart=t,policy=policy,decisions=decisions)
    return run_jobs([AccountJob(account)],workers=workers,limit=1024**2)[0]
