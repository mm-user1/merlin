"""Constructed Si candles and decisions. No inferred historical trading."""
from data_provider.moex_manifest import dated_id, STEP
from data_provider.moex_publication import publish_pack
from . import prepare_chain, ChainAccountJob, run_jobs


def scenario():
    t = 1577836800000
    end = t+6*STEP
    policy = dict(capital=10000,reserve=0,risk=dict(numerator=1,denominator=1))
    bundle = dict(schema='moex.fixed-rub.v1',family='Si',priorSnapshotAt=None,slots=[],rules=[],
                  expiries=[],amendments=[],selections=[])
    records, decisions = [], []
    for i,(sec,base) in enumerate((('SiH0',100),('SiM0',1000),('SiU0',1000))):
        maturity = ('2020-03-19','2020-06-18','2020-09-17')[i]
        card = dict(venue='MOEX',engine='futures',market='forts',board='RFUD',secId=sec,
                    family='Si',listing='2019-01-01',maturity=maturity,units=dict(price='RUBPer1000USD',volume='contracts'),
                    financial=dict(availability='unavailable',references=[]),
                    dateEvidence=[dict(kind=k,value=v,precision='date',source='synthetic')
                                  for k,v in (('listing','2019-01-01'),('maturity',maturity))])
        sid = dated_id(card)
        a = t+2*i*STEP
        snap = a+2*STEP
        bundle['slots'].append(dict(seriesId=sid,secId=sec,listing=card['listing'],maturity=maturity,
            eligibleAt=t,lastTradeEnd=snap,snapshotAt=snap,knownAt=t,tick='1',multiplier=1,tickValue=100,
            authority='scenario',refs=[],warmupStart=t,support='present',readiness=[],restrictions=[]))
        zero = dict(fixed=0,rateNumerator=0,rateDenominator=1,aggregation='perOrder')
        bundle['rules'].append(dict(id=sec,seriesId=sid,effectiveAt=t,knownAt=t,
            longInitial=8000,shortInitial=8000,longMaintenance=5000,shortMaintenance=5000,
            maxMarkAgeMs=86400000,entry=zero.copy(),ordinary=zero.copy(),liquidation=zero.copy(),
            synthetic=zero.copy(),expiry=zero.copy(),attribution='explicit synthetic costs and margin'))
        bundle['expiries'].append(dict(seriesId=sid,finalToken=str(110 if i == 0 else base),
            observedAt=snap,usableAt=snap,completionAt=snap,priceAuthority='scenario',useAuthority='scenario',
            completionAuthority='scenario',priceRefs=[],completionRefs=[]))
        decisions.append(dict(id=sec,instrumentId=sid,targetId=f'{a}:{a+STEP}',originalRelease=a+STEP,
            emittedAt=a+STEP,direction=1,bandLow=str(base),bandHigh=str(base),stop=str(base-50),
            target=str(base+50),maxHoldingMs=86400000,formula='explicit synthetic release'))
        revision = dict(revisionId='r0',supersedes=None,knownAt=None,complete=True,sourceRefs=['scenario'],
            dateScope=dict(start=t,end=end,sourceRefs=['scenario']),
            components=[dict(start=t,end=end,eligible=True,reason='continuous')])
        context = dict(calendar=dict(mode='reconstructedZeroLatency',
                       dates=[dict(tradingDate='2020-01-01',revisions=[revision])]),
                       coverage=[dict(start=t,end=end,state='covered',reason='declared')],
                       assurance=dict(kind='syntheticDeclared',provider='fixture',requestStart=t,requestEnd=end,
                           overlapChecked=True,tailChecked=True,omissionAssumption='All eligible synthetic rows supplied.',
                           sourceRefs=['scenario']))
        rows = [dict(timestamp=u,end=u+STEP,open=base,high=base,low=base,close=base,volumeContracts=2,
                     firstObservedMinuteOffset=0,lastObservedMinuteOffset=4,tradingDate='2020-01-01',blockStart=t,
                     positiveVolumeOpen=base,positiveVolumeHigh=base,positiveVolumeLow=base,positiveVolumeClose=base,
                     firstPositiveMinuteOffset=0,lastPositiveMinuteOffset=4) for u in range(t,end,STEP)]
        records.append(dict(card=card,context=context,rows=rows))
    return records,dict(start=t,end=end,timeframeMinutes=5,policy=policy,bundle=bundle,decisions=decisions,evidence={})


def run_chain_example(root, *, workers=1):
    records, request = scenario()
    publish_pack(root,records,provenance=['constructed three-contract example'])
    return run_jobs([ChainAccountJob(prepare_chain(root,**request))],workers=workers)[0]
