"""Small explicit MOEX fixtures; no market downloads or ignored evidence dependency."""
from copy import deepcopy

import pandas as pd
from tools import pattern_lab  # canonical shared-provider bootstrap
from data_provider.moex_manifest import STEP, UNITS, dated_id
from data_provider.moex_publication import publish_pack
from data_provider.moex_data import POSITIVE_PRICES, POSITIVE_OFFSETS

T = 1_577_836_800_000  # 2020-01-01 UTC
H = 3_600_000


def phase(start=T, end=T+4*H, eligible=True, reason="continuous"):
    return dict(start=start, end=end, eligible=eligible, reason=reason)


def source(*, family="Si", secId="SiH0", spans=None, stamp=None, count=48, scope=(T,T+4*H), complete=True):
    spans = spans or [phase()]
    anchors = {}
    previous_end, anchor = None, None
    for p in spans:
        if p['eligible']:
            anchor = anchor if previous_end == p['start'] else p['start']
            anchors[p['start']] = anchor
            previous_end = p['end']
        else:
            previous_end = None
    card = dict(venue="MOEX", engine="futures", market="forts", board="RFUD", secId=secId,
                family=family, listing="2019-01-01", maturity="2020-03-19",
                dateEvidence=[dict(kind=k,value=v,precision="date",source="synthetic") for k,v in (("listing","2019-01-01"),("maturity","2020-03-19"))],
                units=dict(price=UNITS[family],volume="contracts"), financial=dict(availability="unavailable",references=[]))
    stamps = list(range(T, T+count*STEP, STEP)) if stamp is None else stamp
    rows = pd.DataFrame([dict(timestamp=t,end=t+STEP,open=10.+i,high=12.+i,low=9.+i,close=11.+i,
                              volumeContracts=i+1,firstObservedMinuteOffset=0,lastObservedMinuteOffset=4,
                              tradingDate="2020-01-01",blockStart=next((anchors[p["start"]] for p in spans if p["eligible"] and p["start"] < t+STEP <= p["end"]), spans[0]["start"]))
                         for i,t in enumerate(stamps)], columns=("timestamp","end","open","high","low","close","volumeContracts","firstObservedMinuteOffset","lastObservedMinuteOffset","tradingDate","blockStart"))
    # Explicit synthetic support: row zero has one positive minute at offset 0;
    # later rows have positive endpoints. Observation-only quotes may end at 4.
    for original, positive in zip(('open','high','low','close'), POSITIVE_PRICES):
        rows[positive] = pd.Series(rows[original].tolist(), dtype=object)
    rows[POSITIVE_OFFSETS[0]] = pd.Series([0]*len(rows), dtype=object)
    rows[POSITIVE_OFFSETS[1]] = pd.Series([0 if i == 0 else 4 for i in range(len(rows))], dtype=object)
    context = dict(calendar=dict(mode="reconstructedZeroLatency", dates=[dict(tradingDate="2020-01-01",revisions=[
        dict(revisionId="r0",supersedes=None,knownAt=None,complete=complete,components=spans,sourceRefs=["synthetic"],
             dateScope=None if scope is None else dict(start=scope[0],end=scope[1],sourceRefs=["explicit synthetic date scenario"]))])]),
        coverage=[dict(start=spans[0]["start"],end=spans[-1]["end"],state="covered",reason="declared")],
        assurance=dict(kind="syntheticDeclared",provider="fixture",requestStart=spans[0]["start"],requestEnd=spans[-1]["end"],
                       overlapChecked=True,tailChecked=True,omissionAssumption="All synthetic eligible observations are declared.",sourceRefs=["synthetic"]))
    return dict(card=card,context=context,rows=rows)


def published(root, item=None):
    item = source() if item is None else item
    publish_pack(root, [item], provenance=["synthetic"])
    return root, dated_id(item["card"])


def revisions(item, definitions):
    result = deepcopy(item)
    result["context"]["calendar"]["mode"] = "evidencedAnnouncements"
    result["context"]["calendar"]["dates"][0]["revisions"] = [dict(revisionId=f"r{i}",supersedes=f"r{i-1}" if i else None,
        knownAt=clock, complete=complete, components=spans, sourceRefs=["notice"],
        dateScope=deepcopy(item['context']['calendar']['dates'][0]['revisions'][0]['dateScope'])) for i,(clock,complete,spans) in enumerate(definitions)]
    return result
