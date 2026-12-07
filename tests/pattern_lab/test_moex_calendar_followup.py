"""Hand-derived daily applicability, independent coverage and canonical-tail cases."""
from copy import deepcopy

import pytest
from data_provider import moex_data
from data_provider.errors import DataError
from ._moex_helpers import T, source, phase, published

MINUTE = 60_000
A, B = "2020-01-01", "2020-01-02"


def at(minute):
    return T + minute * MINUTE


def day(label, *definitions):
    return dict(tradingDate=label, revisions=[dict(
        revisionId=str(i), supersedes=str(i-1) if i else None, knownAt=at(clock),
        complete=complete, sourceRefs=["synthetic notice"],
        dateScope=None if scope is None else dict(start=at(scope[0]), end=at(scope[1]), sourceRefs=["synthetic extent"]),
        components=[phase(at(a), at(b), eligible) for a,b,eligible in parts])
        for i,(clock,scope,complete,parts) in enumerate(definitions)])


def full(clock, a, b):
    return clock, (a,b), True, [(a,b,True)]


def fixture(dates, observations=(), coverage="covered"):
    item = source(stamp=[at(t) for t,_,_,_ in observations])
    for i,(_,owner,anchor,volume) in enumerate(observations):
        item["rows"].loc[i,["tradingDate","blockStart","volumeContracts"]] = owner,at(anchor),volume
    item["context"]["calendar"] = dict(mode="evidencedAnnouncements", dates=dates)
    item["context"]["coverage"] = ([] if coverage is None else
        [dict(start=at(0),end=at(400),state=coverage,reason="synthetic coverage")])
    item["context"]["assurance"].update(requestStart=at(0),requestEnd=at(400))
    return item


def read(path, item, *, timeframe=1440, left=0, right=60, decision=None, strict=True):
    root,ident = published(path/"pack",item)
    return moex_data.load_slice(root,ident,timeframeMinutes=timeframe,warmupStart=at(left),
        start=at(left if decision is None else decision),end=at(right),strict=strict)


@pytest.mark.parametrize("complete", [True,False])
@pytest.mark.parametrize("reverse", [False,True])
def test_daily_transfer_uses_final_scope_not_historical_dates(tmp_path, complete, reverse):
    dates = [day(A,full(-10,0,60),(30,(200,260),complete,[(200,260,True)])),
             day(B,full(-10,60,120),full(30,0,60))]
    item = fixture(dates,[(40,B,0,9)])
    normal = read(tmp_path/"normal",item,strict=False)
    if reverse:
        item["context"]["calendar"]["dates"].reverse()
    for strict in (True,False):
        s = read(tmp_path/str(strict),item,strict=strict)
        assert s.bars[["tradingDate","timestamp","end","availableAt","volumeContracts"]].values.tolist() == [[B,at(0),at(60),at(60),9]]
        assert s.bars[["open","high","low","close"]].values.tolist() == [[10.,12.,9.,11.]]
        assert len(s.base) == 1 and s.diagnostics["exclusions"] == []
        assert s.warmupMask.tolist() == s.decisionMask.tolist() == [False]
        assert s.inputIdentity == normal.inputIdentity


@pytest.mark.parametrize("left,right,expected", [(0,60,"calendar_incomplete"),(60,90,"calendar_incomplete"),(125,150,"coverage_unavailable")])
def test_partial_declared_scope_without_component_intersection(tmp_path,left,right,expected):
    item = fixture([day(A,(-10,(0,120),False,[(75,120,True)]))],[(80,A,75,5)])
    with pytest.raises(DataError) as error:
        read(tmp_path/"strict",item,left=left,right=right)
    assert error.value.error_code == expected
    s = read(tmp_path/"diagnostic",item,left=left,right=right,strict=False)
    assert s.bars.empty
    assert ("calendar_incomplete" in s.diagnostics["exclusions"]) == (left < 120)


def test_scope_only_empty_dependency_warmup_and_future_cutoff(tmp_path):
    item = fixture([day(A,(-10,(0,120),False,[(75,120,True)]))])
    original = read(tmp_path/"original",item,strict=False)
    assert original.base.empty and "calendar_incomplete" in original.diagnostics["exclusions"]
    changed = deepcopy(item)
    changed["context"]["calendar"]["dates"][0] = day(A,
        (-10,(0,120),False,[(75,120,True)]),(30,(0,130),False,[(75,120,True)]))
    revised = read(tmp_path/"relevant",changed,strict=False)
    assert revised.inputIdentity != original.inputIdentity and revised.bars.empty
    changed["context"]["calendar"]["dates"][0]["revisions"][1]["knownAt"] = at(65)
    changed["context"]["calendar"]["dates"].append(day(B,full(-10,200,260)))
    assert read(tmp_path/"future-unrelated",changed,strict=False).inputIdentity == original.inputIdentity
    # Scope applies through consumed warmup even though decision time is outside it.
    warm = fixture([day(A,(-10,(0,60),False,[(0,30,True)]))])
    with pytest.raises(DataError) as error:
        read(tmp_path/"warm",warm,left=0,decision=60,right=90)
    assert error.value.error_code == "calendar_incomplete"
    outside = read(tmp_path/"outside",warm,left=60,right=90,strict=False)
    assert "calendar_incomplete" not in outside.diagnostics["exclusions"]


def test_daily_transfer_after_emission_keeps_historical_conflict(tmp_path):
    dates = [day(A,full(-10,0,60),full(65,200,260)),
             day(B,full(-10,60,120),full(65,0,60))]
    item = fixture(dates,[(10,A,0,3)])
    before = read(tmp_path/"before",item)
    with pytest.raises(DataError) as error:
        read(tmp_path/"strict",item,right=70)
    assert error.value.error_code == "calendarRevisionConflict"
    after = read(tmp_path/"after",item,right=70,strict=False)
    assert after.bars.equals(before.bars) and after.bars.volumeContracts.tolist() == [3]
    assert "calendarRevisionConflict" in after.diagnostics["exclusions"]
    assert "calendar_incomplete" not in after.diagnostics["exclusions"]


@pytest.mark.parametrize("shared,coverage", [(False,"covered"),(False,"mixedUnresolved"),
    (True,"covered"),(True,"mixedUnresolved"),(True,"unknown"),(True,"partialTail"),(True,None)])
@pytest.mark.parametrize("observed", [True,False])
def test_coverage_and_ownership_remain_independent(tmp_path,shared,coverage,observed):
    dates = [day(A,full(-10,0,60))] + ([day(B,full(-10,0,60))] if shared else [])
    item = fixture(dates,[(10,A,0,3)] if observed else [],coverage)
    expected = (["calendar_reference_unavailable"] if shared else []) + (["coverage_unavailable"] if coverage != "covered" else [])
    s = read(tmp_path/"diagnostic",item,timeframe=60,strict=False)
    assert s.diagnostics["exclusions"] == sorted(expected)
    assert len(s.base) == len(s.bars) == (int(observed) if not expected else 0)
    assert s.diagnostics["quarantinedBaseCount"] == (int(observed) if expected else 0)
    assert all("_coverageState" not in part for part in s.diagnostics["intervals"])
    if expected:
        with pytest.raises(DataError) as error:
            read(tmp_path/"strict",item,timeframe=60)
        assert error.value.error_code == ("coverage_unavailable" if coverage != "covered" else "calendar_reference_unavailable")
    else:
        assert len(read(tmp_path/"strict",item,timeframe=60).bars) == int(observed)


def test_historical_dual_problem_survives_resolution_and_order(tmp_path):
    dates = [day(A,full(-10,0,120)),day(B,full(-10,0,60),full(65,200,260))]
    item = fixture(dates,[(10,A,0,3)],"mixedUnresolved")
    one = read(tmp_path/"one",item,timeframe=60,right=120,strict=False)
    assert one.diagnostics["exclusions"] == ["calendar_reference_unavailable","coverage_unavailable"]
    assert one.bars.empty and one.base.empty
    item["context"]["calendar"]["dates"].reverse()
    two = read(tmp_path/"two",item,timeframe=60,right=120,strict=False)
    assert two.inputIdentity == one.inputIdentity
    with pytest.raises(DataError) as error:
        read(tmp_path/"strict",item,timeframe=60,right=120)
    assert error.value.error_code == "coverage_unavailable"


def test_unambiguously_closed_interval_does_not_require_price_coverage(tmp_path):
    item = fixture([day(A,(-10,(0,60),True,[(0,60,False)]))],coverage=None)
    s = read(tmp_path,item,timeframe=60)
    assert s.base.empty and s.bars.empty and s.diagnostics["exclusions"] == []


@pytest.mark.parametrize("close,left,right,tail", [(5,0,10,0),(7,0,10,120000),(10,0,10,0),
    (7,5,10,120000),(7,0,5,0),(12,0,10,0),(12,10,15,120000)])
def test_aligned_canonical_tail_uses_actual_run_end(tmp_path,close,left,right,tail):
    item = fixture([day(A,(-10,(0,15),True,[(0,close,True),(close,15,False)]))],[(0,A,0,1)])
    s = read(tmp_path,item,timeframe=5,left=left,right=right)
    assert s.diagnostics["droppedTailDuration"] == tail
    assert len(s.base) == len(s.bars) == int(left == 0)
    if left == 0:
        assert s.bars[["timestamp","end","open","high","low","close","volumeContracts"]].values.tolist() == [[at(0),at(5),10.,12.,9.,11.,1]]


@pytest.mark.parametrize("kind,tail", [("adjoining",120000),("fragment",0),("nonGrid",0)])
def test_canonical_tail_labels_and_anchor_limits(tmp_path,kind,tail):
    parts = [(0,2,True),(2,7,True),(7,15,False)] if kind == "adjoining" else [(0,7,True),(7,15,False)]
    stamp,anchor = 0,0
    if kind == "nonGrid":
        parts = [(0,2,False),(2,12,True),(12,15,False)]
        stamp,anchor = 5,2
    item = fixture([day(A,(-10,None if kind == "fragment" else (0,15),kind != "fragment",parts))],[(stamp,A,anchor,1)])
    s = read(tmp_path,item,timeframe=5,right=15)
    assert s.diagnostics["droppedTailDuration"] == tail
    assert len(s.base) == len(s.bars) == 1 and s.bars.volumeContracts.tolist() == [1]
    assert s.bars.timestamp.tolist() == [at(stamp)] and s.diagnostics["exclusions"] == []


def test_shared_aligned_tail_is_counted_once_and_ownership_still_refused(tmp_path):
    item=fixture([day(A,(-10,(0,10),True,[(0,9,True),(9,10,False)])),
                  day(B,(-10,(5,9),True,[(5,9,True)]))],[(0,A,0,1)])
    result=read(tmp_path/'diagnostic',item,timeframe=5,left=0,right=10,strict=False)
    assert result.diagnostics['droppedTailDuration']==240000
    assert result.diagnostics['exclusions']==['calendar_reference_unavailable']
    assert result.bars[['timestamp','end','volumeContracts']].values.tolist()==[[at(0),at(5),1]]
    with pytest.raises(DataError) as error:read(tmp_path/'strict',item,timeframe=5,left=0,right=10)
    assert error.value.error_code=='calendar_reference_unavailable'
