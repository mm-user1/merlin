from copy import deepcopy

import pytest
from data_provider.errors import DataError
from data_provider import moex_data as data
from ._moex_helpers import T,H,STEP,source,phase,published,revisions


def read(tmp_path, item, timeframe=60, **bounds):
    root, ident = published(tmp_path/'pack', item)
    return data.load_slice(root, ident, start=bounds.pop('start',T), end=bounds.pop('end',T+4*H), timeframeMinutes=timeframe, **bounds)


def test_independent_continuous_buckets_and_exact_volume(tmp_path):
    result=read(tmp_path,source(spans=[phase(T,T+H),phase(T+H,T+4*H,reason='evening')]))
    assert result.bars[['open','high','low','close','volumeContracts']].values.tolist() == [[10,23,9,22,78],[22,35,21,34,222],[34,47,33,46,366],[46,59,45,58,510]]
    assert result.bars.availableAt.tolist()==[T+H,T+2*H,T+3*H,T+4*H]
    assert result.decisionMask.tolist()==[True,True,True,False]


def test_actual_split_subfourhour_tail_and_daily(tmp_path):
    spans=[phase(T,T+90*60000),phase(T+90*60000,T+2*H,False,'clearing'),phase(T+2*H,T+4*H)]
    item=source(spans=spans,stamp=list(range(T,T+90*60000,STEP))+list(range(T+2*H,T+4*H,STEP)))
    root,ident=published(tmp_path/'pack',item)
    assert len(data.load_slice(root,ident,start=T,end=T+4*H,timeframeMinutes=240).bars)==0
    hourly=data.load_slice(root,ident,start=T,end=T+4*H,timeframeMinutes=60)
    assert len(hourly.bars)==3 and hourly.diagnostics['droppedTailDuration']==30*60000
    daily=data.load_slice(root,ident,start=T,end=T+4*H,timeframeMinutes=1440)
    assert daily.bars.volumeContracts.tolist()==[sum(range(1,43))]


@pytest.mark.parametrize('offset',[2,4])
def test_sparse_observed_and_covered_empty(tmp_path,offset):
    item=source(stamp=[T]);item['rows'].loc[0,['firstObservedMinuteOffset','lastObservedMinuteOffset']]=offset
    result=read(tmp_path,item)
    assert len(result.bars)==1 and len(result.base)==1
    assert result.diagnostics['coveredEmptyDuration']==47*STEP


@pytest.mark.parametrize('state',['unknown','partialTail','mixedUnresolved',None])
def test_unknown_is_not_empty(tmp_path,state):
    item=source();item['context']['coverage']=[] if state is None else [dict(start=T,end=T+4*H,state=state,reason='unresolved')]
    with pytest.raises(DataError,match='unresolved required coverage'):
        read(tmp_path,item)


def test_empty_covered_and_known_holiday(tmp_path):
    item=source(count=0)
    result=read(tmp_path,item)
    assert result.bars.empty and result.diagnostics['coveredEmptyDuration']==4*H


def test_alignment_does_not_move_anchor(tmp_path):
    item=source(spans=[phase(T,T+120000,False,'auction'),phase(T+120000,T+4*H)])
    result=read(tmp_path,item)
    assert result.bars.empty and len(result.base)==47
    assert 'unalignedCalendarBoundary' in result.diagnostics['exclusions']
    base=read(tmp_path/'base',item,timeframe=5)
    assert base.bars.timestamp.tolist()==list(range(T+STEP,T+4*H,STEP))


def test_release_masks_and_no_implicit_prefix(tmp_path):
    root,ident=published(tmp_path/'pack')
    full=data.load_slice(root,ident,start=T+H,end=T+2*H,warmupStart=T,timeframeMinutes=60)
    assert full.decisionMask.tolist()==[True,False] and full.warmupMask.tolist()==[False,False]
    missing=data.load_slice(root,ident,start=T+30*60000,end=T+H,timeframeMinutes=60)
    assert missing.bars.empty and 'incompleteInputs' in missing.diagnostics['exclusions']


def test_late_early_close_and_post_release_conflict(tmp_path):
    # Original 18:00 close; 17:20 announcement establishes 17:00 close.
    item=source(spans=[phase(T,T+18*H)],stamp=[T+16*H])
    item=revisions(item,[(T-H,True,[phase(T,T+18*H)]),(T+17*H+20*60000,True,[phase(T,T+17*H),phase(T+17*H,T+18*H,False,'earlyClose')])])
    root,ident=published(tmp_path/'pack',item)
    early=data.load_slice(root,ident,start=T,end=T+17*H,timeframeMinutes=1440)
    assert early.bars.empty
    ready=data.load_slice(root,ident,start=T,end=T+17*H+20*60000,timeframeMinutes=1440)
    assert ready.bars.availableAt.tolist()==[T+17*H+20*60000] and ready.decisionMask.tolist()==[False]
    changed=deepcopy(item)
    rs=changed['context']['calendar']['dates'][0]['revisions']
    rs.append(dict(revisionId='r2',supersedes='r1',knownAt=T+17*H+30*60000,complete=True,components=[phase(T,T+16*H),phase(T+16*H,T+18*H,False,'correction')],sourceRefs=['later']))
    r2,i2=published(tmp_path/'changed',changed)
    before=data.load_slice(r2,i2,start=T,end=T+17*H+20*60000,timeframeMinutes=1440)
    assert before.inputIdentity==ready.inputIdentity
    with pytest.raises(DataError,match='post-release'):
        data.load_slice(r2,i2,start=T,end=T+18*H,timeframeMinutes=1440)


def test_weekend_complete_date_and_empty_last_phase(tmp_path):
    # Three phases span a UTC month boundary, all assigned to the Monday date.
    a=1_612_008_000_000  # 2021-01-30 12:00Z
    spans=[phase(a,a+H),phase(a+H,a+24*H,False,'overnight'),phase(a+24*H,a+25*H),phase(a+25*H,a+48*H,False,'overnight'),phase(a+48*H,a+49*H)]
    item=source(spans=spans,stamp=[a,a+24*H]);item['rows']['tradingDate']='2021-02-01'
    item['context']['calendar']['dates'][0]['tradingDate']='2021-02-01'
    root,ident=published(tmp_path/'pack',item)
    assert data.load_slice(root,ident,start=a,end=a+25*H,timeframeMinutes=1440).bars.empty
    final=data.load_slice(root,ident,start=a,end=a+49*H,timeframeMinutes=1440)
    assert final.bars.availableAt.tolist()==[a+49*H] and final.bars.volumeContracts.tolist()==[3]
    item['context']['calendar']['dates'][0]['revisions'][0]['complete']=False
    r2,i2=published(tmp_path/'incomplete',item)
    with pytest.raises(DataError,match='incomplete trading date'):
        data.load_slice(r2,i2,start=a,end=a+H,timeframeMinutes=1440)


@pytest.mark.parametrize('mutation',['tie','branch','duplicate','coverageOverlap'])
def test_bad_calendar_refused(tmp_path,mutation):
    item=revisions(source(),[(T-H,True,[phase()]),(T+H,True,[phase()])])
    rs=item['context']['calendar']['dates'][0]['revisions']
    if mutation=='tie':rs[1]['knownAt']=rs[0]['knownAt']
    if mutation=='branch':rs[1]['supersedes']='missing'
    if mutation=='duplicate':rs[1]['revisionId']='r0'
    if mutation=='coverageOverlap':item['context']['coverage']*=2
    with pytest.raises(DataError):published(tmp_path/'bad',item)


@pytest.mark.parametrize('timeframe',[60,1440])
def test_shifted_post_release_correction_preserves_diagnostic_value(tmp_path,timeframe):
    item=source(stamp=[T,T+30*60000],spans=[phase(T,T+H),phase(T+H,T+2*H,False,'closed')])
    item=revisions(item,[(T-H,True,[phase(T,T+H),phase(T+H,T+2*H,False,'closed')]),
                         (T+H+5*60000,True,[phase(T,T+30*60000,False,'correction'),phase(T+30*60000,T+90*60000),phase(T+90*60000,T+2*H,False,'closed')])])
    root,ident=published(tmp_path/'pack',item)
    old=data.load_slice(root,ident,start=T,end=T+H,timeframeMinutes=timeframe)
    with pytest.raises(DataError,match='post-release'):
        data.load_slice(root,ident,start=T,end=T+2*H,timeframeMinutes=timeframe)
    diagnostic=data.load_slice(root,ident,start=T,end=T+2*H,timeframeMinutes=timeframe,strict=False)
    assert diagnostic.bars.to_dict('records')==old.bars.to_dict('records')
    assert diagnostic.bars.volumeContracts.tolist()==[3]
    assert 'calendarRevisionConflict' in diagnostic.diagnostics['exclusions']


def test_irrelevant_evening_revision_and_required_next_boundary(tmp_path):
    item=source()
    original=read(tmp_path/'original',item,end=T+H)
    changed=revisions(item,[(T-H,True,[phase()]),(T+2*H,True,[phase(T,T+3*H),phase(T+3*H,T+4*H,False,'eveningChange')])])
    # Compare evidenced calendars to one another, including the same initial clock.
    baseline=revisions(source(),[(T-H,True,[phase()])])
    first=read(tmp_path/'initial',baseline,end=T+H)
    second=read(tmp_path/'changed',changed,end=T+H)
    assert first.inputIdentity==second.inputIdentity
    assert first.bars.equals(original.bars)
    truncated=source(count=6,spans=[phase(T,T+45*60000),phase(T+45*60000,T+4*H,False,'close')])
    prefix=read(tmp_path/'prefix',source(),end=T+30*60000)
    other=read(tmp_path/'next',truncated,end=T+30*60000)
    assert prefix.base.equals(other.base) and prefix.bars.empty and other.bars.empty
    assert prefix.inputIdentity!=other.inputIdentity


def test_zero_volume_is_real_and_known_closure_is_not_unknown(tmp_path):
    item=source(stamp=[T],spans=[phase(T,T+H),phase(T+H,T+4*H,False,'holiday')])
    item['rows']['volumeContracts']=0
    result=read(tmp_path,item)
    assert len(result.bars)==1 and result.bars.volumeContracts.tolist()==[0]
    assert result.diagnostics['eligibleDuration']==H
    assert result.diagnostics['unresolvedDuration']==0
