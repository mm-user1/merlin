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
    item['rows'].loc[0,['firstPositiveMinuteOffset','lastPositiveMinuteOffset']]=offset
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
    item=source(spans=[phase(T,T+18*H)],stamp=[T+16*H],scope=(T,T+18*H))
    item=revisions(item,[(T-H,True,[phase(T,T+18*H)]),(T+17*H+20*60000,True,[phase(T,T+17*H),phase(T+17*H,T+18*H,False,'earlyClose')])])
    root,ident=published(tmp_path/'pack',item)
    early=data.load_slice(root,ident,start=T,end=T+17*H,timeframeMinutes=1440)
    assert early.bars.empty
    ready=data.load_slice(root,ident,start=T,end=T+17*H+20*60000,timeframeMinutes=1440)
    assert ready.bars.availableAt.tolist()==[T+17*H+20*60000] and ready.decisionMask.tolist()==[False]
    changed=deepcopy(item)
    rs=changed['context']['calendar']['dates'][0]['revisions']
    rs.append(dict(revisionId='r2',supersedes='r1',knownAt=T+17*H+30*60000,complete=True,components=[phase(T,T+16*H),phase(T+16*H,T+18*H,False,'correction')],sourceRefs=['later'],dateScope=deepcopy(rs[-1]['dateScope'])))
    r2,i2=published(tmp_path/'changed',changed)
    before=data.load_slice(r2,i2,start=T,end=T+17*H+20*60000,timeframeMinutes=1440)
    assert before.inputIdentity==ready.inputIdentity
    with pytest.raises(DataError,match='post-release'):
        data.load_slice(r2,i2,start=T,end=T+18*H,timeframeMinutes=1440)


def test_weekend_complete_date_and_empty_last_phase(tmp_path):
    # Three phases span a UTC month boundary, all assigned to the Monday date.
    a=1_612_008_000_000  # 2021-01-30 12:00Z
    spans=[phase(a,a+H),phase(a+H,a+24*H,False,'overnight'),phase(a+24*H,a+25*H),phase(a+25*H,a+48*H,False,'overnight'),phase(a+48*H,a+49*H)]
    item=source(spans=spans,stamp=[a,a+24*H],scope=(a,a+49*H));item['rows']['tradingDate']='2021-02-01'
    item['card']['maturity']='2021-03-19'
    item['card']['dateEvidence'][1]['value']='2021-03-19'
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
    item=source(stamp=[T,T+30*60000],spans=[phase(T,T+H),phase(T+H,T+2*H,False,'closed')],scope=(T,T+2*H))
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
    item['rows']['volumeContracts']=0;item['rows'][['positiveVolumeOpen','positiveVolumeHigh','positiveVolumeLow','positiveVolumeClose','firstPositiveMinuteOffset','lastPositiveMinuteOffset']]=None
    result=read(tmp_path,item)
    assert len(result.bars)==1 and result.bars.volumeContracts.tolist()==[0]
    assert result.diagnostics['eligibleDuration']==H
    assert result.diagnostics['unresolvedDuration']==0


def _revision(number, clock, parts, scope=(0,240), complete=True):
    return dict(revisionId=f'r{number}',supersedes=f'r{number-1}' if number else None,
                knownAt=T+clock*60000,complete=complete,sourceRefs=['explicit scenario'],
                dateScope=None if scope is None else dict(start=T+scope[0]*60000,end=T+scope[1]*60000,sourceRefs=['full scenario extent']),
                components=[phase(T+a*60000,T+b*60000,eligible,'continuous' if eligible else 'closed') for a,b,eligible in parts])


def _announced(item, definitions):
    item=deepcopy(item)
    item['context']['calendar']['mode']='evidencedAnnouncements'
    item['context']['calendar']['dates'][0]['revisions']=definitions
    return item


def test_withdrawal_clock_and_equal_output_dependency(tmp_path):
    normal=_revision(0,-60,[(0,120,True),(120,240,False)])
    baseline=_announced(source(count=1),[normal])
    a=read(tmp_path/'normal',baseline,start=T+75*60000,end=T+2*H,warmupStart=T)
    outputs=[]
    for withdrawal in (20,30):
        withdrawn=_revision(1,withdrawal,[(0,180,False),(180,240,True)])
        restored=_revision(2,90,[(0,120,True),(120,240,False)])
        item=_announced(source(count=1),[normal,withdrawn,restored])
        b=read(tmp_path/str(withdrawal),item,start=T+75*60000,end=T+2*H,warmupStart=T)
        assert b.bars.availableAt.tolist()==[T+90*60000] and b.decisionMask.tolist()==[True]
        assert b.inputIdentity!=a.inputIdentity
        outputs.append(b)
        with pytest.raises(DataError) as error:read(tmp_path/('five'+str(withdrawal)),item,timeframe=5,end=T+2*H)
        assert error.value.error_code=='calendarRevisionConflict'
    assert a.bars.availableAt.tolist()==[T+H] and a.warmupMask.tolist()==[True]
    assert outputs[0].bars.equals(outputs[1].bars)
    assert outputs[0].inputIdentity!=outputs[1].inputIdentity


def test_in_query_irrelevant_notice_and_provenance_preserve_pin(tmp_path):
    initial=_revision(0,-60,[(0,240,True)])
    a=read(tmp_path/'initial',_announced(source(count=1),[initial]),end=T+H)
    for kind in ('evening','provenance'):
        later=_revision(1,30,[(0,180,True),(180,240,False)] if kind=='evening' else [(0,240,True)])
        later['sourceRefs']=['new provenance only']
        b=read(tmp_path/kind,_announced(source(count=1),[initial,later]),end=T+H)
        assert a.inputIdentity==b.inputIdentity and a.bars.equals(b.bars)
    empty=source(count=0)
    a=read(tmp_path/'empty60',empty,end=T+30*60000)
    empty['context']['calendar']['dates'][0]['revisions'][0]['components']=[phase(T,T+45*60000),phase(T+45*60000,T+4*H,False,'closed')]
    b=read(tmp_path/'empty45',empty,end=T+30*60000)
    assert a.bars.empty and b.bars.empty and a.inputIdentity!=b.inputIdentity


@pytest.mark.parametrize('strict',[True,False])
def test_empty_candidate_does_not_consume_release(tmp_path,strict):
    item=source(stamp=[T+70*60000]);item['rows']['blockStart']=T+30*60000;item['rows']['volumeContracts']=7
    item=_announced(item,[_revision(0,-60,[(0,60,True),(60,240,False)]),
                          _revision(1,65,[(0,30,False),(30,90,True),(90,240,False)])])
    result=read(tmp_path,item,end=T+2*H,strict=strict)
    assert result.bars[['timestamp','end','availableAt','volumeContracts']].values.tolist()==[[T+30*60000,T+90*60000,T+90*60000,7]]


def _two_dates(clock=95, ambiguous=False):
    item=source(stamp=[T,T+70*60000,T+130*60000])
    item['rows']['volumeContracts']=[3,7,11]
    item['rows'].loc[1:,['tradingDate','blockStart']]=['2020-01-02',T+30*60000]
    item['context']['calendar']=dict(mode='evidencedAnnouncements',dates=[
        dict(tradingDate='2020-01-01',revisions=[_revision(0,-60,[(0,60,True)],scope=(0,60)),_revision(1,clock,[(0,30,True)],scope=(0,30))]),
        dict(tradingDate='2020-01-02',revisions=[_revision(0,-60,[(30 if ambiguous else 60,240,True)],scope=(30 if ambiguous else 60,240)),
                                                _revision(1,clock,[(30,240,True)],scope=(30,240))])])
    return item


def test_cross_date_replacement_suppressed_but_disjoint_later_emits(tmp_path):
    item=_two_dates()
    with pytest.raises(DataError) as error:read(tmp_path/'strict',item,end=T+3*H)
    assert error.value.error_code=='calendarRevisionConflict'
    a=read(tmp_path/'diagnostic',item,end=T+3*H,strict=False)
    assert a.bars[['timestamp','end','availableAt','volumeContracts']].values.tolist()==[
        [T,T+H,T+H,3],[T+90*60000,T+150*60000,T+150*60000,11]]
    assert len(a.base)==3 and 'overlappingReplacement' in a.diagnostics['exclusions']
    item['context']['calendar']['dates'].reverse()
    b=read(tmp_path/'reversed',item,end=T+3*H,strict=False)
    assert b.inputIdentity==a.inputIdentity and b.bars.equals(a.bars)


def test_same_clock_transfer_and_historical_ambiguity(tmp_path):
    transfer=_two_dates(clock=30)
    a=read(tmp_path/'transfer',transfer,end=T+3*H)
    assert a.bars.availableAt.tolist()==[T+90*60000,T+150*60000]
    transfer['context']['calendar']['dates'].reverse()
    assert read(tmp_path/'reverse',transfer,end=T+3*H).inputIdentity==a.inputIdentity
    ambiguous=_two_dates(clock=65,ambiguous=True)
    with pytest.raises(DataError) as error:read(tmp_path/'bad',ambiguous,end=T+3*H)
    assert error.value.error_code=='calendar_reference_unavailable'
    diagnostic=read(tmp_path/'history',ambiguous,end=T+3*H,strict=False)
    assert 'calendar_reference_unavailable' in diagnostic.diagnostics['exclusions']


@pytest.mark.parametrize('kind',['futureDate','futureAnchor','mixed'])
def test_bad_constituent_withholds_whole_target_and_quarantines(tmp_path,kind):
    item=source(count=2)
    if kind=='mixed':
        item['context']['coverage']=[dict(start=T,end=T+STEP,state='covered',reason='ok'),
            dict(start=T+STEP,end=T+2*STEP,state='mixedUnresolved',reason='halt'),dict(start=T+2*STEP,end=T+4*H,state='covered',reason='ok')]
    elif kind=='futureDate':
        item=_announced(item,[_revision(0,-60,[(0,240,True)])])
        item['rows'].loc[1,'tradingDate']='2020-01-02'
        item['context']['calendar']['dates'].append(dict(tradingDate='2020-01-02',revisions=[_revision(0,120,[(0,240,True)])]))
    else:
        item=_announced(item,[_revision(0,-60,[(0,240,True)]),_revision(1,120,[(0,5,False),(5,240,True)])])
        item['rows'].loc[1,'blockStart']=T+STEP
    with pytest.raises(DataError) as error:read(tmp_path/'strict',item,end=T+H)
    assert error.value.error_code==('coverage_unavailable' if kind=='mixed' else 'calendar_reference_unavailable')
    result=read(tmp_path/'diagnostic',item,end=T+H,strict=False)
    assert len(result.base)==1 and result.bars.empty and result.diagnostics['quarantinedBaseCount']==1


def test_scope_partition_partial_daily_and_superseding_partial(tmp_path):
    item=source(count=1)
    for kind in ('missing','short','gap'):
        broken=deepcopy(item);rev=broken['context']['calendar']['dates'][0]['revisions'][0]
        if kind=='missing':rev.pop('dateScope')
        if kind=='short':rev['components'][0]['end']=T+H
        if kind=='gap':rev['components']=[phase(T,T+H),phase(T+2*H,T+4*H)]
        with pytest.raises(DataError):published(tmp_path/kind,broken)
    partial=source(count=1,spans=[phase(T,T+H)],complete=False)
    assert len(read(tmp_path/'intraday',partial,end=T+H).bars)==1
    with pytest.raises(DataError) as error:read(tmp_path/'partial',partial,timeframe=1440,end=T+2*H)
    assert error.value.error_code=='calendar_incomplete'  # before unmentioned coverage
    item=_announced(item,[_revision(0,-60,[(0,60,True),(60,240,False)]),
                          _revision(1,70,[(0,30,True)],complete=False)])
    with pytest.raises(DataError) as error:read(tmp_path/'corrected',item,timeframe=1440,end=T+75*60000)
    assert error.value.error_code=='calendarRevisionConflict'
    result=read(tmp_path/'kept',item,timeframe=1440,end=T+75*60000,strict=False)
    assert result.bars.availableAt.tolist()==[T+H]


def test_unestablished_fragment_and_supported_anchor_missing_prefix(tmp_path):
    fragment=source(stamp=[T+75*60000],spans=[phase(T+75*60000,T+145*60000)],scope=None,complete=False)
    result=read(tmp_path/'fragment',fragment,start=T+75*60000,end=T+145*60000)
    assert len(result.base)==1 and result.bars.empty and 'anchorUnestablished' in result.diagnostics['exclusions']
    assert result.diagnostics['droppedTailDuration']==0
    with pytest.raises(DataError) as error:read(tmp_path/'daily',fragment,timeframe=1440,start=T+75*60000,end=T+145*60000)
    assert error.value.error_code=='calendar_incomplete'
    supported=source(stamp=[T+75*60000])
    bounded=read(tmp_path/'supported',supported,start=T+75*60000,end=T+145*60000)
    assert len(bounded.base)==1 and bounded.bars.empty and 'incompleteInputs' in bounded.diagnostics['exclusions']
    later=source(stamp=[T+75*60000],spans=[phase(T+30*60000,T+60*60000,False,'clearing'),phase(T+60*60000,T+120*60000)],scope=None,complete=False)
    assert read(tmp_path/'clearing',later,start=T+60*60000,end=T+120*60000).bars.availableAt.tolist()==[T+120*60000]
    later['context']['calendar']['dates'][0]['revisions'][0]['sourceRefs']=[]
    unsupported=read(tmp_path/'unsupported-clearing',later,start=T+60*60000,end=T+120*60000)
    assert unsupported.bars.empty and 'anchorUnestablished' in unsupported.diagnostics['exclusions']


@pytest.mark.parametrize('kind',['coverageSplit','phaseSplit','observed','zero','unknown','closure','mixed'])
def test_covered_empty_union_population(tmp_path,kind):
    item=source(count=1 if kind in ('observed','zero','mixed') else 0)
    if kind=='zero':item['rows']['volumeContracts']=0;item['rows'][['positiveVolumeOpen','positiveVolumeHigh','positiveVolumeLow','positiveVolumeClose','firstPositiveMinuteOffset','lastPositiveMinuteOffset']]=None
    if kind in ('coverageSplit','unknown','mixed'):
        item['context']['coverage']=[dict(start=T,end=T+120000,state='covered',reason='a'),
            dict(start=T+120000,end=T+4*H,state={'unknown':'unknown','mixed':'mixedUnresolved'}.get(kind,'covered'),reason='b')]
    if kind in ('phaseSplit','closure'):
        item['context']['calendar']['dates'][0]['revisions'][0]['components']=[phase(T,T+120000),phase(T+120000,T+4*H,kind!='closure','b')]
    result=read(tmp_path,item,timeframe=5,end=T+STEP,strict=False)
    assert result.diagnostics['coveredEmptyDuration']==(STEP if kind in ('coverageSplit','phaseSplit') else 0)
    if kind=='mixed':assert result.base.empty and result.diagnostics['quarantinedBaseCount']==1


def test_daily_trailing_closure_empty_final_phase_and_all_closed(tmp_path):
    trailing=source(count=1,spans=[phase(T,T+H),phase(T+H,T+4*H,False,'closed')])
    assert read(tmp_path/'trailing',trailing,timeframe=1440,end=T+2*H).bars.availableAt.tolist()==[T+H]
    final=source(count=1,spans=[phase(T,T+H),phase(T+H,T+2*H,False,'closed'),phase(T+2*H,T+4*H)])
    assert read(tmp_path/'future',final,timeframe=1440,end=T+2*H).bars.empty
    closed=source(count=0,spans=[phase(T,T+4*H,False,'holiday')])
    result=read(tmp_path/'closed',closed,timeframe=1440)
    assert result.bars.empty and result.diagnostics['eligibleDuration']==0
    assert 'notYetReleased' not in result.diagnostics['exclusions']
