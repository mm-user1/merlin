"""Announcement causality, closure lifetime and scoped preparation identities."""
from copy import deepcopy
from datetime import datetime
from decimal import Decimal as D
import json
from pathlib import Path
import shutil
import pytest
from ._moex_account_helpers import T,H,STEP,market,policy,decision,prepared,phase,revisions,published
from ._moex_account_helpers import checked
from tools.pattern_lab.moex_accounts import prepare
from moex_execution import execute
from moex_execution.contracts import prepare_document
from data_provider import moex_data


@pytest.mark.parametrize('when',['lateD1','weekend','oldReplayed','freshReopen'])
def test_long_break_embargo_and_originating_release(tmp_path,when):
    close=T+3*STEP;reopen=close+24*H;end=reopen+3*STEP
    item=market([(101,102,100,101)]*6,stamp=[T,T+STEP,T+2*STEP,reopen,reopen+STEP,reopen+2*STEP],
        spans=[phase(T,close),phase(close,reopen,False,'break'),phase(reopen,end)],scope=(T,end))
    d=decision(emittedAt={'lateD1':close,'weekend':close+H,'oldReplayed':reopen,'freshReopen':reopen}[when])
    if when=='freshReopen':d['originalRelease']=reopen # explicit originating signal release, not delivery reset
    r=checked(prepared(tmp_path,item=item,end=end,decisions=[d]))
    assert r['dispositions'][0]['reason']==('filled' if when=='freshReopen' else 'staleBeforeReopen' if when=='oldReplayed' else 'longBreakEmbargo')
    if when=='freshReopen':assert r['fills'][0]['time']==reopen
    else:assert not r['fills']


@pytest.mark.parametrize('opportunity',[False,True])
def test_late_long_break_notice_only_prospective_flatten(tmp_path,opportunity):
    close=T+4*STEP;reopen=close+24*H;end=reopen+2*STEP
    # Original schedule has a short night; extension is learned after its
    # newly designated last whole opening. No retrospective fill is permitted.
    original=[phase(T,close),phase(close,close+H,False,'night'),phase(close+H,end)]
    extended=[phase(T,close),phase(close,reopen,False,'extension'),phase(reopen,end)]
    item=market([(101,102,100,101)]*6,stamp=[T,T+STEP,T+2*STEP,T+3*STEP,reopen,reopen+STEP],spans=original,scope=(T,end))
    clock=T+2*STEP+60000 if opportunity else T+3*STEP+60000
    item=revisions(item,[(T,True,original),(clock,True,extended)])
    item['rows'].loc[item['rows']['timestamp']>=reopen,'blockStart']=reopen
    r=checked(prepared(tmp_path,item=item,end=end))
    assert not r['unavailable'],r['unavailable']
    assert r['fills'][-1]['time']==(T+3*STEP if opportunity else reopen)
    assert r['policyFailures']==([] if opportunity else [dict(reason='lateKnownBreakNoOpportunity',time=clock,phase='incoming',flatten=close-STEP,start=close,reopen=reopen)])


def test_unknown_between_closed_fragments_is_not_long_break(tmp_path):
    end=T+5*STEP;later=end+25*H
    spans=[phase(T,end),phase(end,end+H,False,'fragment'),phase(later,later+H)]
    item=market(spans=spans,scope=None,complete=False)
    r=checked(prepared(tmp_path,item=item,end=end))
    assert r['fills'][-1]['reasons']==['syntheticTerminal']


def test_midbucket_halt_keeps_opening_but_no_hypothetical_touch(tmp_path):
    item=market();item['rows'].loc[1,['high','close','positiveVolumeHigh','positiveVolumeClose']]=[121,120]*2
    later=[phase(T,T+STEP+120000),phase(T+STEP+120000,T+4*H,False,'halt')]
    item=revisions(item,[(T,True,[phase()]),(T+STEP+120000,True,later)])
    r=checked(prepared(tmp_path,item=item))
    assert len(r['fills'])==1 and r['unavailable'][0]['detectedAt']==T+STEP+120000
    assert r['diagnostic']['equity']==9998600


def test_cutoff_grant_cannot_retroactively_admit(tmp_path):
    item=market();before=[phase(T,T+STEP),phase(T+STEP,T+4*H,False,'ineligible')]
    item=revisions(item,[(T,True,before),(T+5*STEP,True,[phase()])])
    r=checked(prepared(tmp_path,item=item))
    assert not r['fills']
    assert r['dispositions'][0]['reason']=='periodEnd'


def test_irrelevant_future_revision_and_relocation_identity(tmp_path):
    item=market();future=T+24*H
    item['context']['calendar']['mode']='evidencedAnnouncements'
    item['context']['calendar']['dates'][0]['revisions'][0]['knownAt']=T
    first=prepared(tmp_path/'a',item=item)
    altered=deepcopy(item)
    extra=dict(tradingDate='2020-01-02',revisions=[dict(revisionId='future',supersedes=None,knownAt=T+STEP,complete=True,
        components=[phase(future,future+H)],sourceRefs=['future unrelated'],dateScope=dict(start=future,end=future+H,sourceRefs=['future unrelated']))])
    altered['context']['calendar']['dates'].append(extra)
    second=prepared(tmp_path/'b',item=altered)
    assert first.document()['inputId']==second.document()['inputId']
    root,key=published(tmp_path/'original',item);shutil.copytree(root,tmp_path/'relocated',ignore=shutil.ignore_patterns('.pack-lock'))
    a=prepare(root,key,start=T+STEP,end=T+5*STEP,warmupStart=T,policy=policy(),decisions=[decision()])
    b=prepare(tmp_path/'relocated',key,start=T+STEP,end=T+5*STEP,warmupStart=T,policy=policy(),decisions=[decision()])
    assert a.document()['inputId']==b.document()['inputId']


@pytest.mark.parametrize('change',['price','fee','calendar','helper'])
def test_relevant_dependencies_change_identity(tmp_path,change,monkeypatch):
    from moex_execution import contracts
    first=prepared(tmp_path/'a');item=market();p=policy()
    if change=='price':item['rows'].loc[3,['close','positiveVolumeClose']]=102
    if change=='fee':p['rules'][0]['fee']='3'
    if change=='calendar':item['context']['calendar']['dates'][0]['revisions'][0]['components'][0]['reason']='different attributed schedule'
    if change=='helper':
        inventory=contracts.implementation();inventory['src/moex_execution/validation.py']='f'*64
        monkeypatch.setattr(contracts,'implementation',lambda:inventory)
    second=prepared(tmp_path/'b',item=item,scenario=p)
    assert json.loads(first.raw)['inputId']!=second.document()['inputId']


def test_guarded_accessor_owns_rows_and_does_not_change_reader(tmp_path):
    root,key=published(tmp_path/'pack',market())
    with moex_data.read_session(root) as session:
        before=session.load_slice(key,start=T,end=T+5*STEP)
        context=session.execution_context(key,start=T,end=T+5*STEP)
        context['rows'][0]['open']=999;context['context']['coverage'].clear()
        after=session.load_slice(key,start=T,end=T+5*STEP)
        assert before.inputIdentity==after.inputIdentity and before.base.equals(after.base)
    with pytest.raises(Exception):session.execution_context(key,start=T,end=T+5*STEP)


def test_retained_raw_mxi_arithmetic_and_weekend_schedule():
    fixture=json.loads((Path(__file__).parent/'fixtures/moex_account_references.json').read_text(encoding='utf-8'))
    history=[dict(zip(fixture['history']['columns'],r)) for r in fixture['history']['data']]
    quote=dict(zip(fixture['securities']['columns'],fixture['securities']['data'][0]))
    multiplier=D(str(quote['STEPPRICE']))/D(str(quote['MINSTEP']))
    assert multiplier==10 and D(str(quote['MINSTEP']))==D('.05')
    assert [r['TRADEDATE'] for r in history]==['2026-11-20','2026-11-23','2026-11-24','2026-11-25','2026-11-26','2026-11-27']
    settlements=[D(str(r['SETTLEPRICE'])) for r in history]
    increments=[(b-a)*multiplier for a,b in zip(settlements,settlements[1:])]
    assert increments==list(map(D,['277.50','-500','233.50','-212','314.50']))
    residual=(D(str(history[-1]['CLOSE']))-settlements[-1])*multiplier
    total=(D(str(history[-1]['CLOSE']))-settlements[0])*multiplier
    assert sum(increments)==D('113.50') and residual==-23 and total==D('90.50')
    assert -sum(increments)-residual==-total # short; no double credit of recognized VM
    for row in fixture['weekends']:
        start=datetime.fromisoformat(row['endMSK']);reopen=datetime.fromisoformat(row['nextStartMSK'])
        minutes=int((reopen-start).total_seconds()/60)
        assert minutes==int(row['elapsedMinutes'])
        assert (minutes>=1440)==bool(row['flattenOpeningMSK'])
        assert minutes==({'launch index':610,'cancelled weekend':3310}[row['case']])


_CHANGE = 'calendar assignment changed'
_CLOSURE = 'stale physical closure'


def _check_execution_read(root,key,start,end,expected=None,warm=None,notice=None):
    from data_provider.errors import DataError
    import hashlib

    def hashes():
        return {p:hashlib.sha256(p.read_bytes()).digest() for p in root.rglob('*') if p.is_file()}

    before = hashes()
    args = dict(start=start,end=end,warmupStart=warm)
    with moex_data.read_session(root) as session:
        ordinary = session.load_slice(key,**args,strict=False)
        for ids in ((),[f'{T}:{T+STEP}']):
            if expected:
                cause,left,when = expected
                with pytest.raises(DataError) as err:
                    session.execution_context(key,**args,targetIds=ids,noticeEnd=notice)
                assert err.value.error_code=='moex_causal_price_support'
                assert str(err.value)==f'{key} [{left},{left+STEP}) {cause} at {when}'
            else:
                ctx = session.execution_context(key,**args,targetIds=ids,noticeEnd=notice)
                assert ctx['readerIdentity']==ordinary.inputIdentity
                assert all(r['knownAt'] is None or r['knownAt']<(notice or end)
                           for day in ctx['context']['calendar']['dates'] for r in day['revisions'])
    with moex_data.read_session(root) as session:
        assert session.load_slice(key,**args,strict=False).inputIdentity==ordinary.inputIdentity
        assert session.execution_context(key,start=T,end=T+STEP)['instrumentId']==key
    assert hashes()==before


@pytest.mark.parametrize('mode',['partial','whole','tie','restore','frozen','before','mature','empty','after'])
def test_n1_collected(tmp_path,mode):
    from ._moex_collect_helpers import Clock,Transport,request,minute
    from ._moex_chain import Case
    from data_provider import moex_collect,moex_update,moex_manifest
    from data_provider.errors import DataError
    from tools.pattern_lab.moex_accounts import prepare_chain
    from moex_execution import execute_chain,validate_chain
    a,b,end = T+STEP,T+2*STEP,T+3*STEP
    reopening = mode in ('frozen','before','mature','empty')
    opened = b if reopening else a
    full = [phase(T,end)]
    closed = [phase(T,a),phase(a,end,False)]
    expected = None
    if reopening:
        when = b-500 if mode=='before' else b
        changes = [(T,True,closed),(when,True,[phase(T,a),phase(a,b,False),phase(b,end)])]
        if mode in ('frozen','before'):
            expected = (_CLOSURE,b,b)
    else:
        when = dict(tie=b,after=b+1).get(mode,a+60000)
        edge = b-60000 if mode=='partial' else a
        changes = [(T,True,full),(when,True,[phase(T,edge),phase(edge,end,False)])]
        if mode=='restore':
            changes.append((when+1,True,full))
        if mode!='after':
            expected = (_CHANGE,a,when)
    cal = revisions(market(scope=(T,end)),changes)['context']['calendar']
    rows = [(T,101,5)]
    if mode!='empty':
        rows.extend([(opened,101,50),(opened+2*60000,94,15)])
    feed = Transport([dict(minute(t,v),open=x,high=x,low=x,close=x) for t,x,v in rows],
                     family='MXI',secId='MMH0')
    req = request(tmp_path/'input',end=end,calendar=cal,family='MXI',secId='MMH0')
    frozen = mode in ('frozen','before')
    if frozen:
        spec = json.loads(req.read_bytes())
        spec['transport']['requestsPerSecond'] = .003125
        spec['limits']['maxElapsedSeconds'] = 1500
        req.write_text(json.dumps(spec),encoding='utf8')
    root = tmp_path/'pack'
    feed.borders = (T,end-60000)
    moex_collect.collect(req,root,transport=feed,clock=Clock(b-1000 if frozen else T+10*H))
    status = moex_update.verify(root)
    assert status['integrity']=='verified'
    if frozen or mode=='tie':
        assert status['coverage']=='complete' and status['instruments'][0]['diagnostics']['excludedVolume']==65
    key = moex_manifest.dated_id(feed.card)
    stop = opened+STEP
    d = decision(emittedAt=opened)
    p = Case()
    p.x.clear()
    p.bundle['family'] = 'MXI'
    p.slots[0].update(seriesId=key,secId='MMH0',tick='0.05',multiplier=10,tickValue=50,
                      lastTradeEnd=end+STEP,snapshotAt=end+STEP)
    p.rules[0].update(seriesId=key,longInitial=1200000,shortInitial=1200000,
                      longMaintenance=900000,shortMaintenance=900000)
    for k in ('entry','ordinary'):
        p.rules[0][k]['fixed'] = 200
    p.policy.update(capital=10000000,reserve=1000000,risk=dict(numerator=1,denominator=50))
    p.request.update(start=opened,end=stop,decisions=[dict(d,instrumentId=key)])
    single = lambda:prepare(root,key,start=opened,end=stop,warmupStart=T,policy=policy(),decisions=[d])
    chain = lambda:prepare_chain(root,**p.request)
    for route in (single,chain):
        if expected:
            with pytest.raises(DataError) as err:
                route()
            assert err.value.error_code=='moex_causal_price_support' and expected[0] in str(err.value)
        else:
            prepared_account = route()
            if route is single:
                result = checked(prepared_account)
            else:
                result = execute_chain(prepared_account)
                assert validate_chain(prepared_account,result)
            assert result['completed']
            if mode=='empty':
                assert not result['fills'] and result['diagnostic']['balance']==10000000
            else:
                assert [(f['time'],f['quantity'],f['fee']) for f in result['fills']]==[(opened,7,1400),(stop,7,1400)]
                assert result['diagnostic']['balance']==9955200
    _check_execution_read(root,key,opened,stop,expected,T)


@pytest.mark.parametrize('mode',[
    'suffix','hole','overlap','owner','anchor','subdivide','label','elsewhere','known','hidden',
    'warm','short','long','alreadyClosed','independent','static','noClock','partialTail','otherReason',
    'merged','edge','otherClock','sameBucket','earlierClosure','earlierChange','tie'])
def test_n1_boundary(tmp_path,mode):
    a,b,end = T+STEP,T+2*STEP,T+3*STEP
    n = a+1
    full = [phase(T,end)]
    halt = [phase(T,b-1),phase(b-1,end,False)]
    base = [phase(T,b),phase(b,end,False)] if mode=='alreadyClosed' else full
    clock = dict(known=a,short=b+1,long=b+1,alreadyClosed=b+1,tie=b).get(mode,n)
    alt = dict(hole=[phase(T,b-2),phase(b-1,end)],owner=[phase(T,a)],anchor=[phase(T-1,end)],
               subdivide=[phase(T,a+1),phase(a+1,end,True,'different')],
               label=[phase(T,end,True,'calendarClosed')],elsewhere=[phase(T,b)],
               overlap=full,otherClock=full,earlierClosure=[phase(T,end-1),phase(end-1,end,False)]).get(mode,halt)
    if mode in ('earlierChange','tie'):
        alt = [phase(T,b-1),phase(b-1,b,False),phase(b,end)]
    if mode=='earlierClosure':
        clock = b+1
    changes = [(T,True,base)]
    if mode not in ('noClock','partialTail','otherReason','merged','edge','static'):
        changes.append((clock,mode!='hole',alt))
    item = market(prices=[(101,102,100,101)],scope=(T,end),spans=base)
    if mode!='static':
        item = revisions(item,changes)
    ctx = item['context']
    dates = ctx['calendar']['dates']
    for rev in dates[0]['revisions']:
        rev['dateScope'].update(start=rev['components'][0]['start'],end=rev['components'][-1]['end'])
    if mode in ('owner','elsewhere','overlap','otherClock'):
        left,right = dict(owner=(a,end),elsewhere=(b,end),overlap=(b-2,b-1),otherClock=(end,end+STEP))[mode]
        extra = deepcopy(dates[0]['revisions'][-1])
        extra.update(supersedes=None,components=[phase(left,right)])
        extra['dateScope'].update(start=left,end=right)
        dates.append(dict(tradingDate='2020-01-02',revisions=[extra]))
    if mode!='independent':
        ctx['assurance']['kind'] = 'providerRelativeReconstructed'
    expected = None
    if mode in ('suffix','hole','overlap','owner','anchor','warm','sameBucket','earlierChange','tie'):
        expected = (_CHANGE,a,clock)
    if mode=='long':
        expected = (_CHANGE,b,b+1)
    if mode in ('noClock','partialTail','otherReason','merged','edge','otherClock','sameBucket',
                'earlierClosure','earlierChange','tie','static'):
        left = b if mode in ('earlierChange','tie') else a
        ctx['coverage'] = [dict(start=T,end=left,state='covered',reason='providerRelativeSparse'),
                           dict(start=left,end=end,state='partialTail' if mode=='partialTail' else 'covered',
                                reason='other' if mode=='otherReason' else 'calendarClosed')]
        if mode=='edge':
            ctx['coverage'][1]['start'] = b-1
        if mode in ('noClock','merged','edge','otherClock','earlierClosure'):
            opening = b if mode=='merged' else a
            expected = (_CLOSURE,opening,opening)
    start = b if mode in ('warm','hidden','merged') else a
    stop = end if mode in ('long','alreadyClosed','warm','hidden','merged','earlierClosure','earlierChange','tie') else b
    root,key = published(tmp_path/'pack',item)
    _check_execution_read(root,key,start,stop,expected,T if mode=='warm' else None,end if mode=='short' else None)
