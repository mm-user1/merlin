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
