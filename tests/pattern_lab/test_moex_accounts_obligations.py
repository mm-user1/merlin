"""Eligible replacement, local publication and distinct shared-opening obligations.

Retained independent review/audit assertions, using fresh synthetic preparations.
No ignored evidence is imported by these maintained tests.
"""
from copy import deepcopy
import pytest
from ._moex_account_helpers import T, STEP, H, decision, market, phase, prepared, revisions
from .test_moex_accounts_validation import reseal
from .test_moex_accounts_encounters import routes
from tools.pattern_lab.moex_accounts import AccountJob, run_jobs
from tools.pattern_lab.configuration_study.codec import encode, decode
from moex_execution import execute, validate, AccountError
from moex_execution.contracts import prepare_document
from moex_execution.execution import breaks
PRICE=(101,102,100,101)
MINUTE=M=60_000


def after_reopening(path, include_stale=True):
    reopen = T + 24 * H + STEP
    end = reopen + 4 * STEP
    periods = [phase(T, T + STEP), phase(T + STEP, reopen, False), phase(reopen, end)]
    item = market([PRICE] * 3, stamp=[T, reopen, reopen + 2 * STEP], spans=periods, scope=(T, end))
    fresh = decision(id='fresh', targetId=f'{reopen}:{reopen + STEP}', originalRelease=reopen + STEP, emittedAt=reopen + STEP)
    stale = decision(id='stale', emittedAt=reopen + STEP + MINUTE)
    return prepared(path, item=item, decisions=[fresh, stale] if include_stale else [fresh], start=reopen, end=end)

@pytest.mark.parametrize('which', ['fresh-only', 'lawful', 'flat-alternative', 'direct', 'spawn'])
def test_suppressed_emission_during_pending(tmp_path, which):
    acc = after_reopening(tmp_path, include_stale=which != 'fresh-only')
    result = execute(acc)
    assert result['diagnostic']['equity'] == 9997200 and result['completed']
    assert [f['quantity'] for f in result['fills']] == [7, 7]
    assert result['dispositions'][0]['reason'] == 'filled' and result['cancellations'] == []
    if which == 'fresh-only':
        assert validate(acc, result)
        return
    assert result['dispositions'][1]['reason'] == 'staleBeforeReopen'
    if which in ('direct', 'spawn'):
        assert run_jobs([AccountJob(acc)], workers=1 if which == 'direct' else 2) == [result]
    elif which == 'lawful':
        assert validate(acc, result)
        packed, metadata = encode(result)
        assert decode(packed, metadata) == result
    else:
        alternative = deepcopy(result)
        first = alternative['decisionHistory'][0]['disposition']
        stale = alternative['dispositions'][1]
        cancellation = dict(first, actionAt=stale['actionAt'], reason='replaced', status='cancelled')
        alternative.update(dispositions=[cancellation, stale], cancellations=[dict(id='fresh', time=stale['actionAt'], reason='replaced')], decisionHistory=[alternative['decisionHistory'][0], dict(time=stale['actionAt'], phase='decision', disposition=cancellation), dict(time=stale['actionAt'], phase='decision', disposition=stale)], states=alternative['states'][:1], fills=[], trades=[])
        facts = dict(balance=10000000, equity=10000000, fees=0, trades=0, maxExposure=0, minimumHeadroom=10000000, drawdown=[0, 1], returnFraction=[0, 10000000])
        alternative.update(diagnostic=facts, performance=facts)
        reseal(alternative)
        with pytest.raises(AccountError):
            validate(acc, alternative)

@pytest.mark.parametrize('remote_clock', [None, 0, 1])
def test_unannounced_account_interval(tmp_path, remote_clock):
    item = revisions(market([PRICE], stamp=[T]), [(T + 22 * MINUTE, True, [phase()])])
    if remote_clock is not None:
        day = deepcopy(item['context']['calendar']['dates'][0])
        day['tradingDate'] = '2019-12-31'
        a, b = (T - 24 * H, T - 23 * H)
        day['revisions'][0].update(knownAt=remote_clock, components=[phase(a, b)], dateScope=dict(start=a, end=b, sourceRefs=['previous day']))
        item['context']['calendar']['dates'].append(day)
    acc = prepared(tmp_path, item=item, decisions=[], start=T + 20 * MINUTE, end=T + 25 * MINUTE)
    fact = acc.document()['calendarSupportLoss']
    result = execute(acc)
    assert validate(acc, result) and result['unavailable'][0]['knownAt'] == fact['knownAt']
    assert fact == dict(bucket=T + 20 * MINUTE, reason='unknown', knownAt=None)

@pytest.mark.parametrize('publication', [0, T])
def test_first_published_trailing_edge(tmp_path, publication):
    item = revisions(market([PRICE] * 3), [(publication, False, [phase(T, T + 15 * MINUTE)])])
    acc = prepared(tmp_path, item=item, decisions=[])
    fact = acc.document()['calendarSupportLoss']
    assert fact == dict(bucket=T + 15 * MINUTE, reason='unknown', knownAt=publication)

def t(minute):
    return T + minute * M

@pytest.mark.parametrize('transfer', [False, True])
def test_gap_between_closed_pieces(tmp_path, transfer):
    before = [phase(T, t(20)), phase(t(20), t(25), False), phase(t(25), t(240))]
    after = [before[0], phase(t(20), t(21), False), phase(t(24), t(25), False), before[-1]]
    notices = [(T, True, before), (t(7), False, after)]
    if transfer:
        notices.append((t(12), False, [after[0], *after[2:]]))
    item = revisions(market([PRICE], stamp=[T]), notices)
    if transfer:
        second = deepcopy(item['context']['calendar']['dates'][0])
        second['tradingDate'] = '2020-01-02'
        second['revisions'] = [dict(second['revisions'][0], complete=False, knownAt=t(12), components=[after[1]])]
        item['context']['calendar']['dates'].append(second)
    account = prepared(tmp_path, item=item, decisions=[], start=t(20), end=t(25))
    result = execute(account)
    assert validate(account, result)
    fact = account.document()['calendarSupportLoss']
    assert fact == dict(bucket=t(20), reason='unsupported', knownAt=t(7))

@pytest.mark.parametrize('printed', [True, False])
def test_two_long_closures_with_one_minute_between(tmp_path, printed):
    a = t(25)
    reopen = a + 24 * H
    b = reopen + M
    edge = b + 24 * H
    spans = [phase(T, a), phase(a, reopen, False), phase(reopen, b), phase(b, edge, False), phase(edge, edge + H)]
    stamps = [T, t(5)] + ([t(20)] if printed else [])
    item = market([PRICE] * len(stamps), stamp=stamps, spans=spans, scope=(T, edge + H))
    account = prepared(tmp_path, item=item, decisions=[decision()], end=reopen + STEP)
    result = execute(account)
    assert result['unavailable'][0]['detectedAt'] == reopen
    assert result['unresolvedExposure'] == (0 if printed else 7)
    assert validate(account, result)

@pytest.mark.parametrize('cutoff,fragment', [(1470, 1), (25, 1), (25, 10)])
def test_shared_opening_is_still_due_before_cutoff(tmp_path, cutoff, fragment):
    reopen = 25 + 1440
    second = reopen + fragment
    last = second + 1440
    spans = [phase(T, t(25)), phase(t(25), t(reopen), False), phase(t(reopen), t(second)), phase(t(second), t(last), False), phase(t(last), t(last + 60))]
    item = market([PRICE] * 2, stamp=[T, t(5)], spans=spans, scope=(T, t(last + 60)))
    account = prepared(tmp_path, item=revisions(item, [(T, True, spans)]), decisions=[decision()], end=t(cutoff))
    frame = account.document()['frames'][-1]
    observed = [int((b['start'] - T) // 60000) for b in breaks(frame) if b['flatten'] == t(20)]
    result = execute(account)
    assert observed == ([25, second] if fragment == 1 else [25])
    assert len(result['policyFailures']) == (2 if fragment == 1 else 1)
    assert result['diagnostic']['fees'] == (1400 if cutoff == 1470 else 2800)
    assert validate(account, result)

@pytest.mark.parametrize('scope_end,expected', [(15, None), (240, T)])
def test_initial_partial_scope_at_distant_empty_bucket(tmp_path, scope_end, expected):
    item = market([PRICE], stamp=[T], scope=(T, t(scope_end)))
    item = revisions(item, [(T, False, [phase(T, t(15))])])
    account = prepared(tmp_path, item=item, decisions=[], start=t(20), end=t(25))
    fact = account.document()['calendarSupportLoss']
    assert fact == dict(bucket=t(20), reason='unknown', knownAt=expected)

def test_later_single_gap_competes_with_earlier_relational_pair(tmp_path):
    mixed = [phase(T, t(20)), phase(t(20), t(21), False), phase(t(21), t(240))]
    with_gap = [*mixed[:2], phase(t(21), t(23)), phase(t(24), t(240))]
    item = revisions(market([PRICE], stamp=[T]), [(T, True, [phase()]), (t(7), True, mixed), (t(12), False, with_gap)])
    account = prepared(tmp_path, item=item, decisions=[], start=t(20), end=t(25))
    fact = account.document()['calendarSupportLoss']
    assert fact == dict(bucket=t(20), reason='unsupported', knownAt=t(12))


@pytest.mark.parametrize('kind', ['multiple', 'same-opening', 'replacement', 'zero', 'contradiction'])
def test_pending_replacement_eligibility(tmp_path, kind):
    doc = after_reopening(tmp_path).document()
    r = T + 24 * H + STEP
    stale = doc['decisions'][1]
    if kind == 'multiple':
        # A distinct earlier target provides a second independently stale emission.
        target = deepcopy(doc['targets'][0])
        target.update(id=f'{T-STEP}:{T}', start=T-STEP, end=T, availableAt=T)
        target['spans'] = [dict(start=T-STEP,end=T,blockStart=T-STEP)]
        doc['period']['warmupStart'] = T-STEP
        doc['targets'].append(target)
        doc['decisions'].append(dict(stale, id='another', targetId=target['id'],
                                     originalRelease=T, emittedAt=r+7*M))
    elif kind == 'same-opening':
        stale['emittedAt'] = r+2*STEP
    else:
        stale['originalRelease'] = r+STEP+M
        if kind == 'zero':
            stale['bandHigh'] = 2_000_000  # Internal ticks: risk sizing is exactly zero.
            stale['target'] = 3_000_000
        if kind == 'contradiction':
            target = next(x for x in doc['targets'] if x['id'] == stale['targetId'])
            target['contradiction'] = dict(knownAt=r+STEP, reason='definitionChanged',start=target['start'],end=target['end'])
    acc = prepare_document(doc)
    result = execute(acc)
    assert validate(acc, result)
    if kind in ('multiple', 'same-opening'):
        assert result['diagnostic']['equity'] == 9997200 and result['cancellations'] == []
        assert [x['reason'] for x in result['dispositions'][1:]] == ['staleBeforeReopen']*(2 if kind == 'multiple' else 1)
    elif kind == 'contradiction':
        assert not result['fills'] and result['unavailable'][0]['detectedPhase'] == 'decision'
        assert all(x['reason'] != 'replaced' for x in result['cancellations'])
    else:
        assert result['cancellations'][0] == dict(id='fresh', time=r+STEP+M, reason='replaced')
        assert result['dispositions'][1]['reason'] == ('zeroQuantity' if kind == 'zero' else 'filled')
        assert result['diagnostic']['equity'] == (10000000 if kind == 'zero' else 9997200)
    if kind == 'replacement':
        routes(acc, result)


@pytest.mark.parametrize('kind,expected', [('null-distant', None), ('null-edge', T),
    ('changed-edge', 8), ('relabel-remote', T), ('withdrawn', 8)])
def test_local_missing_window_witness(tmp_path, kind, expected):
    first = [phase(T, t(15))]
    notices = [(T, False, first)]
    if kind == 'changed-edge':
        notices.append((t(8), False, [phase(T, t(18))]))
    if kind == 'relabel-remote':
        notices.append((t(8), False, [phase(T, t(15), True, 'new label')]))
    if kind == 'withdrawn':
        notices = [(T, False, [phase()]), (t(8), False, first)]
    item = revisions(market([PRICE], stamp=[T]), notices)
    day = item['context']['calendar']['dates'][0]
    if kind.startswith('null') or kind == 'withdrawn':
        for rev in day['revisions']:
            rev['dateScope'] = None
    if kind in ('changed-edge', 'relabel-remote'):
        remote = deepcopy(day)
        remote['tradingDate'] = '2019-12-31'
        remote['revisions'] = [dict(day['revisions'][0], knownAt=t(8), components=[phase(T-24*H,T-23*H)], dateScope=None)]
        item['context']['calendar']['dates'].append(remote)
    start = t(15 if kind == 'null-edge' else 20)
    acc = prepared(tmp_path, item=item, decisions=[], start=start, end=start+STEP)
    assert acc.document()['calendarSupportLoss'] == dict(bucket=start, reason='unknown', knownAt=t(8) if expected == 8 else expected)
    assert validate(acc, execute(acc))


def test_restored_closed_gap_renews_selected_cause(tmp_path):
    closed = [phase(T,t(20)),phase(t(20),t(25),False),phase(t(25),t(240))]
    gap = [closed[0],phase(t(20),t(21),False),phase(t(24),t(25),False),closed[-1]]
    item = revisions(market([PRICE],stamp=[T]), [(T,True,closed),(t(7),False,gap),(t(9),True,closed),(t(12),False,gap)])
    acc = prepared(tmp_path,item=item,decisions=[],start=t(20),end=t(25))
    assert acc.document()['calendarSupportLoss'] == dict(bucket=t(20),reason='unsupported',knownAt=t(12))
    assert validate(acc,execute(acc))


@pytest.mark.parametrize('kind', ['long', 'short', 'printed', 'flat', 'distinct', 'late',
    'rescinded-before', 'rescinded-at', 'at-end', 'incoming-stop', 'latched'])
def test_distinct_shared_opening_failure_inventory(tmp_path, kind):
    second = 1475 if kind == 'distinct' else 1466
    edge = second+1440
    one = [phase(T,t(25)),phase(t(25),t(1465),False),phase(t(1465),t(edge+60))]
    both = [*one[:2],phase(t(1465),t(second)),phase(t(second),t(edge),False),phase(t(edge),t(edge+60))]
    notices = [(T,True,one if kind in ('late','at-end') else both)]
    if kind in ('late','at-end'):
        notices.append((t(22 if kind == 'late' else 25),True,both))
    if kind.startswith('rescinded'):
        notices.append((t(19 if kind.endswith('before') else 20),True,one))
    if kind == 'latched':
        notices.append((t(22),True,one))
    stamps = [T,t(5)]+([t(20)] if kind == 'printed' else [])
    item = revisions(market([PRICE]*len(stamps),stamp=stamps,spans=both,scope=(T,t(edge+60))),notices)
    acc = prepared(tmp_path,item=item,decisions=[] if kind == 'flat' else [decision()],end=t(1470 if kind == 'long' else 25))
    if kind == 'incoming-stop':
        doc = acc.document()
        doc['restrictions'] = [dict(start=t(20),end=t(25),knownAt=T,reason='pause',sourceRefs=['fixture'])]
        acc = prepare_document(doc)
    result = execute(acc)
    def failure(start,reopen,when=20):
        return dict(reason='lateKnownBreakNoOpportunity' if when == 22 else 'missedLongBreakFlatten',
                    time=t(when),phase='incoming',flatten=t(20),start=t(start),reopen=t(reopen))
    expected = [] if kind in ('printed','flat','incoming-stop') else [failure(25,1465)]
    if kind in ('long','short','late','latched'):
        expected.append(failure(1466,2906,22 if kind == 'late' else 20))
    assert result['policyFailures'] == expected
    fees = 0 if kind == 'flat' else 1400 if kind in ('long','incoming-stop') else 2800
    assert result['diagnostic']['fees'] == fees and result['diagnostic']['equity'] == 10000000-fees
    assert len(result['fills']) == (0 if kind == 'flat' else 1 if kind in ('long','incoming-stop') else 2)
    assert result['unresolvedExposure'] == (7 if kind in ('long','incoming-stop') else 0)
    assert result['performance'] is None if expected or kind == 'incoming-stop' else result['completed']
    assert validate(acc,result)
    if kind in ('long','short'):
        for mutation in ('omit','duplicate','retime','fee'):
            wrong = deepcopy(result)
            if mutation == 'omit':wrong['policyFailures'].pop()
            elif mutation == 'duplicate':wrong['policyFailures'].append(deepcopy(expected[0]))
            elif mutation == 'retime':wrong['policyFailures'][1]['time'] += M
            else:wrong['fills'][0]['fee'] += 1400; wrong['diagnostic']['fees'] += 1400
            reseal(wrong)
            with pytest.raises(AccountError):validate(acc,wrong)
        routes(acc,result)
