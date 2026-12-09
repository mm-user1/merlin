"""Complete sparse encounters, phase ordering and fixed structured publication causes.

Adapted from independent T03-2 review and T03-3 audit assertions. All inputs are
fresh synthetic data or literal public contracts; no ignored evidence is imported.
"""
from copy import deepcopy
import pytest
from ._moex_account_helpers import T, STEP, H, decision, market, phase, prepared, revisions
from .test_moex_accounts_validation import reseal
from tools.pattern_lab.moex_accounts import AccountJob, run_jobs
from tools.pattern_lab.configuration_study.codec import encode, decode
from moex_execution import AccountError, execute, validate
from moex_execution.contracts import prepare_document
M=60_000
PRICE=(101,102,100,101)

def t(minute):return T+minute*M

def accepts(account,result):
    try:return validate(account,result)
    except AccountError as error:return str(error)

def routes(account,result):
    for workers in (1,2):assert run_jobs([AccountJob(account)],workers=workers)==[result]
    packed,metadata=encode(result)
    assert decode(packed,metadata)==result and validate(account,result)



def phase_account(tmp_path):
    original = [phase(T, T + STEP), phase(T + STEP, T + 2 * STEP, False, 'ordinary pause'), phase(T + 2 * STEP, T + 5 * STEP), phase(T + 5 * STEP, T + 6 * STEP, False, 'ordinary pause'), phase(T + 6 * STEP, T + 4 * H)]
    revised = [phase(T, T + 2 * STEP, False, 'withdrawn'), *original[2:]]
    item = revisions(market([(101, 102, 100, 101)] * 2, stamp=[T, T + 2 * STEP], spans=original), [(T, True, original), (T + 16 * M, True, revised)])
    ds = [decision(id='pending', targetId=f'{T + 2 * STEP}:{T + 3 * STEP}', originalRelease=T + 3 * STEP, emittedAt=T + 3 * STEP), decision(id='later', emittedAt=T + 5 * STEP)]
    account = prepared(tmp_path, item=item, decisions=ds, start=T + 3 * STEP, end=T + 7 * STEP)
    return account


def sparse_account(tmp_path,outgoing=False,restore=True):
    stamps=[T,t(5)]+([t(10)] if outgoing else [])+[t(20)]
    changes=[(T,True,[phase()]),(t(8),False,[phase(T,t(17))])]
    if restore:changes.append((t(16),True,[phase()]))
    return prepared(tmp_path,item=revisions(market([PRICE]*(len(stamps)-1)+[(104,105,103,104)],stamp=stamps),changes))


@pytest.mark.parametrize('name,notice,edge,restore,mode,outgoing,end,expected', [('restore19', 9, 23, 19, 'held', False, 30, None), ('restore20', 9, 23, 20, 'held', False, 30, None), ('restore21', 9, 23, 21, 'held', False, 30, (20, 'unknown')), ('outgoing', 9, 23, 21, 'held', True, 30, (20, 'unknown')), ('pending', 9, 23, None, 'pending', False, 30, (20, 'unknown')), ('aligned', 9, 20, None, 'flat', False, 30, (20, 'unknown')), ('atOpen', 20, 23, None, 'flat', False, 30, (20, 'unknown')), ('midFuture', 22, 23, None, 'held', False, 30, (22, 'unknown')), ('midConsumed', 22, 21, None, 'held', False, 30, (22, 'laterCalendarContradiction')), ('cutoff', 20, 18, None, 'held', False, 20, None)])
def test_unprinted_tail(tmp_path, name, notice, edge, restore, mode, outgoing, end, expected):
    stamps = [T] + ([t(5)] if mode == 'held' else []) + ([t(15)] if outgoing else []) + [t(25)]
    prices = [(104, 105, 103, 104) if x in (t(15), t(25)) else PRICE for x in stamps]
    changes = [(T, True, [phase()]), (t(notice), False, [phase(T, t(edge))])]
    if restore is not None:
        changes.append((t(restore), True, [phase()]))
    raw = revisions(market(prices, stamp=stamps), changes)
    acc = prepared(tmp_path, item=raw, decisions=[] if mode == 'flat' else [decision()], end=t(end))
    fact = acc.document()['calendarSupportLoss']
    try:
        actual = execute(acc)
        verdict = accepts(acc, actual)
    except AccountError as error:
        actual, verdict = (None, str(error))
    if expected is None:
        assert fact is None and verdict is True and actual['completed']
        assert actual['diagnostic']['equity'] == (9997200 if end == 20 else 10018200)
        return
    clock, reason = expected
    assert fact == dict(bucket=t(20), knownAt=t(notice), reason='unknown')
    assert verdict is True
    u, = actual['unavailable']
    assert (u['detectedAt'], u['knownAt'], u['reason'], u['detectedPhase']) == (t(clock), t(notice), reason, 'incoming')
    assert (u['lastSupportedTime'], u['lastSupportedPhase']) == (t(clock), 'close' if outgoing else 'coverageEnd')
    assert actual['performance'] is None and (not actual['completed']) and (actual['trades'] == [])
    held = mode == 'held'
    assert (actual['unresolvedExposure'], len(actual['fills']), actual['diagnostic']['fees']) == ((7, 1, 1400) if held else (0, 0, 0))
    assert actual['diagnostic']['equity'] == (10019600 if outgoing else 9998600 if held else 10000000)
    if mode == 'pending':
        assert actual['cancellations'] == [dict(id='signal', time=t(clock), reason='unavailablePrefix')]
    assert run_jobs([AccountJob(acc)], workers=1) == [actual]

@pytest.mark.parametrize('when,restriction,expect', [(24, False, 'unavailablePrefix'), (25, False, 'emptyFirstBlock'), (26, False, 'emptyFirstBlock'), (25, True, 'unavailablePrefix')])
def test_disposition_phase(tmp_path, when, restriction, expect):
    doc = phase_account(tmp_path).document()
    doc['decisions'][1]['emittedAt'] = t(when)
    if restriction:
        doc['restrictions'] = [dict(start=t(25), end=t(30), knownAt=t(25), reason='pause', sourceRefs=['fixture'])]
    acc = prepare_document(doc)
    result = execute(acc)
    u, = result['unavailable']
    actual = result['dispositions'][0]
    assert actual['reason'] == expect
    assert result['fills'] == [] and [s['phase'] for s in result['states']] == ['initial']
    assert (u['detectedAt'], u['detectedPhase']) == (t(when), 'incoming' if restriction else 'decision')
    verdict = accepts(acc, result)
    alt = deepcopy(result)
    if expect == 'emptyFirstBlock':
        alt['dispositions'][0].update(status='cancelled', reason='unavailablePrefix', actionAt=t(when))
        alt['cancellations'] = [dict(id='pending', time=t(when), reason='unavailablePrefix')]
        alt['decisionHistory'][1].update(phase='decision', time=t(when), disposition=dict(alt['dispositions'][0]))
    else:
        alt['dispositions'][0].update(status='expired', reason='emptyFirstBlock', actionAt=t(25))
        alt['cancellations'] = []
        alt['decisionHistory'][1].update(phase='incoming', time=t(25), disposition=dict(alt['dispositions'][0]))
    reseal(alt)
    changed = accepts(acc, alt)
    assert (verdict, changed is True) == (True, False)
    routes(acc,result)

@pytest.mark.parametrize('history,expected', [('persistent', 7), ('masked', 7), ('renewed', 12)])
def test_same_category_publication(tmp_path, history, expected):
    second = [phase(T, t(23)), phase(t(24), t(240))]
    both = [phase(T, t(21)), phase(t(22), t(23)), second[1]]
    changes = [(T, True, [phase()]), (t(7), False, second)]
    if history != 'persistent':
        changes.extend([(t(9), history == 'renewed', both if history == 'masked' else [phase()]), (t(12), False, second)])
    acc = prepared(tmp_path, item=revisions(market([PRICE], stamp=[T]), changes), decisions=[], start=t(20), end=t(30))
    result = execute(acc)
    fact = acc.document()['calendarSupportLoss']
    assert fact == dict(bucket=t(20), reason='unsupported', knownAt=t(expected))
    assert result['unavailable'][0]['knownAt'] == t(expected) and validate(acc, result)

@pytest.mark.parametrize('static_first,label', [(True, 'calendarOwnership'), (True, 'third-party note'), (False, 'calendarUnmentioned')])
def test_two_structured_causes(tmp_path, static_first, label):
    a, b = (21, 23) if static_first else (23, 21)
    spans = [phase(T, t(b)), phase(t(b + 1), t(240))]
    item = revisions(market([PRICE], stamp=[T]), [(T, True, [phase()]), (t(8), False, spans)])
    item['context']['coverage'] = [dict(start=T, end=t(a), state='covered', reason='ok'), dict(start=t(a), end=t(a + 1), state='unknown', reason=label), dict(start=t(a + 1), end=t(240), state='covered', reason='ok')]
    acc = prepared(tmp_path, item=item, decisions=[], start=t(20), end=t(30))
    result = execute(acc)
    fact = acc.document()['calendarSupportLoss']
    assert fact == dict(bucket=t(20), reason='unsupported', knownAt=None if static_first else t(8))

@pytest.mark.parametrize('representation',['omitted','unknown','tiled'])
def test_interior_hole_in_consumed_fact(tmp_path,representation):
    doc = phase_account(tmp_path).document()
    doc.update(decisions=[], targets=[], rows=[], calendarSupportLoss=None)
    doc['period'].update(start=t(5), end=t(30))
    proto = dict(start=t(0), end=t(30), state='covered', eligible=True, tradingDate='2020-01-01', blockStart=T, reason='session')

    def frame(clock, spans):
        return dict(knownAt=t(clock), segments=spans, dispositions=[], schedule=[{k: s[k] for k in ('start', 'end', 'eligible', 'reason', 'tradingDate')} | {'sourceRefs': []} for s in spans])
    spans=[{**proto,'end':t(11)},{**proto,'start':t(14)}]
    if representation!='omitted':
        spans.insert(1,{**proto,'start':t(11),'end':t(14),'state':'unknown' if representation=='unknown' else 'covered'})
    doc['frames'] = [frame(0, [proto]), frame(22, spans)]
    acc = prepare_document(doc)
    result = execute(acc)
    if representation=='tiled':assert result['completed'] and not result['unavailable']
    else:
        u,=result['unavailable']
        assert (u['reason'],u['detectedAt'],u['start'],u['end'])==('laterCalendarContradiction',t(22),t(5),t(22))
        supported=deepcopy(doc);supported['frames']=[frame(0,[proto])]
        wrong=execute(prepare_document(supported));wrong['inputId']=acc.document()['inputId'];reseal(wrong)
        assert accepts(acc,wrong) is not True
    routes(acc,result)

@pytest.mark.parametrize('interruption,positive,first_hours', [('none', True,8), ('none', False,8), ('unknown', True,8), ('eligible', True,8),('none',True,24),('none',False,24)])
def test_cutoff_run(tmp_path, interruption, positive,first_hours):
    a, m1, m2, edge = (t(26), t(26) + first_hours * H, t(26) + (first_hours+8) * H, t(26) + (first_hours+17) * H)
    first = [phase(T, a), phase(a, m1, False, 'A')]
    second = [phase(m1, m2, False, 'B')]
    if interruption == 'eligible':
        second.append(phase(m2, m2 + M, True, 'open'))
    third = [phase(m2 if interruption == 'none' else m2 + M, edge, False, 'C')]
    if positive:
        third.append(phase(edge, edge + H))
    item = market([PRICE] * 2, stamp=[T, t(5)], spans=first, scope=(T, edge + H), complete=False)
    item['context']['coverage'][0]['end'] = edge + H
    item['context']['assurance']['requestEnd'] = edge + H
    for date, pieces in [('2020-01-02', second), ('2020-01-03', third)]:
        day = deepcopy(item['context']['calendar']['dates'][0])
        day['tradingDate'] = date
        day['revisions'][0]['components'] = pieces
        item['context']['calendar']['dates'].append(day)
    acc = prepared(tmp_path, item=item, end=t(25))
    result = execute(acc)
    parts = acc.document()['frames'][0]['segments']
    facts = result['policyFailures']
    assert accepts(acc, result) is True
    if interruption == 'none':
        assert facts == [dict(reason='missedLongBreakFlatten', time=t(20), phase='incoming', flatten=t(20), start=a, reopen=edge if positive else None)]
        assert [p['tradingDate'] for p in parts if p['state'] == 'closed'] == ['2020-01-01', '2020-01-02', '2020-01-03']
    else:
        assert facts == [] and result['completed']

@pytest.mark.parametrize('restore,prior_print', [(False, False), (True, False), (True, True)])
def test_sparse_last_boundary(tmp_path, restore, prior_print):
    stamps = [T, T + STEP] + ([T + 2 * STEP] if prior_print else []) + [T + 4 * STEP]
    item = market([(101, 102, 100, 101)] * (len(stamps) - 1) + [(104, 105, 103, 104)], stamp=stamps)
    notices = [(T, True, [phase()]), (T + 8 * M, False, [phase(T, T + 17 * M)])]
    if restore:
        notices.append((T + 16 * M, True, [phase()]))
    account = prepared(tmp_path, item=revisions(item, notices))
    doc = account.document()
    observed = execute(account)
    if isinstance(observed, dict):
        accepted = accepts(account, observed)
    else:
        accepted = None
    assert doc['calendarSupportLoss'] == dict(bucket=T + 15 * M, reason='unknown', knownAt=T + 8 * M)
    assert isinstance(observed, dict) and accepted is True
    assert not observed['completed'] and observed['unavailable'][0]['detectedAt'] == T + 15 * M
    assert observed['unresolvedExposure'] == 7 and len(observed['fills']) == 1
    routes(account,observed)

@pytest.mark.parametrize('label', ['static gap', 'calendarUnmentioned'])
def test_static_coverage_source_label(tmp_path, label):
    item = revisions(market(), [(T, True, [phase()])])
    item['context']['coverage'] = [dict(start=T, end=T + 2 * STEP, state='covered', reason='declared'), dict(start=T + 2 * STEP, end=T + 4 * H, state='unknown', reason=label)]
    account = prepared(tmp_path, item=item, decisions=[])
    result = execute(account)
    assert validate(account, result)
    assert result['unavailable'][0]['knownAt'] is None

def test_gap_publication_with_other_cause(tmp_path):
    item = market([(101, 102, 100, 101)] * 3)
    item['context']['coverage'] = [dict(start=T, end=T + 16 * M, state='covered', reason='ok'), dict(start=T + 16 * M, end=T + 17 * M, state='unknown', reason='unannounced'), dict(start=T + 17 * M, end=T + 4 * H, state='covered', reason='ok')]
    item = revisions(item, [(T, True, [phase()]), (T + 8 * M, False, [phase(T, T + 18 * M)])])
    account = prepared(tmp_path, item=item, decisions=[])
    result = execute(account)
    fact = account.document()['calendarSupportLoss']
    corrected = deepcopy(result)
    corrected['unavailable'][0]['knownAt'] = T + 8 * M
    reseal(corrected)
    assert fact == dict(bucket=T + 15 * M, reason='unknown', knownAt=T + 8 * M)

@pytest.mark.parametrize('outgoing', [False, True])
def test_literal_sparse_ledger(tmp_path,outgoing):
    doc = sparse_account(tmp_path,outgoing).document()
    doc['calendarSupportLoss'] = dict(bucket=t(15), reason='unknown', knownAt=t(8))
    acc = prepare_document(doc)
    doc = acc.document()
    sizing = dict(id='signal', actionAt=t(5), qRisk=27, qFunds=7, quantity=7, unitRisk=7400)
    pending = dict(**sizing, status='pending', reason='pending')
    entered = dict(**sizing, status='entered', reason='filled', actualStopDistance=120, rewardRisk=[380, 120])
    fill = dict(kind='entry', decisionId='signal', time=t(5), phase='open', price=2020, quantity=7, fee=1400, reasons=['entry'], synthetic=False, bucket=t(5), markSource=t(5))
    states = [dict(time=t(5), phase='initial', balance=10000000, equity=10000000, quantity=0, initialReserved=0, maintenance=0, headroom=10000000, mark=None, markSource=None, markAge=None)]
    samples = [(5, 'entryAfterFee', 5), (10, 'close', 9)] + ([(10, 'incoming', 10), (15, 'close', 14)] if outgoing else [])
    for minute, name, source in samples:
        states.append(dict(time=t(minute), phase=name, balance=9998600, equity=9998600, quantity=7, initialReserved=8400000, maintenance=6300000, headroom=3698600, mark=2020, markSource=t(source), markAge=(minute - source) * M))
    coverage = [dict(start=t(a), end=t(b), knownAt=t(k), state='covered', eligible=True, tradingDate='2020-01-01', blockStart=T) for a, b, k in [(5, 8, 0), (8, 15, 8)]]
    u = dict(detectedAt=t(15), detectedPhase='incoming', start=t(15), end=t(20), knownAt=t(8), reason='unknown', targetId=None, lastSupportedTime=t(15), lastSupportedPhase='close' if outgoing else 'coverageEnd')
    lawful = dict(schema='moex.account-result.v3', inputId=doc['inputId'], sources=doc['sources'], assurance=doc['assurance'], policy={k: doc[k] for k in ('instrument', 'capital', 'reserve', 'risk', 'rules')}, dispositions=[entered], cancellations=[], fills=[fill], trades=[], states=states, breaches=[], unavailable=[u], policyFailures=[], coverage=coverage, decisionHistory=[dict(time=t(5), phase='decision', disposition=pending), dict(time=t(5), phase='entry', disposition=entered)], completed=False, economicFailure=False, unresolvedExposure=7, performance=None, diagnostic=dict(balance=9998600, equity=9998600, fees=1400, trades=0, maxExposure=7, minimumHeadroom=3698600, drawdown=[7, 50000], returnFraction=[-1400, 10000000]))
    reseal(lawful)
    wrong = execute(prepared(tmp_path/'complete', item=market([PRICE,PRICE,(104,105,103,104)],stamp=[T,t(5),t(20)])))
    wrong['inputId'] = doc['inputId']
    reseal(wrong)
    accepted, other = (accepts(acc, lawful), accepts(acc, wrong))
    observed = execute(acc)
    assert (accepted, other is True, observed == lawful) == (True, False, True)
    assert wrong["diagnostic"]["equity"]==10_018_200
    routes(acc,lawful)

def test_leading_gap_at_start(tmp_path):
    changes = [(T, True, [phase()]), (t(8), False, [phase(t(22), t(240))])]
    acc = prepared(tmp_path, item=revisions(market([PRICE], stamp=[T]), changes), start=t(20), end=t(25), decisions=[])
    fact = acc.document()['calendarSupportLoss']
    result = execute(acc)
    assert fact == dict(bucket=t(20), reason='unknown', knownAt=t(8))
    assert result['unavailable'][0]['detectedAt'] == t(20) and validate(acc, result)

@pytest.mark.parametrize('start_closed', [True, False])
def test_mixed_eligibility_needs_two_facts(tmp_path, start_closed):
    initial = [phase(T, t(20)), phase(t(20), t(25), False, 'closed'), phase(t(25), t(240))] if start_closed else [phase()]
    changed = [phase(T, t(20)), phase(t(20), t(23), False, 'same closure'), phase(t(23), t(240))]
    changes = [(T, True, initial), (t(7), True, changed)]
    acc = prepared(tmp_path, item=revisions(market([PRICE], stamp=[T]), changes), start=t(20), end=t(30), decisions=[])
    fact = acc.document()['calendarSupportLoss']
    assert fact == dict(bucket=t(20), reason='unsupported', knownAt=t(7))

def test_same_clock_lawful_replacement(tmp_path):
    doc = phase_account(tmp_path).document()
    doc['targets'][0]['contradiction'] = None
    acc = prepare_document(doc)
    result = execute(acc)
    assert result['dispositions'][0]['reason'] == 'emptyFirstBlock'
    assert result['decisionHistory'][1]['phase'] == 'incoming'
    assert (result['decisionHistory'][2]['phase'], result['decisionHistory'][2]['disposition']['status']) == ('decision', 'pending')
    assert result['cancellations'] == [dict(id='later', reason='periodEnd', time=t(35))]
    assert validate(acc, result)

@pytest.mark.parametrize('swapped', [False, True])
def test_ambiguous_snapshot_owners(tmp_path, swapped):
    raw = revisions(market([PRICE], stamp=[T]), [(T, True, [phase()])])
    region = [phase(t(21), t(24))]
    later = [phase(t(40), t(45))]
    b = revisions(market(), [(t(7), False, region), (t(12), False, later if swapped else [phase(t(21), t(24), True, 'other text')])])
    day_b = b['context']['calendar']['dates'][0]
    day_b['tradingDate'] = '2020-01-02'
    raw['context']['calendar']['dates'].append(day_b)
    if swapped:
        c = revisions(market(), [(t(12), False, region)])
        day_c = c['context']['calendar']['dates'][0]
        day_c['tradingDate'] = '2020-01-03'
        raw['context']['calendar']['dates'].append(day_c)
    account = prepared(tmp_path, item=raw, decisions=[], start=t(20), end=t(25))
    result = execute(account)
    fact = account.document()['calendarSupportLoss']
    assert fact == dict(bucket=t(20), reason='unsupported', knownAt=t(12 if swapped else 7))

@pytest.mark.parametrize('day', [24, 25])
def test_irrelevant_future_break(tmp_path, day):

    def make(hours):
        ends = [27, 29, 32, 36]
        pieces = [phase(t(a), t(b), True, f'label{a}') for a, b in zip([0, *ends[:-1]], ends)]
        edge = t(36 + 60 * hours)
        pieces += [phase(t(36), edge, False, 'closed'), phase(edge, edge + STEP * 2)]
        return prepared(tmp_path / str(hours), item=market([PRICE] * 2, stamp=[T, t(5)], spans=pieces, scope=(T, edge + STEP * 2)), end=t(25))
    acc = make(day)
    other = make(26)
    result = execute(acc)
    assert accepts(acc, result) is True and result['completed'] and (not result['policyFailures'])
    assert other.document()['inputId'] == acc.document()['inputId'] and execute(other) == result

def test_reconstructed_clock_consistency(tmp_path):
    item = market()
    item['context']['coverage'] = [dict(start=T, end=T + 2 * STEP, state='covered', reason='ok'), dict(start=T + 2 * STEP, end=T + 4 * H, state='unknown', reason='static')]
    original = prepared(tmp_path, item=item)
    doc = original.document()
    assert doc['assurance']['calendarMode'] == 'reconstructedZeroLatency'
    assert doc['calendarSupportLoss']['knownAt'] is None
    doc['calendarSupportLoss']['knownAt'] = 0
    try:
        contrary = prepare_document(doc)
        result = execute(contrary)
        accepted = validate(contrary, result)
    except AccountError:
        return
    pytest.fail('validated a real publication on a reconstruction')


@pytest.mark.parametrize('mode,clock,accepted',[('reconstructed',None,True),('reconstructed',0,False),('reconstructed',8,False),('evidenced',0,True)])
def test_publication_mode_even_when_witness_unused(tmp_path,mode,clock,accepted):
    item=market()
    item['context']['coverage']=[dict(start=T,end=t(10),state='covered',reason='ok'),dict(start=t(10),end=T+4*H,state='unknown',reason='static')]
    if mode=='evidenced':item=revisions(item,[(T,True,[phase()])])
    doc=prepared(tmp_path,item=item).document()
    doc['calendarSupportLoss']['knownAt']=None if clock is None else 0 if clock==0 else t(clock)
    # An earlier incoming restriction makes the unconditional witness unused.
    doc['restrictions']=[dict(start=t(5),end=t(10),knownAt=T,reason='earlier',sourceRefs=['fixture'])]
    if accepted:
        acc=prepare_document(doc);result=execute(acc)
        assert validate(acc,result) and result['unavailable'][0]['detectedAt']==t(5)
    else:
        with pytest.raises(AccountError,match='publication must be null'):prepare_document(doc)

@pytest.mark.parametrize('change', [False, True])
def test_closed_span_preserves_its_owner(tmp_path, change):
    midnight = T + 24 * H
    notice = midnight + STEP

    def definitions(boundary):
        early = [phase(T, T + 2 * STEP), phase(T + 2 * STEP, boundary, False, 'closed')]
        late = [phase(boundary, midnight + 3 * STEP, False, 'closed'), phase(midnight + 3 * STEP, midnight + H)]
        return (early, late)
    first, second = definitions(midnight)
    new_first, new_second = definitions(midnight + STEP)
    base = market([(101, 102, 100, 101)], stamp=[T], spans=first, scope=(T, midnight + H), complete=False)
    first_item = revisions(base, [(T, False, first)] + ([(notice, False, new_first)] if change else []))
    second_item = revisions(base, [(T, False, second)] + ([(notice, False, new_second)] if change else []))
    day = second_item['context']['calendar']['dates'][0]
    day['tradingDate'] = '2020-01-02'
    first_item['context']['calendar']['dates'].append(day)
    account = prepared(tmp_path, item=first_item, decisions=[], start=midnight - STEP, end=midnight + 2 * STEP)
    result = execute(account)
    assert validate(account, result)
    assert any(p['start']==midnight and p['tradingDate']=='2020-01-02' for p in result['coverage'])
    wrong=deepcopy(result)
    for p in wrong['coverage']:
        if p['start']==midnight:p['tradingDate']='2020-01-01'
    reseal(wrong)
    assert accepts(account,wrong) is not True
    if change:
        u,=result['unavailable']
        assert (u['reason'],u['detectedAt'],u['start'],u['end'])==('laterCalendarContradiction',notice,midnight,notice)
    else:
        assert any((p['start'] <= midnight < p['end'] and p['tradingDate'] == '2020-01-02' for p in result['coverage']))
