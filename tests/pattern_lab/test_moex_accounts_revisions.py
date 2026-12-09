"""Fresh review checks. Assertions express the released contract; pytest failures are findings."""
import json
from copy import deepcopy
from pathlib import Path
import pytest
from tests.pattern_lab._moex_account_helpers import T, STEP, H, decision, market, phase, policy, prepared, revisions
from tests.pattern_lab.test_moex_accounts_validation import reseal
from moex_execution import AccountError, PreparedAccount, execute, validate
from moex_execution.contracts import prepare_document
MIN = 60000

def verdict(item, result):
    try:
        return validate(item, result)
    except AccountError as error:
        return str(error)

def test_revision_extends_first_block(tmp_path):
    original = [phase(T, T + 2 * STEP), phase(T + 2 * STEP, T + 3 * STEP, False, 'pause'), phase(T + 3 * STEP, T + 4 * H)]
    item = market([(101, 102, 100, 101)] * 2, stamp=[T, T + 3 * STEP])
    item = revisions(item, [(T, True, original), (T + 8 * MIN, True, [phase()])])
    account = prepared(tmp_path / 'scheduled', item=item)
    lawful = execute(account)
    assert lawful['fills'][0]['time'] == T + 3 * STEP
    flat = execute(prepared(tmp_path / 'flat', item=item, decisions=[]))
    expiry = dict(lawful['decisionHistory'][0]['disposition'], status='expired', reason='emptyFirstBlock', actionAt=T + 2 * STEP)
    flat.update(inputId=lawful['inputId'], dispositions=[expiry], decisionHistory=[lawful['decisionHistory'][0], dict(time=T + 2 * STEP, phase='incoming', disposition=expiry)])
    reseal(flat)
    live_verdict, flat_verdict = (verdict(account, lawful), verdict(account, flat))
    assert (live_verdict, flat_verdict is True) == (True, False)

def test_two_consumed_origins_withdrawn_together(tmp_path):
    initial = [phase(T, T + 2 * STEP), phase(T + 2 * STEP, T + 3 * STEP, False, 'pause'), phase(T + 3 * STEP, T + 4 * H)]
    withdrawn = [phase(T, T + 3 * STEP, False, 'withdrawn'), phase(T + 3 * STEP, T + 4 * H)]
    stamps = [T, T + STEP, T + 3 * STEP, T + 4 * STEP, T + 5 * STEP]
    item = revisions(market([(101, 102, 100, 101)] * len(stamps), stamp=stamps, spans=initial), [(T, True, initial), (T + 5 * STEP, True, withdrawn)])
    ds = [decision(id='newer', targetId=f'{T + STEP}:{T + 2 * STEP}', originalRelease=T + 2 * STEP, emittedAt=T + 3 * STEP), decision(id='older', emittedAt=T + 4 * STEP)]
    account = prepared(tmp_path, item=item, start=T + 3 * STEP, end=T + 6 * STEP, decisions=ds, scenario=policy(reserve='100000'))
    result = execute(account)
    assert [d['reason'] for d in result['dispositions']] == ['zeroQuantity'] * 2
    assert result['unavailable'][0]['detectedAt'] == T + 5 * STEP
    observed = verdict(account, result)
    assert observed is True

def test_preannounced_unsupported_interval_keeps_publication(tmp_path):
    truncated = [phase(T, T + 3 * STEP)]
    item = revisions(market(), [(T, True, [phase()]), (T + 8 * MIN, False, truncated)])
    account = prepared(tmp_path, item=item)
    result = execute(account)
    unavailable = result['unavailable'][0]
    assert unavailable['detectedAt'] == T + 3 * STEP
    observed = verdict(account, result)
    assert (unavailable['knownAt'], observed) == (T + 8 * MIN, True)

def test_adjacent_closed_components_preserve_true_reopen(tmp_path):
    cutoff = T + 25 * MIN
    start = cutoff + MIN
    middle, reopen = (start + 24 * H, start + 25 * H)
    old = [phase(T, start), phase(start, middle, False, 'closure'), phase(middle, reopen, False, 'maintenance'), phase(reopen, reopen + H)]
    item = market([(101, 102, 100, 101)] * 2, stamp=[T, T + STEP], spans=old, scope=(T, reopen + H))
    account = prepared(tmp_path, item=item, end=cutoff)
    result = execute(account)
    failure = result['policyFailures'][0]
    observed = verdict(account, result)
    assert (failure['reopen'], observed) == (reopen, True)

def test_terminal_bucket_relationship(tmp_path):
    account = prepared(tmp_path)
    result = execute(account)
    fill = result['fills'][-1]
    assert fill['synthetic'] and fill['bucket'] is None
    fill['bucket'] = account.document()['period']['end'] + STEP
    observed = verdict(account, reseal(result))
    assert observed is not True

def test_provider_reference_contract(tmp_path):
    doc = prepared(tmp_path).document()
    doc['provenance']['cardFinancial']['references'] = [' ']
    with pytest.raises(AccountError):
        prepare_document(doc)

def test_wire_overlong_integer_error():
    raw = b'{"schema":"moex.account-input.v3","capital":' + b'9' * 4500 + b'}'
    with pytest.raises(AccountError):
        PreparedAccount(raw)

"""Paired schedule checks and strict reader preservation on released local fixtures."""
import json
from pathlib import Path
import pandas as pd
import pytest
from tests.pattern_lab._moex_account_helpers import T, STEP, H, decision, market, phase, prepared, revisions
from tests.pattern_lab.test_moex_accounts_validation import reseal
from moex_execution import AccountError, execute, validate
from data_provider import moex_calendar, moex_data
from data_provider.errors import DataError
MIN = 60000

def verdict(account, result):
    try:
        return validate(account, result)
    except AccountError as error:
        return str(error)

def test_revision_shortens_first_block(tmp_path):
    shortened = [phase(T, T + 2 * STEP), phase(T + 2 * STEP, T + 3 * STEP, False, 'pause'), phase(T + 3 * STEP, T + 4 * H)]
    prices = [(101, 102, 100, 101), (101, 105, 100, 104)]
    item = revisions(market(prices, stamp=[T, T + 3 * STEP], spans=shortened), [(T, True, [phase()]), (T + 8 * MIN, True, shortened)])
    account = prepared(tmp_path / 'actual', item=item)
    lawful = execute(account)
    assert lawful['dispositions'][0]['reason'] == 'emptyFirstBlock' and (not lawful['trades'])
    later = prepared(tmp_path / 'later', item=item, decisions=[decision(emittedAt=T + 3 * STEP)])
    wrong = execute(later)
    assert validate(later, wrong)
    wrong['inputId'] = lawful['inputId']
    assert wrong['coverage'] == lawful['coverage']
    wrong['decisionHistory'][0]['time'] = T + STEP
    wrong['decisionHistory'][0]['disposition']['actionAt'] = T + STEP
    reseal(wrong)
    live_verdict, trade_verdict = (verdict(account, lawful), verdict(account, wrong))
    assert (live_verdict, trade_verdict is True) == (True, False)

def test_irrelevant_postcutoff_break_beyond_whole_openings(tmp_path):
    cutoff = T + 25 * MIN
    finishes = [27, 29, 32, 34, 36]
    parts = []
    a = T
    for i, minute in enumerate(finishes):
        b = T + minute * MIN
        parts.append(phase(a, b, True, 'session-' + str(i)))
        a = b
    observed = []
    for hours in [24, 25]:
        reopen = a + hours * H
        spans = parts + [phase(a, reopen, False, 'closure'), phase(reopen, reopen + H)]
        account = prepared(tmp_path / str(hours), item=market(spans=spans, scope=(T, reopen + H)), end=cutoff)
        result = execute(account)
        assert validate(account, result)
        observed.append(dict(inputId=result['inputId'], frames=account.document()['frames'], financial={k: v for k, v in result.items() if k not in ('resultId', 'inputId')}))
    assert observed[0]['financial'] == observed[1]['financial']
    assert observed[0]['inputId'] == observed[1]['inputId']

@pytest.mark.parametrize('withdraw', [False, True])
def test_optional_collector_strict_and_permissive_agree(withdraw):
    end = T + 5 * STEP
    item = market()
    if withdraw:
        item = revisions(item, [(T, True, [phase()]), (T + 3 * STEP, True, [phase(T, T + STEP, False, 'withdrawn'), phase(T + STEP, T + 4 * H)])])
    key = f'{T}:{T + STEP}'
    for strict in (False, True):
        results = []
        for collector in (None, {key: None}):
            try:
                result = moex_calendar.evaluate(item['rows'], item['context'], start=T + STEP, end=end, warmupStart=T, timeframeMinutes=5, strict=strict, releaseEvidence=collector)
            except DataError as error:
                result = (type(error).__name__, error.error_code, str(error))
            results.append(result)
            if collector is not None:
                assert collector[key]['availableAt'] == T + STEP
                assert (collector[key]['contradiction'] is not None) == withdraw
        assert results[0] == results[1]
        if strict and withdraw:
            assert results[0][1] == 'calendarRevisionConflict'
