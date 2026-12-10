"""Schedule geometry and minimal semantic publication facts, through real preparation."""
from copy import deepcopy
import pytest
from ._moex_account_helpers import T, STEP, market, phase, prepared, revisions
from .test_moex_accounts_validation import reseal
from .test_moex_accounts_encounters import routes
from moex_execution import execute, validate, AccountError
from moex_execution.contracts import prepare_document
PRICE=(101,102,100,101)


def short_pause(tmp_path, coverage='covered', bridge='minute'):
    a,b=(35,40) if bridge in ('whole','split','seam') else (36,41) if bridge=='unaligned' else (35,36)
    spans=[phase(T,t(25)),phase(t(25),t(a),False)]
    if bridge!='gap':spans.append(phase(t(a),t(b)))
    spans += [phase(t(b),t(b+1440),False),phase(t(b+1440),t(b+1500))]
    prices=[PRICE,PRICE,(101,104,100,103)]
    item=revisions(market(prices,stamp=[T,t(5),t(20)],spans=spans,scope=(T,t(b+1500))),[(T,bridge!='gap',spans)])
    split=37 if bridge in ('split','seam') else a
    item['context']['coverage']=[dict(start=T,end=t(split),state='covered',reason='ok'),dict(start=t(split),end=t(b),state=coverage,reason='future prices'),dict(start=t(b),end=t(b+1500),state='covered',reason='ok')]
    if bridge=='ambiguous':add_date(item,[(T,False,[phase(t(a),t(b))])])
    if bridge=='seam':
        item['context']['calendar']['dates'][0]['revisions'][0].update(complete=False,components=[spans[0],spans[1],phase(t(a),t(37)),*spans[3:]])
        add_date(item,[(T,False,[phase(t(37),t(b))])])
    return prepared(tmp_path,item=item,end=t(25))


@pytest.mark.parametrize('coverage,bridge,equity', [('covered','minute',9997200),('unknown','minute',9997200),
    ('partialTail','minute',9997200),('mixedUnresolved','minute',9997200),('covered','gap',10011200),
    ('covered','ambiguous',10011200),('unknown','whole',10011200),('unknown','split',10011200),
    ('unknown','seam',9997200),('unknown','unaligned',9997200)])
def test_scheduled_geometry_is_not_price_support(tmp_path,coverage,bridge,equity):
    acc=short_pause(tmp_path,coverage,bridge);result=execute(acc)
    assert validate(acc,result)
    exit=result['fills'][1]
    assert [f['quantity'] for f in result['fills']]==[7,7]
    assert result['diagnostic']['fees']==2800 and result['diagnostic']['equity']==equity
    assert (exit['time'],exit['price'],exit['reasons']) == ((t(20),2020,['longBreak']) if equity==9997200 else (t(25),2060,['syntheticTerminal']))
    if coverage=='unknown' and bridge=='minute':routes(acc,result)


@pytest.mark.parametrize('constructed',[False,True])
@pytest.mark.parametrize('coverage',['covered','unknown'])
def test_same_input_rejects_coherent_terminal_alternative(tmp_path,constructed,coverage):
    acc=short_pause(tmp_path/'actual',coverage)
    if constructed:
        doc=short_pause(tmp_path/'geometry').document()
        for s in doc['frames'][0]['segments']:
            if s['start']==t(35):s['state']=coverage
        doc['provenance']=acc.document()['provenance'];acc=prepare_document(doc)
    lawful=execute(acc)
    assert validate(acc,lawful) and lawful['diagnostic']['equity']==9997200
    # A complete, independently coherent terminal ledger on a schedule without
    # the long closure supplies all fills/trades/samples/money, not a seal error.
    alternative=execute(short_pause(tmp_path/'terminal',bridge='gap'))
    assert alternative['diagnostic']['equity']==10011200
    alternative['inputId']=acc.document()['inputId'];reseal(alternative)
    with pytest.raises(AccountError):validate(acc,alternative)


def test_irrelevant_short_tail_does_not_change_scoped_identity(tmp_path):
    accounts=[];results=[]
    def spans(last):
        return [phase(T,t(25)),phase(t(25),t(1465),False),phase(t(1465),t(1466)),phase(t(1466),t(last),False),phase(t(last),t(1540))]
    for revised in (False,True):
        notices=[(T,True,spans(1476))]+([(t(12),True,spans(1481))] if revised else [])
        item=revisions(market([PRICE]*2,stamp=[T,t(5)],spans=spans(1476),scope=(T,t(1540))),notices)
        acc=prepared(tmp_path/str(revised),item=item,end=t(25));result=execute(acc)
        assert validate(acc,result)
        accounts.append(acc.document());results.append(result)
    assert accounts[0]['frames']==accounts[1]['frames']
    assert [f['knownAt'] for f in accounts[0]['frames']]==[T]
    assert accounts[0]['frames'][0]['segments'][-1]['end']==t(1465)+1
    assert accounts[0]['inputId']==accounts[1]['inputId'] and results[0]==results[1]
    assert results[0]['diagnostic']['equity']==9997200 and len(results[0]['policyFailures'])==1


@pytest.mark.parametrize('support',['empty','unknown','quarantined','zero'])
def test_required_opening_never_falls_back_to_older_print(tmp_path,support):
    edge=t(1465);spans=[phase(T,t(25)),phase(t(25),edge,False),phase(edge,edge+STEP)]
    stamps=[T,t(5),t(15)]+([t(20)] if support in ('quarantined','zero') else [])
    item=revisions(market([PRICE]*len(stamps),stamp=stamps,spans=spans,scope=(T,edge+STEP)),[(T,True,spans)])
    if support=='unknown':item['context']['coverage']=[dict(start=T,end=t(20),state='covered',reason='ok'),dict(start=t(20),end=edge+STEP,state='unknown',reason='missing')]
    if support=='quarantined':
        item=revisions(item,[(T,True,spans),(t(20),False,[phase(T,t(20)),*spans[1:]])])
        add_date(item,[(t(20),False,[phase(t(20),t(25))])])
    if support=='zero':item['rows'].loc[len(stamps)-1,'volumeContracts']=0
    acc=prepared(tmp_path,item=item,end=t(25));result=execute(acc)
    assert validate(acc,result)
    assert not any(f['kind']=='exit' and f['time']==t(15) for f in result['fills'])
    if support=='empty':
        assert result['policyFailures'][0]['time']==t(20) and result['fills'][-1]['time']==t(25)
    else:
        assert result['unavailable'][0]['detectedAt']==t(20) and result['policyFailures']==[] and len(result['fills'])==1


def run_account(tmp_path, name, item, **opts):
    account=prepared(tmp_path,item=item,**opts)
    result=execute(account)
    assert validate(account,result)
    return account.document(),result


def t(minute):
    return T + minute * 60000

@pytest.mark.parametrize('kind', ['overlap', 'pair'])
@pytest.mark.parametrize('remote', [False, True])
def test_uninterrupted_cause(tmp_path, kind, remote):
    if kind == 'overlap':
        local = [phase()]
        initial = local
    else:
        initial = [phase()]
        local = [phase(T, t(22)), phase(t(22), t(240), False)]
    revised = [phase(T, t(14)), phase(t(14), t(15), False), phase(t(15), local[0]['end']), *local[1:]]
    changes = [(T, True, initial), (t(7), True, local)]
    if remote:
        changes.append((t(12), True, revised))
    item = revisions(market([PRICE], stamp=[T]), changes)
    if kind == 'overlap':
        second = revisions(market(), [(t(7), False, [phase(t(21), t(24))])])
        day = second['context']['calendar']['dates'][0]
        day['tradingDate'] = '2020-01-02'
        item['context']['calendar']['dates'].append(day)
    doc, result = run_account(tmp_path, f'{kind}-{remote}', item, start=t(20), end=t(25), decisions=[])
    fact = doc['calendarSupportLoss']
    assert result['unavailable'][0]['knownAt'] == fact['knownAt']
    assert fact == {'bucket': t(20), 'reason': 'unsupported', 'knownAt': t(7)}

@pytest.mark.parametrize('bridge', ['covered', 'price-unknown', 'schedule-gap', 'whole-price-unknown'])
def test_distinct_closures_across_future_fragment(tmp_path, bridge):
    second = 1475 if bridge == 'whole-price-unknown' else 1466
    end = second + 1440
    spans = [phase(T, t(25)), phase(t(25), t(1465), False)]
    if bridge != 'schedule-gap':
        spans.append(phase(t(1465), t(second)))
    spans.extend([phase(t(second), t(end), False), phase(t(end), t(end + 60))])
    item = revisions(market([PRICE] * 2, stamp=[T, t(5)], spans=spans, scope=(T, t(end + 60))), [(T, bridge != 'schedule-gap', spans)])
    if 'price-unknown' in bridge:
        item['context']['coverage'] = [{'start': T, 'end': t(1465), 'state': 'covered', 'reason': 'ok'}, {'start': t(1465), 'end': t(second), 'state': 'unknown', 'reason': 'prices unavailable'}, {'start': t(second), 'end': t(end + 60), 'state': 'covered', 'reason': 'ok'}]
    _, result = run_account(tmp_path, 'closure-' + bridge, item, end=t(25))
    assert result['diagnostic']['fees'] == 2800 and result['diagnostic']['equity'] == 9997200
    expected = [25, 1466] if bridge in ('covered', 'price-unknown') else [25]
    got = [(x['start'] - T) // 60000 for x in result['policyFailures']]
    assert all((x['flatten'] == x['time'] == t(20) for x in result['policyFailures']))
    assert got == expected


def add_date(item, notices):
    other = revisions(market(), notices)['context']['calendar']['dates'][0]
    other['tradingDate'] = '2020-01-02'
    item['context']['calendar']['dates'].append(other)

def test_fixed_window_choice(tmp_path):
    for split in (False, True):
        item = revisions(market([(101, 102, 100, 101)], stamp=[T]), [(T, True, [phase()])])
        add_date(item, [(t(7), False, [phase(t(21), t(22))]), (t(12), False, [phase(t(21), t(24))])])
        if split:
            item['context']['coverage'] = [dict(start=t(a), end=t(b), state=s, reason='fixture') for a, b, s in [(0, 22, 'covered'), (22, 24, 'unknown'), (24, 240, 'covered')]]
        account = prepared(tmp_path / str(split), item=item, start=t(20), end=t(25), decisions=[])
        result = execute(account)
        assert validate(account, result)
        fact = account.document()['calendarSupportLoss']
        assert fact == dict(bucket=t(20), reason='unsupported', knownAt=t(12))
        assert result['unavailable'][0]['knownAt'] == t(12)


@pytest.mark.parametrize('change,clock',[('split',7),('eligibility',7),('restore',12),('owner',12)])
def test_ambiguity_compares_only_necessary_owner_facts(tmp_path,change,clock):
    item=revisions(market([PRICE],stamp=[T]),[(T,True,[phase()])])
    region=[phase(t(21),t(24))]
    notices=[(t(7),False,region)]
    if change=='split':notices.append((t(12),False,[phase(t(21),t(22)),phase(t(22),t(24),True,'new label')]))
    if change=='eligibility':notices.append((t(12),False,[phase(t(21),t(24),False)]))
    if change=='restore':notices.extend([(t(9),False,[phase(t(40),t(45))]),(t(12),False,region)])
    if change=='owner':notices.append((t(12),False,[phase(t(40),t(45))]))
    add_date(item,notices)
    if change=='owner':
        other=revisions(market(),[(t(12),False,region)])['context']['calendar']['dates'][0]
        other['tradingDate']='2020-01-03';item['context']['calendar']['dates'].append(other)
    acc=prepared(tmp_path,item=item,start=t(20),end=t(25),decisions=[])
    result=execute(acc)
    assert validate(acc,result)
    assert acc.document()['calendarSupportLoss']==dict(bucket=t(20),reason='unsupported',knownAt=t(clock))
    assert result['unavailable'][0]['knownAt']==t(clock)

@pytest.mark.parametrize('kind', ['mixed', 'row-date', 'row-block'])
def test_reference_identity(tmp_path, kind):
    item = market([(101, 102, 100, 101)] * 2, stamp=[T, t(20)])
    for remote in (False, True):
        if kind == 'mixed':
            notices = [(T, True, [phase()]), (t(7), False, [phase(T, t(22))])]
            if remote:
                notices.append((t(12), False, [phase(T, t(14)), phase(t(14), t(15), False), phase(t(15), t(22))]))
            source = revisions(item, notices)
            add_date(source, [(t(7), False, [phase(t(22), t(240))])])
        elif kind == 'row-date':
            source = revisions(item, [(T, True, [phase()]), (t(7), False, [phase(T, t(10))])])
            notices = [(t(7), False, [phase(t(10), t(240))])]
            if remote:
                notices.append((t(12), False, [phase(t(10), t(14)), phase(t(14), t(15), False), phase(t(15), t(240))]))
            add_date(source, notices)
        else:
            before = [phase(T, t(9)), phase(t(9), t(10), False)]
            notices = [(T, True, [phase()]), (t(7), True, [*before, phase(t(10), t(240))])]
            if remote:
                notices.append((t(12), True, [*before, phase(t(10), t(14)), phase(t(14), t(15), False), phase(t(15), t(240))]))
            source = revisions(item, notices)
        account = prepared(tmp_path / str(remote), item=source, start=t(20), end=t(25), decisions=[])
        result = execute(account)
        assert validate(account, result)
        fact = account.document()['calendarSupportLoss']
        assert fact['knownAt'] == t(12 if kind == 'row-block' and remote else 7)
        assert result['unavailable'][0]['knownAt'] == fact['knownAt']
