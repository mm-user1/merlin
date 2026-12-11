"""Schedule geometry and minimal semantic publication facts, through real preparation."""
from copy import deepcopy
import pytest
from ._moex_account_helpers import T, STEP, decision, market, phase, prepared, revisions
from ._moex_account_helpers import reseal
from ._moex_account_helpers import routes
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
    assert lawful['diagnostic']['fees']==2800
    assert [(f['time'],f['price'],f['quantity']) for f in lawful['fills']]==[(t(5),2020,7),(t(20),2020,7)]
    gap=short_pause(tmp_path/'terminal',bridge='gap')
    alternative=execute(gap)
    assert validate(gap,alternative)
    assert (alternative['fills'][1]['time'],alternative['fills'][1]['price'])==(t(25),2060)
    assert alternative['diagnostic']['equity']==10011200
    alternative['inputId']=acc.document()['inputId'];reseal(alternative)
    with pytest.raises(AccountError,match='first mandatory opening exit/reasons'):validate(acc,alternative)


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
    if support=='zero':item['rows'].loc[len(stamps)-1,'volumeContracts']=0;item['rows'].loc[len(stamps)-1,['positiveVolumeOpen','positiveVolumeHigh','positiveVolumeLow','positiveVolumeClose','firstPositiveMinuteOffset','lastPositiveMinuteOffset']]=None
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


@pytest.mark.parametrize("connected", [True, False])
def test_future_extent_requires_connected_account_opening(tmp_path, connected):
    documents = []
    results = []
    for revised in (False, True):
        def spans(edge):
            left = [phase(T, t(25))] if connected else [
                phase(T, t(10)), phase(t(10), t(15), False)]
            return [*left, phase(t(25 if connected else 16), t(35), False),
                    phase(t(35), t(36)), phase(t(36), t(edge), False),
                    phase(t(edge), t(1600))]

        notices = [(T, connected, spans(1476))]
        if revised:
            notices.append((t(12), connected, spans(1481)))
        item = market([PRICE] * 2, stamp=[T, t(5)], spans=spans(1476),
                      scope=(T, t(1600)), complete=connected)
        account = prepared(tmp_path / str(revised), item=revisions(item, notices), end=t(25))
        doc = account.document()
        result = execute(account)
        assert validate(account, result)
        documents.append(doc)
        results.append(result)
    if connected:
        assert documents[0]["inputId"] != documents[1]["inputId"]
        assert results[1]["policyFailures"][0]["flatten"] == t(20)
    else:
        assert results[0]["diagnostic"] == results[1]["diagnostic"]
        assert results[0]['diagnostic']['equity']==9998600
        assert all(r['unavailable'] and not r['completed'] and r['performance'] is None and not r['policyFailures'] for r in results)
        assert (documents[0]["inputId"], documents[0]["frames"], results[0]["coverage"]) == (
            documents[1]["inputId"], documents[1]["frames"], results[1]["coverage"])


@pytest.mark.parametrize("temporarily_closed", [False, True])
def test_row_wrong_date_with_constant_owner(tmp_path, temporarily_closed):
    source = revisions(market([PRICE]*2, stamp=[T, t(20)]),
                       [(T, True, [phase()]), (t(7), False, [phase(T, t(10))])])
    wrong = [phase(t(10), t(240))]
    changes = [(t(7), False, wrong)]
    if temporarily_closed:
        changes += [(t(10), False, [phase(t(10), t(240), False)]),
                    (t(12), False, wrong)]
    add_date(source, changes)
    account = prepared(tmp_path, item=source, start=t(20), end=t(25), decisions=[])
    fact = account.document()["calendarSupportLoss"]
    result = execute(account)
    assert validate(account, result)
    assert fact["reason"] == "calendar_reference_unavailable"
    assert fact["knownAt"] == result["unavailable"][0]["knownAt"] == t(7)


@pytest.mark.parametrize("scope_end", [25, 22])
def test_first_local_missing_witness_with_meeting_scopes(tmp_path, scope_end):
    item = revisions(market([PRICE], stamp=[T], spans=[phase(T, t(15))],
                            scope=(T, t(scope_end)), complete=False),
                     [(T, False, [phase(T, t(15))])])
    add_date(item, [(t(12), False, [phase(t(30), t(40))])])
    second = item["context"]["calendar"]["dates"][1]["revisions"][0]
    second["dateScope"] = dict(start=t(22), end=t(40), sourceRefs=["second extent"])
    account = prepared(tmp_path, item=item, decisions=[], start=t(20), end=t(25))
    result = execute(account)
    assert validate(account, result)
    fact = account.document()["calendarSupportLoss"]
    assert fact["knownAt"] == result["unavailable"][0]["knownAt"] == T




@pytest.mark.parametrize('connected',[False,True])
def test_future_relevance_translated_boundary(tmp_path,connected):
    docs=[];results=[]
    for revised in (False,True):
        def spans(edge):
            left=[phase(T,t(35))] if connected else [phase(T,t(20)),phase(t(20),t(25),False)]
            return [*left,phase(t(35 if connected else 26),t(45),False),phase(t(45),t(46)),
                    phase(t(46),t(edge),False),phase(t(edge),t(1610))]
        changes=[(T,connected,spans(1486))]+([(t(22),connected,spans(1491))] if revised else [])
        item=revisions(market([PRICE],stamp=[T],spans=spans(1486),scope=(T,t(1610)),complete=connected),changes)
        account=prepared(tmp_path/str(revised),item=item,start=t(15),end=t(35),decisions=[])
        result=execute(account);assert validate(account,result)
        docs.append(account.document());results.append(result)
    assert (docs[0]['inputId']!=docs[1]['inputId'])==connected
    assert (docs[0]['frames']!=docs[1]['frames'])==connected
    if not connected:assert results[0]==results[1] and results[0]['unavailable']


@pytest.mark.parametrize('variant',['short','inherited','disconnected','at-end'])
def test_inherited_embargo_requires_proved_opening(tmp_path,variant):
    def spans(length):
        return [phase(T,t(15)),phase(t(16 if variant=='disconnected' else 15),t(35),False),
                phase(t(35),t(36)),phase(t(36),t(36+length),False),phase(t(36+length),t(1600))]
    length=1439 if variant in ('short','at-end') else 1440
    changes=[(T,variant!='disconnected',spans(length))]
    if variant=='at-end':changes.append((t(25),True,spans(1440)))
    item=revisions(market([PRICE],stamp=[T],spans=spans(length),scope=(T,t(1600)),complete=variant!='disconnected'),changes)
    account=prepared(tmp_path,item=item,start=t(20),end=t(25),decisions=[decision(emittedAt=t(20))])
    result=execute(account);assert validate(account,result)
    history=[(e['time'],e['disposition']['reason']) for e in result['decisionHistory']]
    expected=[(t(20),'longBreakEmbargo')] if variant=='inherited' else [(t(20),'pending'),(t(25),'periodEnd')]
    assert history==expected
    assert not result['fills'] and result['diagnostic']['equity']==10000000
    assert not result['unavailable'] and not result['policyFailures']
    if variant=='inherited':routes(account,result)


def assert_loss(tmp_path,item,expected,reason='unsupported'):
    account=prepared(tmp_path,item=item,start=t(20),end=t(25),decisions=[])
    result=execute(account);assert validate(account,result)
    assert account.document()['calendarSupportLoss']==dict(bucket=t(20),reason=reason,knownAt=expected)
    assert result['unavailable'][0]['knownAt']==expected
    return account,result


@pytest.mark.parametrize('change',['restore','replace'])
def test_wrong_date_restoration_or_replacement_renews(tmp_path,change):
    initial=[phase()];local=[phase(T,t(10))];wrong=[phase(t(10),t(240))]
    changes=[(T,True,initial),(t(7),False,local)]
    if change=='restore':changes.extend([(t(9),True,initial),(t(12),False,local)])
    item=revisions(market([PRICE]*2,stamp=[T,t(20)]),changes)
    notices=[(t(7),False,wrong)]
    if change=='restore':notices.extend([(t(9),False,[phase(t(250),t(260))]),(t(12),False,wrong)])
    else:notices.append((t(12),False,[phase(t(250),t(260))]))
    add_date(item,notices)
    for rev in item['context']['calendar']['dates'][-1]['revisions']:rev['dateScope']=None
    if change=='replace':
        add_date(item,[(t(12),False,wrong)])
        item['context']['calendar']['dates'][-1]['tradingDate']='2020-01-03'
    assert_loss(tmp_path,item,t(12),'calendar_reference_unavailable')


def test_mixed_date_pair_requires_eligibility(tmp_path):
    item=revisions(market([PRICE],stamp=[T]),[(T,True,[phase()]),(t(7),False,[phase(T,t(22))])])
    right=[phase(t(22),t(240))]
    add_date(item,[(t(7),False,right),(t(10),False,[phase(t(22),t(240),False)]),(t(12),False,right)])
    assert_loss(tmp_path,item,t(12),'mixed')


def test_exposing_static_unresolved_prices_does_not_publish_them(tmp_path):
    closed=[phase(T,t(20)),phase(t(20),t(25),False),phase(t(25),t(240))]
    item=revisions(market([PRICE],stamp=[T]),[(T,True,closed),(t(12),True,[phase()])])
    item['context']['coverage']=[dict(start=T,end=t(20),state='covered',reason='ok'),
        dict(start=t(20),end=t(25),state='unknown',reason='missing'),dict(start=t(25),end=t(240),state='covered',reason='ok')]
    assert_loss(tmp_path,item,None)


@pytest.mark.parametrize('removed,expected',[(20,8),(22,None)])
def test_partial_withdrawal_only_dates_actual_membership(tmp_path,removed,expected):
    remote=[phase(T,t(10)),phase(t(30),t(40))]
    initial=[remote[0],phase(t(removed),t(22 if removed==20 else 25)),remote[1]]
    item=revisions(market([PRICE],stamp=[T],spans=initial,scope=None,complete=False),
        [(T,False,initial),(t(8),False,remote)])
    assert_loss(tmp_path,item,None if expected is None else t(expected))


@pytest.mark.parametrize('kind,expected',[('selected',12),('elsewhere',8),('sequential',8),('atomic',12)])
def test_withdrawal_episodes_and_local_restoration(tmp_path,kind,expected):
    remote=[phase(T,t(10)),phase(t(30),t(40))]
    def parts(*regions):return [remote[0],*[phase(t(a),t(b)) for a,b in regions],remote[1]]
    if kind=='selected':
        changes=[(T,False,parts((20,22))),(t(8),False,remote),(t(9),False,parts((20,22))),(t(12),False,remote)]
    elif kind=='elsewhere':
        changes=[(T,False,parts((20,25))),(t(8),False,remote),(t(9),False,parts((22,25))),(t(12),False,remote)]
    elif kind=='sequential':changes=[(T,False,parts((20,25))),(t(8),False,parts((22,25))),(t(12),False,remote)]
    else:changes=[(T,False,parts((20,22),(22,25))),(t(12),False,remote)]
    item=revisions(market([PRICE],stamp=[T],spans=changes[0][2],scope=None,complete=False),changes)
    assert_loss(tmp_path,item,t(expected))


@pytest.mark.parametrize('extra',[False,True])
def test_exact_right_edge_survives_incidental_extent(tmp_path,extra):
    spans=[phase(T,t(10)),phase(t(25),t(40))]
    item=revisions(market([PRICE],stamp=[T],spans=spans,scope=None,complete=False),[(T,False,spans)])
    if extra:
        add_date(item,[(t(12),False,[phase(t(35),t(40))])])
        item['context']['calendar']['dates'][-1]['revisions'][0]['dateScope']=dict(start=t(22),end=t(40),sourceRefs=['extent'])
    assert_loss(tmp_path,item,T)


def test_remote_right_edge_alone_does_not_date_hole(tmp_path):
    spans=[phase(T,t(10)),phase(t(30),t(40))]
    item=revisions(market([PRICE],stamp=[T],spans=spans,scope=None,complete=False),[(T,False,spans)])
    assert_loss(tmp_path,item,None)


@pytest.mark.parametrize('extended,partition',[(True,'none'),(True,'scope'),(True,'coverage'),(False,'scope')])
def test_fixed_extent_domain_is_not_truncated_by_other_witness(tmp_path,extended,partition):
    local=[phase(T,t(15))]
    item=revisions(market([PRICE],stamp=[T],spans=local,scope=(T,t(22)),complete=False),
        [(t(7),False,local)]+([(t(12),False,local)] if extended else []))
    if extended:item['context']['calendar']['dates'][0]['revisions'][-1]['dateScope']['end']=t(25)
    if partition=='scope':
        add_date(item,[(t(9),False,[phase(t(30),t(40))])])
        other=item['context']['calendar']['dates'][-1];other['tradingDate']='2019-12-31'
        other['revisions'][0]['dateScope']=dict(start=t(22),end=t(40),sourceRefs=['other extent'])
    if partition=='coverage':
        item['context']['assurance']['requestEnd']=t(40)
        item['context']['coverage']=[dict(start=T,end=t(22),state='covered',reason='ok'),dict(start=t(22),end=t(40),state='unknown',reason='unresolved')]
    assert_loss(tmp_path,item,t(12 if extended else 7),'unsupported' if partition=='scope' else 'unknown')


def test_inherited_geometry_can_precede_requested_warmup(tmp_path):
    from ._moex_helpers import published
    from tools.pattern_lab.moex_accounts import prepare
    from ._moex_account_helpers import policy
    spans=[phase(T,t(15)),phase(t(15),t(35),False),phase(t(35),t(36)),
           phase(t(36),t(1476),False),phase(t(1476),t(1600))]
    item=revisions(market([PRICE],stamp=[T],spans=spans,scope=(T,t(1600))),[(T,True,spans)])
    root,key=published(tmp_path/'pack',item)
    account=prepare(root,key,start=t(20),end=t(25),warmupStart=t(20),policy=policy(),decisions=[])
    result=execute(account);assert validate(account,result)
    frame=account.document()['frames'][0]
    assert frame['segments'][0]['start']==t(10)
    assert frame['segments'][-1]['end']==t(1476)+1
    assert not result['fills'] and not result['policyFailures'] and result['diagnostic']['equity']==10000000


@pytest.mark.parametrize('variant,left', [('one-minute',14),('whole',10),('inherited',5)])
def test_revise_closed_span_before_short_warmup_predecessor(tmp_path,variant,left):
    from ._moex_account_helpers import policy, published
    from tools.pattern_lab.moex_accounts import prepare
    fragment_start=10 if variant=='whole' else 14
    original=7 if variant=='whole' else 10
    docs=[];results=[]
    for revised in (False,True):
        def spans(edit):
            older=original+int(edit)
            parts=[phase(T,t(older)),phase(t(older),t(fragment_start),False),
                   phase(t(fragment_start),t(15)),phase(t(15),t(35),False)]
            if variant=='inherited':
                return parts+[phase(t(35),t(36)),phase(t(36),t(1476),False),phase(t(1476),t(1500))]
            return parts+[phase(t(35),t(1500))]
        notices=[(T,True,spans(False))]+([(t(22),True,spans(True))] if revised else [])
        item=revisions(market([PRICE],stamp=[T],spans=spans(False),scope=(T,t(1500))),notices)
        root,key=published(tmp_path/str(revised),item)
        account=prepare(root,key,start=t(20),end=t(25),warmupStart=t(20),decisions=[],policy=policy())
        result=execute(account);assert validate(account,result)
        assert result['diagnostic']['equity']==10000000
        assert not result['fills'] and not result['unavailable'] and not result['policyFailures']
        doc=account.document();docs.append(doc);results.append(result)
        assert all(f['segments'][0]['start']==t(left) for f in doc['frames'])
        assert all(min(p['start'] for p in f['schedule'])==t(left) for f in doc['frames'])
        if variant!='inherited':
            assert [f['knownAt'] for f in doc['frames']]==[T]
            assert [(r['start'],r['end'],r['knownAt']) for r in result['coverage']]==[(t(20),t(25),T)]
    sensitive=variant=='inherited'
    assert (docs[0]['inputId']!=docs[1]['inputId'])==sensitive
    assert (docs[0]['frames']!=docs[1]['frames'])==sensitive
    assert ([f['schedule'] for f in docs[0]['frames']]!=[f['schedule'] for f in docs[1]['frames']])==sensitive
    assert (results[0]['coverage']!=results[1]['coverage'])==sensitive
