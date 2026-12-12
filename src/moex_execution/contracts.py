"""Owned bounded integer documents, exact normalization and source identity."""
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from fractions import Fraction
import hashlib
import json
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
import re

STEP=300_000
DAY=86_400_000
MAX_STAMP=4_102_444_800_000
MAX_ROWS=2_000_000
MAX_BYTES=8*1024*1024
SCHEMA='moex.account-input.v4'
RESULT='moex.account-result.v4'
CALENDAR_LOSSES=('unknown','unsupported','mixed','coverage_unavailable','calendar_reference_unavailable','eligibilityBoundary','unclassified')
PHASES={name:i for i,name in enumerate(('initial','coverageEnd','bucketEnd','bucketEndAfterFee','close','terminal','terminalAfterFee','incoming','decision','open','openAfterFee','entry','entryAfterFee'))}
FINANCIAL=('longInitial','shortInitial','longMaintenance','shortMaintenance','fee')
# Fixed closure: file content is read, never imported from the research application.
SOURCES=tuple('src/moex_execution/'+n+'.py' for n in ('__init__','contracts','execution','validation','schedule'))+(
    'tools/pattern_lab/moex_accounts/__init__.py','tools/pattern_lab/moex_accounts/preparation.py',
    'tools/pattern_lab/moex_accounts/job.py','tools/pattern_lab/study/workers.py',
    'tools/pattern_lab/__init__.py','tools/pattern_lab/study/__init__.py',
    'tools/pattern_lab/study/builtins.py','tools/pattern_lab/study/contracts.py',
    'tools/pattern_lab/study/extensions.py','tools/pattern_lab/study/validation.py',
    'tools/pattern_lab/study/context.py',
    'src/data_provider/__init__.py','src/data_provider/moex_data.py','src/data_provider/moex_calendar.py',
    'src/data_provider/moex_manifest.py','src/data_provider/data.py','src/data_provider/manifest.py',
    'src/data_provider/errors.py','src/data_provider/pack_lock.py','src/data_provider/update_transaction.py',
    'src/data_provider/exchange_data.py')


class AccountError(ValueError):
    error_code='invalid_moex_account'


def require(condition,message):
    if not condition:raise AccountError(message)


def closed(value,keys,where):
    require(type(value) is dict and set(value)==set(keys.split()),where+': closed fields required')


def integer(value,where,low=0,high=MAX_STAMP):
    require(type(value) is int and low<=value<=high,where+': exact bounded integer required')
    return value


def text(value,where):
    require(type(value) is str and 0<len(value)<=4096,where+': bounded text required')
    return value


def sha256(value,where):
    require(type(value) is str and re.fullmatch('[0-9a-f]{64}',value) is not None,where+': SHA-256 required')


def sequence(value,where,maximum=MAX_ROWS,minimum=0):
    require(type(value) is list and minimum<=len(value)<=maximum,where+': bounded list required')
    return value


def references(value,where,maximum,minimum=1):
    for ref in sequence(value,where,maximum,minimum):
        text(ref,where);require(ref==ref.strip(),where+': trimmed reference required')


def restriction(value):
    closed(value,'start end knownAt reason sourceRefs','unsupported interval')
    for key in ('start','end','knownAt'):integer(value[key],key)
    require(value['start']<value['end'],'restriction interval');text(value['reason'],'restriction reason')
    references(value['sourceRefs'],'restriction sources',64)


def version(value,expected):
    require(type(value) is dict,'account document must be a decoded dictionary')
    require(value.get('schema')==expected,'unsupported account version; re-prepare with '+expected)


def decimal(value):
    require(type(value) in (str,int,float),'decimal string or real scalar required')
    raw=str(value)
    require(len(raw)<=32 and re.fullmatch(r'[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?',raw),'bounded decimal syntax')
    exponent=int(raw.lower().split('e')[1]) if 'e' in raw.lower() else 0
    require(-8<=exponent<=8,'decimal exponent bound')
    try:number=Decimal(raw)
    except InvalidOperation as exc:raise AccountError('invalid decimal') from exc
    require(number.is_finite() and len(number.as_tuple().digits)<=18 and -8<=number.as_tuple().exponent<=8,'decimal precision bound')
    return number


def scaled(value,unit,where,*,positive=False,maximum=10**18):
    number=Fraction(decimal(value))/Fraction(unit)
    require(number.denominator==1,where+': not exactly on grid')
    return integer(number.numerator,where,1 if positive else 0,maximum)


def bounded_json(value,limit=MAX_BYTES):
    """No unbounded serialized intermediate; callers bound collections before expansion."""
    # iterencode still emits a whole string scalar at once. Preflight individual
    # scalars and collection cardinality before that encoder allocation.
    stack=[value];lower_bound=0
    while stack:
        item=stack.pop();lower_bound+=1
        require(lower_bound<=limit,'account document byte limit')
        if type(item) is str:lower_bound+=len(item);require(lower_bound<=limit,'account document byte limit')
        elif type(item) in (list,tuple,dict):
            require(len(item)<=limit-lower_bound,'account collection byte limit')
            stack.extend(item.values() if type(item) is dict else item)
            if type(item) is dict:stack.extend(item)
    out=bytearray()
    try:
        for part in json.JSONEncoder(sort_keys=True,separators=(',',':'),ensure_ascii=True,allow_nan=False).iterencode(value):
            require(len(out)+len(part)<=limit,'account document byte limit')
            out.extend(part.encode('ascii'))
    except (TypeError,ValueError,RecursionError) as exc:
        if isinstance(exc,AccountError):raise
        raise AccountError('invalid account JSON') from exc
    return bytes(out)


def digest(value):return hashlib.sha256(bounded_json(value)).hexdigest()


def implementation():
    root=Path(__file__).resolve().parents[2]
    return {name:hashlib.sha256((root/name).read_bytes()).hexdigest() for name in SOURCES}


def economic(value):return {k:v for k,v in value.items() if k not in ('inputId','provenance')}


def market_fields(value,p,i):
    loss=value['calendarSupportLoss']
    stamps=[]
    for r in value['rows']:
        closed(r,'time end open high low close volume firstOffset lastOffset tradingDate blockStart','observation')
        integer(r['time'],'observation time');integer(r['end'],'observation end');require(p['warmupStart']<=r['time']<p['end'] and r['time']%STEP==0 and r['end']==r['time']+STEP,'observation bounds')
        integer(r['volume'],'volume',0,2**63-1)
        if r['volume'] == 0:
            require(all(r[k] is None for k in ('open','high','low','close','firstOffset','lastOffset')), 'zero-volume support must be null')
        else:
            for k in ('open','high','low','close'):integer(r[k],k,1,10**12)
            require(r['low']<=min(r['open'],r['close'])<=max(r['open'],r['close'])<=r['high'],'OHLC order')
            integer(r['firstOffset'],'first offset',0,4);integer(r['lastOffset'],'last offset',r['firstOffset'],4)
            require(r['firstOffset']==r['lastOffset'] or r['volume']>=2,'distinct positive offsets require two contracts')
        text(r['tradingDate'],'trading date');integer(r['blockStart'],'block start');stamps.append(r['time'])
    require(stamps==sorted(set(stamps)),'ordered unique observations')
    targets={}
    for t in value['targets']:
        closed(t,'id start end availableAt timeframeMinutes tradingDate spans contradiction','target release')
        text(t['id'],'target ID')
        for k in ('start','end','availableAt'):integer(t[k],k)
        require(p['warmupStart']<=t['start']<t['end']<=t['availableAt']<p['end'] and t['id'] not in targets,'target release bounds')
        require(t['id']==str(t['start'])+':'+str(t['end']),'target canonical identity')
        integer(t['timeframeMinutes'],'target timeframe');require(t['timeframeMinutes'] in (5,60,120,240,1440),'target timeframe')
        text(t['tradingDate'],'target date')
        previous=t['start']
        for span in sequence(t['spans'],'origin spans',MAX_ROWS,1):
            closed(span,'start end blockStart','origin span')
            for key in span:integer(span[key],key)
            require(previous<=span['start']<span['end']<=t['end'] and span['blockStart']<=span['start'],'origin interval');previous=span['end']
        require(t['spans'][0]['start']==t['start'] and previous==t['end'],'origin envelope')
        conflict=t['contradiction']
        if conflict is not None:
            closed(conflict,'knownAt reason start end','origin contradiction')
            for key in ('knownAt','start','end'):integer(conflict[key],key)
            require(t['availableAt']<conflict['knownAt']<p['end'] and conflict['start']==t['start'] and conflict['end']==t['end'],'origin contradiction bounds')
            require(conflict['reason'] in ('definitionChanged','constituentsUnsupported'),'origin contradiction reason')
        targets[t['id']]=t
    ids=set();emissions=set();releases=set()
    for d in value['decisions']:
        closed(d,'id instrumentId targetId originalRelease emittedAt direction bandLow bandHigh stop target maxHoldingMs formula','decision')
        for key in ('id','instrumentId','targetId','formula'):text(d[key],key)
        require(d['instrumentId']==i['id'] and d['targetId'] in targets,'decision target/instrument')
        text(d['id'],'decision ID');text(d['formula'],'formula attribution')
        integer(d['originalRelease'],'original release');integer(d['emittedAt'],'emission')
        require(targets[d['targetId']]['availableAt']<=d['originalRelease']<=d['emittedAt']<p['end'],'decision release clock')
        require(d['id'] not in ids and d['emittedAt'] not in emissions and d['targetId'] not in releases,'duplicate decision/emission/target release')
        ids.add(d['id']);emissions.add(d['emittedAt']);releases.add(d['targetId'])
        require(type(d['direction']) is int and d['direction'] in (-1,1),'direction')
        for k in ('bandLow','bandHigh','stop','target'):integer(d[k],k,1,10**12)
        require(d['stop']<d['bandLow']<=d['bandHigh']<d['target'] if d['direction']==1 else d['target']<d['bandLow']<=d['bandHigh']<d['stop'],'bracket order')
        integer(d['maxHoldingMs'],'holding limit',1);require(d['emittedAt']>=p['warmupStart'],'emission before prepared warmup')
    require([d['emittedAt'] for d in value['decisions']]==sorted(emissions),'decision ordering')
    clocks=[]
    for frame in value['frames']:
        closed(frame,'knownAt segments schedule dispositions','calendar frame');integer(frame['knownAt'],'frame clock');clocks.append(frame['knownAt'])
        require(frame['knownAt']<p['end'],'exclusive calendar cutoff')
        for key in ('segments','schedule','dispositions'):require(type(frame[key]) is list and len(frame[key])<=MAX_ROWS,'calendar collection bound')
        for s in frame['schedule']:
            closed(s,'start end eligible reason tradingDate sourceRefs','scoped schedule')
            integer(s['start'],'schedule start');integer(s['end'],'schedule end');require(s['start']<s['end'] and type(s['eligible']) is bool,'schedule bounds')
            text(s['reason'],'schedule reason');text(s['tradingDate'],'schedule date')
            references(s['sourceRefs'],'schedule source',64,0)
        previous=-1
        for s in frame['segments']:
            closed(s,'start end state reason tradingDate blockStart eligible','calendar segment')
            integer(s['start'],'segment start');integer(s['end'],'segment end');require(previous<=s['start']<s['end'],'ordered calendar segments');previous=s['end']
            require(s['state'] in ('covered','closed','unknown','partialTail','mixedUnresolved','ambiguous'),'calendar state')
            require(type(s['eligible']) is bool,'calendar eligibility');text(s['reason'],'calendar reason')
            if s['tradingDate'] is not None:text(s['tradingDate'],'calendar date')
            if s['blockStart'] is not None:integer(s['blockStart'],'calendar block')
        for r in frame['dispositions']:
            closed(r,'time status','row disposition');integer(r['time'],'row time')
            require(r['status'] in ('usable','coverage_unavailable','calendar_reference_unavailable','eligibilityBoundary'),'row disposition status')
        require([r['time'] for r in frame['dispositions']]==stamps,'complete observation dispositions')
    require(clocks==sorted(set(clocks)),'ordered calendar frames')
    a=value['assurance'];closed(a,'kind provider overlapChecked tailChecked omissionAssumption calendarMode','execution assurance')
    require(a['kind'] in ('syntheticDeclared','providerRelativeReconstructed') and a['calendarMode'] in ('reconstructedZeroLatency','evidencedAnnouncements'),'assurance model')
    require(a['calendarMode']!='reconstructedZeroLatency' or loss is None or loss['knownAt'] is None,'reconstructed calendar publication must be null')
    require(a['overlapChecked'] is True and a['tailChecked'] is True,'coverage checks')
    text(a['provider'],'provider');text(a['omissionAssumption'],'omission assumption')
    for r in value['restrictions']:
        restriction(r);require(r['start']<p['end'] and r['end']>p['start'] and r['knownAt']<p['end'],'unscoped restriction')
    return targets


def reader_fields(provenance):
    financial=provenance['cardFinancial'];closed(financial,'availability references','card financial')
    require(financial['availability'] in ('unavailable','referenceOnly'),'card financial availability');references(financial['references'],'financial references',64,0)
    references(provenance['coverageSourceRefs'],'coverage sources',128)


def admit(value):
    version(value,SCHEMA)
    closed(value,'schema instrument period capital reserve risk rows frames targets decisions rules restrictions assurance sources provenance inputId calendarSupportLoss','prepared account')
    sha256(value['inputId'],'input identity')
    require(type(value['sources']) is dict,'source inventory')
    require(value['sources']==implementation(),'required implementation source inventory mismatch')
    i=value['instrument'];closed(i,'id family currency listing maturity supportedUntil attribution tick multiplier tickValue','instrument')
    require(i['family']=='MXI' and i['currency']=='RUB','only dated MXI RUB supported')
    for k in ('id','listing','maturity','attribution'):text(i[k],k)
    sha256(i['id'],'dated identity')
    try:
        listing=date.fromisoformat(i['listing']);maturity=date.fromisoformat(i['maturity'])
    except (TypeError,ValueError) as exc:raise AccountError('dated instrument boundaries') from exc
    require(listing<maturity,'dated instrument order')
    integer(i['supportedUntil'],'supported last-trading boundary')
    require(decimal(i['tick'])>0 and decimal(i['multiplier'])>0,'positive units')
    require(Fraction(decimal(i['tick']))*Fraction(decimal(i['multiplier']))*100==i['tickValue'],'tick value exact kopecks')
    integer(i['tickValue'],'tick value',1,10**18)
    p=value['period'];closed(p,'start end warmupStart','period')
    for n in p:integer(p[n],n);require(p[n]%STEP==0,'aligned period')
    require(p['warmupStart']<=p['start']<p['end']<i['supportedUntil'],'unsupported expiry boundary or period')
    listing_ms=int(datetime.combine(listing,datetime.min.time(),timezone.utc).timestamp()*1000)
    maturity_end=int(datetime.combine(maturity+timedelta(days=1),datetime.min.time(),timezone.utc).timestamp()*1000)
    require(p['warmupStart']>=listing_ms and i['supportedUntil']<=maturity_end,'dated card/supported interval disagreement')
    require((p['end']-p['warmupStart'])//STEP<=MAX_ROWS,'account interval cap')
    loss=value['calendarSupportLoss']
    if loss is not None:
        closed(loss,'bucket reason knownAt','calendar support loss')
        integer(loss['bucket'],'support bucket')
        require(loss['bucket']%STEP==0 and loss['bucket']<p['end'] and loss['bucket']+STEP>p['start'],'support bucket bounds')
        require(loss['reason'] in CALENDAR_LOSSES,'direct calendar loss category')
        optional_integer(loss['knownAt'],'support publication')
        require(loss['knownAt'] is None or loss['knownAt']<p['end'],'exclusive support publication')
    integer(value['capital'],'capital',1,10**18);integer(value['reserve'],'reserve',0,10**18)
    risk=value['risk'];closed(risk,'numerator denominator','risk')
    integer(risk['numerator'],'risk numerator',1,10**9);integer(risk['denominator'],'risk denominator',1,10**9)
    require(risk['numerator']<=risk['denominator'],'risk fraction')
    for key,cap in (('rows',MAX_ROWS),('targets',MAX_ROWS),('decisions',MAX_ROWS),('rules',100000),('restrictions',100000),('frames',100000)):
        require(type(value[key]) is list and len(value[key])<=cap,key+' count bound')
    targets=market_fields(value,p,i)
    clocks=[]
    for r in value['rules']:
        closed(r,'effectiveAt knownAt longInitial shortInitial longMaintenance shortMaintenance fee attribution kind','financial rule')
        integer(r['effectiveAt'],'effective time');integer(r['knownAt'],'known time')
        require(r['effectiveAt']%STEP==0 and r['knownAt']<=r['effectiveAt'],'unsupported late/nonaligned financial rule')
        text(r['attribution'],'rule attribution');require(r['kind'] in ('scenario','historical'),'rule kind')
        for side in ('long','short'):
            integer(r[side+'Initial'],'initial margin',1,10**18);integer(r[side+'Maintenance'],'maintenance',0,r[side+'Initial'])
        integer(r['fee'],'fee',0,10**18);clocks.append(r['effectiveAt'])
    require(clocks==sorted(set(clocks)),'conflicting financial schedules')
    provenance=value['provenance'];closed(provenance,'readerIdentity generationId cardFinancial timeframeMinutes coverageSourceRefs excludedRestrictions','provenance')
    sha256(provenance['readerIdentity'],'reader identity');sha256(provenance['generationId'],'generation identity')
    integer(provenance['timeframeMinutes'],'provenance timeframe');require(provenance['timeframeMinutes'] in (5,60,120,240,1440),'provenance timeframe')
    reader_fields(provenance)
    for r in sequence(provenance['excludedRestrictions'],'excluded restrictions',100000):
        restriction(r);require(not (r['start']<p['end'] and r['end']>p['start'] and r['knownAt']<p['end']),'included restriction in provenance')
    require(set(targets)=={d['targetId'] for d in value['decisions']},'only declared origin dependencies')
    require(value['inputId']==digest(economic(value)),'account input identity')
    bounded_json(value)
    return value


@dataclass(frozen=True)
class PreparedAccount:
    raw: bytes

    def __post_init__(self):
        self.document()

    def document(self):
        raw=getattr(self,'raw',None)
        require(type(raw) is bytes and len(raw)<=MAX_BYTES,'owned bounded prepared bytes required')
        try:value=json.loads(raw)
        except (ValueError,UnicodeDecodeError,RecursionError) as exc:raise AccountError('invalid prepared JSON bytes') from exc
        version(value,SCHEMA)
        require(bounded_json(value)==raw,'canonical prepared bytes required')
        return admit(value)

    def __reduce__(self):return (PreparedAccount,(self.raw,))


def prepare_document(value):
    version(value,SCHEMA)
    value=dict(value);value['inputId']=digest(economic(value))
    return PreparedAccount(bounded_json(value))


STATE_PHASES=('initial','close','bucketEndAfterFee','terminalAfterFee','incoming','openAfterFee','entryAfterFee')
DISPOSITION_REASONS=('beforeStart','held','economicFailure','longBreakEmbargo','staleBeforeReopen','pending',
    'zeroQuantity','outsideFrozenBand','currentAffordability','filled','emptyFirstBlock','replaced','periodEnd','unavailablePrefix')
EXIT_REASONS=('stop','target','stopGap','liquidation','longBreak','holdingLimit','targetGap','syntheticTerminal')
AMOUNT=10**42


def optional_integer(value,where,low=0,high=MAX_STAMP):
    if value is not None:integer(value,where,low,high)


def ratio(value,where):
    sequence(value,where,2,2);integer(value[0],where,-AMOUNT,AMOUNT);integer(value[1],where,1,AMOUNT)


def disposition(value):
    require(type(value) is dict,'disposition dictionary')
    keys='id status reason actionAt'
    if 'quantity' in value:keys+=' qRisk qFunds quantity unitRisk'
    if value.get('status')=='entered':keys+=' actualStopDistance rewardRisk'
    closed(value,keys,'disposition');text(value['id'],'decision ID');integer(value['actionAt'],'action time')
    require(value['status'] in ('ignored','pending','rejected','entered','expired','cancelled','unprocessed'),'disposition status')
    require(value['reason'] in DISPOSITION_REASONS,'disposition reason')
    for key in ('qRisk','qFunds','quantity','unitRisk','actualStopDistance'):
        if key in value:integer(value[key],key,0,AMOUNT)
    if 'rewardRisk' in value:ratio(value['rewardRisk'],'reward risk')


def result_document(value):
    """Closed field families first; causal and financial relationships follow."""
    version(value,RESULT)
    closed(value,'schema inputId sources assurance policy dispositions cancellations fills trades states breaches unavailable policyFailures coverage decisionHistory completed economicFailure unresolvedExposure performance diagnostic resultId','account result')
    bounded_json(value)
    for key in ('inputId','resultId'):sha256(value[key],key)
    require(type(value['sources']) is dict,'result sources')
    for key,item in value['sources'].items():text(key,'source path');sha256(item,'source hash')
    for flag in ('completed','economicFailure'):require(type(value[flag]) is bool,'boolean result flag')
    integer(value['unresolvedExposure'],'unresolved exposure',-10**9,10**9)
    for name in ('dispositions','cancellations','fills','trades','states','breaches','unavailable','policyFailures','coverage','decisionHistory'):
        sequence(value[name],name)
    for item in value['dispositions']:disposition(item)
    for item in value['decisionHistory']:
        closed(item,'time phase disposition','decision history');integer(item['time'],'history time')
        text(item['phase'],'history phase');require(item['phase'] in PHASES,'history phase');disposition(item['disposition'])
    for item in value['cancellations']:
        closed(item,'id time reason','cancellation');text(item['id'],'cancel ID');integer(item['time'],'cancel time')
        require(item['reason'] in ('economicFailure','longBreakEmbargo','replaced','periodEnd','unavailablePrefix'),'cancel reason')
    for item in value['fills']:
        closed(item,'decisionId kind time phase price quantity fee reasons synthetic bucket markSource','fill')
        text(item['decisionId'],'fill decision');integer(item['time'],'fill time');integer(item['price'],'fill price',1,10**12)
        integer(item['quantity'],'fill quantity',-10**9,10**9);require(item['quantity']!=0,'nonzero fill')
        integer(item['fee'],'fill fee',0,AMOUNT)
        require(item['kind'] in ('entry','exit') and item['phase'] in ('open','bucketEnd','terminal'),'fill kind/phase')
        require(type(item['synthetic']) is bool,'synthetic flag')
        for key in ('bucket','markSource'):optional_integer(item[key],key)
        reasons=sequence(item['reasons'],'fill reasons',5,1)
        require(all(type(r) is str and r in ('entry',*EXIT_REASONS) for r in reasons) and len(set(reasons))==len(reasons),'fill reasons')
    for item in value['trades']:
        closed(item,'decisionId direction quantity entryTime exitTime entryPrice exitPrice gross fees net reasons synthetic','trade')
        text(item['decisionId'],'trade decision');integer(item['direction'],'trade direction',-1,1);require(item['direction']!=0,'trade direction')
        integer(item['quantity'],'trade quantity',1,10**9)
        for key in ('entryTime','exitTime'):integer(item[key],key)
        for key in ('entryPrice','exitPrice'):integer(item[key],key,1,10**12)
        for key in ('gross','net'):integer(item[key],key,-AMOUNT,AMOUNT)
        integer(item['fees'],'trade fees',0,AMOUNT);require(type(item['synthetic']) is bool,'trade synthetic')
        require(all(type(r) is str and r in EXIT_REASONS for r in sequence(item['reasons'],'trade reasons',5,1)),'trade reasons')
    for name in ('states','breaches'):
        for item in value[name]:
            closed(item,'time phase equity maintenance headroom quantity'+(' balance initialReserved mark markSource markAge' if name=='states' else ''),name)
            integer(item['time'],'state time');require(item['phase'] in STATE_PHASES,'state phase')
            integer(item['quantity'],'state quantity',-10**9,10**9)
            for key in ('balance','equity','headroom'):
                if key in item:integer(item[key],key,-AMOUNT,AMOUNT)
            for key in ('maintenance','initialReserved'):
                if key in item:integer(item[key],key,0,AMOUNT)
            if name=='states':
                optional_integer(item['mark'],'mark',1,10**12)
                for key in ('markSource','markAge'):optional_integer(item[key],key)
    for item in value['unavailable']:
        closed(item,'detectedAt detectedPhase start end reason knownAt targetId lastSupportedTime lastSupportedPhase','unavailable')
        require(item['detectedPhase'] in ('incoming','decision','terminal'),'discovery phase')
        for key in ('detectedAt','start','end','lastSupportedTime'):integer(item[key],key)
        optional_integer(item['knownAt'],'knownAt')
        require(item['knownAt'] is not None or item['reason'] in CALENDAR_LOSSES,'unclocked direct calendar loss only')
        if item['targetId'] is not None:text(item['targetId'],'unavailable target')
        text(item['lastSupportedPhase'],'supported phase');require(item['lastSupportedPhase'] in PHASES,'supported phase')
        text(item['reason'],'unavailable reason')
        require(item['reason'] in ('laterCalendarContradiction','releasedTargetContradiction','financialRuleUnavailable','terminalMarkUnavailable','markUnavailable','unknown','unsupported','mixed','zeroVolume','coverage_unavailable','calendar_reference_unavailable','eligibilityBoundary','unclassified') or item['reason'].startswith('unsupportedExecution:'),'unavailable reason')
    for item in value['policyFailures']:
        closed(item,'reason time phase flatten start reopen','policy failure')
        require(item['reason'] in ('lateKnownBreakNoOpportunity','missedLongBreakFlatten') and item['phase']=='incoming','policy failure kind')
        for key in ('time','start'):integer(item[key],key)
        optional_integer(item['reopen'],'reopen')
        optional_integer(item['flatten'],'flatten')
    for item in value['coverage']:
        closed(item,'start end knownAt state eligible tradingDate blockStart','coverage fact')
        for key in ('start','end','knownAt'):integer(item[key],key)
        require(item['start']<item['end'] and item['state'] in ('covered','closed') and type(item['eligible']) is bool,'coverage interval')
        if item['tradingDate'] is not None:text(item['tradingDate'],'coverage date')
        optional_integer(item['blockStart'],'coverage block')
    for name in ('diagnostic','performance'):
        item=value[name]
        if name=='performance' and item is None:continue
        closed(item,'balance equity fees trades maxExposure minimumHeadroom drawdown returnFraction',name)
        for key in ('balance','equity','minimumHeadroom'):integer(item[key],key,-AMOUNT,AMOUNT)
        for key in ('fees','trades','maxExposure'):integer(item[key],key,0,AMOUNT)
        for key in ('drawdown','returnFraction'):ratio(item[key],key)
    return value
