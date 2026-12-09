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
SCHEMA='moex.account-input.v1'
RESULT='moex.account-result.v1'
# Fixed closure: file content is read, never imported from the research application.
SOURCES=tuple('src/moex_execution/'+n+'.py' for n in ('__init__','contracts','execution','validation'))+(
    'tools/pattern_lab/moex_accounts/__init__.py','tools/pattern_lab/moex_accounts/preparation.py',
    'tools/pattern_lab/moex_accounts/job.py','tools/pattern_lab/study/workers.py',
    'tools/pattern_lab/__init__.py','tools/pattern_lab/study/__init__.py',
    'tools/pattern_lab/study/builtins.py','tools/pattern_lab/study/contracts.py',
    'tools/pattern_lab/study/extensions.py','tools/pattern_lab/study/validation.py',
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


def admit(value):
    closed(value,'schema instrument period capital reserve risk rows frames targets decisions rules restrictions assurance sources provenance inputId','prepared account')
    require(value['schema']==SCHEMA,'unsupported account input version')
    require(value['sources']==implementation(),'required implementation source inventory mismatch')
    i=value['instrument'];closed(i,'id family currency listing maturity supportedUntil attribution tick multiplier tickValue','instrument')
    require(i['family']=='MXI' and i['currency']=='RUB','only dated MXI RUB supported')
    for k in ('id','listing','maturity','attribution'):text(i[k],k)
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
    integer(value['capital'],'capital',1,10**18);integer(value['reserve'],'reserve',0,10**18)
    risk=value['risk'];closed(risk,'numerator denominator','risk')
    integer(risk['numerator'],'risk numerator',1,10**9);integer(risk['denominator'],'risk denominator',1,10**9)
    require(risk['numerator']<=risk['denominator'],'risk fraction')
    for key,cap in (('rows',MAX_ROWS),('targets',MAX_ROWS),('decisions',MAX_ROWS),('rules',100000),('restrictions',100000),('frames',100000)):
        require(type(value[key]) is list and len(value[key])<=cap,key+' count bound')
    stamps=[]
    for r in value['rows']:
        closed(r,'time end open high low close volume firstOffset lastOffset tradingDate blockStart','observation')
        integer(r['time'],'observation time');require(p['warmupStart']<=r['time']<p['end'] and r['time']%STEP==0 and r['end']==r['time']+STEP,'observation bounds')
        for k in ('open','high','low','close'):integer(r[k],k,1,10**12)
        require(r['low']<=min(r['open'],r['close'])<=max(r['open'],r['close'])<=r['high'],'OHLC order')
        integer(r['volume'],'volume',0,2**63-1);integer(r['firstOffset'],'first offset',0,4);integer(r['lastOffset'],'last offset',r['firstOffset'],4)
        text(r['tradingDate'],'trading date');integer(r['blockStart'],'block start');stamps.append(r['time'])
    require(stamps==sorted(set(stamps)),'ordered unique observations')
    targets={}
    for t in value['targets']:
        closed(t,'id start end availableAt','target release')
        text(t['id'],'target ID')
        for k in ('start','end','availableAt'):integer(t[k],k)
        require(p['warmupStart']<=t['start']<t['end']<=t['availableAt']<p['end'] and t['id'] not in targets,'target release bounds')
        targets[t['id']]=t
    ids=set();emissions=set();releases=set()
    for d in value['decisions']:
        closed(d,'id instrumentId targetId originalRelease emittedAt direction bandLow bandHigh stop target maxHoldingMs formula','decision')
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
    for r in value['rules']:
        closed(r,'effectiveAt knownAt longInitial shortInitial longMaintenance shortMaintenance fee attribution kind','financial rule')
        integer(r['effectiveAt'],'effective time');integer(r['knownAt'],'known time')
        require(r['effectiveAt']%STEP==0 and r['knownAt']<=r['effectiveAt'],'unsupported late/nonaligned financial rule')
        text(r['attribution'],'rule attribution');require(r['kind'] in ('scenario','historical'),'rule kind')
        for side in ('long','short'):
            integer(r[side+'Initial'],'initial margin',1,10**18);integer(r[side+'Maintenance'],'maintenance',0,r[side+'Initial'])
        integer(r['fee'],'fee',0,10**18);clocks.append(r['effectiveAt'])
    require(clocks==sorted(set(clocks)),'conflicting financial schedules')
    clocks=[]
    for frame in value['frames']:
        closed(frame,'knownAt segments schedule dispositions','calendar frame');integer(frame['knownAt'],'frame clock');clocks.append(frame['knownAt'])
        require(frame['knownAt']<p['end'],'exclusive calendar cutoff')
        for key in ('segments','schedule','dispositions'):require(type(frame[key]) is list and len(frame[key])<=MAX_ROWS,'calendar collection bound')
        for s in frame['schedule']:
            closed(s,'start end eligible reason tradingDate sourceRefs','scoped schedule')
            integer(s['start'],'schedule start');integer(s['end'],'schedule end');require(s['start']<s['end'] and type(s['eligible']) is bool,'schedule bounds')
            text(s['reason'],'schedule reason');text(s['tradingDate'],'schedule date')
            require(type(s['sourceRefs']) is list and len(s['sourceRefs'])<=64,'schedule attribution')
            for ref in s['sourceRefs']:text(ref,'schedule source')
        previous=-1
        for s in frame['segments']:
            closed(s,'start end state reason tradingDate blockStart eligible','calendar segment')
            integer(s['start'],'segment start');integer(s['end'],'segment end');require(previous<=s['start']<s['end'],'ordered calendar segments');previous=s['end']
            require(s['state'] in ('covered','closed','unknown','partialTail','mixedUnresolved','ambiguous'),'calendar state')
            require(type(s['eligible']) is bool,'calendar eligibility');text(s['reason'],'calendar reason')
            if s['tradingDate'] is not None:text(s['tradingDate'],'calendar date')
            if s['blockStart'] is not None:integer(s['blockStart'],'calendar block')
        require([r.get('time') for r in frame['dispositions']]==stamps,'complete observation dispositions')
        for r in frame['dispositions']:
            closed(r,'time status','row disposition');text(r['status'],'row disposition status')
    require(clocks==sorted(set(clocks)),'ordered calendar frames')
    a=value['assurance'];closed(a,'kind provider overlapChecked tailChecked omissionAssumption calendarMode','execution assurance')
    require(a['kind'] in ('syntheticDeclared','providerRelativeReconstructed') and a['calendarMode'] in ('reconstructedZeroLatency','evidencedAnnouncements'),'assurance model')
    require(a['overlapChecked'] is True and a['tailChecked'] is True,'coverage checks')
    text(a['provider'],'provider');text(a['omissionAssumption'],'omission assumption')
    for r in value['restrictions']:
        closed(r,'start end knownAt reason sourceRefs','unsupported interval')
        for k in ('start','end','knownAt'):integer(r[k],k)
        require(r['start']<r['end'],'restriction interval');text(r['reason'],'restriction reason')
        require(type(r['sourceRefs']) is list and 0<len(r['sourceRefs'])<=64,'restriction attribution')
        for ref in r['sourceRefs']:text(ref,'restriction source')
    require(value['inputId']==digest(economic(value)),'account input identity')
    bounded_json(value)
    return value


@dataclass(frozen=True)
class PreparedAccount:
    raw: bytes

    def __post_init__(self):
        require(type(self.raw) is bytes and len(self.raw)<=MAX_BYTES,'owned bounded prepared bytes')
        value=json.loads(self.raw);require(bounded_json(value)==self.raw,'canonical prepared bytes');admit(value)

    def document(self):return admit(json.loads(self.raw))

    def __reduce__(self):return (PreparedAccount,(self.raw,))


def prepare_document(value):
    value=dict(value);value['inputId']=digest(economic(value))
    return PreparedAccount(bounded_json(value))
