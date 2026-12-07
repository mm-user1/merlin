"""Bounded public RFUD ISS transport and exact table traversal. No import-time I/O."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import hashlib
import http.client
import io
import json
import math
import re
import time
from urllib.parse import urlencode, urlsplit
import zlib

from . import moex_manifest as meta
from .errors import DataError

MIB = 1024**2
MSK = timezone(timedelta(hours=3))
RETRY = {408,429,500,502,503,504}
LIMITS = dict(maxRequests=15000,maxResponseBytes=8*MIB,maxTotalResponseBytes=650*MIB,
              maxElapsedSeconds=50400,maxScratchBytes=1024*MIB)
PREFIX = '/iss/engines/futures/markets/forts/boards/RFUD/securities/'
HISTORY = '/iss/history/engines/futures/markets/forts/boards/RFUD/securities/'


def options(transport, limits):
    meta.closed(transport,'scheme requestsPerSecond timeoutSeconds maxAttempts','transport')
    meta.closed(limits,' '.join(LIMITS),'limits')
    meta.require(transport['scheme'] in ('http','https'),'HTTP/HTTPS scheme required')
    for key,ceiling in (('requestsPerSecond',1),('timeoutSeconds',60)):
        value=transport[key]
        meta.require(type(value) in (float,int) and math.isfinite(value) and 0<value<=ceiling,key)
    meta.integer(transport['maxAttempts'],'maxAttempts',1,3)
    for key,ceiling in LIMITS.items():meta.integer(limits[key],key,1,ceiling)


def parse_json(raw):
    try:
        return json.loads(raw.decode('utf-8'),parse_float=Decimal,object_pairs_hook=meta._pairs,
            parse_constant=lambda value:meta.fail('nonfinite ISS JSON','source_error'))
    except (ValueError,UnicodeError,RecursionError) as exc:
        meta.fail(f'invalid complete UTF-8 ISS JSON: {exc}','source_error')


def table(document, name, columns, maximum=100000):
    meta.require(type(document) is dict and name in document,f'missing ISS table {name}','source_error')
    item=document[name]
    meta.require(type(item) is dict and {'columns','data'}<=set(item)<= {'columns','data','metadata'},f'invalid ISS table {name}','source_error')
    names=item['columns']; rows=item['data']
    meta.require(type(names) is list and all(type(n) is str for n in names) and len(names)==len(set(names))
        and set(columns)<=set(names),f'ISS {name} columns','source_error')
    meta.require(type(rows) is list and len(rows)<=maximum and all(type(r) is list and len(r)==len(names) for r in rows),f'ISS {name} rows','source_error')
    return [dict(zip(names,row)) for row in rows]


def civil(value):
    meta.require(type(value) is str and re.fullmatch(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}',value),'ISS civil timestamp','source_error')
    try: result=int(datetime.strptime(value,'%Y-%m-%d %H:%M:%S').replace(tzinfo=MSK).timestamp()*1000)
    except ValueError:meta.fail('invalid ISS civil timestamp','source_error')
    meta.integer(result,'ISS timestamp')
    return result


def day_string(stamp):
    return datetime.fromtimestamp(stamp/1000,MSK).date().isoformat()


def decimal_value(value):
    meta.require(type(value) in (int,Decimal) and Decimal(value).is_finite(),'exact finite numeric token required','source_error')
    return Decimal(value)


def minute_rows(document, envelope):
    result=[]
    for row in table(document,'candles',('begin','end','open','high','low','close','volume'),500):
        stamp=civil(row['begin'])
        meta.require(stamp%60000==0 and civil(row['end'])==stamp+59000,'minute opening/end mismatch','source_error')
        meta.require(envelope[0]<=stamp<=envelope[1],'minute outside requested source envelope','source_error')
        values=[decimal_value(row[k]) for k in ('open','high','low','close')]
        meta.require(values[2]<=min(values[0],values[3])<=max(values[0],values[3])<=values[1],'invalid source OHLC','source_error')
        meta.require(all(math.isfinite(float(v)) for v in values),'price outside float64','source_error')
        volume=decimal_value(row['volume'])
        meta.require(volume==volume.to_integral_value() and 0<=volume<=2**63-1,'exact nonnegative int64 contracts required','source_error')
        # Decimal values are compared before any canonical float64 price conversion.
        result.append((stamp,*values,int(volume)))
    meta.require(all(a[0]<b[0] for a,b in zip(result,result[1:])),'unordered/duplicate source minutes','source_error')
    return result


def values_digest(rows):
    def number(value):
        sign,digits,exponent=value.as_tuple();digits=list(digits)
        while digits and digits[-1]==0:digits.pop();exponent+=1
        return [sign,digits,exponent] if digits else [0,[],0]
    return meta.digest([[r[0],*(number(v) for v in r[1:5]),r[5]] for r in rows])


@dataclass
class Response:
    url: str
    status: int
    headers: dict
    chunks: object
    close: object = None


class _DeadlineReader(io.RawIOBase):
    """Apply the operation deadline to every socket read, including HTTP headers."""
    def __init__(self, raw, remaining, timeout):
        super().__init__();self.raw=raw;self.remaining=remaining;self.timeout=timeout;self._sock=raw._sock

    def readable(self):return True

    def readinto(self, buffer):
        self._sock.settimeout(min(self.timeout,self.remaining()))
        count=self.raw.readinto(memoryview(buffer)[:65536])
        self.remaining()
        return count

    def close(self):
        try:self.raw.close()
        finally:super().close()


def _http_response(sock,remaining,timeout,**kwargs):
    response=http.client.HTTPResponse(sock,**kwargs)
    raw=response.fp.detach()
    response.fp=io.BufferedReader(_DeadlineReader(raw,remaining,timeout))
    return response


def http_transport(url, timeout, remaining):
    """One connection, no redirects/authentication; bounded reads honor the deadline."""
    target=urlsplit(url)
    connection=(http.client.HTTPSConnection if target.scheme=='https' else http.client.HTTPConnection)(
        target.hostname,timeout=timeout)
    connection.response_class=lambda sock,**kwargs:_http_response(sock,remaining,timeout,**kwargs)
    try:
        connection.connect()
        connection.sock.settimeout(min(timeout,remaining()))
        connection.request('GET',target.path+('?' + target.query if target.query else ''),
            headers={'Accept':'application/json','Accept-Encoding':'gzip','User-Agent':'Merlin-MOEX-research/1'})
        response=connection.getresponse()
    except BaseException:
        connection.close();raise
    def close():
        response.close();connection.close()
    def chunks():
        try:
            while True:
                # HTTPResponse may detach connection.sock after Connection: close.
                sock=getattr(getattr(response.fp,'raw',None),'_sock',None)
                if sock is not None:sock.settimeout(min(timeout,remaining()))
                block=response.read1(65536)
                remaining()
                if not block:break
                yield block
        finally:
            close()
    return Response(url,response.status,{k.lower():v for k,v in response.getheaders()},chunks(),close)


class Client:
    """A single bounded operation budget; a smoke can share this object across calls."""
    def __init__(self, transport_options, limits, *, transport=None, clock=None, progress=None):
        options(transport_options,limits)
        self.options=dict(transport_options);self.limits=dict(limits)
        self.transport=transport or http_transport;self.clock=clock or time;self.progress=progress
        self.started=self.clock.monotonic();self.deadline=self.started+limits['maxElapsedSeconds']
        self.frozen_now=int(self.clock.time()*1000);self.last=None
        self.attempts=0;self.wire=0;self.decoded=0;self.receipts=[]

    def remaining(self):
        value=self.deadline-self.clock.monotonic()
        meta.require(value>0,'MOEX operation deadline exhausted','resource_limit')
        return value

    def pause(self, seconds):
        meta.require(0<=seconds<self.remaining(),'MOEX wait exceeds remaining deadline','resource_limit')
        if seconds:self.clock.sleep(seconds)
        self.remaining()

    def request(self, path, parameters):
        meta.require(re.fullmatch(r'/iss/(?:securities/[A-Za-z0-9.-]+|(?:history/)?engines/futures/markets/forts/boards/RFUD/securities/[A-Za-z0-9.-]+(?:/candles|/candleborders)?)\.json',path),
            'unsupported ISS endpoint')
        query={**parameters,'iss.meta':'off'}
        url=f"{self.options['scheme']}://iss.moex.com{path}?{urlencode(sorted(query.items()))}"
        for attempt in range(self.options['maxAttempts']):
            self.remaining()
            if self.last is not None:self.pause(max(0,1/self.options['requestsPerSecond']-(self.clock.monotonic()-self.last)))
            meta.require(self.attempts<self.limits['maxRequests'],'HTTP attempt budget exhausted','resource_limit')
            self.attempts+=1;self.last=self.clock.monotonic()
            receipt=dict(url=url,path=path,query=query,attempt=self.attempts,retrievedAt=int(self.clock.time()*1000),
                status=None,wireBytes=0,decodedBytes=0,sha256=None,error=None)
            self.receipts.append(receipt)
            if self.progress:self.progress(f'ISS attempt {self.attempts}: {path}')
            response=None
            try:
                response=self.transport(url,min(self.options['timeoutSeconds'],self.remaining()),self.remaining)
                meta.require(response.url==url,'response query binding mismatch','source_error')
                receipt['status']=response.status
                encoding=response.headers.get('content-encoding','identity').lower()
                meta.require(encoding in ('gzip','identity'),'unsupported response encoding','source_error')
                inflater=zlib.decompressobj(16+zlib.MAX_WBITS) if encoding=='gzip' else None
                decoded=[]
                for block in response.chunks:
                    self.remaining()
                    meta.require(type(block) is bytes and len(block)<=65536,'transport chunk limit','resource_limit')
                    receipt['wireBytes']+=len(block);self.wire+=len(block)
                    meta.require(receipt['wireBytes']<=self.limits['maxResponseBytes'] and self.wire<=self.limits['maxTotalResponseBytes'],'wire byte budget','resource_limit')
                    cap=min(self.limits['maxResponseBytes']-receipt['decodedBytes'],self.limits['maxTotalResponseBytes']-self.decoded)
                    try: data=inflater.decompress(block,cap+1) if inflater else block
                    except zlib.error:meta.fail('invalid gzip response','source_error')
                    receipt['decodedBytes']+=len(data);self.decoded+=len(data)
                    meta.require(len(data)<=cap,'decoded byte budget','resource_limit')
                    if inflater:meta.require(not inflater.unconsumed_tail and not inflater.unused_data,'oversized/trailing gzip response','source_error')
                    decoded.append(data)
                self.remaining()
                if inflater:meta.require(inflater.eof,'truncated gzip response','source_error')
                declared=response.headers.get('content-length')
                if declared is not None:meta.require(str(receipt['wireBytes'])==declared.strip(),'truncated HTTP response','source_error')
                raw=b''.join(decoded);receipt['sha256']=hashlib.sha256(raw).hexdigest()
                if response.status in RETRY:
                    if attempt+1==self.options['maxAttempts']:meta.fail(f'HTTP {response.status}','source_error')
                    retry_after=response.headers.get('retry-after','')
                    delay=min(2**attempt,8)
                    if retry_after:
                        try: delay=max(delay,float(retry_after))
                        except ValueError:
                            from email.utils import parsedate_to_datetime
                            try:delay=max(delay,parsedate_to_datetime(retry_after).timestamp()-self.clock.time())
                            except (ValueError,TypeError,OverflowError):meta.fail('invalid Retry-After','source_error')
                        meta.require(math.isfinite(delay) and 0<=delay<=60,'Retry-After bound','resource_limit')
                    self.pause(delay);continue
                meta.require(response.status==200,f'HTTP {response.status}','source_error')
                value=parse_json(raw);self.remaining()
                return value,raw,dict(receipt)
            except (OSError,http.client.HTTPException) as exc:
                receipt['error']=type(exc).__name__
                if attempt+1==self.options['maxAttempts']:meta.fail(f'ISS connection failed: {exc}','source_error')
                self.pause(min(2**attempt,8))
            except DataError as exc:
                receipt['error']=exc.error_code
                raise
            finally:
                if response is not None:
                    close=getattr(response.chunks,'close',None)
                    if close:close()
                    if response.close:response.close()
        meta.fail('ISS attempts exhausted','source_error')

    def counters(self):
        return dict(attempts=self.attempts,wireBytes=self.wire,decodedBytes=self.decoded,
            elapsedSeconds=self.clock.monotonic()-self.started,frozenNow=self.frozen_now)


def candles(client, secid, start, end, receive):
    """Yield the whole civil query after each page check; final success needs exhaustion/repeat."""
    lower=day_string(start);upper=day_string(end-1)
    envelope=(civil(lower+' 00:00:00'),civil(upper+' 23:59:00')+60000)
    fixed=dict(interval=1,**{'from':lower,'till':upper})
    path=PREFIX+secid+'/candles.json';offset=0;previous=None
    def fetch(at):
        document,raw,receipt=client.request(path,{**fixed,'start':at})
        rows=minute_rows(document,envelope)
        receive(raw,receipt,rows)
        return rows
    while True:
        rows=fetch(offset)
        if previous is not None:
            meta.require(len(rows)>=5 and rows[:5]==previous[-5:],'five-minute source overlap disappeared/changed','source_conflict')
            meta.require(len(rows)==5 or rows[5][0]>previous[-1][0],'source traversal made no progress','source_conflict')
        fresh=rows[5:] if previous is not None else rows
        yield from fresh
        if len(rows)<500:
            if rows:meta.require(fetch(offset+len(rows))==[],'unexpected short-page continuation','source_conflict')
            meta.require(fetch(offset)==rows,'source tail changed','source_conflict')
            return
        previous=rows;offset+=len(rows)-5
        meta.require(offset<=2_000_000,'source traversal row ceiling','resource_limit')


def history(client, secid, family, dates, receive):
    """Query selected trading dates separately; no unbounded civil-date overfetch."""
    result={}
    for day in sorted(dates):
        offset=0;cursor_facts=None;seen=set()
        while True:
            document,raw,receipt=client.request(HISTORY+secid+'.json',{'from':day,'till':day,'start':offset})
            rows=table(document,'history',('TRADEDATE','SECID','BOARDID','ASSETCODE'))
            cursor=table(document,'history.cursor',('INDEX','TOTAL','PAGESIZE'),1)
            meta.require(len(cursor)==1,'missing history cursor','source_error')
            cursor=cursor[0]
            for name in ('INDEX','TOTAL','PAGESIZE'):meta.integer(cursor[name],name,1 if name=='PAGESIZE' else 0,100000)
            facts=(cursor['TOTAL'],cursor['PAGESIZE'])
            meta.require(cursor['INDEX']==offset and (cursor_facts is None or facts==cursor_facts),'history cursor changed','source_conflict')
            cursor_facts=facts
            meta.require(len(rows)<=facts[1] and offset+len(rows)<=facts[0] and (bool(rows) or offset==facts[0]),'history empty/overflow page','source_error')
            keys=[]
            for row in rows:
                key=(row['TRADEDATE'],row['SECID'],row['BOARDID'])
                meta.require(key==(day,secid,'RFUD') and row['ASSETCODE']==family,'history identity/date mismatch','source_error')
                meta.require(key not in seen,'duplicate history key','source_error');seen.add(key);keys.append(key)
                # Preserve exact decimal token/type instead of substituting financial values.
                result[day]={k:({'decimal':str(v)} if type(v) is Decimal else v) for k,v in row.items()}
            meta.require(keys==sorted(keys),'history order','source_error')
            receive(raw,receipt,rows)
            offset+=len(rows)
            if offset==facts[0]:break
    return result
