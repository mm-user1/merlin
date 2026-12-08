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
import ipaddress
import os
from pathlib import Path
import re
import socket
import ssl
import subprocess
import sys
import threading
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
    meta.require(all(document.get(key) is None for key in ('error','errors')),
        'explicit ISS failure envelope','source_error')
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


def resolve_addresses(port,remaining,*,_launcher=None):
    """One owned child, continuously drained bounded output, mandatory reap."""
    executable=Path(getattr(sys,'_base_executable',sys.executable)).resolve()
    meta.require(executable.is_file() and executable.name.lower() in ('python.exe','python3','python'),'base interpreter unavailable','source_error')
    command=[str(executable),'-I','-S','-B','-X','utf8',str(Path(__file__).with_name('moex_resolver.py')),str(port)]
    allowance=remaining();reserve=min(.2,allowance/4);deadline=time.monotonic()+allowance-reserve
    child=None;reader=None;output=bytearray();finished=threading.Event();overflow=threading.Event()
    try:
        child=(_launcher or subprocess.Popen)(command,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,close_fds=True)
        def drain():
            try:
                while True:
                    block=child.stdout.read1(4096)
                    if not block:break
                    if len(output)+len(block)>65536:overflow.set();break
                    output.extend(block)
            finally:finished.set()
        reader=threading.Thread(target=drain,name='moex-resolver-output');reader.start()
        while not finished.wait(min(.01,max(0,deadline-time.monotonic()))):
            if time.monotonic()>=deadline:meta.fail('resolver deadline; lookup stopped','resource_limit')
        meta.require(not overflow.is_set(),'resolver output exceeded 64 KiB','source_error')
        child.wait(timeout=max(.001,deadline-time.monotonic()))
        meta.require(child.returncode==0,'resolver process failed','source_error')
        raw=bytes(output)
        meta.require(raw.endswith(b'\n') and raw.count(b'\n')==1,'resolver output framing','source_error')
        value=parse_json(raw);meta.closed(value,'pid addresses error','resolver result')
        meta.require(type(value['pid']) is int and value['pid']==child.pid,'resolver handle does not own actual worker','source_error')
        meta.require(value['error'] is None,'ISS address lookup failed: '+str(value['error'])[:512],'source_error')
        addresses=value['addresses'];meta.require(type(addresses) is list and 0<len(addresses)<=32,'resolver address count','source_error')
        result=[]
        for row in addresses:
            meta.require(type(row) is list and len(row)==2 and type(row[0]) is int and row[0] in (socket.AF_INET,socket.AF_INET6),'resolver family','source_error')
            family,address=row
            meta.require(type(address) is list and len(address)==(2 if family==socket.AF_INET else 4) and type(address[0]) is str and '%' not in address[0] and
                type(address[1]) is int and address[1]==port,'resolver sockaddr','source_error')
            try:ip=ipaddress.ip_address(address[0])
            except ValueError:meta.fail('nonnumeric resolver address','source_error')
            meta.require(ip.version==(4 if family==socket.AF_INET else 6),'resolver address family','source_error')
            if family==socket.AF_INET6:
                meta.require(all(type(v) is int and 0<=v<=0xffffffff for v in address[2:]) and address[2]<=0xfffff,'resolver IPv6 fields','source_error')
            result.append((family,tuple(address)))
        remaining();return result
    except subprocess.TimeoutExpired:meta.fail('resolver termination deadline','resource_limit')
    except OSError as exc:meta.fail('resolver startup failed: '+str(exc)[:512],'source_error')
    finally:
        if child is not None:
            if child.poll() is None:child.kill()
            child.wait()
            if reader is not None:reader.join()
            child.stdout.close()


def http_transport(url, timeout, remaining, *, addresses=None):
    """One connection, no redirects/authentication; bounded reads honor the deadline."""
    target=urlsplit(url)
    port=443 if target.scheme=='https' else 80
    addresses=resolve_addresses(port,remaining) if addresses is None else addresses
    connection=http.client.HTTPConnection(target.hostname,port=port,timeout=timeout)
    connection.auto_open=0  # Never let http.client silently resolve/reconnect.
    connection.response_class=lambda sock,**kwargs:_http_response(sock,remaining,timeout,**kwargs)
    try:
        error=None
        for family,address in addresses:
            sock=None
            try:
                sock=socket.socket(family,socket.SOCK_STREAM)
                sock.settimeout(min(timeout,remaining()));sock.connect(address)
                if target.scheme=='https':
                    sock.settimeout(min(timeout,remaining()))
                    sock=ssl.create_default_context().wrap_socket(sock,server_hostname=target.hostname)
                remaining();connection.sock=sock;break
            except BaseException as exc:
                error=exc
                if sock is not None:sock.close()
                if not isinstance(exc,(OSError,DataError)):raise
                remaining()
        if connection.sock is None:raise error or OSError('no ISS address candidate')
        connection.sock.settimeout(min(timeout,remaining()))
        connection.request('GET',target.path+('?' + target.query if target.query else ''),
            headers={'Host':target.hostname,'Accept':'application/json','Accept-Encoding':'gzip','User-Agent':'Merlin-MOEX-research/1'})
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


_REAL_HTTP_TRANSPORT=http_transport


class Client:
    """A single bounded operation budget; a smoke can share this object across calls."""
    def __init__(self, transport_options, limits, *, transport=None, clock=None, progress=None):
        options(transport_options,limits)
        self.options=dict(transport_options);self.limits=dict(limits)
        self.transport=transport or http_transport;self.clock=clock or time;self.progress=progress
        self.started=self.clock.monotonic();self.deadline=self.started+limits['maxElapsedSeconds']
        self.frozen_now=int(self.clock.time()*1000);self.last=None
        self.attempts=0;self.wire=0;self.decoded=0;self.receipts=[]
        self.addresses=None

    def operation_start(self):
        self.remaining();self.addresses=None
        self.frozen_now=int(self.clock.time()*1000)
        return (self.attempts,self.wire,self.decoded,self.clock.monotonic())

    def operation_record(self,opid,policy,start):
        attempts,wire,decoded,clock=start
        return dict(operation=opid,policy=policy,attemptStart=attempts,attemptEnd=self.attempts,
            attempts=[dict(r) for r in self.receipts[attempts:]],counters=dict(attempts=self.attempts-attempts,
            wireBytes=self.wire-wire,decodedBytes=self.decoded-decoded,elapsedSeconds=self.clock.monotonic()-clock,frozenNow=self.frozen_now))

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
                status=None,wireBytes=0,decodedBytes=0,sha256=None,error=None,retry='failed',errorTruncated=False)
            self.receipts.append(receipt)
            if self.progress:self.progress(f'ISS attempt {self.attempts}: {path}')
            response=None
            try:
                request_deadline=self.clock.monotonic()+min(self.options['timeoutSeconds'],self.remaining())
                def remaining_request():
                    operation=self.remaining();value=request_deadline-self.clock.monotonic()
                    if value<=0:raise TimeoutError('ISS per-request deadline')
                    return min(operation,value)
                if self.transport is _REAL_HTTP_TRANSPORT:
                    if self.addresses is None:self.addresses=resolve_addresses(443 if self.options['scheme']=='https' else 80,remaining_request)
                    response=_REAL_HTTP_TRANSPORT(url,self.options['timeoutSeconds'],remaining_request,addresses=self.addresses)
                else:response=self.transport(url,min(self.options['timeoutSeconds'],self.remaining()),remaining_request)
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
                    receipt['error']=f'HTTP {response.status}'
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
                    receipt['retry']='retry';self.pause(delay);continue
                meta.require(response.status==200,f'HTTP {response.status}','source_error')
                value=parse_json(raw);self.remaining()
                receipt['retry']='succeeded'
                return value,raw,dict(receipt)
            except (OSError,http.client.HTTPException) as exc:
                message=type(exc).__name__+': '+str(exc);receipt['error']=message[:1024];receipt['errorTruncated']=len(message)>1024
                self.remaining()
                if attempt+1==self.options['maxAttempts']:meta.fail(f'ISS connection failed: {exc}','source_error')
                receipt['retry']='retry'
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


NUMERIC_HISTORY=set('OPEN LOW HIGH CLOSE OPENPOSITIONVALUE VALUE VOLUME OPENPOSITION SETTLEPRICE SWAPRATE WAPRICE CHANGE QTY NUMTRADES SWAPRATE_CURR'.split())


def history_page(document, secid, family, day, offset):
    """One typed source boundary, shared by live and embedded daily evidence."""
    rows=table(document,'history',('TRADEDATE','SECID','BOARDID','ASSETCODE'))
    cursors=table(document,'history.cursor',('INDEX','TOTAL','PAGESIZE'),1)
    meta.require(len(cursors)==1,'missing history cursor','source_error')
    cursor=cursors[0]
    for key in ('INDEX','TOTAL','PAGESIZE'):
        meta.integer(cursor[key],key,1 if key=='PAGESIZE' else 0,100000)
    meta.require(cursor['INDEX']==offset,'history cursor offset','source_error')
    for row in rows:
        meta.require(all(type(row[k]) is str for k in ('TRADEDATE','SECID','BOARDID','ASSETCODE')) and
            (row['TRADEDATE'],row['SECID'],row['BOARDID'],row['ASSETCODE'])==(day,secid,'RFUD',family),
            'history identity/date mismatch','source_error')
        for key,value in row.items():
            meta.require(value is None or type(value) in (str,bool,int,Decimal),'history requires typed scalar values','source_error')
            if key in NUMERIC_HISTORY and value is not None:decimal_value(value)
            elif type(value) is Decimal:decimal_value(value)
    return rows,cursor


def daily_value(row):
    return {key:({'decimal':str(value)} if type(value) is Decimal else value) for key,value in row.items()}


def typed_equal(left,right):
    def scalar(value):
        if type(value) is dict and set(value)=={'decimal'} and type(value['decimal']) is str:
            try:return ('number',decimal_value(Decimal(value['decimal'])))
            except Exception:return ('invalid',repr(value))
        if type(value) in (int,Decimal):return ('number',Decimal(value))
        return (type(value).__name__,value)
    if type(left) is dict and type(right) is dict:
        return set(left)==set(right) and all(scalar(left[k])==scalar(right[k]) for k in left)
    return scalar(left)==scalar(right)


def history(client, secid, family, dates, receive):
    """Query selected trading dates separately; no unbounded civil-date overfetch."""
    result={}
    for day in sorted(dates):
        offset=0;cursor_facts=None;seen=set()
        while True:
            document,raw,receipt=client.request(HISTORY+secid+'.json',{'from':day,'till':day,'start':offset})
            rows,cursor=history_page(document,secid,family,day,offset)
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
                result[day]=daily_value(row)
            meta.require(keys==sorted(keys),'history order','source_error')
            receive(raw,receipt,rows)
            offset+=len(rows)
            if offset==facts[0]:break
    return result
