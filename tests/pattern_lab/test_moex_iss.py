from decimal import Decimal
import gzip
import json
import hashlib
import io
from pathlib import Path

import pytest
from ._moex_collect_helpers import Clock, Transport, T, H, minute, table
from data_provider import moex_iss as iss
from data_provider.errors import DataError


def client(transport,**limits):
    return iss.Client(dict(scheme='http',requestsPerSecond=1,timeoutSeconds=30,maxAttempts=3),
        dict(maxRequests=100,maxResponseBytes=8*iss.MIB,maxTotalResponseBytes=16*iss.MIB,maxElapsedSeconds=600,maxScratchBytes=256*iss.MIB,**{} ) | limits,
        transport=transport,clock=Clock())


@pytest.mark.parametrize('count',[0,1,2,5,499,500,501,995,1000])
def test_exact_pagination_and_short_tail(count):
    transport=Transport([minute(T+i*60000) for i in range(count)])
    c=client(transport);receipts=[]
    rows=list(iss.candles(c,'SiH0',T,T+H,lambda raw,r,rows:receipts.append(r)))
    assert len(rows)==count
    offsets=[r['query']['start'] for r in receipts]
    if count==0:assert offsets==[0,0]
    elif count<500:assert offsets==[0,count,0]
    elif count<995:assert offsets==[0,495,count,495]
    else:assert offsets==[0,495,990,count,990]
    assert c.attempts==len(receipts) and c.wire==c.decoded>0


def test_reordered_columns_exact_integer_volume_zero_and_inclusive_endpoint():
    rows=[minute(T,0),minute(T+60000,9007199254740993)]
    doc={'candles':table(rows,list(reversed(list(rows[0]))))}
    raw=json.dumps(doc).replace('9007199254740993','9007199254740993.0').encode()
    parsed=iss.minute_rows(iss.parse_json(raw),(T,T+60000))
    assert [r[-1] for r in parsed]==[0,9007199254740993]
    assert parsed[0][1:5]==(Decimal(10),Decimal(12),Decimal(9),Decimal(11))


@pytest.mark.parametrize('mutation',[
    lambda d:d.clear(),lambda d:d['candles'].pop('data'),
    lambda d:d['candles']['columns'].append('open'),lambda d:d['candles']['data'][0].pop(),
    lambda d:d['candles']['data'][0].__setitem__(0,'2020-01-02 00:00:00'),
    lambda d:d['candles']['data'][0].__setitem__(6,1.5),
    lambda d:d['candles']['data'][0].__setitem__(6,2**63),
    lambda d:d['candles']['data'][0].__setitem__(6,True),
])
def test_wrong_tables_rows_envelope_and_numeric_types(mutation):
    r=minute(T);doc={'candles':table([r],list(r))};mutation(doc)
    with pytest.raises(DataError):iss.minute_rows(iss.parse_json(json.dumps(doc).encode()),(T,T+60000))


@pytest.mark.parametrize('failure',['overlapEmpty','overlapConflict','tailConflict','unexpectedContinuation','wrongUrl','wrongDay'])
def test_no_failed_traversal_is_empty(failure):
    count=501 if failure.startswith('overlap') else 5
    base=Transport([minute(T+i*60000) for i in range(count)]);calls=0
    def transport(url,timeout,remaining):
        nonlocal calls
        calls+=1;r=base(url,timeout,remaining)
        if failure=='wrongUrl':r.url+='&instrument=other';return r
        raw=b''.join(r.chunks);doc=json.loads(raw);rows=doc['candles']['data']
        if calls==2 and failure=='overlapEmpty':rows.clear()
        if calls==2 and failure=='overlapConflict':rows[0][-1]+=1
        if calls==3 and failure=='tailConflict':rows[-1][-1]+=1
        if calls==2 and failure=='unexpectedContinuation':rows.append(list(minute(T+5*60000).values()))
        if failure=='wrongDay':rows[0][0]='2019-12-31 00:00:00'
        raw=json.dumps(doc).encode();return iss.Response(r.url,200,{},iter([raw]))
    with pytest.raises(DataError):list(iss.candles(client(transport),'SiH0',T,T+H,lambda *a:None))


@pytest.mark.parametrize('status,attempts',[(400,1),(301,1),(408,3),(429,3),(500,3),(502,3),(503,3),(504,3)])
def test_bounded_status_retries(status,attempts):
    c=client(lambda url,*a:iss.Response(url,status,{},iter([b'error'])))
    with pytest.raises(DataError):c.request('/iss/securities/SiH0.json',{})
    assert c.attempts==attempts and c.wire==c.decoded==5*attempts


@pytest.mark.parametrize('kind',['wire','decoded','truncated','trailing','html','duplicate','deadline','attempts','retryAfter','length'])
def test_transport_caps_and_malformed_transfer(kind):
    raw=b'{}';headers={};status=200;limits={}
    if kind=='wire':raw=b'x'*101;limits={'maxResponseBytes':100}
    if kind=='decoded':raw=gzip.compress(b' '*10000);headers={'content-encoding':'gzip'};limits={'maxTotalResponseBytes':100}
    if kind=='truncated':raw=gzip.compress(b'{}')[:-3];headers={'content-encoding':'gzip'}
    if kind=='trailing':raw=gzip.compress(b'{}')+b'x';headers={'content-encoding':'gzip'}
    if kind=='html':raw=b'<html>failure</html>'
    if kind=='duplicate':raw=b'{"a":1,"a":2}'
    if kind=='length':headers={'content-length':'100'}
    if kind=='attempts':status=503;limits={'maxRequests':1}
    if kind=='retryAfter':status=429;headers={'retry-after':'601'}
    def transport(url,*a):
        def chunks():
            if kind=='deadline':c.clock.elapsed=601
            yield raw
        return iss.Response(url,status,headers,chunks())
    c=client(transport,**limits)
    with pytest.raises(DataError):c.request('/iss/securities/SiH0.json',{})
    if kind=='attempts':assert c.attempts==1


def test_connection_retry_counts_and_closed_response():
    count=0
    def transport(url,*a):
        nonlocal count
        count+=1
        if count<3:raise TimeoutError('synthetic timeout')
        return iss.Response(url,200,{},iter([b'{}']))
    c=client(transport);assert c.request('/iss/securities/SiH0.json',{})[0]=={}
    assert c.attempts==3 and [r['error'] for r in c.receipts]==['TimeoutError: synthetic timeout','TimeoutError: synthetic timeout',None]
    assert [r['retry'] for r in c.receipts]==['retry','retry','succeeded']


@pytest.mark.parametrize('bad',['identity','date','missing','cursorIndex','cursorTotal','emptyPromised','duplicate','booleanCursor'])
def test_daily_strict_cursor_identity_and_missing_tables(bad):
    transport=Transport()
    def transform(path,q,doc):
        if bad=='missing':doc.pop('history')
        elif bad=='identity':doc['history']['data'][0][1]='OTHER'
        elif bad=='date':doc['history']['data'][0][0]='2020-01-02'
        elif bad=='cursorIndex':doc['history.cursor']['data'][0][0]=1
        elif bad=='cursorTotal':doc['history.cursor']['data'][0][1]=0
        elif bad=='emptyPromised':doc['history']['data']=[]
        elif bad=='duplicate':doc['history']['data']*=2;doc['history.cursor']['data'][0][1]=2
        elif bad=='booleanCursor':doc['history.cursor']['data'][0][0]=False
        return doc
    transport.transform=transform
    with pytest.raises(DataError):iss.history(client(transport),'SiH0','Si',{'2020-01-01'},lambda *a:None)


def test_hash_pinned_saved_card_borders_sparse_and_daily_values():
    from data_provider.moex_collect import validate_card_response,borders_response
    root=Path(__file__).parent/'fixtures/moex_iss'
    manifest=json.loads((root/'provenance.json').read_bytes());docs={}
    for row in manifest['files']:
        raw=(root/row['path']).read_bytes()
        assert len(raw)==row['bytes'] and hashlib.sha256(raw).hexdigest()==row['sha256']
        docs[row['path']]=iss.parse_json(raw)
    card=validate_card_response(docs['card-SiH3.json'],dict(family='Si',secId='SiH3',listing='2021-03-12',maturity='2023-03-16'))
    assert {r['value'] for r in card['dateEvidence'] if r['kind']=='listing'}=={'2021-03-12','2021-09-24'}
    assert borders_response(docs['borders-BRG3.json'])[1]==iss.civil('2023-02-01 18:50:00')
    rows=iss.table(docs['history-SiH3.json'],'history',('TRADEDATE','CLOSE','SETTLEPRICE','SWAPRATE_CURR'))
    row=next(r for r in rows if r['TRADEDATE']=='2023-03-14')
    assert row['CLOSE']==Decimal('75290') and row['SETTLEPRICE']==Decimal('75300') and row['SWAPRATE_CURR'] is None
    rows=iss.minute_rows(docs['expiry-BRG3.json'],(iss.civil('2023-02-01 00:00:00'),iss.civil('2023-02-02 00:00:00')))
    assert rows[-1][0]==iss.civil('2023-02-01 18:49:00')


@pytest.mark.parametrize('slow',[False,True])
def test_http_headers_and_body_share_absolute_read_deadline(slow):
    clock=Clock();closed=[];timeouts=[]
    class Raw(io.RawIOBase):
        def __init__(self,sock):super().__init__();self._sock=sock;self.body=io.BytesIO(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}')
        def readable(self):return True
        def readinto(self,buffer):
            clock.elapsed+=1 if slow else .01
            data=self.body.read(1 if slow else len(buffer));buffer[:len(data)]=data;return len(data)
        def close(self):closed.append(True);super().close()
    class Socket:
        def settimeout(self,value):timeouts.append(value)
        def makefile(self,*args):return io.BufferedReader(Raw(self))
    def remaining():
        if clock.elapsed>=2:raise DataError('deadline')
        return 2-clock.elapsed
    response=iss._http_response(Socket(),remaining,30)
    try:
        if slow:
            with pytest.raises(DataError,match='deadline'):response.begin()
        else:
            response.begin();assert response.read()==b'{}'
    finally:response.close()
    assert closed and timeouts and max(timeouts)<=2


def test_rejected_encoding_closes_connection_before_body_iteration():
    closed=[]
    def transport(url,*args):return iss.Response(url,200,{'content-encoding':'unsupported'},iter([b'{}']),lambda:closed.append(True))
    with pytest.raises(DataError):client(transport).request('/iss/securities/SiH0.json',{})
    assert closed==[True]
