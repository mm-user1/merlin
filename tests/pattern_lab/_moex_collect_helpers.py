"""Synthetic ISS transport: explicitly generated pages, not archived responses."""
from datetime import datetime
import hashlib
import json
from urllib.parse import urlsplit, parse_qs

from ._moex_helpers import T, H, source
from data_provider import moex_iss as iss


class Clock:
    def __init__(self, now=T+10*H): self.now=now; self.elapsed=0.
    def time(self): return self.now/1000+self.elapsed
    def monotonic(self): return self.elapsed
    def sleep(self, seconds): self.elapsed+=seconds


def table(rows, columns):
    return dict(columns=columns, data=[[r[c] for c in columns] for r in rows])


def civil(stamp): return datetime.fromtimestamp(stamp/1000,iss.MSK).strftime('%Y-%m-%d %H:%M:%S')


def minute(stamp, volume=1):
    return dict(begin=civil(stamp), end=civil(stamp+59000), open=10, high=12, low=9, close=11, volume=volume)


class Transport:
    def __init__(self, rows=None, *, family='Si', secId='SiH0'):
        self.rows=rows if rows is not None else [minute(T+i*60000) for i in range(60)]
        self.calls=[]; self.borders=(T,T+4*H-60000); self.daily=True
        self.card=source(family=family,secId=secId)['card']; self.transform=lambda path,query,doc:doc

    def __call__(self,url,timeout,remaining):
        parsed=urlsplit(url); query={k:v[0] for k,v in parse_qs(parsed.query).items()};path=parsed.path
        self.calls.append((path,query))
        if path.startswith('/iss/securities/'):
            card=self.card
            desc=[dict(name=k,value=v) for k,v in dict(SECID=card['secId'],ASSETCODE={'CR':'CNY'}.get(card['family'],card['family']),LSTDELDATE=card['maturity'],FRSTTRADE=card['listing']).items()]
            board=dict(secid=card['secId'],boardid='RFUD',engine='futures',market='forts',listed_from=card['listing'],history_from=card['listing'],history_till=card['maturity'])
            doc=dict(description=table(desc,['name','value']),boards=table([board],list(board)))
        elif path.endswith('candleborders.json'):
            rows=[] if self.borders is None else [dict(begin=civil(self.borders[0]),end=civil(self.borders[1]),interval=1)]
            doc=dict(borders=table(rows,['begin','end','interval']))
        elif path.endswith('candles.json'):
            rows=[r for r in self.rows if query['from']<=r['begin'][:10]<=query['till']]
            offset=int(query['start']);doc=dict(candles=table(rows[offset:offset+500],['begin','end','open','high','low','close','volume']))
        else:
            row=dict(TRADEDATE=query['from'],SECID=self.card['secId'],BOARDID='RFUD',ASSETCODE={'CR':'CNY'}.get(self.card['family'],self.card['family']),CLOSE=75290,SETTLEPRICE=75300,SWAPRATE=None)
            doc={'history':table([row] if self.daily else [],list(row)), 'history.cursor':table([dict(INDEX=int(query['start']),TOTAL=int(self.daily),PAGESIZE=100)],['INDEX','TOTAL','PAGESIZE'])}
        raw=json.dumps(self.transform(path,query,doc),separators=(',',':')).encode()
        return iss.Response(url,200,{'content-length':str(len(raw))},(raw[i:i+65536] for i in range(0,len(raw),65536)))


def request(tmp_path, *, start=T, end=T+H, calendar=None, daily=False, family='Si', secId='SiH0'):
    tmp_path.mkdir(parents=True,exist_ok=True)
    cal=calendar if calendar is not None else source()['context']['calendar']
    raw=json.dumps(cal).encode();(tmp_path/'calendar.json').write_bytes(raw)
    (tmp_path/'notice.txt').write_bytes(b'explicit synthetic notice')
    policy=dict(omissionAssumption='providerRelativeSparse',dailyHistory=daily,calendarEvidence=[dict(id=name,path='notice.txt',sha256=hashlib.sha256(b'explicit synthetic notice').hexdigest()) for name in ('synthetic','explicit synthetic date scenario','notice')])
    stamp=lambda t:datetime.fromtimestamp(t/1000,iss.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    entry={k:source(family=family,secId=secId)['card'][k] for k in ('family','secId','listing','maturity')}
    entry.update(start=stamp(start),end=stamp(end),calendarPath='calendar.json',calendarSha256=hashlib.sha256(raw).hexdigest())
    value=dict(schema='moex.collection-request.v1',instruments=[entry],evidencePolicy=policy,
        transport=dict(scheme='http',requestsPerSecond=1,timeoutSeconds=30,maxAttempts=3),
        limits=dict(maxRequests=100,maxResponseBytes=8*iss.MIB,maxTotalResponseBytes=16*iss.MIB,maxElapsedSeconds=600,maxScratchBytes=256*iss.MIB))
    path=tmp_path/'request.json';path.write_text(json.dumps(value),encoding='utf-8');return path
