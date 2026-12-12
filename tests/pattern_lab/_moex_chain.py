"""Controlled accounts through the actual guarded provider."""
from copy import deepcopy
from tools.pattern_lab.moex_accounts.chain_example import scenario, publish_pack, prepare_chain
from moex_execution import execute_chain, validate_chain
from ._moex_helpers import T, STEP, phase, revisions

M = 60000
S = STEP


class Case:
    def __init__(self,n=1):
        self.items,self.request = scenario()
        self.bundle = self.request['bundle']
        self.slots,self.rules,self.x = (self.bundle[k] for k in ('slots','rules','expiries'))
        self.ds = self.request['decisions']
        self.policy = self.request['policy']
        for values in (self.items,self.slots,self.rules,self.x,self.ds):
            del values[n:]
        self.request['end'] = T+2*n*S
        self.rows = self.items[0]['rows']

    def prepare(self,path):
        root = path/'chain'
        if not root.exists():
            publish_pack(root,self.items,provenance=['synthetic chain test'])
        return prepare_chain(root,**self.request)

    def run(self,path):
        p = self.prepare(path)
        result = execute_chain(p)
        assert validate_chain(p,result)
        return result

    def bar(self,index,o,h,l,close):
        for k,v in zip(('open','high','low','close'),(o,h,l,close)):
            self.rows[index][k] = self.rows[index]['positiveVolume'+k.title()] = v

    def extend(self,steps=4):
        self.request['end'] = T+steps*S
        self.retire(T+steps*S)

    def retire(self,t):
        self.slots[0].update(lastTradeEnd=t,snapshotAt=t)
        self.x[0].update(observedAt=t,usableAt=t,completionAt=t)

    def change(self,t,**kwargs):
        self.rules.insert(1,dict(deepcopy(self.rules[0]),id='changed'+str(t),effectiveAt=t,**kwargs))

    def notice(self,kind,t,affected,rule=None):
        self.bundle['amendments'].append(dict(seriesId=self.slots[0]['seriesId'],kind=kind,
            ruleId=rule,discoveredAt=t,affectedAt=affected,refs=[]))


def break_case(minutes,revision=7,new=15):
    p = Case(2)
    p.ds.pop()
    end = T+2*86400000
    p.slots[1].update(lastTradeEnd=end,snapshotAt=end)
    p.x.pop()
    b = p.items[1]
    b['rows'] = []
    b['context']['calendar']['dates'][0]['revisions'][0]['dateScope']['end'] = end
    b['context']['coverage'][0]['end'] = b['context']['assurance']['requestEnd'] = end
    def geometry(length):
        edge = T+2*S+length*M
        return [phase(T,T+2*S),phase(T+2*S,edge,False),phase(edge,end)]
    p.items[1] = revisions(b,[(T,True,geometry(minutes)),(T+revision*M,True,geometry(new))])
    p.ds[0].update(emittedAt=T,originalRelease=T,targetId=f'{T-S}:{T}')
    p.slots[0].update(eligibleAt=T-S,warmupStart=T-S)
    a = p.items[0]
    a['rows'].insert(0,dict(a['rows'][0],timestamp=T-S,end=T))
    for row in a['rows']:
        row.update(blockStart=T-S,tradingDate='2020-01-01')
    ctx = a['context']
    rev = ctx['calendar']['dates'][0]['revisions'][0]
    rev['components'][0]['start'] = rev['dateScope']['start'] = T-S
    ctx['coverage'][0]['start'] = ctx['assurance']['requestStart'] = T-S
    return p
