"""Closed wire records, cumulative sample statistics and dependency witnesses."""
from bisect import bisect_right
from itertools import chain
from operator import itemgetter
from fractions import Fraction

from . import contracts as c
from .chain_contracts import PHASES, RESULT
from .schedule import append_coverage
from .execution import frame_at


def sample(t, phase, sid, rule, balance, q=0, mark=None, source=None, residual=0,
           initial=0, maintenance=0, claim=None, k=None, carry=None):
    equity = balance+residual
    return dict(time=t, phase=phase, seriesId=sid, ruleId=rule['id'] if rule else None,
                quantity=q, balance=balance, equity=equity, initialReserved=initial,
                maintenance=maintenance, headroom=equity-maintenance, mark=mark,
                markSource=source, markAge=max(0,t-source) if source is not None else None,
                claimDecisionId=claim, claimMarkK=k, carrySource=carry)


def trade(entry, t, price, k, gross, fee, reasons, recognition, synthetic=False):
    q = entry['quantity']
    fees = entry['fee']+fee
    return dict(seriesId=entry['seriesId'], decisionId=entry['decisionId'], entryTime=entry['time'],
                entryPrice=entry['price'], direction=1 if q > 0 else -1, quantity=abs(q),
                exitTime=t, exitPrice=price, exitK=k, gross=gross, fees=fees, net=gross-fees,
                reasons=reasons, recognizedAt=recognition, expiry=price is None, synthetic=synthetic)


class Records:
    def __init__(self, doc, timeline):
        self.doc, self.timeline = doc,timeline
        self.arrays = {k:[] for k in ('activations','dispositions','cancellations','decisionHistory',
                       'fills','trades','claims','states','breaches','unavailable','policyFailures','coverage')}
        self.remaining = c.MAX_BYTES
        self.latest = {}
        self.used = {}
        self.origins = {}
        self.histories = set()
        self.witnesses = set()
        self.freeze = None
        self.deadline = False
        self.proof = []
        self.proved_until = None
        self.amounts = 0
        self.state(sample(doc['start'],'initial',None,None,doc['capital']))
        for d in doc['decisions']:
            if d['emittedAt'] < doc['start']:
                self.decision(d,doc['start'],'initial','ignored','beforeStart')

    def add(self, name, record):
        self.remaining -= len(c.bounded_json(record,self.remaining))
        self.arrays[name].append(record)
        return record

    @property
    def failed(self):
        return bool(self.arrays['breaches'])

    @property
    def lost(self):
        return self.freeze is not None

    def state(self, item):
        self.add('states',item)
        if not self.failed and (item['equity'] <= 0 or item['headroom'] < 0):
            self.add('breaches',{k:item[k] for k in ('time','phase','seriesId','equity','maintenance','headroom','quantity')})

    def proving(self):
        return self.proved_until is not None

    def prove_elapsed(self, fact, stop):
        if self.proving() and self.proved_until < stop:
            c.require(fact and fact['start'] <= self.proved_until and fact['end'] >= stop,
                      'missing settlement hold interval')
            append_coverage(self.proof,dict(fact,start=self.proved_until,end=stop))
            self.proved_until = stop

    def elapsed(self, fact, stop):
        if fact and fact['start'] < stop:
            facts = self.arrays['coverage']
            n = len(facts)
            append_coverage(facts,dict(fact,end=stop))
            if len(facts) > n:
                self.remaining -= len(c.bounded_json(facts[-1],self.remaining))

    def decision(self, d, t, phase, status, reason, **fields):
        key = d['id']
        item = dict(self.latest.get(key,{}),id=key,seriesId=d['instrumentId'],status=status,
                    reason=reason,actionAt=t,**fields)
        self.latest[key] = item
        self.add('decisionHistory',dict(time=t,phase=phase,disposition=item))
        if status == 'cancelled':
            self.add('cancellations',dict(id=key,time=t,reason=reason))

    def loss(self, t, phase, sid, reason, start=None, end=None, knownAt=None,
             decision=None, target=None, dependency=None, affected=None):
        key = sid,reason,dependency,target
        if key in self.witnesses:
            return
        self.witnesses.add(key)
        if reason != 'staleMark':
            self.proved_until = None
        elif not self.lost and phase in ('snapshot','claimMark'):
            self.proved_until = t
        last = self.arrays['states'][-1]
        if not self.lost:
            self.freeze = (t,phase,last,self.amounts,len(self.arrays['trades']),len(self.arrays['states']))
        self.add('unavailable',dict(detectedAt=t,detectedPhase=phase,seriesId=sid,reason=reason,
                    start=t if start is None else start,end=t if end is None else end,knownAt=knownAt,
                    decisionId=decision,targetId=target,dependency=dependency,affectedPhase=affected or phase,
                    lastSupportedTime=last['time'],lastSupportedPhase=last['phase']))

    def missed_switch(self,t,sid,decision):
        # Freeze the last supported sample without declaring a market-data loss.
        self.deadline = True
        self.freeze = (t,'support',self.arrays['states'][-1],self.amounts,
                       len(self.arrays['trades']),len(self.arrays['states']))
        self.add('policyFailures',dict(seriesId=sid,decisionId=decision,time=t,phase='support',
                                       reason='missedSwitchDeadline'))

    def roster(self,sid,t,phase):
        # Each adjacent pair proves one edge of this owner's trading interval.
        return all([self.use(member,'roster',t,phase) for member in self.timeline.rosters[sid]])

    def use(self, sid, dep, t, phase, decision=None):
        key = sid,dep
        first,original,d = self.used.setdefault(key,(t,phase,decision))
        known = self.timeline.amendments.get(key)
        if known is not None and known <= t:
            self.loss(t,phase,sid,'contraryNotice',first,first,known,d,dependency=dep,affected=original)
            return False
        return True

    def tariff(self, w, t, phase, decision):
        r = w.rule(t)
        if not r:
            self.loss(t,phase,w.sid,'financialRuleUnavailable',decision=decision)
        elif self.use(w.sid,'rule/'+r['id'],t,phase,decision):
            return r

    def origin(self, sid, x, t, phase, decision):
        d = self.origins.setdefault((sid,x['id']),decision)
        notice = x['contradiction']
        if notice and notice['knownAt'] <= t:
            self.loss(t,phase,sid,'releasedTargetContradiction',x['start'],x['end'],
                      notice['knownAt'],d,x['id'],affected='decision')

    def require_history(self,w,t,frame=None):
        """Only reached histories remain dependencies, including private holds."""
        if frame is None:
            if w.seed is None or w.seed >= t or t >= w.stop:
                return True
            frame = frame_at(w.data,t)
            self.histories.add(w.sid)
        gap = w.history_gap(frame)
        if gap:
            self.histories.remove(w.sid)
            self.loss(t,'activation' if t==w.begin else 'support',w.sid,'missingWarmup',
                      *gap,frame['knownAt'],affected='activation')
            return False
        return True

    def discoveries(self,t):
        tl = self.timeline
        for key in tl.challenges[t]:
            if key in self.used:
                self.use(*key,t,'support')
        for sid,x in tl.discovered[t]:
            if (sid,x['id']) in self.origins:
                self.origin(sid,x,t,'support',self.origins[sid,x['id']])
        for w,f in tl.revisions[t]:
            if w.sid in self.histories:
                self.require_history(w,t,f)
            for fact in chain(self.arrays['coverage'],self.proof):
                if fact['seriesId'] == w.sid and w.changed(fact,f):
                    self.loss(t,'support',w.sid,'laterCalendarContradiction',fact['start'],fact['end'],
                              f['knownAt'],affected='incoming')
                    break
        for w,r in tl.restrictions[t]:
            a,b = max(w.begin,r['start']),min(w.stop,r['end'])
            for facts in (self.arrays['coverage'],self.proof):
                i = bisect_right(facts,a,key=itemgetter('end'))
                if i < len(facts) and facts[i]['start'] < b and facts[i]['seriesId'] == w.sid:
                    self.loss(t,'support',w.sid,'unsupportedExecution:'+r['reason'],a,b,r['knownAt'],affected='incoming')
                    break

    def restricted(self,w,t):
        blocked = False
        for owner,r in self.timeline.incoming_restrictions[t]:
            if owner is w:
                self.loss(t,'incoming',w.sid,'unsupportedExecution:'+r['reason'],t,min(w.stop,r['end']),r['knownAt'])
                blocked = True
        return blocked

    def published_duty(self,duty,t,phase):
        # A miss can stand without an endpoint. Only an assertion of the
        # complete endpoint consumes its additional roster dependencies.
        owners = {member for sid in self.timeline.endpoint_owners(t,duty)
                  for member in self.timeline.rosters[sid]}
        if any(self.timeline.amendments.get((sid,'roster'),c.MAX_STAMP+1) <= t for sid in owners):
            return dict(duty,reopen=None)
        for sid in owners:
            self.use(sid,'roster',t,phase)
        return duty

    def finish(self, q, pending_claim, balance):
        doc, arrays = self.doc,self.arrays
        rank = self.timeline.rank
        end = doc['end']
        through,phase,last,fees,count,n = self.freeze or (
            end,'terminal',arrays['states'][-1],self.amounts,len(arrays['trades']),len(arrays['states']))
        for d in doc['decisions']:
            if d['id'] not in self.latest:
                c.require(self.lost,'missing disposition')
                self.decision(d,through,phase,'unprocessed','missedSwitchDeadline' if self.deadline else 'unavailablePrefix')
            self.add('dispositions',self.latest[d['id']])
        arrays['decisionHistory'].sort(key=lambda h:(h['time'],PHASES.index(h['phase']),
                     rank[h['disposition']['seriesId']],h['disposition']['id']))
        arrays['unavailable'].sort(key=lambda x:(x['detectedAt'],PHASES.index(x['detectedPhase']),
                     rank.get(x['seriesId'],len(rank)),x['reason'],x['dependency'] or '',
                     x['decisionId'] or '',x['targetId'] or '',x['start'],x['end']))
        states = arrays['states'][:n]
        peak = capital = doc['capital']
        dd = Fraction(0)
        for state in states:
            peak = max(peak,state['equity'])
            dd = max(dd,Fraction(peak-state['equity'],peak))
        facts = dict(balance=last['balance'],equity=last['equity'],fees=fees,trades=count,
                     minimumHeadroom=min(s['headroom'] for s in states),maxExposure=max(abs(s['quantity']) for s in states),
                     drawdown=[dd.numerator,dd.denominator],returnFraction=[last['equity']-capital,capital])
        complete = not (self.failed or self.lost or arrays['policyFailures'] or q or pending_claim)
        proven = not self.lost or (arrays['claims'] and arrays['claims'][-1]['recognizedAt'] == end
                  and self.proved_until == end)
        transitions = [{k:p[k] for k in ('oldId','nextId','freezeAt','handoverAt')} for p in doc.get('pairs',())]
        value = dict(schema=RESULT,transitionPolicy=doc['transitionPolicy'],transitions=transitions,
                     inputId=doc['inputId'],bundleId=doc['provenance']['bundleId'],
                     sources=doc['sources'],family=doc['family'],**arrays,completed=complete,
                     economicFailure=self.failed,unresolvedExposure=q,exposureKnown=self.deadline or not (q and self.lost),
                     finalEquity=balance if proven and not pending_claim and not q else None,
                     lastSupportedTime=last['time'],supportedThrough=through,
                     performance=facts if complete else None,diagnostic=facts)
        value['resultId'] = c.digest(value)
        c.bounded_json(value)
        return value
