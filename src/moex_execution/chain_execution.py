"""One chronological fixed-RUB account. A claim and a future never coexist."""
from . import contracts as c
from .chain_contracts import PreparedChain
from .chain_finance import endpoint, fee, side, size, PROFILES
from .chain_records import Records, sample, trade
from .chain_schedule import Timeline


class _Account:
    def __init__(self, doc):
        self.doc = doc
        self.tl = Timeline(doc)
        self.log = Records(doc,self.tl)
        self.tick = PROFILES[doc['family']][2]
        self.balance = doc['capital']
        self.order = self.position = self.claim = self.entry = None
        self.mark = self.source = self.rule = None
        self.mandatory = False
        self.activation = self.open_bar = None
        self.release = self.reopen = 0
        self.misses = set()

    def cancel(self,t,phase,reason):
        if self.order:
            self.log.decision(self.order,t,phase,'cancelled',reason)
            self.order = None

    def mark_state(self,t,phase):
        q = self.entry['quantity'] if self.position else 0
        residual = q*(self.mark-self.entry['price'])*self.tick
        side_name = 'long' if q > 0 else 'short'
        self.log.state(sample(t,phase,self.rule['seriesId'],self.rule,self.balance,q,self.mark,
            self.source,residual,abs(q)*self.rule[side_name+'Initial'],abs(q)*self.rule[side_name+'Maintenance']))

    def due(self,t):
        reasons = []
        if self.log.failed:
            reasons.append('liquidation')
        if self.mandatory:
            reasons.append('longBreak')
        if t-self.entry['time'] >= self.position['maxHoldingMs']:
            reasons.append('holdingLimit')
        return reasons

    def close(self,t,phase,price,reasons,bucket):
        e = self.entry
        tariff = 'synthetic' if phase == 'terminal' else 'liquidation' if 'liquidation' in reasons else 'ordinary'
        charge = fee(self.rule[tariff],abs(e['quantity']),price*self.tick)
        gross = e['quantity']*(price-e['price'])*self.tick
        self.log.add('fills',dict(e,kind='exit',time=t,phase=phase,price=price,fee=charge,
                     reasons=reasons,synthetic=phase == 'terminal',bucket=bucket,markSource=self.source,
                     ruleId=self.rule['id']))
        self.log.add('trades',trade(e,t,price,price*self.tick,gross,charge,reasons,t,phase == 'terminal'))
        self.balance += gross-charge
        self.log.amounts += charge
        self.position = None
        self.mandatory = False
        self.mark = price
        self.mark_state(t,phase+'AfterFee')

    def outgoing(self,t,row):
        d = self.position
        long = d['direction'] == 1
        self.source = row['time']+row['lastOffset']*60000
        stop = row['low'] <= d['stop'] if long else row['high'] >= d['stop']
        target = row['high'] >= d['target'] if long else row['low'] <= d['target']
        if stop:
            self.close(t,'bucketEnd',d['stop'],['stop'],row['time'])
        elif target:
            self.close(t,'bucketEnd',d['target'],['target'],row['time'])
        else:
            self.mark = row['close']
            if t-self.source > self.rule['maxMarkAgeMs']:
                self.stale(t,'close')
            else:
                self.mark_state(t,'close')

    def stale(self,t,phase):
        self.log.loss(t,phase,self.entry['seriesId'],'staleMark',knownAt=t,decision=self.entry['decisionId'])

    def snapshot(self,t,w):
        d,e = self.position,self.entry
        r = self.log.tariff(w,t,'snapshot',d['id'])
        if not r:
            return
        self.rule = r
        q = abs(e['quantity'])
        charge = q*r['expiry']['fixed']
        self.balance -= charge
        self.log.amounts += charge
        self.claim = self.log.add('claims',dict(seriesId=w.sid,decisionId=d['id'],ruleId=r['id'],
            snapshotAt=t,signedQuantity=e['quantity'],entryK=e['price']*self.tick,finalK=None,
            priceUsedAt=None,completionUsedAt=None,fee=charge,initialHeld=q*r[side(d)+'Initial'],
            maintenanceHeld=q*r[side(d)+'Maintenance'],recognizedAt=None,gross=None,reasons=self.due(t)+['expiry']))
        self.position = None
        self.mandatory = False

    def settle(self,t):
        claim = self.claim
        sid,did = claim['seriesId'],claim['decisionId']
        x = self.tl.expiries[sid]
        changed = claim['snapshotAt'] == t
        phase = 'snapshot' if changed else 'claimMark'
        for kind,clock in (('price','usableAt'),('completion','completionAt')):
            used = kind+'UsedAt'
            if x[clock] is not None and claim[used] is None and max(x[clock],claim['snapshotAt']) == t:
                if self.log.use(sid,kind,t,phase,did):
                    claim[used] = t
                    changed = True
                    if kind == 'price':
                        claim['finalK'] = endpoint(self.doc['family'],x['finalToken'])
        if any(u['seriesId'] == sid and u['reason'] == 'contraryNotice' and
               u['dependency'] in ('price','completion','roster','rule/'+claim['ruleId'])
               for u in self.log.arrays['unavailable']):
            return
        k = claim['finalK']
        carry = self.source if k is None else None
        if carry is not None and t-carry > self.rule['maxMarkAgeMs']:
            self.stale(t,phase)
            return
        if not changed:
            return
        value = k or self.mark*self.tick
        gross = claim['signedQuantity']*(value-claim['entryK'])
        if k is not None and claim['completionUsedAt'] is not None:
            claim.update(gross=gross,recognizedAt=t)
            self.balance += gross
            self.log.add('trades',trade(self.entry,claim['snapshotAt'],None,k,gross,claim['fee'],claim['reasons'],t))
            self.claim = None
            self.release = t
            self.log.state(sample(t,'settlement',sid,self.rule,self.balance))
        else:
            self.log.state(sample(t,phase,sid,self.rule,self.balance,residual=gross,
                initial=claim['initialHeld'],maintenance=claim['maintenanceHeld'],claim=did,k=value,carry=carry))

    def decide(self,t,d,embargo):
        w = self.tl.windows[d['instrumentId']]
        i = w.index[d['targetId']]
        reason = ('retired' if t >= w.period.trade_end else
                  'switchFreeze' if w.frozen(t) else
                  'inactiveSeries' if t < w.active else
                  'preActivation' if (w.period.origin_floor or w.active >= self.tl.start) and
                  (w.targets[i]['start'] < w.active or d['originalRelease'] < w.active) else
                  'notReady' if i < w.ready else 'held' if self.position else
                  'economicFailure' if self.log.failed else 'pendingSettlement' if self.claim else
                  'longBreakEmbargo' if embargo else 'staleBeforeReopen' if d['originalRelease'] < self.reopen else
                  'staleAfterSettlement' if d['originalRelease'] < self.release else None)
        if reason:
            self.log.decision(d,t,'decision','ignored',reason)
            return
        for target in w.dependencies(d):
            self.log.origin(w.sid,target,t,'decision',d['id'])
            if self.log.lost:
                return
        rule = self.log.tariff(w,t,'decision',d['id'])
        if rule:
            self.cancel(t,'decision','replaced')
            facts = size(self.doc,rule,d,self.balance)
            if facts['quantity']:
                self.order = dict(d,quantity=facts['quantity'])
                self.log.decision(d,t,'decision','pending','pending',**facts)
            else:
                self.log.decision(d,t,'decision','rejected','zeroQuantity',**facts)

    def attempt(self,w,t,row):
        d = self.order
        rule = self.log.tariff(w,t,'entry',d['id'])
        if not rule:
            return
        self.order = None
        q, price = d['quantity'],row['open']
        charge = fee(rule['entry'],q,price*self.tick)
        net = self.balance-charge
        if not d['bandLow'] <= price <= d['bandHigh']:
            self.log.decision(d,t,'entry','rejected','outsideFrozenBand')
        elif net <= 0 or net < self.doc['reserve']+q*rule[side(d)+'Initial'] or net < q*rule[side(d)+'Maintenance']:
            self.log.decision(d,t,'entry','rejected','currentAffordability')
        else:
            distance = abs(price-d['stop'])
            self.log.decision(d,t,'entry','entered','filled',actualStopDistance=distance,
                              rewardRisk=[abs(price-d['target']),distance])
            self.balance = net
            self.log.amounts += charge
            self.position,self.rule,self.mark,self.source = d,rule,price,t+row['firstOffset']*60000
            self.entry = self.log.add('fills',dict(seriesId=w.sid,decisionId=d['id'],kind='entry',time=t,
                phase='open',price=price,quantity=d['direction']*q,fee=charge,reasons=['entry'],
                synthetic=False,bucket=t,markSource=self.source,ruleId=rule['id']))
            self.mark_state(t,'entryAfterFee')

    def require_break(self,owners,t,phase):
        return all(self.log.roster(owner,t,phase) for owner in owners)

    def missed(self,duties,t,phase):
        for duty,owners in duties:
            key = self.tl.duty_id(t,duty)
            if key not in self.misses:
                if not self.require_break(owners,t,phase):
                    return
                self.misses.add(key)
                duty = self.log.published_duty(duty,t,phase)
                why = 'missedLongBreakFlatten' if t == duty['flatten'] else 'lateKnownBreakNoOpportunity'
                self.log.add('policyFailures',dict(seriesId=self.entry['seriesId'],time=t,phase=phase,reason=why,**duty))

    def incoming(self,t):
        w = self.tl.owner(t)
        if not w:
            self.log.loss(t,'activation',None,'rosterGap')
            return
        sid = w.sid
        if t == self.tl.start and self.tl.boundary and not self.log.use(self.tl.boundary,'roster',t,'activation'):
            return
        if not self.log.roster(sid,t,'activation'):
            return
        if t == w.begin and w.data['support'] != 'present':
            self.log.loss(t,'activation',sid,w.data['support'])
            return
        if t == w.begin and not self.log.require_history(w,t):
            return
        if t == w.begin and not self.log.lost:
            self.activation = self.log.add('activations',dict(seriesId=sid,activatedAt=t,retiredAt=None,
                                                              firstOpenAt=None,firstReadyAt=None))
        if self.log.restricted(w,t):
            return
        fact,row,loss = w.market(t)
        if loss:
            self.log.loss(t,'incoming',sid,**loss)
            return
        if not self.log.lost and t >= w.begin:
            if t == w.first:
                self.activation['firstReadyAt'] = t
            if row and self.activation['firstOpenAt'] is None:
                self.activation['firstOpenAt'] = t
        duties,reopened = self.tl.geometry(t)
        # The private hold needs the same unconditional embargo proof.
        if duties and not self.require_break(duties[0][1],t,'incoming'):
            return
        if self.log.lost:
            return fact
        self.reopen = max(self.reopen,reopened)
        if self.position:
            r = self.log.tariff(w,t,'incoming',self.position['id'])
            if not r:
                return
            changed = r != self.rule
            self.rule = r
            if row:
                self.mark,self.source = row['open'],t+row['firstOffset']*60000
            if t-self.source > r['maxMarkAgeMs']:
                self.stale(t,'incoming')
                return
            if row or changed:
                self.mark_state(t,'incoming')
        if self.log.failed:
            self.cancel(t,'incoming','economicFailure')
        if duties:
            self.cancel(t,'incoming','longBreakEmbargo')
            if self.position:
                self.mandatory = True
                if not row:
                    self.missed(duties,t,'incoming')
                    if self.log.lost:
                        return
        if w.frozen(t):
            self.cancel(t,'incoming','switchFreeze')
        if self.order:
            deadline = w.deadline(self.order,t)
            if deadline is not None and t >= deadline:
                self.log.decision(self.order,t,'incoming','expired','emptyFirstBlock')
                self.order = None
        for d in self.tl.emissions[t]:
            self.decide(t,d,bool(duties))
            if self.log.lost:
                return
        if fact['state'] == 'boundaryFragment' and (self.position or self.order and t%c.STEP == 0):
            self.log.loss(t,'open',sid,'mixedBoundary',t,fact['end'],fact['knownAt'],
                          (self.position or self.order)['id'])
        elif row and self.position:
            d = self.position
            reasons = self.due(t)
            if (self.mark-d['stop'])*d['direction'] <= 0:
                reasons.insert(0,'stopGap')
            if (self.mark-d['target'])*d['direction'] >= 0:
                reasons.append('targetGap')
            if w.frozen(t):
                reasons.append('switch')
            if reasons:
                self.close(t,'open',self.mark,reasons,t)
        elif row and self.order:
            self.attempt(w,t,row)
        if row and self.position:
            self.open_bar = row
        return fact

    def run(self):
        tl,log = self.tl,self.log
        fact = None
        clocks = iter(tl.clocks)
        t = next(clocks)
        following = next(clocks)
        while True:
            if not log.lost:
                log.elapsed(fact,t)
                if self.open_bar and self.open_bar['end'] == t:
                    self.outgoing(t,self.open_bar)
                    self.open_bar = None
            elif self.claim:
                log.prove_elapsed(fact,t)
            log.discoveries(t)
            if not log.lost:
                if self.order and t >= tl.windows[self.order['instrumentId']].period.trade_end:
                    self.cancel(t,'support','retired')
                if t in tl.retiring:
                    if self.position and t < tl.end:
                        duties = tl.retiring_duties(t)
                        if duties:
                            self.mandatory = True
                            self.missed(duties,t,'support')
                    if self.position and not log.lost and tl.retiring[t].period.freeze is not None:
                        log.missed_switch(t,self.entry['seriesId'],self.entry['decisionId'])
                    if not log.lost:
                        self.activation['retiredAt'] = t
                    if self.position and not log.lost:
                        self.snapshot(t,tl.retiring[t])
            if self.claim:
                self.settle(t)
            if t == tl.end:
                if self.claim:
                    log.loss(t,'terminal',self.claim['seriesId'],'settlementPending',decision=self.claim['decisionId'])
                if not log.lost:
                    self.cancel(t,'terminal','periodEnd')
                    if self.position:
                        if t-self.source > self.rule['maxMarkAgeMs']:
                            self.stale(t,'terminal')
                        else:
                            self.close(t,'terminal',self.mark,self.due(t)+['syntheticTerminal'],None)
            elif not log.lost or self.claim and log.proving():
                fact = self.incoming(t)
            if log.lost:
                self.cancel(*log.freeze[:2],'unavailablePrefix')
            if t == tl.end:
                break
            if self.position and not log.lost or self.claim and self.claim['finalK'] is None:
                expiry = self.source+self.rule['maxMarkAgeMs']+1
                if t < expiry < following:
                    t = expiry
                    continue
            t = following
            following = next(clocks,None)
        return log.finish(self.entry['quantity'] if self.position else 0,self.claim,self.balance)


def execute_chain(prepared):
    c.require(type(prepared) is PreparedChain,'PreparedChain required')
    return _Account(prepared.document()).run()
