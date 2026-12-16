# Dated MOEX research accounts

The dedicated Python API supports a single pre-expiry MXI account (v4) and a
fixed-RUB chain for one family at a time (chain v2). Both use the guarded v3
market reader and the existing one/two-worker path. Configuration Study,
Strategy Screen, crypto accounts and reports keep their own admission rules.

## Calendar and price support

Both preparations can raise provider DataError
(`moex_causal_price_support`) before simulation. For collector-derived
`providerRelativeReconstructed` histories with `evidencedAnnouncements`,
the reader checks each whole eligible five-minute opening against
grouped calendar notices through bucket end, including the exclusive
cutoff. A change to date, block or whole-bucket eligibility can have
discarded prices, even if later reversed. It reports the first change.
A stable eligible opening overlapping physical `covered/calendarClosed`
indicates stale closure evidence and reports the opening instead.
Times and bucket bounds are UTC milliseconds. A calendar label alone
does not establish coverage. This check relies on the v3 collector
convention and cannot authenticate relabelled data.

One conflict rejects the whole read, including consumed warmup and
rounded chain price bounds. There is no partial ledger, even without
orders or after earlier unsupported time. Extending an account by an
apparently empty bucket can therefore prevent a run that previously
retained an exit. The check cannot recover trades or establish that a
fill occurred. A longer notice horizon alone adds no price buckets.
On admitted reads the usual cutoff, supported prefix, empty and
zero-volume rules still apply. Independent synthetic prices and static
reconstructed calendars retain their existing assumptions. Reprepare
affected experiments from source before relying on them.

## Fixed-RUB chains

Run a bounded offline example from a script in the repository root. Supply a
new absent path in external task-owned scratch. [chain_example.py](chain_example.py)
contains the complete request and three constructed Si records.

```python
from tools.pattern_lab.moex_accounts import prepare_chain, ChainAccountJob, run_jobs
from tools.pattern_lab.moex_accounts.chain_example import scenario
from tools.pattern_lab.configuration_study.codec import encode, decode
from data_provider.moex_publication import publish_pack
from moex_execution import execute_chain, validate_chain

def run(root):
    records, request = scenario()
    publish_pack(root, records, provenance=['constructed example'])
    chain = prepare_chain(root, **request)
    result = run_jobs([ChainAccountJob(chain)], workers=2)[0]
    assert result == execute_chain(chain)
    assert validate_chain(chain, decode(*encode(result)))
    return result['finalEquity']

if __name__ == '__main__':
    import sys
    print(run(sys.argv[1]))
```

The example enters one contract at 100 and settles at 110. The next two
contracts each open and settle at 1,000. With an explicit zero-fee scenario
the initial 10,000 kopecks become 11,000. No PnL arises between contracts.
The clocks, grid assumptions, decisions, rows and successor series are
constructed. Each stage begins flat. There is no automatic rollover or signal.

### Supply explicit inputs

Call `prepare_chain(root, *, start, end, timeframeMinutes, policy, bundle,
decisions, evidence)`. Time is UTC epoch milliseconds. Align start, end and
each warmupStart to 5m. The half-open stage uses a positive duration and 5,
60, 120, 240 or 1440 minute targets. Policy has integer kopeck capital and
reserve, plus a reduced risk fraction with numerator and denominator. Decision
fields match the single-series example below with an additional instrumentId.
Supply decimal band and bracket prices, a unique ID, a real released target
and the actual originalRelease and emittedAt. One emission per series per
clock and one decision per series per target. Signal logic is external.

The closed `moex.fixed-rub.v1` bundle includes family, priorSnapshotAt,
slots, rules, expiries, amendments and selections. See the [complete literal
scenario](chain_example.py) and [financial admission](../../../src/moex_execution/chain_finance.py).
All margins and fees are explicit hypothetical costs in kopecks. Keep the
financial bundle and evidence outside the managed pack.

* Use 1 to 1,024 dated slots in strict snapshot order. For expiry include the immediate
  predecessor if its snapshot is exactly start. A null priorSnapshotAt
  asserts the beginning of the roster. Otherwise supply the preceding
  snapshot strictly before start. Each slot binds dated ID and exact SECID,
  listing and maturity, knownAt, eligibleAt, lastTradeEnd, snapshotAt,
  grid, authority, refs, warmupStart, readiness, restrictions and support.
  Support is present, missingSeries or missingWarmup. The last retains actual
  calendar evidence. A declared present member must pass guarded verification.
* Define each feature by unique feature name, seedAt and positive lookback.
  Ordered complete releases from that series alone count toward readiness.
  An older origin cannot become eligible through delayed delivery. Only a
  series active strictly before start can trade on a warmed prior target.
  Switches require a fresh whole origin beginning at or after activation.
  A contradicted consumed seed or decision origin stops the account at
  discovery or first use, including a zero-size attempt.
* Each scenario rule has a unique ID and seriesId, aligned effectiveAt,
  knownAt no later than effectiveAt, attribution, side-specific initial and
  maintenance margins, maxMarkAgeMs and five charges. For entry, ordinary,
  liquidation, synthetic and expiry supply fixed, rateNumerator,
  rateDenominator and aggregation (perOrder or perContract). A positive
  proportional charge rounds to nearest kopeck with ties upward at the
  declared aggregation level. Expiry accepts only a zero proportional rate.
  Only expiry settlement posts that charge.
* In expiry mode provide one expiry for each in-period retirement, including at end.
  Supply finalToken, observedAt, usableAt, completionAt, priceAuthority,
  useAuthority, completionAuthority, priceRefs and completionRefs. Use null
  fields and empty references for absent facts. A price needs both clocks.
  Facts later than end cannot fund an account. Synthetic facts use scenario
  authority and empty references. Contrary amendments identify seriesId,
  kind (roster, rule, price or completion), ruleId or null, discoveredAt,
  affectedAt and refs. A disputed used dependency retains its first use.
* Evidence is a dictionary of lowercase SHA-256 to immutable bytes. Up to 64
  bodies, 1 byte to 1 MiB each, 8 MiB total. Every digest is checked. Supply
  empty evidence and selections for an entirely synthetic scenario.

| Family | Scenario tick | Multiplier | Kopecks per tick | September 17, 2026 final | Publication MSK | Snapshot MSK |
| --- | ---: | ---: | ---: | --- | --- | --- |
| MXI | 0.05 | 10 | 50 | MMU6 2257.93 | 16:22:42 | 19:00 |
| CR | 0.001 | 1,000 | 100 | CRU6 12.5876 | 13:05:29 | 14:00 |
| Si | 1 | 1 | 100 | SiU6 84509 | 18:32:55 | 19:00 |
| GL | 0.1 | 1 | 10 | scenario only | supplied | supplied |

Only those three dated observations support reconstructed slots. The
sep2026-v1 selections bind exact card, RFUD SETTLEPRICE history and the
specific execution price in the archived announcement by digest, dated
series, field, recordKey and ID. The card supplies the slot reference,
history and notice supply the price references, and the card is referenced
for the reconstructed completion. Only the exact published token has
sourceBacked authority. Usability assumes zero additional publication
latency. Completion at September 18 00:30 MSK is a conditional reconstructed
upper bound under normal uninterrupted processing. Neither assumption
establishes actual client receipt. The grids, eligibility, constructed
trades, successors, charges and margins do not certify historical execution.
March 2023 observations are arithmetic controls only. BR and FX are excluded.

GL is a dated quarterly one-gram RUB scenario. Supply its clocks and final
token explicitly for expiry. Keep authority at scenario and selection references empty.
Positive-volume v3 float64 OHLC and decision prices must scale exactly to
0.1 RUB ticks. Earlier raw decimal precision is lost at normalization.
Each final token must yield positive whole kopecks per contract at ×100,
even for multiple contracts. Daily prices confer no settlement authority.

Guarded preparation checks every retained slot against any matching pack
card, including absent-series declarations and retirement at account start.
Managed acquisition ranges may share a calendar. The chain stores distinct,
sorted coverage IDs while the provider retains every reference in order.
Repeated coverage references require reconstructed provider assurance and
exactly one valid `moex.collection.` tag among all tags with that prefix.
Financial references remain unique. Run full managed verification separately.
Restored inputs validate their own roster and references. Authenticate
provenance separately and prepare again when implementation hashes change.

### Choose the transition policy

Use one policy throughout the account. The original closed v1 request
selects expiry. In v2 supply transitionPolicy explicitly. These two literal
requests reuse the records and request from `scenario()` above. The second
keeps one Si owner and a proof-only neighbour, with hypothetical lifetimes
and a short, flat January stage. Use each with the original synthetic pack.

```python
records, request = scenario()
base = request["bundle"]
expiry = dict(request, bundle=dict(base, schema="moex.fixed-rub.v2",
                                   transitionPolicy="expiry"))
a = request["start"]
old, new = base["slots"][:2]
old = dict(old, lastTradeEnd=1584633600000, snapshotAt=1584633600000)
edge = {k:v for k,v in new.items()
        if k not in ("warmupStart", "readiness", "restrictions", "support")}
edge.update(family="Si", lastTradeEnd=1592496000000, snapshotAt=1592496000000)
early = dict(request, decisions=[], bundle=dict(
    schema="moex.fixed-rub.v2", family="Si", transitionPolicy="previousMainDay",
    slots=[old], firstRoster=True, predecessor=None, successor=edge,
    pairs=[dict(oldId=old["seriesId"], nextId=edge["seriesId"], knownAt=a,
                firstDate="2020-03-18", main=[[True, True]],
                oldWindow=True, nextOpening=True)],
    rules=base["rules"][:1], expiries=[], amendments=[], selections=[]))
```

For previousMainDay omit priorSnapshotAt. Supply every adjacent pair
in physical order. Use the same identity fields as a slot plus family
and omit the four trading fields shown above for both boundary members.
Use firstRoster=True only at the beginning of the roster. Otherwise
include the actual predecessor and its pair with H at or before start.
Every owner needs its own outgoing pair. Include the next trading slot
when H is strictly before end. Stop with a proof-only successor at the
first H at or beyond end. Neither boundary needs a price or indicator read.

Each daily [old, next] row declares main trading on one consecutive MSK
civil date from firstDate through the day before old maturity. Only the
first row can have two true flags. Exclude weekend-only sessions and count
special main days. Supply 1 to 10,000 rows per pair, at most 100,000 total.
Both window assertions must hold on that latest common day. F is 13:00
MSK (10:00 UTC), H is 13:30. Both identities and the plan must be known by
the earlier of F and start. Callers must establish roster completeness,
date and session truth, availability, ticker identity and consistency
across stages. Preserve actual snapshot, last trade and eligibility clocks.
The plan never moves with the prints. Authenticate all three selectors for
each reconstructed identity even when no settlement enters the ledger.

Each stage starts flat. After elapsed protection, discoveries and risk or
embargo cancellations, F cancels pending entries and blocks new old-series
signals (`switchFreeze`, then `retired` from H). Exit the full position at
the first supported positive opening in the six buckets 13:00 through
13:25 MSK. Use its actual minute offset for mark source. Ordered reasons
are stopGap, liquidation, longBreak, holdingLimit, targetGap, switch.
Charge liquidation when owed and ordinary otherwise. Carry cash, costs
and risk history. There is no expiry charge, claim, transfer or automatic
new entry. Pre-H history can seed features. A new signal needs a complete
same-series origin starting at or after H even for a later stage start.

Require actual support through min(H, end) exclusive, even while flat.
A covered empty interval or supported closure can consume a chance.
Continue connected calendar proof through the first whole displacing
opening, a hole or H. At end = H the successor supplies no duty calendar.
Extending end past H can therefore create an earlier cross-owner duty.
Track both identities at first use, including a binding duty. Calendar
and restriction notices count strictly before end, financial challenges
through end inclusive. A later notice can still dispute elapsed evidence.

An earlier end uses the ordinary terminal rules. At H, after incurred
duties, a supported survivor stops with `missedSwitchDeadline` in
policyFailures even at end. Exposure stays known and signed at H with
the last real sample, null final equity and null performance. No later
attempt or activation follows. Ordinary support loss can instead leave
exposure unknown. A successful flat retirement permits activation only
before end. The ledger records transitionPolicy and the planned clocks
in transitions. Use activations, fills and policyFailures to see which
events actually happened.

Reprepare old chains and any source-bound single-series inputs affected
by shared worker changes. Keep trusted inputId and bundleId outside the
result to detect replacement of an internally consistent scenario.

### Required history in a chain

A present member with an in-period trading window needs source support
from its earliest declared feature seed up to, but excluding, its actual
activation (the later of stage start and roster activation). This includes
initial and incoming contracts, even with no order or too few releases.
Each contract uses its own prices. Earlier padding, waits before use, no
features and seeds at or after activation impose no extra history check.

On every piece with at least one declared eligible owner, omitted or
unknown source coverage, a partial tail or unresolved mixed coverage
breaks continuity. This includes a single millisecond and even eligible
time dropped from a higher-timeframe candle. This conservative rule can
withhold an account whose actual indicator would be unchanged. Known
breaks preserve state and add no observations. Covered sparse or empty
time and ownership overlap alone cause no warmup loss. A missing calendar
declaration cannot prove eligibility or closure. Neither calendar
completeness nor an external feature specification is certified here.

The provider's preparation refusal above takes precedence. After it passes,
the same collector assurance and announcement mode can still expose a
physical closure in required history when a formerly closed interval
becomes eligible. The chain reserves segment reasons `n2PhysicalClosure`
and `n2MaskedGap` for that physical pair and for unresolved supply hidden
by overlapping dates. Source labels cannot set these markers. They are
bound in the economic input and checked against retained schedule and
coverage facts. Keep the trusted input binding and reprepare from source
when changing implementations.

Use the latest grouped view through activation, then each changed view
before stage end, even after retirement or a freeze. Only a member reached
by execution or a live private settlement proof acquires this dependency.
A gap records `missingWarmup` at activation or later discovery (support),
with affected phase activation, the first contiguous clipped gap and the
view clock, including zero for reconstruction. The projected observation
count stays intact. A genuine short series can still progress from
`notReady` to ready. Later repairs cannot erase a loss. The first freeze
stands and earned claims still settle, but final money is withheld.
No guessed trade or automatic reseeding occurs.

### Execution and evidence

At emission, freeze the largest whole quantity meeting both the risk budget
and the funding requirement. Worst stop distance across the band, maximum
entry charge and ordinary stop charge consume the budget. Reserve, initial
margin and maximum entry charge consume funding capacity. At the first
positive opening of the first eligible block recheck price, fees and
affordability without resizing. A covered empty block can expire the order.
A supported replacement cancels an earlier order even when its size is zero.

Only whole, positive-volume, owned buckets can execute. A structural split
can be skipped while flat. A held path with potential price contact, or an
eligible attempt requiring that opening, loses support. Explicit adjacent
closures across owners count toward the 24-hour duty. Eligible pieces
cannot join across a switch. A late revision cannot erase an incurred miss.
Unknown coverage, zero volume and ordinary covered-empty intervals remain
distinct. Positive minute offsets carry the same sparse-opening assumption
as v4.

Chain preparation keeps connected schedule evidence through a binding
closure or a displacing whole opening, even beyond the price cutoff.
Only owners needed to prove an action are consumed for it. In expiry mode a predecessor
retiring exactly at start supplies boundary proof if it delays activation.
The first exposed piece of a split can lose support. An unannounced
coverage gap has no publication time. A withdrawal can predate detection.

At retirement, apply earned protection and support discoveries first.
Resolve newly binding missed duties on a survivor before snapshot. Match
overlapping closures once across successive views without a new whole
opportunity. Keep the original bounds of each incurred miss.

| Phase | Evidence consumed |
| --- | --- |
| Outgoing and support | Finish elapsed work. A restriction overlapping time already used by that owner challenges the full owner-clipped interval once. Include private hold time even after discharge. |
| Retirement | Only an opening owned by the retiring contract can incur its miss. A scheduled whole successor opening displaces it even without a print. |
| Snapshot and settlement | Freeze one earned claim and process due price and completion independently. A later support loss leaves that claim payable. |
| Activation and incoming | Before end, check the incoming owner and any newly applicable restriction before using its market. During a private hold this ends at discharge or the first failed proof. |

The first sufficient break establishes the embargo and common exit. Check
it even when idle or another exit reason is due. Prove each owed miss
separately in closure order. An incurred miss publishes a reopening only
if the extension and the adjoining eligible owner are known and sound.
Publishing uses their rosters immediately. A sale or cancellation alone
does not. A later challenge points back to the earliest use. The long
handover controls use maxMarkAgeMs of 172800000 to isolate these effects
from stale carry.

Complete each outgoing bucket under its outgoing rule first. At a continuing
opening install the new mark and rule together. At snapshot, surviving signed
quantity becomes one claim with the snapshot rule's frozen collateral and age
limit. A published final can be off the order grid. Each endpoint times
multiplier times 100 must independently be exact whole kopecks. Gross equals
signed quantity times the difference from the original entry. Si already
incorporates the lot. There is no second variation-margin credit. Completion
and price are used independently. Book gross and release collateral together
only when both are usable, retaining separate exit and recognition times.
The successor can activate while funds remain blocked. An earlier signal
stays stale after discharge. Carry is valid through source plus maxMarkAgeMs
inclusive. A usable simultaneous replacement prevents an age gap.

Supported equity at or below zero or below maintenance latches failure and
requires full liquidation at the next admissible opening. A claim cannot
be sold. Keep failure, policy misses and unavailability separate. At end,
honor outgoing protection, snapshot and due claim facts, then synthetically
close only a remaining supported future with the outgoing tariff. No new
opening or successor is admitted at end. A pending claim stays pending.

PreparedChain owns canonical `moex.chain-input.v2` bytes. Its economic inputId
binds projected dependencies and fixed implementation sources. Provenance
bundleId binds the complete input bundle, sorted evidence digests, generation
and ordered reader bindings. Changed unused evidence can therefore change
bundleId and resultId alone. An internal digest cannot establish authenticity.
Pin the trusted pair externally or prepare again from trusted originals.
Jobs bind route, ordinal and the identity pair and remain stable among equal
inputIds. The existing compact codec is followed by independent replay.
Original bundle, decision array, prepared document, result and decoded compact
each have an 8 MiB ceiling. This is a per-document limit, with no promise of
multi-year throughput or an IPC memory ceiling.

Restoration checks schedule ownership, row dispositions and releases
against retained facts. A fully retained target requires at least one
usable observation across its spans. A clipped target can have none.
Check the publishing date across daily gaps and all its eligible runs.
A visible withdrawal bounds the first contradiction even after restoration.
Fully visible five-minute releases have an exact first loss or none.
For 60, 120 and 240 minutes the grid depends on an established run.
All components of one date in one view carry the same revision references.
A sourced, adjoining closed predecessor establishes the start. With an
earlier component on that date, a visible gap or an empty reference list
rules it out. Otherwise a hidden scope or clipped predecessor can be decisive.
Check release, intervening views and the claimed first loss separately.
At a grouped clock, all candles on the same date and true run start share
establishment. A new release or constituent-only loss still requires it.
A definition loss ends that requirement immediately. Withdrawn candles
stay withdrawn after restoration. Before the first retained view a
required candle proves the run reaches its end, including any earlier
aligned candle. A shorter candle alone cannot rule out truncation.
Where the whole interval remains visibly eligible on its publishing
date, even a shorter required candle proves the common start and
establishment hidden by overlap. A clipped tail may still differ.
Reconstruction has no later withdrawals. Five-minute signal targets
share the same prefix and hidden-start checks. Their edges use the UTC
grid even when the true block start is off-grid or unestablished. Only
peers on the same contract, date and true run count, from actual release
through a constituent loss or strictly before a definition loss. A
clipped peer can still pin the start of a complete target. It cannot
prove the missing length of its own tail. Genuine joint losses and
inconclusive histories remain admissible.

A visible blockStart on a unique piece can prove the true start of that
same daily run even if its first piece is ambiguous. A gap between any
two successive pieces of that date proves incompleteness, even on a
closed flank or when another date fills the gap. This applies at release
and through first withdrawal. Adjacent closed pieces count as coverage.
Contiguity cannot prove completeness when outer scope is hidden.
A proven definition change takes priority over unsupported constituents.
The ledger records the withdrawal without distinguishing those causes.

Under ambiguous ownership a reference-only failure implies resolved
prices where any owner is eligible. Combine these pieces with unique
coverage across views inside the actual price window. A coverage failure
may identify only an unresolved remainder or independent unowned time.
This consistency check cannot change an earlier as-known action.

For a calendar loss, compare only its decisive local windows through the
current episode. A visible disappearance dates the start of an empty
piece. An actual adjacent component at either edge of a connected hole
proves some announcement in a revision calendar. A projection cutoff
alone supplies no such evidence. Check history at the selected point,
so widening the hole elsewhere cannot restart the episode.
A higher-priority date's hidden scope can become decisive later,
even without changing the projected frame. Admission can then bound
publication between disappearance and detection. Replay at a trusted
identity pair still requires the exact recorded publication.

The guard remains responsible for omitted history, the first release,
date completeness and unobserved evidence of anchor establishment. Replay shares
the evidence indexes, calendar geometry, witness and record helpers.
It checks fills, decisions and accounting in a separate financial fold.

The `moex.chain-result.v2` ledger records activations, history, fills, trades,
claims, states, breaches, policy failures, coverage and loss witnesses.
supportedThrough is the first loss, missed switch deadline or end. lastSupportedTime is the
last prefix sample. Diagnostic facts freeze there. A proved claim can still
reconcile after an age gap. To prove final equity in that case, the claim
must block trading through discharge exactly at end. During the hold,
both folds check ownership, waits, restrictions and market support
privately. After market support they consume the first sufficient binding
embargo's indispensable rosters, even while flat. This can establish a
first use or defeat the proof. Public activation, reopening, missed duties,
orders and trades stay frozen during this check. Stop extending that
proof at the first defeating gap or discharge. Keep checking consumed facts
through their notice cutoffs. Missing strategy history or disputed money can
leave finalEquity null. Only completed accounts have performance. The model
omits slippage, exact broker cash transfers, intraday credits, funding costs,
portfolio margin and broker-specific liquidation. No validated edge follows.

## Single-series MXI research accounts

This API executes one dated MOEX MXI series in RUB. The package
`src/moex_execution` contains the exact financial contract, executor and
independent saved-ledger validator. This adapter handles guarded pack preparation
and the existing worker pool. No broker cash settlement or live trading is modeled.

## Python API and offline example

Import Pattern Lab from the repository root (its existing bootstrap exposes `src`):

```python
from tools.pattern_lab.moex_accounts import prepare, AccountJob, run_jobs
from moex_execution import execute, validate
from tools.pattern_lab.configuration_study.codec import encode, decode

account = prepare(pack_root, dated_instrument_id,
                  start=start_ms, end=end_ms, warmupStart=warmup_ms,
                  timeframeMinutes=5, policy=explicit_policy,
                  decisions=explicit_decisions)
results = run_jobs([AccountJob(account)], workers=2)
result = results[0]
packed, metadata = encode(result)
assert validate(account, decode(packed, metadata))
```

Put spawned calls under `if __name__ == '__main__':` on Windows. The direct pure
call is `execute(account)`; the typed job calls both execution and validation.
`run_jobs` accepts one or two workers, lazily admits inputs before submitting,
keeps at most two submitted/running/undrained jobs, and sorts results by input ID.
Repeated valid jobs are legal and stable in input order within equal IDs. Admission requires exact `AccountJob`/`PreparedAccount` or
`ChainAccountJob`/`PreparedChain` pairs before invoking supplied methods or
serializing. `None` is invalid. Exhaustion is `StopIteration`.
Direct, batch and worker entry points re-admit canonical owned bytes.
The existing pool owns native-thread limits and teardown. No custom extensions
are needed. Generic codec integrity is separate from independent financial
validation and does not create an existing configuration-chunk document.

`example.run_example(new_directory, workers=1)` publishes three synthetic rows
into a new explicit directory and runs the standard long hand ledger: 7 contracts,
1,330 RUB gross, 28 RUB fees, final 101,302 RUB. For example, in a small guarded
script with an external task-owned temporary directory:

```python
from tools.pattern_lab.moex_accounts.example import run_example

if __name__ == '__main__':
    result = run_example(new_directory, workers=2)
    print(result['diagnostic'])
```

The example's complete literal policy and decision are in [example.py](example.py).
They are synthetic inputs, not recommended parameters or a Finam tariff.

## Explicit input contract

`policy` has exactly `capital`, `reserve`, `risk` (`numerator`, `denominator`),
`tick`, `multiplier`, `supportedUntil`, `attribution`, `rules` and
`unsupportedExecutionIntervals`. Supply money and prices as finite decimal
strings or real scalars; no automatic fee/margin/risk/band defaults are provided.
The card must be a dated MXI contract, with a supported interval strictly before
the explicit pre-expiry boundary and within its listing/maturity dates. A real
assignment must attribute an evidenced boundary or safe pre-expiry interval.
The card's `unavailable`/`referenceOnly` financial classification stays provenance.

Each rule has `effectiveAt`, `knownAt`, `longInitial`, `shortInitial`,
`longMaintenance`, `shortMaintenance`, `fee`, `attribution`, `kind` (scenario or
historical). Changes are aligned to 5m and known by their effective time; equal
effective clocks conflict. Initial margin is positive; maintenance is nonnegative
and no greater than initial margin. Missing required rules yield unavailable
execution, rather than a default. Explicit restriction records contain `start`,
`end`, `knownAt`, `reason`, `sourceRefs`. Such evidence is unsupported in this
model, not a directional lock or liquidity simulation.

Each decision has `id`, `targetId`, `originalRelease`, `emittedAt`, `direction`
(1 or -1), `bandLow`, `bandHigh`, `stop`, `target`, `maxHoldingMs`, `formula`.
Target IDs are `start:end` milliseconds, taken from the prepared reader's actual
historical releases. One decision per target; unique emission clocks. A signal
may originate later than its target release, but delivery must never relabel an
old originating signal as newly released. External formula causality remains the
caller's responsibility. All bands/brackets must be exactly tick-aligned.

Prepared `moex.account-input.v4` is an immutable canonical bytes value, not a
frozen wrapper around mutable arrays. Documents returned by `.document()` are
fresh copies. Construction, restore and validation check the nonempty fixed
implementation inventory. Tick/kopeck arithmetic uses Python integers; decimal
normalization uses the shortest round-trip representation of provider float64
values. There is no epsilon rounding. Prices <=10^12 ticks, money <=10^18 kopecks,
quantity <=10^9, risk numerator/denominator <=10^9; strings <=32 characters,
18 significant digits, exponent -8..8. Tick times multiplier must be exact
kopecks. Oversized computed quantities are refused, not clipped. Input/result
canonical JSON is capped at 8 MiB with scalar/collection preflight and streamed
encoding; the example/canary use 1 MiB. Decisions cannot exceed released targets;
financial/restriction records are capped at 100,000, other rows at provider caps.
`prepare_document` accepts a decoded dictionary; `PreparedAccount` accepts only
canonical JSON bytes. Both dispatch the version before checking v4 fields.
Unaccepted v1/v2/v3 development artifacts must be re-prepared from their original
inputs; automatic resealing or compatibility execution is not provided. Nested
field families are closed and exact: bool cannot substitute for a monetary,
timestamp, quantity or ratio integer. Negative output debt remains valid.

Only decision-referenced released origins are retained as targets: timeframe,
trading date, first availability, ordered constituent spans/block references,
and the first material post-release contradiction before cutoff. These facts
come from the provider's existing candidate/release checks. Completeness-only
daily withdrawal and a covered-empty final constituent are included. Before
sizing an otherwise eligible flat decision, its origin becomes a dependency,
even if sizing or the later price/funds check rejects it. A known contradiction
stops at first use; a later contradiction stops at discovery. Restoration cannot
revive a released origin. Held, failed, embargoed, stale and pre-start decisions
do not activate origins. Input identity binds declared dependencies before any
execution, independently of whether that execution eventually consumes them.
When several active origins first become contradicted together, the witness is
the smallest `(availableAt, start, end, id)`. Activation order does not choose it.

The required economic `calendarSupportLoss` is null or one bounded record:
`bucket`, direct calendar `reason`, and establishing `knownAt` (nullable).
Preparation finds the first unconditional calendar support loss from guarded
snapshots, independently of decisions or money. At encounter it selects the
earliest sufficient structural cause within the winning category: projected
hole, unsupported state/eligibility, incompatible owners, then row disposition.
Within `unsupported`, an independently sufficient unowned, ambiguous or eligible
coverage interval takes precedence over a closed/eligible relational pair, even
when the pair is earlier. A uniquely closed interval needs no price coverage.
At the selected location, the window is maximal and contiguous in the cause's
necessary facts; incidental price partitions cannot shorten it. Competing owners
retain the date set, not remote block starts or eligibility flags. Closed/eligible
pairs retain each responsible date and local eligibility. Mixed and row-reference
conflicts compare dates first: when dates differ, unrelated block changes do not
renew the cause; when dates agree, necessary block references remain significant.
Historical comparisons coalesce adjacent equal reduced facts within those fixed
windows. Raw history stays guarded and none of these descriptors is serialized.
It compares that fixed local fact through grouped announcement history. Owner
sets and both sides of relational causes are transient facts, not serialized
history. Another defect temporarily outranking this one does not reset its
publication; restoration or responsible-owner replacement does. Descriptive
labels do not establish provenance. Reconstructed/static unannounced loss
has null publication; an evidenced zero remains zero. Execution and validation
derive their stops independently and use this record only on an exact bucket and
reason match. A higher-priority stop can leave it unused. The compact document
binds this fact but cannot authenticate historical publication from a digest:
raw-history truth is checked at guarded preparation, not independently replayed
from an already prepared document.
Reconstructed mode refuses a nonnull publication at admission even when a
higher-priority stop would leave the witness unused.
An empty owner set has a publication only when local evidence establishes the
omission: a covering declared extent and boundary, an actual withdrawal, or an
exact adjoining edge. A null-scope fragment cannot establish a distant hole.
Preparation fixes the structural date/side/edge or withdrawal witness before
dating it through actual grouped notices. Remote notices and relabels do not
renew it; replacing the establishing boundary does. Before local publication
the witness is null, including when unrelated notices occur at integer zero.

A wrong-date row fixes only the declared/effective date conflict: temporarily
closing the same wrong owner does not restore the declared date or renew that
clock. Mixed-date relational pairs still require both uniquely eligible sides;
same-date block conflicts retain their necessary block references. Exposing
static unresolved prices by changing calendar eligibility does not publish those
prices, so their selected loss retains a null calendar publication.

For absence, first bound the connected empty-owner hole by the encountered
bucket/request. Determine each extent/edge/withdrawal domain before selecting the
structurally first witness at its earliest location. An exact adjoining edge
bounds the whole hole even across incidental scope or coverage cuts. A remote
edge needs a covering declared extent. Freeze the chosen witness and its maximal
contiguous domain, then compare that entire fixed window through grouped notices;
an alternative witness farther right cannot shorten it or backdate its clock.
Withdrawal covers only actually removed membership, irrespective of eligibility.
Restoration clears only the restored pieces; neighboring removals from different
notice groups remain separate episodes. A scope extension can enlarge the fixed
window and date its establishment later. No raw history is serialized in v4.

Provenance retains SHA-256 reader/generation IDs, validated card financial
references, timeframe, 1–128 coverage source references and excluded restrictions.
Restrictions are validated with 1–64 source references before partitioning:
only period-overlapping intervals published before end enter economics. Others
remain provenance and add no event or sample. Equivalent coverage reference
labels change full input bytes but preserve input identity and financial output.
Copied financial/schedule references allow 0–64 entries, coverage 1–128 and
restrictions 1–64. Each is a trimmed, nonempty string of at most 4096 characters;
non-ASCII is valid. These rules do not normalize unrelated free-form attribution.
The fixed source closure includes initialized `study/context.py` as well as the
execution, preparation, worker-dispatch and provider helpers.

The v4 row retains its existing shape: `open/high/low/close` are exact ticks of
provider `positiveVolumeOpen/High/Low/Close`; `firstOffset/lastOffset` are the
positive minute offsets. All six are JSON null when volume is zero. Positive rows
require bounded exact integers, ordered OHLC/offsets and at least two contracts
when first and last positive offsets differ. Admission occurs before workers.
No observation fallback or old-format promotion is provided. Re-prepare old
accounts from valid new-format source inputs; preserve historical artifacts.

A present all-zero row stops the usable prefix as `zeroVolume`, whether flat or
held; held exposure keeps its last supported state. It is not covered-empty time.
Entry, bracket, collateral, holding and terminal checks consume positive support
only. The independent validator establishes outgoing in-period, covered, usable,
positive support before completed-bucket offset arithmetic. Warmup is not tradable;
a lawful outgoing completion can still precede incoming support loss at that clock.

For example, zero-volume 101 at minute 5 and positive 120 at minute 7 retain
observation open 101/offset 0 but execute from 120/offset 2. A frozen 100?102 band
rejects at bucket opening, completing at 100,000 RUB with no fills/fees. The actual
source minute is disclosed even though execution uses the existing bucket-time
idealization. Signals still see observational five-minute/derived bars. This proxy
is not proof of liquidity or the path of individual trades.

## Clocks, eligibility and finance

Times are UTC milliseconds; the account is `[start, end)`, initially flat.
Preparation retains consumed rows, including quarantined observations, within
the held provider read guard. It reuses calendar snapshots/classification and
historical target releases. Its economic hash binds scoped causal frames,
schedule attribution, coverage assurance, observations, rules, decisions and
source bytes. Full generation and the inclusive-cutoff reader identity remain
provenance. Cutoff notices and later prices cannot affect the account; a known
post-end closure can affect a preceding required flatten. Unrelated distant
schedule revisions and relocation do not change its economic identity.

One pending order gets one attempt at the first observed whole-bucket opening
in its first eligible block. Covered-empty slots may pass; a fully empty block
expires it. Bad price/affordability consumes the attempt. A later flat decision
replaces pending only if it reaches replacement after suppression and first-use
origin checks. Pre-start, held, failed, embargoed or stale emissions do not
replace it. A qualifying decision replaces even when its subsequent size is
zero; a first-use contradiction stops before replacement. A decision after a bucket's
opening cannot fill that opening, even if its first print has offset two.
The first whole aligned opportunity and its block end are prospective facts
recomputed under incoming notices using the original emission. Same-clock
notices precede expiry. Extensions and shortenings apply until a disposition is
incurred; later restoration cannot revive an expired order. Eligible spans merge
only with compatible coverage, trading date and block ownership. Reason labels
alone do not split a block, and obsolete internal clocks do not split coverage.
An incoming expiry is already incurred before a same-clock decision-phase
first-use contradiction. Incoming support/restriction/active-origin stops
precede expiry; economic failure and embargo also retain their incoming order.
The independent pending scan stops at its first incurred disposition and
compares time and phase, preserving complete history and cancellations.
It independently retains eligible replacement clocks and scans past ignored
emissions, including an ignored emission at the first printed opening.

The open is the first positive-volume print under the disclosed bucket-time
idealization. Source offsets are retained; opening mark age is floored at zero
when this modeled opening precedes that source minute. Close mark age uses the
last positive-volume minute, with availability at bucket end. Unknown/mixed/partial
time, a present zero-volume row or an explicit unsupported restriction stops
authoritative continuation even while flat. A later quote cannot restore an
unknown exposure path. In-period contradictory notices preserve earlier-as-of
actions but stop at discovery; mid-bucket halts cannot certify later OHLC touches.
Support encounters include each effective frame's activation/account start,
both literal segment endpoints and each endpoint's aligned floor, plus row
opens/ends and action clocks. Thus an announced edge at minute 17 invalidates
the empty 15–20 bucket at 15; a restoration at 16 cannot undo that stop.
Outgoing supported effects precede incoming loss and cutoff remains exclusive.
Structural arithmetic avoids enumerating long empty ranges. Revised coverage
must tile each consumed fact contiguously, including every interior adjacency,
and preserve its state, eligibility, date and block owner. Public v4 disjoint
spans remain admissible; a hole discovered in consumed support stops at discovery.

Continuously explicit closures >=24 hours trigger flatten at the last scheduled
whole eligible opening. No weekday shortcut or inference from absent trades.
Search neighboring known spans backwards, including short pauses/fragments;
do not replace a missing scheduled bucket with the closure start or an earlier
observed trade. Retain the minimal adjacent post-end schedule witness. Calendar
frames apply until the next relevant notice: rescission before or exactly at
flatten removes prospective obligations. A failure already incurred stays latched
with its occurrence time/phase and affected break, including a mandatory
diagnostic exit. Late notice with no remaining whole opening fails at discovery.
Embargo runs from flatten through reopening; later delivery of pre-break signals
is stale. Flat covered-empty flatten buckets need no sale. A held missing flatten
retains a mandatory diagnostic exit and withholds completion. Late announcements
act prospectively and distinguish no remaining opportunity from a missed known
obligation. Reconstructed calendars disclose their retrospective assumption.
All adjoining explicit closed components count toward the continuous duration.
Source segments and consumed coverage retain their actual trading-date/block
owners and as-of clocks. Duration folding is separate: projection follows the
entire relevant connected closure across owner changes, even when its first
piece already lasts 24 hours. Unknown schedule or an eligible minute breaks the
continuous-closure proof.
Schedule geometry is separate from price support. A uniquely owned eligible
fragment remains scheduled when its prices are unknown, partial or unresolved.
For geometry only, touching eligible spans coalesce when their date and block
agree, ignoring price states and labels. The last aligned whole opening is fixed
before testing whether a supported positive-volume candle can fill it. A known
owner seam can be traversed but cannot be joined into a bucket; missing/ambiguous
ownership or a literal gap stops the search. Original support spans remain intact.
A confirmed closure edge is not a reopening: only positive immediately adjoining
unambiguous eligibility proves one. `policyFailures[].reopen` is null otherwise,
while the flatten obligation remains. Unknown support stops at its actual
encounter; uncertainty beyond cutoff does not invalidate a fulfilled flatten.
A later whole compatible opening beyond cutoff excludes the subsequent break
from economic projection, even if descriptive labels split that eligible run.
Projection continues across evidenced short eligible interruptions without a
whole opening, retaining a long closure only when its proved last whole opening is in period
or its embargo from an earlier opening still overlaps the account.
The ordered geometry walk clears opening proof at real gaps or ambiguity;
short or unaligned eligible fragments preserve it, and any later whole scheduled
opening supersedes it even without prices. Preserve enough predecessor geometry
for an inherited embargo, including an opening before requested warmup if needed.
The initial base predecessor contributes no earlier than its own start (the later
of that start and end minus five minutes). This local clamp prevents a short
predecessor from pulling unrelated older history into frames and consumed clocks.
The subsequent proved-opening extension remains free to retain earlier geometry;
support and attributed schedule use the resulting common bounds before equality.
Inspection does not imply retention: beyond required base/boundary evidence,
retain only a relevant full closure and its immediate one-millisecond positive
reopening witness. A trailing short-pause chain that adds no relevant obligation
is clipped from both segments and attributed schedule before frame comparison.
Such irrelevant revisions do not add consumed publication clocks or change the
economic input ID, although full-generation provenance may differ.
Distinct closure starts may share one required opening. Held/no-print execution
latches one failure per start, ordered by occurrence then start, without duplicate
fees. A supported print closes once; flat accounts incur no missed-sale failure.
Later notices cannot rewrite incurred failures; prospective rescission can remove
unincurred ones. The short account retains earlier obligations and its terminal
fee; a longer unavailable held prefix retains its entry fee and unresolved size.

At a boundary: finish the outgoing candle under its old rule; stop at exclusive
end; otherwise install incoming calendar/rules, mark an existing position at the
supported new opening (or supported carry), release decisions, then execute
opening actions. Decisions see the pre-fill state. Opening exit reasons are
snapshotted in order: stop gap, liquidation, long break, holding limit, target gap.
One fill/fee preserves all applicable reasons. A favorable opening target beats
later opposite extrema; unordered intrabar double touch uses the stop. Intrabar
effects become available only at bucket end; protection applies in the entry bar.

Frozen quantity is the minimum of exact risk and funding floors. Worst-band loss
includes two current fees; funding divides equity minus reserve by initial margin
plus fee. Entry checks the frozen band and quantity against then-current funds,
reserve and maintenance without resizing. Collateral is reserved, not spent.
PnL is signed quantity times price difference times multiplier, with each fill
fee deducted once. No variation-margin second credit or daily entry-basis reset.

Maintenance is sampled at eligible opens/closes and supported effective rule
changes, not an invented path through unordered intrabar extrema. Equity equal
to maintenance is sufficient; equity <=0 independently fails. Failure prohibits
future entries and liquidates at the next supported opening. Negative debt and
earlier breach survive later unavailable coverage. Closing fees are checked even
when now flat. At exclusive end a still-supported position closes synthetically
at the last in-period close/carry using the outgoing fee. No price/fee is needed
for a fully supported flat account. No expiry substitute is implemented.
Synthetic terminal fills have `bucket=None` exactly; ordinary opening/intrabar
fills keep their existing bucket relationships.

Financial samples are exhaustive: `initial`; held outgoing `close` or
`bucketEndAfterFee`; supported `terminalAfterFee`; held `incoming` at an observed
opening or a change to fee/margin values; `openAfterFee`; `entryAfterFee`.
Attribution-only changes, held decisions and unchanged carry create no samples.
Distinct boundary phases remain ordered; an exit-fee breach cannot retroactively
add liquidation to that exit. Fills retain the `open` convention for entries;
the common phase table orders entry effects after opening exit effects.
Coverage intervals progress separately, including flat and covered-empty time.
Unavailable findings retain detection/publication clocks, detection phase,
affected interval/origin and the exact latest supported state or coverage-end
phase. Contradictions intersect retained intervals, even without price samples.

## Results and independent validation

`moex.account-result.v4` contains dispositions/cancellations, timed fills, trades,
sampled states, all failure categories, diagnostic facts and result/input/source
identities. Authoritative money is **kopecks**, prices are **ticks**, quantities
are signed whole contracts; return and drawdown use numerator/denominator pairs.
Completed performance is `None` after failure, unavailable support or missed
required execution. Diagnostic drawdown may exceed 100% after negative equity.
Ordered `decisionHistory` snapshots expose each disposition as of its phase,
rather than leaking a later cancellation into an earlier prefix. `coverage`
records supported elapsed intervals independently of financial samples.

`validate(prepared, result)` checks exact schemas/identity and independently folds
the saved ledger, samples, first entry opportunities and first required exits.
It never calls the executor. Resealing a whole omitted trade or fake completion
does not bypass validation. It is not proof of broker fillability, external signal
causality or market profitability. `AccountError` exposes malformed/unsupported
account requests; provider domain errors remain visible, and unexpected errors
are not converted to successful empty accounts.
Validation binds every entered disposition to its exact first lawful entry and
forbids entries/trades for every other disposition. It independently derives the
complete ordered sample keys, supported-prefix facts, origin activation and
latched failures; balanced money alone is insufficient.
