# Shared data provider

The held MOEX read session also exposes `execution_context(...)` with the same
instrument/period/timeframe arguments as `load_slice`. It returns owned consumed
observations (including quarantined rows), validated calendar/coverage/card,
historical releases strictly before the exclusive end, and reader provenance.
It rechecks members and the guard before returning; callers must not reopen
private members after releasing that guard. This additive accessor currently
performs the ordinary slice read plus a second guarded context/raw-row read and
causal target evaluation. It does not claim single-pass I/O or change the old
inclusive-cutoff `load_slice` contract. Its final reader mask is never an opening
execution permit. [MOEX accounts](../../tools/pattern_lab/moex_accounts/README.md)
project opening-time eligibility and supply explicit financial scenarios; the
provider does not certify reference-only financial cards as execution policy.

For collector assurance `providerRelativeReconstructed` with
`evidencedAnnouncements`, the accessor checks the original calendar
before clipping notices. A whole, uniquely eligible five-minute opening
must retain its date and block throughout the bucket under every grouped
announcement after opening through bucket end, including the read cutoff.
Even a temporary change can hide discarded or quarantined prints.
A stable eligible opening must also have no overlap with physical
`covered/calendarClosed` coverage. The acquisition may have frozen
before a reopening. This exact v3 pair is negative evidence only.
Ordinary validation cannot authenticate arbitrarily relabelled coverage.

Either conflict raises DataError with code `moex_causal_price_support`,
the dated instrument, UTC millisecond interval and detection time.
A change takes precedence within its bucket and reports the first
offending notice. A stale closure reports the opening. The earliest
detection wins, with ties going to the earlier bucket. This refuses
the whole execution read, including warmup and rounded chain price
bounds, even with no orders or an earlier loss of support. A longer
notice horizon does not extend the price check. Ordinary strict and
diagnostic slices keep their existing behavior.

The accessor optionally accepts bounded `targetIds` and returns `targetEvidence`
for just those released origins. `moex_calendar.evaluate(..., releaseEvidence=)`
can fill caller-owned empty ID slots from its existing release/conflict loop:
first availability, timeframe/date, ordered constituent spans and original block
references, then first material contradiction before the exclusive cutoff.
The collector is bounded before copying spans and does not change ordinary
outputs, strictness, release decisions or reader identities. It is not a second
aggregation engine or an execution decision. Ordinary calls need no collector.

Merlin's [Parquet integration](../../docs/PARQUET_INPUTS.md) consumes this API with
strict target continuity in `core.data_input`, explicit prepared-frame transport
and application replay pins. That integration does not change shared reader bytes,
pack schemas, fingerprints, collector behavior or research attribution generations.
The maintained working inputs share `data/parquet-data/`. Coordinate applications
and writers: same-root reads remain exclusive and can report Busy.

This package owns Parquet market-data packs: validation, bounded reads,
resampling and fingerprints (`data`, `manifest`), exclusive process locks
(`pack_lock`), recoverable publication (`update_transaction`), public exchange
adapters (`exchange_data`) and explicit collection (`collect`). It imports no
Pattern Lab, Flask, strategy or Merlin execution code. Imports work without the
optional Arrow wheel; Parquet decoding is deferred. When installed, pandas may
import top-level `pyarrow` (this is not a whole-wheel laziness guarantee);
network requests occur only in explicitly invoked acquisition operations.

Put this checkout's `src` directory on the Python import path and import
`data_provider`, never `src.data_provider`. Pattern Lab supplies its own small
bootstrap and exposes these same six module objects as package attributes.

```python
from data_provider import data, collect

with data.read_session(pack_root) as session:
    loaded = session.load_slice(instrument_id, start=start, end=end,
                                warmup_start=warmup, timeframe_minutes=30)
collect.collect_pack(new_root, start=start, end=end, roster_path=roster_path)
```

Roots and roster inputs are caller-owned. There is no implicit default roster:
missing roster path/configuration raises `invalid_roster`. Pattern Lab's tracked
roster remains available as `tools.pattern_lab.DEFAULT_ROSTER_PATH`; its CLI
requires `--universe`. Progress is an optional caller callback. Acquisition
records `source.collector="data_provider.collect"` prospectively.

Public operations retain their existing signatures except explicit roster
selection: `publish_pack`, `inspect_pack`, `load_slice`, `read_session`,
`collect_pack`, `update_pack`, `recover_pack`, `abort_update`, and the concrete
validation/serialization helpers. The NPZ adapter stays in Pattern Lab.

`errors` defines `DataProviderError`, `DataError`, `DependencyError`, `BusyError`
and `PendingError`. Stable machine codes, messages and per-instance `error_code`
overrides remain compatible. The base default is historically
`pattern_lab_error`. Pattern Lab's existing exception names alias these types;
its contextual study error remains research-owned.

The [Pattern Lab pack contract](../../tools/pattern_lab/README.md#pack-layout)
remains authoritative for schemas, validation, bounded intervals, complete UTC
resampling, no-fill gaps, exact input fingerprints, collector provenance and
staged recovery. No storage or numerical policy changed in A1. Exclusive,
nonblocking `.pack-lock` guards remain per resolved root; even readers require
lock-file access. Coordinate users of a shared root. No automatic
data synchronization, shared-reader locks or strict target continuity policy
is introduced here.

`READER_MODULES` declares the seven-source reader closure for research
attribution. Runtime hashes use exact source bytes; scoped Git attributes retain
LF. Historical artifacts keep their saved identities. Candidate-generation and
offline compatibility rules belong to the
[research guide](../../tools/pattern_lab/README.md#shared-data-provider-a1).

## MOEX data foundation

This separate reader handles dated RFUD futures prices for MXI/CR/Si/BR/GL,
not financial execution. It stays offline and does not infer historical completeness,
create continuous contracts or dispatch through the legacy crypto APIs. Current
Merlin, Strategy Lab and legacy Pattern Lab study/account routes reject its manifest with
`unsupported_market`, including mixed legacy/MOEX headers. Crypto preserves ordinary
unknown extension keys, including nonstring values: only `market="moexFutures"`
or a string schema beginning `merlin.moex-market-pack.` invokes that reserved guard.
The new MOEX reader accepts v3 only and explicitly refuses historical v1/v2 with
`unsupported_format` before member decoding. V1 development fixtures remain frozen;
no automatic conversion or old-pin compatibility is provided. The future production
location is `data/parquet-data/market-data-moex/`; this patch does not populate it.

```python
from data_provider import moex_data, moex_publication

# Only a new, absent root; records are explicit {card, context, rows} mappings.
manifest = moex_publication.publish_pack(root, records, provenance=["fixture source"])
moex_data.inspect_pack(root, verify=True)
with moex_data.read_session(root) as session:
    result = session.load_slice(instrumentId, start=startMs, end=endMs,
                                warmupStart=warmupMs, timeframeMinutes=60)
```

All new request times are exact integer UTC epoch milliseconds, within
1970-01-01 through 2100-01-01 and on the 5m grid; bounds are half-open. No rounding,
implicit prefix fetch, network access or future price decoding. The supported
timeframes are 5, 60, 120, 240 and 1440 minutes. `MoexSlice` holds `instrumentId`,
`card`, bounded `base`, aggregated `bars`, aligned `warmupMask`/`decisionMask`,
`diagnostics`, `inputIdentity`, physical `generationId` and reader `implementation`.
Prices stay float64 and contract volumes int64, never legacy quote turnover.

### Closed serialized schema

Every object below has exactly the named keys; unknown fields/versions and duplicate
JSON keys refuse. JSON metadata is at most 16 MiB per file, roster 1,024 contracts,
10,000 trading dates per context, 128 revisions per date, 4,096 components per
revision, 100,000 coverage spans and 2,000,000 price rows per member or requested
base-grid interval. Price members are at most 2 GiB. Limits are admission ceilings,
not a performance certification.

- `manifest.json`: `schema="merlin.moex-market-pack.v3"`, `market="moexFutures"`,
  `baseTimeframeMinutes=5`, `generationId`, `provenance` (source-reference strings),
  `instruments` and `members`. An instrument entry is `{instrumentId, card, prices,
  context}`. `members` maps every referenced relative path to `{bytes, sha256}`.
- `card`: `{venue, engine, market, board, secId, family, listing, maturity,
  dateEvidence, units, financial}`. Constants are MOEX/futures/forts/RFUD. `secId`
  preserves case. Listing/maturity are ISO dates used as a dated discriminator.
  `dateEvidence` is a nonempty array of `{kind,value,precision,source}`: kind is
  listing/historyStart/maturity/lastTrading; precision date/instant/unknown.
  Listing and maturity evidence are required; conflicting source observations
  remain separate entries rather than silently replacing each other.
  Each selected listing/maturity value must match corresponding date-precision
  evidence. Every consumed row's exchange trading date must lie inclusively between
  them. Publication and full inspection check all rows; bounded reads check consumed
  rows only. A prior-evening UTC observation may belong to the first admitted trading
  date. These selected bounds neither settle conflicting source dates nor certify
  intraday expiry, settlement or financial execution timing.
- `units={price,volume}`: volume is `contracts`; price is `indexPoints` for MXI,
  `RUBPerCNY` for CR, `RUBPer1000USD` for Si, `USDPerBarrel` for BR and
  `RUBPerGram` for GL. These price
  units do not supply a lot multiplier, RUB valuation or settlement model.
  `financial={availability,references}` has availability unavailable/referenceOnly
  and source-reference strings. Neither value certifies executable accounts.
- `prices/<instrumentId>.parquet`: exact columns `timestamp`, `end`, `open`,
  `high`, `low`, `close`, `volumeContracts`, `firstObservedMinuteOffset`,
  `lastObservedMinuteOffset`, `tradingDate`, `blockStart`, followed by
  `positiveVolumeOpen`, `positiveVolumeHigh`, `positiveVolumeLow`,
  `positiveVolumeClose`, `firstPositiveMinuteOffset`, `lastPositiveMinuteOffset`.
  The six appended fields are nullable float64 (prices) and int64 (offsets).
  The original observation prices are float64,
  tradingDate is an ISO-date string; other observation fields are int64. Times are UTC ms;
  end equals timestamp+300000. Offsets satisfy 0<=first<=last<=4 and explicitly
  describe observed source minutes, including zero-volume quotes; a covered empty bucket has no row. A late first
  observation is retained. Block start references a declared maximal continuous
  block; mixed-boundary observations remain quarantinable evidence.
- `context/<instrumentId>.json`: `{calendar,coverage,assurance}`. Calendar is
  `{mode,dates}`; mode reconstructedZeroLatency/evidencedAnnouncements. Each date
  is `{tradingDate,revisions}`. Each revision has `{revisionId,supersedes,knownAt,
  complete,components,sourceRefs,dateScope}`. Components are ordered nonoverlapping
  `{start,end,eligible,reason}` intervals. Each date explicitly states completeness.
  Known-at chains have unique IDs, exact predecessor links and strictly increasing
  integer clocks. Reconstruction has one revision, null knownAt and an explicit
  research assumption; source retrieval time is not a feature clock.
  `dateScope` is null or exactly `{start,end,sourceRefs}`: the full declared exchange
  date extent, with nonempty source references (at most 64), known at this revision's
  clock. Complete definitions require a scope and components partitioning it without
  gaps or missing edges. Partial definitions may have a null scope or a subset of a
  supported scope. They cannot release a new daily candle. The scope is declared
  evidence, not independent certification of real-world completeness.
- Coverage is ordered `{start,end,state,reason}` spans, with state covered/unknown/
  partialTail/mixedUnresolved. Unmentioned intervals are unknown. Assurance has
  `{kind,provider,requestStart,requestEnd,overlapChecked,tailChecked,
  omissionAssumption,sourceRefs}`. Kind is syntheticDeclared or
  providerRelativeReconstructed; both checks must be true and the exact omission
  assumption/source references present. Covered sparse time is relative to that
  declared basis, not exchange-certified history. Scheduled closures need explicit
  calendar evidence. First/last offsets cannot measure missing interior minutes.

No per-minute calendar or precomputed target files are stored. Digest filenames
avoid case-insensitive Windows collisions. Dated identity hashes canonical venue,
engine, market, board, exact SECID, listing and maturity. Different decades cannot
share a short-code identity. Paths reject traversal, aliases and reparse points.

### Observation prices and executable support

Observation OHLC/offsets retain every source minute, including zero volume.
The six positive fields summarize only minutes with positive contract volume:
first open, maximum high, minimum low, last close and their first/last offsets.
One positive minute retains its full OHLC range. Volume is the exact sum of all
minutes. Positive volume requires all six values; zero volume requires six nulls.
Covered-empty buckets have no row. Calendar quarantine and unfinished coverage
remain separate restrictions; a positive subgroup cannot override them.

Positive OHLC must lie inside the observational range and its offsets inside the
observed extent. Coincident first/last offsets imply equal opening/closing prices.
A single observed minute, or two adjacent minutes with positive endpoints, requires
identical OHLC groups. Distinct positive offsets require at least two contracts.
Wider observation-only extrema remain valid when an interior zero minute is possible.
These structural checks do not independently authenticate exchange prices.

Canonical frames keep the eleven original dtypes; each new field is an object
column of native float/int/None. Record admission checks each original mapping's
closed keys and scalar types before DataFrame inference. DataFrame positive fields
accept explicit objects or nonnullable primitive numeric columns; float offsets,
bool numerics, NaN and pandas missing sentinels refuse. Arrow schema, validity and
finite present prices are checked before pandas conversion. Physical null is not
valid NaN. Publication normalizes signed zero; stored negative zero refuses.
Guarded records retain native values/None and exact int64 volumes, including >2^53.
Temporal scalars (including NumPy durations and temporal missing values) never
qualify as numeric fields. Record integer columns validate original integral kinds
and bounds, then construct int64 directly, including mixed signed/unsigned batches;
incoming float columns do not regain integer provenance. Invalid scalar kinds or
unrepresentable prices raise provider domain errors before numeric coercion.
Admitted observation extension columns also validate their original scalars before
conversion: a numeric sparse storage dtype does not make a Boolean or temporal
fill numeric. Null-free numeric sparse/nullable columns remain supported; missing
scalars refuse as provider errors. Object observation columns and float integer
columns retain their existing restrictions.
Integer observation columns are built directly as int64 from those admitted exact
scalars with the caller index preserved. Mixed signed/unsigned sparse fills and
storage never pass through a floating intermediate, including counts above 2^53
and at the int64 maximum.

Five-minute and derived signal bars remain observational and keep their original
columns and release semantics. The dedicated [MOEX accounts](../../tools/pattern_lab/moex_accounts/README.md)
project positive support into executable ticks and offsets for both single-series
v4 and chain v2. The guarded `execution_context` accepts an optional `noticeEnd`
for the chain route. It retains releases and subsequent contradictions strictly
before that clock while bounding candidates and price reads by `end`. Omitting
it retains the original exclusive `end` cutoff. Reader identity stays bound to
the ordinary bounded slice. Generation provenance also binds later notices. The proxy is neither tick data nor a claim
of guaranteed liquidity or a known intraminute path. Zero-volume off-tick quotes
are preserved as observations without being converted to executable ticks.

### Calendar and numerical semantics

Strict preparation accounts for the complete consumed interval, including warmup
and tails. Unknown, mixed and partial eligible coverage refuses; diagnostic
`strict=False` exposes intervals/reasons. Closed/empty covered time creates no
artificial candle. `coveredEmptyDuration` counts wholly empty covered base buckets,
not missing interior source minutes. Unrepresentable calendar boundaries quarantine
the affected base candle and leave anchored targets unavailable; anchors never move
to the next grid point to manufacture a bar.
The current usable base is classified at the request-end cutoff; historical targets
are classified at their actual release cutoffs. Whole-bucket date/block ownership and
covered evidence must agree. Wrong/future attribution refuses strict reading with
`calendar_reference_unavailable`; diagnostic reading quarantines it. Correctly referenced
straddlers with resolved coverage are quarantined without alone failing the read.
Mixed/partial/unknown source evidence gives `coverage_unavailable`. No target may drop
an invalid constituent and present its clean neighbour as a complete candle.
Ambiguous ownership does not erase independent unresolved source coverage: both
reasons appear once in sorted diagnostic exclusions, with coverage taking strict
priority. The interval retains its existing `ambiguous` state/reason; no public
diagnostic field is added. Current rows and historical candidates use the same
coverage rule, including candidates without observations. Unambiguously closed
time does not require price coverage.
Covered-empty measurement merges qualifying spans by dated-block ownership before
counting UTC-grid bins; reason splits do not lose time. Any raw observation, even a
quarantined or zero-volume one, prevents its bin from counting as empty.

Adjoining eligible phases of one trading date form a maximal uninterrupted block.
Intraday buckets anchor at that block's true start. Complete nonempty buckets use
real first/max/min/last prices and exact wide integer volume sums, checked against
int64 before casting. Drop incomplete intraday tails but retain their base inputs
and include eligible tails in daily bars. Finite OHLC ordering is enforced; signed
price zero is normalized on publication and noncanonical stored negative zero
refuses. Duplicate rows, invalid offsets and integer-volume coercion refuse.
The 5m output exposes canonical UTC base observations wholly inside eligibility;
the 60/120/240-minute derived bars retain the true block anchor even when it cannot
be represented on the base grid. Bucket construction is limited to the requested
interval, while calendar context retains the required block/date boundaries.
An initial fragment is not a certified derived anchor. A run's true anchor requires
the declared full-scope start or an immediately preceding ineligible component with
calendar sources. Otherwise 5m inputs can remain usable, but derived requests report
`anchorUnestablished` and emit no target or guessed tail duration from that run.
For established UTC-grid-aligned 5m runs, `droppedTailDuration` also counts the
actual trailing incomplete bucket, intersected with `[warmupStart,end)` once.
Clipping a complete bucket at the request end does not create a session tail.
Adjoining eligible labels share one run; unestablished fragments and non-grid
5m openings do not gain guessed tails. Candle and base populations are unchanged.

Daily 1440 means an explicit complete exchange trading date, including prior evening
and weekend phases, with release at the final eligible phase end even if that phase
is empty. An incomplete definition refuses daily preparation. A complete definition
whose release is in the future returns no daily candle, without future price reads.
Known-at revisions release no earlier than max(phase end, completion knowledge).
One release per target/date is preserved: a material post-release correction refuses
affected strict use; an earlier request horizon retains the earlier stream.
Irrelevant later amendments do not rewrite a morning release. Reconstructed
zero-latency availability is explicitly an assumption, not historical certification.
Only a nonempty actually emitted candle consumes a release. Same-clock notices across
dates apply together. Then-effective ownership ambiguity remains visible even if a
later notice resolves it. An emitted candle prevents any later overlapping replacement
across date labels; daily overlap uses contributing eligible intervals and allows at
most one release per date. Disjoint supported later candidates remain available in
diagnostic mode. A temporary withdrawal before emission is not itself a permanent
error, but its time and restoration remain semantic dependencies.
Trailing ineligible components do not delay the final eligible close. A fully closed
date produces no candle or pending-release flag. Final empty eligible phases still
control daily release. A superseding partial definition preserves an earlier diagnostic
candle and causes strict conflict when it contradicts that release.
Final daily completeness and pending-release checks apply only to dates whose
final known `dateScope` intersects `[warmupStart,end)`; null-scope fragments use
their declared components instead. An intersecting partial scope applies even
without an intersecting component or row. A former date transferred outside the
request before emission cannot block the receiving date's candle. Historical
relevance remains separate: prior snapshots still govern actual releases, conflicts
and identity. Daily dependency projection includes relevant declared scope facts,
including empty-row partial scopes, while excluding unknown future notices.
After physical/schema/lifetime validation, strict semantic error priority is
`calendarRevisionConflict`, `calendar_incomplete` (without a prior daily release),
`coverage_unavailable`, then `calendar_reference_unavailable`. Missing price prefixes,
unaligned target boundaries and unestablished anchors are non-emitting exclusions.

All contributing phases must be within `[warmupStart,end)`; a mid-date request
does not fetch an implicit prefix. Release<start is warmup, start<=release<end is
a decision, release==end is complete but not a decision. No signals/fills are
computed. Known closures do not imply an indicator-reset policy.

### Integrity, identities and publication

Normal reads hold the existing exclusive nonblocking root guard and verify session
lifetime/root identity. They stream-hash complete touched price members and required
context members before bounded Parquet decoding and again before return. They do
not hash/decode unrelated price files. Thus bytes hashed may cover a whole dated
contract even for a short request; diagnostics report that cost. Full inspection
verifies all referenced members and their schemas/relationships, without upgrading
coverage assurance. No persistent verification cache is used.

Physical generation is SHA-256 over sorted, compact, ASCII JSON of the complete
manifest excluding its own generationId. It binds provenance and every member's
bytes/hash; the manifest is not a member of its own inventory. Semantic slice v3
separately hashes canonical JSON of dated facts/units, exact request, assurance,
policy `moex.calendar-one-release.v2` and relevant as-of calendar plus clipped/merged
coverage. Calendar dependencies contain the ordered projected-state transitions
(`knownAt`, sorted dates/definitions), end-cutoff raw-row classifications, actual
release dates/open/end/availability and sorted exclusions. Empty withdrawals remain
transitions; equal projected facts suppress provenance-only clocks. Intraday projections
use clipped components plus fragment references, anchor-establishment and next boundaries;
daily projections use complete scope/completeness/components. Revision IDs, source URLs
and scope source labels stay physical. These are the same evaluated facts used for
preparation, not a separate whole-calendar hash or only an output hash. It then appends
each of the eleven observation column names plus NUL followed by ordered little-endian float64/int64
bytes, or canonical JSON for tradingDate strings. Consumed dropped tails and both
offsets are included. Then append ASCII `moex.positive-volume.v1` plus NUL,
uint64 little-endian consumed row count, one presence byte per row (0 for zero
volume, 1 otherwise), and each of the six positive-field names plus NUL followed
by present-row values only as little-endian float64/int64. No null backing bytes
are hashed. Unused future rows, host paths and provenance-only labels
are excluded. A new valid digest must still be compared explicitly with any saved
input pin; it is not proof of equality to that pin. The new reader records its own
source closure including reused legacy modules, without changing READER_MODULES.
Returned nested card metadata is isolated from session state and other results.
Intraday semantic dependencies retain the block anchor and next boundary used at
the request cutoff; daily dependencies retain the complete date definition.

Publication exclusively reserves an absent root and refuses even empty/lock-only
existing destinations. It writes an owned incomplete receipt, members, then validates
the complete candidate and atomically publishes the manifest last. Publication
validates the exact canonical serialized manifest byte length against
16 MiB before removing the incomplete marker or making completion visible. Interrupted
pre-manifest roots remain unreadable and inspectable as incomplete; a crash after
publication leaves a complete verifiable generation. Do not retry over that root.
This is process-interruption behavior, not a filesystem-wide power-loss guarantee.
This fixture API remains absent-root-only. Explicit managed collection and updates
use the separate MOEX route below; the crypto journal is never used on MOEX packs.
Ordinary reads check existing pending barriers and incomplete publication before
creating a missing lock, and check again under the guard. Stable refused roots keep
their bytes and directory membership. Marker contents confer no recovery authority.
Supported idle reads may create the lock; historical market headers still refuse
before that step. This is not a hostile-filesystem race guarantee.
The early barrier check applies only to existing directories. Missing roots and
regular files retain `missing_data_root`; missing parents retain
`missing_parent_directory`, diagnosed by the shared guard without mutation.

## Explicit MOEX ISS collection and recovery

`moex_collect.catalogue(request, root)`, `collect(request, root)` and
`update(request, root)` acquire public RFUD one-minute trade candles for an explicit
dated roster. Acquisition alone accepts injectable `transport`, `clock` and
`progress` for offline testing. `moex_update.verify(root)`, `recover(root)` and
`abort(root)` are offline. Each public operation holds the persistent exclusive
`.pack-lock`, including network fetching. Readers never download data. The dedicated Pattern Lab MOEX account APIs
accept guarded inputs. Merlin, Strategy Lab and the crypto study and account
routes continue to reject MOEX.

The Pattern Lab CLI exposes these as `python -B -m tools.pattern_lab moex-data`:

```text
catalogue --request candidates.json --output-root NEW_DIRECTORY
collect   --request collection.json --data-root NEW_DIRECTORY
update    --request complete-desired-roster.json --data-root EXISTING_PACK
verify    --data-root EXISTING_PACK
recover   --data-root EXISTING_PACK
abort     --data-root EXISTING_PACK
```

JSON status is on stdout; progress/errors are on stderr. Exits are 0 for complete
success/no-op, 1 for published/verified incomplete coverage or requested references
(including incomplete no-op), 2 for input/source/integrity/resource failure, 3 Busy,
4 pending and 130 interruption. Catalogue discrepancy is exit 1 and reports each
candidate as supported/unavailable/conflict. Status separates integrity, coverage,
references and `noOp`; per-instrument diagnostics and acquisition counters are
explicit. Aborting an initial staging operation succeeds without claiming a pack.

### Closed requests and source assumptions

Catalogue uses schema `moex.catalogue-request.v1` and keys `schema, candidates,
transport, limits`; collection uses `moex.collection-request.v1` and keys `schema,
instruments, transport, limits, evidencePolicy`. Each candidate has exactly
`family, secId, listing, maturity`. Collection entries additionally have `start,
end, calendarPath, calendarSha256`. Roster size is 1–128. Families are MXI/CR/Si/BR/GL;
SECID is case-sensitive. ISO listing/maturity must match RFUD board `listed_from`
and description `LSTDELDATE`. Distinct FRSTTRADE/history/last-trade facts remain
evidence; they do not replace selected identity or certify an intraday expiry clock.
The disputed prefix before a later first-trade fact remains unavailable. Duplicate
source SECIDs, including different listing aliases, are refused. Updates retain
the family of each stored dated ID, including unchanged siblings.

Declare GL explicitly with asset GL. The quarterly SECID `GL[HMUZ][0-9]`
must match the maturity month (March, June, September or December) and final
year digit. Listing and maturity distinguish decades. Raw ISS cards require
TYPE futures, GROUP futures_forts, EXECTYPE Расчетный, LOTSIZE string `1`
and integer board decimals 1. Description UNIT is `В рублях за 1 грамм` or
`В RUB за 1 грамм`. FACEUNIT must equal RUB when present. Only RFUD GLU6
listed 2025-09-10 and maturing 2026-09-17 may use UNIT RUB with explicit
FACEUNIT RUB. Full verification rechecks each acquisition's raw card.
Normalized offline cards alone cannot establish those raw terms.

Bounds are explicit, half-open, 5m-aligned UTC `YYYY-MM-DDTHH:MM:SSZ`. There is no
latest/history/warmup default. Calendar files contain the existing v2 `calendar`
object. `evidencePolicy` has exactly `omissionAssumption: "providerRelativeSparse"`,
boolean `dailyHistory`, and `calendarEvidence`, a nonempty list of `{id,path,sha256}`.
Every phase and declared scope source reference must resolve uniquely to supplied
bytes. Paths resolve beside the request; links/reparse ancestors and aliases into
the data root are refused. IDs are nonempty and at most 256 characters. SHA-256
pins must match actual files; all-zero illustrative hashes are rejected. No URL in
calendar evidence is followed automatically. Calendar truth remains the caller's
evidenced claim, not a result inferred from absent prices.

`transport` has exactly `scheme` (http/https), `requestsPerSecond` (0 < rate <= 1),
`timeoutSeconds` (0 < timeout <= 60), and integer `maxAttempts` (1–3).
Anonymous HTTP is unauthenticated; HTTPS verifies certificates. Redirects and
silent scheme fallback are disabled. `limits` requires positive integers:

| Key | Hard ceiling |
| --- | ---: |
| maxRequests | 15,000 total attempts, including retries/confirmations |
| maxResponseBytes | 8 MiB each, independently for wire and decoded bytes |
| maxTotalResponseBytes | 650 MiB each, independently for wire and decoded bytes |
| maxElapsedSeconds | 50,400, monotonic deadline including pacing and retries |
| maxScratchBytes | 1 GiB, including staged pages/pins/replacements and diagnostics |

These are admission ceilings, not acquisition authorization or defaults. Requests
are <=1 MiB; each calendar/source <=16 MiB, distinct aggregate <=64 MiB, and at most
512 local evidence entries. Process one expanded calendar/member at a time. Managed
price members admit <=400,000 rows and <=64 MiB serialized Parquet, preflighted
before old-member decode and before applying targets. Fixed managed limits also
apply to offline verification/recovery. Free disk must retain >=10 GiB and enough
forecast write space plus 64 MiB reserve. Failure preserves pending ownership;
never enlarge budgets implicitly.

Candle traversal validates the complete named table and actual civil-date query
before clipping. Full 500-row pages advance by 495 and require exact five-record
overlap. A short page requires an empty first-unseen offset and an unchanged tail
repeat; an initially empty page is repeated. Missing tables, errors, changed tails
and wrong-day rows are failures, never empty coverage. Inclusive minute-opening
border ends gain one minute. An interval-1 end exactly at HH:59:59 MSK
instead excludes that whole hour, even on offline replay. Other nonzero
seconds, reversed bounds and unaligned starts fail. Missing or ambiguous
interval-1 rows and empty capped spans leave support unavailable.
A bucket must fit wholly inside the envelope. Eligible time less than two
minutes past bucket close at frozen operation time remains `partialTail`.
Mature eligible time beyond support stays unknown with observed prefixes
retained. A later print in a mature covered-empty bucket conflicts on overlap.
The two-minute guard cannot guarantee publication.

Minute volume is parsed from exact decimal tokens and summed with wide integers,
then checked for int64 overflow on stored rows. Sparse opens, zero-volume observed
minutes and first/last offsets survive. An empty eligible bucket creates no row.
Ownership uses notices known by `min(bucketEnd, acquisitionFrozenNow)`; a later owner never
turns withheld observations into covered-empty. Off-grid mixed phases retain the
whole aggregate as quarantined `mixedUnresolved`, including ineligible minutes.
Entirely closed observations are excluded with counts/volume; unknown/unfinished
observations retain exact prefixes. Later contradictions stay explicit. Retrospective
reconstruction and announcement-mode assignment are different claims.

Requested daily history uses selected trading-date ownership (including prior
evenings/weekends), exact identity/cursor checks and explicit missing rows. Missing
references on observed eligible dates give incomplete availability; valid nulls stay
null. Named values retain exact decimal tokens. CLOSE and SETTLEPRICE are distinct;
there are no invented publication clocks or financial execution guarantees.
Required reference dates combine established physical-row dates with eligible
ownership at the actual saved prefix minutes, using each prefix's supplying
acquisition calendar and `min(bucketEnd, frozenNow)`. A later notice or an eligible
subinterval with no observed minute cannot change that requirement. Unfetched
prefixes retain their original clock; coverage and reference readiness stay separate.
Updates compare retained and proposed required-date sets before deciding no-op,
including when both sets have daily rows or daily history is disabled. A refetched
prefix can therefore publish a changed requirement when its acquisition clock
passes a previously declared notice. An unchanged requirement and otherwise equal
semantic data still preserve no-op bytes; clock advancement alone is insufficient.
Reference calculation resolves only the calendars supplying current prefixes,
groups prefixes by supplier and releases each expanded historical calendar before
resolving the next. It keeps no roster-wide decoded calendar cache. Opening full
verification still validates all historical acquisitions; this does not promise
zero calendar parsing for an update without prefixes.

### Managed evidence, updates and failure recovery

Managed packs retain the directory layout and add `collection.json` plus
`collection-evidence.jsonl.gz`. One canonical manifest provenance string
`moex.collection.v3:<byte-length>:<sha256>` binds state; state binds exact evidence
bytes. State contains only the parent generation, never its own/target hash.
Producer source hashes cover the MOEX helpers and reused reader dependencies
separately from unchanged legacy `READER_MODULES`. Fixture packs have no collector
binding and cannot be adopted by update. Ordinary `inspect_pack(verify=True)`
checks prices/context; `moex-data verify` additionally checks managed relationships.

Closed internal key sets are maintained in `moex_update.py` (`SERIES_KEYS`,
`ACQUISITION_KEYS`, `SOURCE_KEYS`) and enforced by the offline verifier. The state
schema is `moex.collection.v3`; JSONL record types are body/chunk/source. Embedded
card/border/daily/local/calendar/prefix payloads use hash-deduplicated consecutive
<=64 KiB binary chunks, while distinct retrievals remain distinct source facts.
Ordinary candle pages retain exact query/offset/time/status/length/hash/count/range
receipts, not a permanent raw replay archive. Exact pages occupy one bounded
temporary stream until range conversion and overlap checks finish. Boundary examples
are explicitly limited to 64 per acquisition; extensive exclusions are sampled.

State <=16 MiB; evidence <=32 MiB gzip, <=128 MiB decoded, <=250,000 records,
<=256 KiB/line. Oversized evidence fails before applying; required old provenance
is never dropped. Diagnostic runs encode per-bucket counts and overlay only fetched
ranges, so rechecks do not double-count current observations. `overfetchMinutes`
counts whole-query overfetch across retained acquisitions, separately from current
excluded/withheld/eligible/ineligible observations and quarantine/contradiction
counts. Ordinary hash-only receipts cannot certify every discarded minute offline.

Updates require the complete desired roster, no dropped series or shrinking ranges,
and frozen daily-history policy. The old verified generation fixes seven elapsed
days of head/tail overlap, including closures. New retreating borders cannot reduce
that obligation. Compare physical rows (including quarantine) and covered-empty
membership in both directions. Old material calendar facts throughout retained
history cannot be repaired; a new pack requires separate authorization. Equivalent
labels or retrieval clocks alone preserve exact no-op bytes. Unresolved source
coverage may improve only in fetched ranges under unchanged calendar facts and
exact retained-minute-prefix checks. Older holes remain explicit. Retained daily
values cannot change/disappear; explicitly absent rows may be filled. Equal 5m
aggregates cannot authenticate unchanged interior minutes across downloads.

`.moex-update.json` records staging/applying, original root/lock filesystem identity,
exact planned instrument/pin paths and base/target bindings. Any canonical/reserved
temporary journal or unexplained collector stage blocks public shallow/full reads
and updates. Empty/lock-only roots or partial first temporaries prove no ownership:
preserve them and use a fresh absent destination. Only explicit recover/abort may
admit a fully validated first staging temporary, with intact base and existing lock.
Phase revisions use `phase.json` inside the owned stage; the root temporary is only
for initial ownership. Malformed/conflicting residue is preserved.

Staging failures leave authoritative base bytes unchanged. Abort validates the old
base, removes only enumerated owned stage files, and clears journal last. Applying
cannot be aborted. Normal apply and offline recovery share all-target preflight:
every destination is old/absent-if-new/already-target, every needed source is bound,
and the composed target fully verifies before any install. Manifest is installed
last. A crash may leave an intentionally unreadable mixture requiring forward
recovery. Installed target bytes suffice after moved sources or partial/complete
stage removal. Success receipts are deterministic per operation; retries do not
rewrite them. Root and lock are never replaced/deleted. Unrelated files remain.
This certifies cooperative process-interruption recovery, not hardware power loss.

Corrected managed verification/update/recovery/abort explicitly refuse old or unknown
collector/journal formats with `unsupported_format` before mutation or missing-lock
creation. Historical market packs also refuse ordinary reads. A bounded read-only market-header
precheck precedes missing-lock creation; normal guarded validation still follows.
Pending ownership cannot be manufactured by creating a lock. Supported fixture
packs remain inspectable; idle old success receipts are not authoritative journals.
No migration occurs.

The `moex.update.v3` journal has one applying commit point, also for no-op. Before
that point, the complete `moex.success.v3` receipt and phase revision are staged and
bound, and all target/completion sources and destinations are checked. After it,
offline recovery must roll forward without another deadline, network call or receipt
allocation. Applying abort returns exit 4 / `pending_update`. No-op retains every
authoritative pack byte and adds its own receipt, even with a different allowed policy.
Historical receipts consume disk and are not deleted automatically.
The stage path/type/allowlist is checked after completion and phase preparation,
including the last checkpoint before committing applying, and again at apply entry.
Foreign files/directories are preserved; pre-commit refusal remains staging. An
owner must remove their own residue before ordinary abort can proceed safely.

Every acquisition links to an operation and its normalized transport/limits/omission
policy. State and completion retain all issued attempts, including failed attempts
before success, retry outcomes and operation-scoped counters. A shared client keeps
the outer cap while each operation records its own interval and byte deltas. Catalogue
embeds the same record without a market journal. Records use actual canonical JSON
bytes, at most 16 MiB; errors have at most 1,024 characters and explicit truncation.
An oversized required record refuses completion while staging. Failure diagnostics
are retained when budget permits; otherwise the exception explains their omission.
Every saved retrieval receipt must match its recorded operation and successful
attempt, including unchanged-sibling rechecks omitted from retained acquisitions.
Identical successful receipts may be referenced by multiple ranges. This provenance
check grants no market-history authority to unreferenced samples or prefixes.
The matching attempt must explicitly have succeeded with integer status 200 and
no error. Receipt fields and nested query values match in type as well as value;
boolean/integer and integer/float aliases do not establish equality. Failed or
retried attempts without successful source receipts remain legitimate history.
Operation attempts and source receipts validate their closed field sets and exact
types before URL/query parsing, interval construction or keyed lookup. Every attempt
digest is null or lowercase SHA-256; a successful attempt requires a digest. A timeout
before receiving a body may have a null digest, while a retried HTTP error body may
have a valid digest. Malformed shapes and URL/query syntax yield `invalid_moex`.
Exact decoded query comparison retains blank values and every duplicate occurrence.
A declared single empty value is valid; undeclared or duplicate values cannot vanish.
Percent encoding is decoded once, preserving ordinary space/literal-plus semantics.
Saved state and completion records reject numeric overflow through `invalid_moex`
while retaining finite/type bounds and exact canonical-byte equality. Recovery checks
completion before replacements and leaves refused pending transactions intact.

Scratch is logical file bytes for current staged files plus root ownership records.
Pre-write accounting includes eight-byte page framing, gzip headers/trailers, Parquet
footers, context temporaries and coexistence of completion/phase records. A managed-only
capped output feeds the existing member serializer; fixture output is unchanged.
Direct file stat is used because Windows directory enumeration can lag open writes.
This cap does not measure filesystem allocation units or old completed receipts.
Absent-root admission includes all known distinct pin bytes alongside bounded
journal/identity and evidence framing costs. Identical digest destinations are
charged once; each input is still revalidated before staging. Admission covers
fixed initial costs, not the unknown cost of completing the network operation.
All declarations of one resolved input path must agree on admitted hash and length;
conflicts yield `invalid_moex` before root or transaction creation. Identical repeated
declarations preserve their named references, as do distinct paths with equal bytes.
Staging reads each input into one buffer bounded by its admitted length plus a
one-byte overflow probe, validates exact length and SHA-256, reserves its length
and writes those same bytes. It never reopens the input between validation and
copy. Every referenced path is checked, including equal-digest duplicates; only
the staged destination and its charge are deduplicated. A caller save after capture
does not change the already validated snapshot. Each buffer is released before
processing the next input.
Filesystem failures at that bounded input open/read yield `member_integrity` and
leave the transaction available for ordinary abort. Existing `unsafe_path` refusals
remain in force; staging does not reopen, retry or automatically abort the input.

Real transport uses one isolated, no-site, short-lived stdlib resolver per operation,
supervised through the actual base-Python handle. Its output is drained while running,
limited to 64 KiB and 32 validated numeric endpoints, then the child is reaped.
Numeric sockets connect directly without a second lookup; original Host, HTTPS SNI
and default certificate validation remain. Deadline cancellation reserves shutdown
time, but OS scheduling/reaping is not hard real-time. Offline tests measure a small
shutdown tolerance; they do not prove live connectivity. The helper is producer-only.

Full verification reconciles exact retained samples with physical OHLC/contracts,
offsets and then-known ownership, including older complete samples after later
hash-only traversals. Only acquisition-referenced source IDs confer sample authority.
Saved prefixes constrain ordered observations through their last timestamp; only
later observations may append. Numeric decimal spelling is immaterial, while booleans,
strings and null remain distinct. Unsampled closed counts/volume and other observed
counts are still checked per bucket on recheck. Hash-only pages cannot prove all
discarded interior values offline. The managed assurance tuple is exact: provider
`MOEX ISS RFUD minutes`, kind `providerRelativeReconstructed`, omission
`providerRelativeSparse`, with overlap and tail checks true.
Historical acquisition-referenced prefix payloads remain recheck constraints after
maturation removes them from the current prefix map, even outside boundary samples.
Every exact prefix is independently reconciled against its own bucket's observed,
withheld and applicable eligible/ineligible/excluded facts, including unfinished
closures; equal acquisition totals do not substitute for per-bucket agreement.

Calendar contradictions examine every relevant notice clock through acquisition,
including withdrawal followed by restoration, grouping simultaneous notices and
ignoring label-only splits. Public completeness follows retained coverage and these
contradiction bits, not a projection using future notices. Untouched ranges retain
their last acquisition cutoff. Unknown time cannot become certified closed by hindsight.

Any non-null `error` or `errors` ISS envelope member refuses even an otherwise valid
table. Null no-error markers and legitimate sibling tables remain accepted; this is
not detection of every hypothetical upstream error. Daily live/embedded parsing shares
strict identity/cursor and finite numeric RFUD-column validation. Unknown columns
retain only typed scalars. Numeric 1 equals 1.0, but not true or string "1"; absent
columns differ from null. CLOSE and SETTLEPRICE retain their separate meanings.

Every acquisition-referenced historical prefix, including superseded unsampled
prefixes after maturation, also constrains the physical positive summary. At equal
volume the six fields must match exactly, including all-null. If volume grows,
new positives must follow the last observed prefix offset; a prefix ending at 4
cannot grow. Existing positive open/first offset stay fixed and high/low contain
the prefix; an all-zero prefix requires the new first positive strictly later.
Physical comparisons use canonical float64; ordered re-fetch comparisons keep exact
decimal minute values. Complete retained samples reconstruct all seventeen fields.
Hash-only page evidence still cannot reconstruct discarded minute values.
