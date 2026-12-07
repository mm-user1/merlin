# Shared data provider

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

This separate offline route handles dated RFUD futures prices for MXI/CR/Si/BR,
not financial execution. It does not collect data, infer historical completeness,
create continuous contracts or dispatch through the legacy crypto APIs. Current
Merlin, Strategy Lab and Pattern Lab study/account routes reject its manifest with
`unsupported_market`, including mixed legacy/MOEX headers. Crypto preserves ordinary
unknown extension keys, including nonstring values: only `market="moexFutures"`
or a string schema beginning `merlin.moex-market-pack.` invokes that reserved guard.
The new MOEX reader accepts v2 only and explicitly refuses historical v1 with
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

- `manifest.json`: `schema="merlin.moex-market-pack.v2"`, `market="moexFutures"`,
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
  `RUBPerCNY` for CR, `RUBPer1000USD` for Si, `USDPerBarrel` for BR. These price
  units do not supply a lot multiplier, RUB valuation or settlement model.
  `financial={availability,references}` has availability unavailable/referenceOnly
  and source-reference strings. Neither value certifies executable accounts.
- `prices/<instrumentId>.parquet`: exact columns `timestamp`, `end`, `open`,
  `high`, `low`, `close`, `volumeContracts`, `firstObservedMinuteOffset`,
  `lastObservedMinuteOffset`, `tradingDate`, `blockStart`. Prices are float64,
  tradingDate is an ISO-date string, every other column int64. Times are UTC ms;
  end equals timestamp+300000. Offsets satisfy 0<=first<=last<=4 and explicitly
  describe observed source trades; a covered empty bucket has no row. A late first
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
bytes/hash; the manifest is not a member of its own inventory. Semantic slice v2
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
each consumed column name plus NUL followed by ordered little-endian float64/int64
bytes, or canonical JSON for tradingDate strings. Consumed dropped tails and both
offsets are included. Unused future rows, host paths and provenance-only labels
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
Existing-generation replacement and live collection belong to later work; the
crypto managed-update journal must not be used on MOEX packs.
