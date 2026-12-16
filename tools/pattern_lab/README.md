# Pattern Lab research guide

Single-series MXI research accounts and fixed-RUB contract chains for MXI,
CR, Si and scenario-only quarterly GL share a dedicated
[MOEX account API](moex_accounts/README.md): guarded causal preparation, explicit
tick/kopeck scenarios, independent ledger validation and the existing direct/spawn
worker path. Chain v2 accepts expiry settlement and an explicit account-wide
[previousMainDay plan](moex_accounts/README.md#choose-the-transition-policy).
Entries freeze at 13:00 Moscow and the flat handover is at 13:30. The caller
supplies the calendar and adjacent identities. A missed exit stops the account.
Reprepare chains and single-series jobs whose source hashes changed. This does not add MOEX Configuration Study/Strategy Screen reports
or change the crypto account policy. The API guide includes a bounded synthetic
offline example, supported-prefix stopping and financial/calendar conventions.
The account v4 contract retains declared released-origin dependencies, causal
disposition history, exact financial sample phases and separate coverage facts,
and binds one bounded calendar-publication witness. Unaccepted v1/v2/v3 account
documents require re-preparation. MOEX market-pack v3 retains observational signals and adds a six-field positive-volume
summary for account prices/offsets; all-zero support is null. Crypto schemas are unchanged.

For sparse two-period native execution and exact monthly numerical evidence, see
the [Strategy Screen backend](strategy_screen/README.md). Its `strategy-screen`,
`strategy-screen-verify` and `strategy-screen-analyze` commands retain every
declared setting and produce compact facts/JSON analytics. Periods execute
independently; no automatic selection or linked execution account is implied.
Rebuild a standalone two-period HTML with the separate
[Strategy Screen report](strategy_screen_report/README.md):
`strategy-screen-report --run-root SCREEN --output-root NEW_REPORT`, optionally
`--presentation FILE --export-view-data`. It fully verifies compact evidence and
uses saved statistics; it does not read market data or execute accounts.
The report preserves uncertain final publication for inspection. Confirmed
publication and CLI notification have separate outcomes; see the report guide
for fixed diagnostics, exit codes and receipt attribution. Cold command imports
are sanitized; notification requires a complete text write and flush. Callable
main preserves caller streams, while standalone shutdown handles broken pipes.
Histogram endpoint labels retain exact integral digits even beyond safe integers.

For native all-configuration IS/HO1/HO2 execution and offline compact results,
see [configuration studies](configuration_study/README.md). This backend retains
exact metrics and display curves; full account studies remain the replay evidence
format. Rebuild standalone HTML with
[comparative configuration reports](configuration_report/README.md). Use
`configuration-public` followed by `configuration-report` for public distribution;
owner reports start with lazy, globally controlled HO2 hidden.

Pattern Lab is local, research-only tooling for evaluating signals, entry
filters and ticker-selection methods before developing a strategy in Merlin.
Merlin and Strategy Lab do not import it.

## Shared data provider (A1)

The pack reader, manifest validation, locking, update transactions, exchange
adapters and collector now live in `src/data_provider/`. See the
[shared-package reference](../../src/data_provider/README.md). Merlin can consume
this package without importing Pattern Lab. Research orchestration, NPZ import,
auxiliary data and reports remain here. Working datasets share `data/parquet-data/`;
there is no automatic copying or synchronization, and same-root exclusive locking
is unchanged.

With `src` on the Python import path, use `from data_provider import data`.
Pattern Lab bootstraps this checkout for its CLI, examples and spawned workers;
`from tools.pattern_lab import data` (and the other five moved module attributes)
returns the actual canonical provider module. Direct old submodule imports such
as `from tools.pattern_lab.data import X` are unsupported. Update active callers;
retain the original reviewed checkout for exact historical script reproduction.
Never mix `src.data_provider` and `data_provider` identities. A foreign provider
already loaded in the interpreter is refused.

The bootstrap keeps this checkout's `src` on `sys.path`, including in spawned
workers. Extension authors should account for the resulting top-level application
module names when choosing their own module names; no application module is
imported merely by adding that path.

The shared collector requires an explicit roster path or configuration. The named
`DEFAULT_ROSTER_PATH` belongs to `tools.pattern_lab`, and CLI `collect --universe`
remains required. CLI progress presentation belongs to `__main__`; Python callers
supply their own callback. Existing Pattern Lab exception exports alias neutral
provider types, retaining base catches, messages, error codes and overrides.
Diagnostic class names in `cause.type`/`errorType` may now be `DataError`,
`DependencyError`, `BusyError`, `PendingError` or `DataProviderError`.

Pack schemas, bounded reads, gap handling, fingerprints, numerical execution and
recovery remain unchanged. Newly acquired source metadata names
`data_provider.collect`; historical producer metadata, persisted history kind,
README branding and user agent remain unchanged. A no-op rewrites no bytes.

New reader attribution includes exactly `data_provider`, `.errors`, `.data`,
`.manifest`, `.pack_lock`, `.update_transaction` and `.exchange_data`; acquisition
code is not reader execution. Required study/analysis sources must resolve.
Account source paths resolve beneath `src/data_provider`; selection retains old
research-relative keys and uses explicit `src/data_provider/*.py` keys for the
shared sources. Generic execution attribution is specified below, separately
from this shared-reader closure.

Candidate schema stays 1. Required-code policy 2 replaces policy 1's legacy
reader pair with that seven-module closure, preserving other required members and
the context-dependent member. Loading dispatches strictly on policy 1/2.
Freezing coherent old discovery evidence retains policy 1 and the original ID;
policy follows complete saved source attribution, never current hashes. Mixed or
incomplete generations fail. Old candidates and completed validation/analysis
artifacts remain readable offline. Policy-1 execution under relocated code fails
before publication with an actionable generation diagnostic; use the original
reviewed source for exact execution or create a fresh discovery generation.
Historical account validation and exact-parent fixed/carried selection replay
remain supported; no new generation pin applies to them.
Native-account report rebuilds retain truthful current derivation source hashes;
these can differ from the sealed original after relocation. Economic content is
preserved and repeated same-host rebuilds are byte-identical. Event/analysis
reports retain their existing render-time display; event reports also show the
current run locator. Exact HTML comparisons must control those presentation inputs.

Fresh runs have new implementation identities. Data-only fingerprints and decoded
numerical evidence remain unchanged; fresh selection specification/data identities
also change when their parent pins change. Saved historical identities are never
rewritten. These engineering contracts make no trading-edge claim.

## Current capabilities and acceptance

The four-update cycle is complete through `5473271` (2026-10-20), including
follow-up patches and owner report acceptance. Final integrated review of all
11 commits from `46f7298` through `5473271` (exclusive base `27542f0`) found no
fundamental or material defect within the documented scope. Its independent
synthetic checks covered causal feature timing, future-only perturbations,
fixed and signal-managed execution, monthly selection, capital carry, drawdowns
and offline reconstruction; 240 focused tests passed. These are engineering
checks, not proof of real-market data quality or a profitable trading edge.

| Area | Implemented capability and detailed contract | Accepted through |
| --- | --- | --- |
| T01A | [Reusable account API](#reusable-account-python-api-t01a): preparation, commands, filters, fixed brackets, signal-managed exits and stop updates | `41b1f34` |
| T01B | [Native account studies](#native-account-studies-t01b): explicit windows/allocations, workers, compact evidence, validation and reports | `29574bb` |
| T02 | [Descriptive robustness](#descriptive-account-robustness-t02): window/month comparisons, passive context, concentration, side attribution and allocation pairs | `a22584b` |
| T03 | [Auxiliary data and composed filters](#auxiliary-snapshots-and-composable-account-entry-filters-t03): initially Funding/OI, extensible providers/types and causal features | `0d5a534` |
| T04A | [Monthly universe selection](#monthly-universe-selection-v1-t04a): extensible scorers, Top-K and controls with fixed reference capital | `abbd3a3` |
| T04B | [Carried capital and auxiliary scoring](#monthly-selection-v2-carried-capital-and-auxiliary-scorer-inputs-t04b): exact account replay at slot capital, Funding/OI scorer access | `5473271` |

A trading signal generates commands; an entry filter gates new entries; a
universe selector chooses the monthly trading set. Auxiliary features can
inform all three. Start a new native account experiment with `account-study`;
use `selection` on a completed parent with one window per calendar month.
The earlier event-study, comparison and frozen-candidate routes below retain
their own contracts; native account studies do not enter those inference routes.

Funding remains a feature, not a payment in account equity, and slippage is
deliberately omitted. Robustness views are descriptive, not automatic parameter
optimization. Collector implementation does not mean real Funding/OI snapshots
or older market history have already been acquired. Collection, measured sizing
of large raw-OI workloads and real experiments are separate operational work.
See also the [generic execution attribution contract](#carried-execution-attribution-limit).

## Earlier milestones

Pattern Lab is local, research-only tooling. These milestones are implemented:

- **M1a, the data boundary**: a stable Parquet pack, an explicit manifest, a
  one-way importer for the historical prototype NPZ pack, and an interval reader
  with reproducible research input identity.
- **M1b, the collector**: closed-bar 5m collection from public exchange APIs,
  recoverable updates with overlap conflict reporting, cooperative process
  exclusion, and collector/instrument-rule provenance.
- **M2a, the sequential event study**: a versioned study request and protocol,
  extensible feature/hypothesis/model/metric contracts, fixed-horizon and path
  outcomes, immutable per-instrument evidence and a regenerable offline HTML
  report. See [Event studies](#event-studies).
- **M2b block A, enforced boundary contracts**: custom-model evidence admitted
  before publication and revalidated on every read, verified completion in both
  reader modes, one semantic validation path for every accepted request form,
  used-source attribution, resolved dependency warmup, truthful failure and
  partial-progress accounting, and bounded per-instrument evidence reuse.
- **M2b block B, the bounded spawn pool**: the same top-level instrument job run
  under an explicit `spawn` pool with a bounded backlog, coordinator-only pack
  reads and publication, pinned child thread counts, and canonical evidence
  identical to a direct `workers=1` run. See
  [Workers and the bounded spawn pool](#workers-and-the-bounded-spawn-pool).
- **M3a, matched comparisons and calibrated inference**: offline analysis of a
  **completed** study — matched control populations, event-weighted point
  estimates, monthly jackknife in request v2 (legacy block bootstrap in explicit
  v1) and one declared Holm family,
  sealed into its own artifact with a standalone offline report. See
  [Matched comparisons and calibrated inference](#matched-comparisons-and-calibrated-inference).

**M3a is accepted; M3b is accepted at `908efb4` for the documented research scope and supported extension routes. M4 sequential brackets are accepted at `c26334e` for their documented descriptive scope.**
M3b adds [explicit context and frozen validation](#explicit-context-and-frozen-validation-m3b).
M4 owns sequential
bracket execution with sizing, leverage and expiry. The M2 event study itself
stays descriptive: it reports no p-value, confidence interval, significance
badge, matched control or edge verdict, and those live only in an M3a analysis
artifact.

**M3a inference is an accepted approximate development screen.** The integrated monthly method passed the
declared synthetic screen at G=12 against an 8% upper-bound envelope, without
certifying nominal 5% control or arbitrary dependence across months. Explicit
v1 retains its failed bootstrap calibration: rejection and nominal-95%
noncoverage reached approximately **7.5-8.3%** on persistent-signal fixtures.
Neither method certifies a validated edge or production acceptance. See
[Calibration](#calibration).

Merlin may not import Pattern Lab. Pattern Lab reads market data and writes only
to an explicit output directory; it never touches Merlin databases, Queue state,
Presets, baselines or Strategy Lab artifacts. Network access happens **only**
inside an explicit `collect`, `update`, `recover` or `aux-collect` operation,
never on import, help, inspection, studies, selection, verification or report
rebuilding. Only unauthenticated public REST endpoints are
used: there are no credentials, websockets, orders, proxy rotation and no silent
fallback to another venue.

**Code availability is not an operationally prepared pack.** These commands and
their synthetic verification are complete; populating a real market-data root is
a separate, explicitly authorized operational run, and running a study on real
data is another.

## Agent quick start (M5)

M5 integrates the existing research workflow and is **accepted at `d423016`
within the documented workflow scope and limitations**. The two
`configs/pilot_m5_*.json` files are a fixed performance and usability workload, not a strategy recommendation. Supply your own verified
pack containing all 44 explicit targets; no command downloads missing data.
Reusing these configs at another checkout does not guarantee identical aggregate
identifiers: see [identity policy and portability](#identity-policy-and-portability).
On Windows use the configured interpreter from [the test guide](../../tests/README.md).

1. Define a trusted extension with `register(context)` and declare its module,
   source root and helpers in the study JSON. See
   [extension contracts](#agent-extensions-and-source-integrity).
   `examples/pilot_extension.py` implements `prior_high_breakout` version 1:
   `close[t] > max(high[t-lookback:t])`, with integer `lookback=20` by default.
   Current high is excluded; equality is false. The current bar and all prior
   lookback bars must be contiguous valid observations. Missing history is
   unknown, not a false-condition control; gaps require rewarming.
2. Freeze the question before examining outcomes. The pilot uses July 2025
   through June 2026, June 2025 warmup, 30m/60m, both directions, every qualifying
   breakout and two-green/rising-volume signal. It declares four fixed horizons
   (60/120/240/480 minutes, primary 240) and all three bracket RRs (1/2/3).
   Protocol and extension paths resolve relative to the declaring JSON.
3. Run a new study with explicit pack, output and workers. From the repo root:

   ```text
   python -m tools.pattern_lab study --spec tools/pattern_lab/configs/pilot_m5_study.json --data-root <pack> --output-root <new-study> --workers 2
   ```

   For Python automation use `study.run_study(...)` inside a `__main__` guard;
   `workers=1` is direct, larger counts spawn instrument jobs. Verify completion
   with `study.load_results(root)`. A report alone is not a completion check.
   Interrupted runs remain partial; retries need new roots. Resume, checkpoint
   reuse, cache registries and orchestration services remain deferred.
4. Analyze the completed study's fixed model:

   ```text
   python -m tools.pattern_lab analyze --spec tools/pattern_lab/configs/pilot_m5_analysis.json --run-root <new-study> --output-root <new-analysis>
   ```

   Both nonsignal comparisons share one 32-member Holm family; pairwise is empty.
   No bracket inference is supported: sequential occupancy, controls and sizing
   require their own estimand. Short studies can be descriptively complete while
   inference is unavailable. Preserve those rows and their support reasons.
5. Read checked evidence and add a descriptive statistic without replaying data:

   ```python
   from tools.pattern_lab import study
   from tools.pattern_lab.examples.rank_bracket_accounts import rank_accounts
   saved = study.load_results("<new-study>")
   summary = study.summarize_results(saved)
   ranked = rank_accounts("<new-study>")  # all accounts, including no-trade
   reader = saved.instrument_reader(saved.completed_instruments[0])
   try:
       trades = reader.table("sequential_trades")  # caller-owned checked copy
       by_account = ["timeframe_minutes", "variant_id", "model_instance_id", "case_id"]
       extra = trades.groupby(by_account).net_pnl.median()  # per-account only
   finally:
       reader.release()
   # Export summary["sequential_accounts"] with json.dump, or flatten for CSV.
   # Join extra onto that complete account list: an empty trade group stays null.
   ```

   Public `table`, `evidence_table` and `eligible_anchors` return independent
   copies. Release each reader before the next instrument. Ranking is an explicit
   descriptive presentation, not RR selection, a portfolio, or inference.
6. Copy a sealed artifact to a new directory, then regenerate with `report
   --run-root <copy>` or `analysis-report --analysis-root <copy>` under
   `python -m tools.pattern_lab`. Neither needs the original pack or extension;
   saved source snapshots are inert. See [saved tables](#reading-the-saved-tables).

`downside_rms` is `sqrt(mean(min(net_return, 0)**2))` across **all valid** returns,
including positive and zero values in the denominator. Its unit is a fraction;
it is descriptive, unannualized, and not Sortino or inference. Valid nonfinite
returns are errors. With no valid observations its recorded value is null and
framework availability remains `available` when inputs exist. The hypothesis
runs in instrument jobs; the metric runs in the coordinator and is saved for
offline reports. It applies to fixed observations, never bracket accounts.

## Dependency setup

Use the configured Merlin environment with the project dependencies from root
`requirements.txt`. Pattern Lab requires `pyarrow==22.0.0`; ordinary v2 monthly
analysis also requires the already pinned `scipy==1.16.3`. Pattern Lab never
installs dependencies itself. The commands below are only the extra PyArrow step
for an otherwise installed Merlin environment, not a standalone environment setup:

```bash
python -m pip install --only-binary=:all: --no-deps --no-cache-dir pyarrow==22.0.0
python -m pip check
```

```powershell
& C:\Users\mt\Desktop\Strategy\S_Python\.venv\Scripts\python.exe -m pip install --only-binary=:all: --no-deps --no-cache-dir pyarrow==22.0.0
```

Importing `tools.pattern_lab` and its modules works without PyArrow; every data
command then fails with an actionable dependency message and a nonzero status.
Parquet decoding is deferred. When Arrow is installed, pandas may import its top-level
module; the guarantee is optional-wheel support, not absence of all Arrow imports.

## Pack layout

```text
<data-root>/
  .pack-lock                       persistent cooperative exclusion file
  manifest.json                    authoritative metadata
  README.md                        rendered from the manifest; never edited independently
  updates.jsonl                    publication/update history
  ohlcv/
    OKX_LINK-USDT-SWAP_5m.parquet
  .update-in-progress.json         operation journal, only while one is pending
  .pack-staging-<operation-id>/    that operation's staged replacements
```

`.pack-lock` is created once and then stays in place forever, including after an
aborted initial collect. It is never unlinked or recreated to release the guard.
The journal and staging directory exist only while an operation is pending.

One file per exact venue/contract, with no dates in file names. The instrument ID
is `<VENUE>_<CONTRACT>`, not the ambiguous symbol. Each raw component must be
ASCII and match `^[A-Z0-9][A-Z0-9.-]*$` after uppercasing; `_` is reserved for the
delimiter and whitespace is invalid. Manifest paths are relative POSIX paths under
`ohlcv/`; absolute paths, `..`, backslashes, duplicates and resolved symlink
escapes are rejected on every platform.

### Working dataset organization

The owner's local working datasets use stable, date-free roots beneath
`data/parquet-data/`:

```text
parquet-data/
  README.md
  DATA_LOCATIONS.md
  market-data/                  OHLCV pack root passed to readers/collectors
    manifest.json
    README.md
    updates.jsonl
    .pack-lock
    ohlcv/                      original 5m Parquet files
  auxiliary/
    funding-bybit/             independent sealed Funding snapshot
    oi-bybit-5m/               independent sealed 5min OI snapshot
  market-data-extended/        separate archival crypto union, not collector-managed
  _replay/auxiliary/           exact retired generations required for historical replay
  _staging/                    temporary acquisition/migration outputs only
```

Each auxiliary root contains its own manifest, provenance, completion seal and
`series/` directory. Keep dates and exact identities in metadata and the local
`DATA_LOCATIONS.md`, not in working directory names. Higher OHLCV timeframes
are derived from the same 5m pack at read time, not stored as duplicate packs.
Additional auxiliary datasets can follow `type-provider[-interval]` naming;
this naming convention does not imply collector support for new data types.

Auxiliary updates still create a new snapshot in a separate temporary root;
verify it before replacing an idle working snapshot. A stable path is not an
immutable identity: new requests must bind the current snapshot content IDs.
Splitting a combined snapshot changes snapshot IDs but can preserve every series
file and series ID exactly. Do not rewrite historical request pins or reports.
Local path changes do not automatically synchronize another host or rewrite saved
configuration. Use supported root overrides with original pins. Historical combined
auxiliary reconstruction needs its exact retired members and original root metadata;
opening an offline report is not proof of external-input replay. Shared-root readers
remain exclusive; coordinate applications and writers before maintenance.

The shared provider's separate MOEX API supports dated 5m inputs and calendar-aware
1h/2h/4h/1D preparation; see [its schema/API](../../src/data_provider/README.md#moex-data-foundation).
It accepts MOEX v3 with explicit revision-local date scopes and v3 semantic pins;
historical v1/v2 development packs are refused, not silently upgraded. Partial fragments
retain admissible 5m observations but cannot claim full daily completion or an unknown
session anchor. Current base and historical diagnostic releases use distinct cutoffs
with the same classification rules; selected trading-date bounds do not certify
intraday expiry or execution. Crypto's ordinary unknown metadata keys remain preserved.
Legacy studies and crypto accounts still refuse that market. The dedicated
[MOEX chain API](moex_accounts/README.md#fixed-rub-chains) accepts guarded
dated pack reads and an explicit offline financial bundle. Explicit MOEX
collection uses `python -B -m tools.pattern_lab moex-data` with catalogue, collect,
update, verify, recover and abort subcommands; see the [shared provider's closed
requests, evidence, limits and recovery contract](../../src/data_provider/README.md#explicit-moex-iss-collection-and-recovery).
Acquisition requires pinned calendars/evidence and explicit UTC ranges; it never
runs during reads/imports. Initial collect requires an absent root; update requires
the complete desired roster of a verified managed pack. JSON separates integrity,
coverage, requested references and no-op; an incomplete no-op exits 1. Ordinary
price/context verification differs from full managed `moex-data verify`.
Corrected managed metadata is explicitly v3; legacy managed operations refuse with
`unsupported_format`. Ordinary old v2 price/context reads also refuse before missing-lock creation.
No-op adds its operation receipt while preserving authoritative pack bytes. Applying
transactions must recover forward; abort returns exit 4 / `pending_update`.
No financial execution, study integration or populated production root is implied.

## Parquet schema v1

| Column | Arrow type | Meaning |
| --- | --- | --- |
| `timestamp` | `timestamp[ms, UTC]`, non-null | Candle open time |
| `open`, `high`, `low`, `close` | `float64`, non-null | Real OHLC prices |
| `volume_quote` | `float64`, non-null | True quote turnover in the declared quote currency |

Files are Zstandard-compressed with bounded row groups (8192 rows) and explicit
types; no implicit pandas index column is written. Only 5m storage exists in v1.

Rows have strictly increasing unique timestamps on the UTC 5m grid. Prices are
finite and positive, `low <= min(open, close) <= max(open, close) <= high`, and
volume is finite and nonnegative. Signed-zero volume is normalized to `+0.0` on
write and when encoding fingerprints. Zero volume is allowed; empty instruments
are not. Invalid input is rejected: values are never interpolated, deduplicated,
clamped, or derived from base volume times close.

The writer emits exactly these six columns. Extra columns are tolerated on the
**reader** side only: they are ignored, and they never become a dependency.
These snake_case data fields are not public strategy parameters, so Merlin's
camelCase strategy-parameter rule does not rename them.

## Manifest

UTF-8 strict JSON (`allow_nan=False`, duplicate keys rejected), `schema_version=1`.
An unknown schema version fails clearly. Unknown extra metadata is retained and
ignored; required fields are never inferred from their absence.

Validation returns a normalized copy and never mutates the supplied document: an
omitted optional `universe.notes` becomes an explicit null, and accepted
`first_open_utc`, `last_open_utc`, `coverage_end_utc` and a non-null
`verification.closed_before_utc` are canonicalized to the `Z` representation, so
an equivalent explicit offset in a supplied manifest still renders and verifies.
`base_timeframe_minutes` must be the integer `5`; `5.0`, `True` and `"5"` fail.

Top level: `revision` (positive integer), `state` (`ready` or `incomplete`),
`generated_utc`, `base_timeframe_minutes=5`, `volume_unit="quote_turnover"`,
`universe` and `instruments`.

`universe` records `selection_source`, `selection_date`, `historical_membership`
(`verified` or `unknown`) and `notes`. A selection date without a source is
rejected: a pack generation date is not a universe selection date.

Each `instruments` entry carries `instrument_id`, `symbol`, `venue`, `contract`,
`quote_currency`, `roles`, `file`, `row_count`, `first_open_utc`, `last_open_utc`,
`coverage_end_utc` (exclusive), `missing_bar_count`, the file `sha256`, plus
`source` and `verification` objects and an optional `instrument_rules` metadata
object. A collector-managed pack also carries a top-level `collector` object and
requires the versioned `instrument_rules` object on **every** entry; both are
described under [Collector provenance](#collector-provenance-and-instrument-rules).
Instrument rules are metadata, not an execution implementation.

Legal nonempty role sets are exactly `{trading}`, `{research_only}`, `{factor}`
and `{trading, factor}`; roles are serialized sorted. BTC as a factor-only series
has no trading role. File presence never changes trading eligibility.

`source` records `input_format`, `input_dtype`, `source_hash` (nullable),
`source_reference` and `volume_unit_evidence`. `verification` records
`closed_before_utc` (nullable) with `closure_evidence`/`closure_source`, plus
`volume_quote_verified` and `volume_quote_evidence`, and the optional
collector-owned `retained_closure` record described under
[Coverage, closure and gaps](#coverage-closure-and-gaps). A closure cutoff
certifies that retained bars ending at or before it were closed when observed; it
does not certify a gap-free history. Unknown evidence stays unknown.

Publishers never emit `state=incomplete` or `volume_quote_verified=false`:
a failed publication leaves no manifest, and unproven quote units are rejected.
The validator and reader recognize both states for future writers.

The pack's own generated `README.md` renders a coverage table plus one evidence
block per instrument: the quote-volume assertion and its evidence, the declared
volume unit and currency, the evidence source when recorded, the input format and
dtype, the source reference and source digest when present, the closure cutoff
with its evidence and source (or an explicit "unknown" stating that research reads
are refused), any retained previous certification, and the remaining research
limitations. Absent provenance is left
out rather than invented. That evidence is the assertion of the operator who
published or imported the pack: the legacy NPZ importer performs no exchange
verification of its own, while the collector records what it actually observed.
A collector-managed pack's README adds a section naming the managed start, the
frozen last request, the roster digest, the publishing operation, and each
instrument's actual coverage end with its tail shortfall in 5m bars.

## Collector provenance and instrument rules

A collector-managed pack carries this closed `collector` object. Its presence is
what makes a pack managed; archival manifests without it stay valid and unmanaged,
and an `update` refuses them rather than silently adopting them.

| Key | Type and contract |
| --- | --- |
| `schema_version` | integer `1`; an unknown collector version fails |
| `roster` | nonempty list of the six-key roster entries, sorted by `instrument_id`, roles sorted; must match the published instrument identities and roles exactly |
| `roster_sha256` | SHA-256 of the canonical roster bytes: UTF-8 `json.dumps(roster, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)` with no trailing newline. It excludes the universe object, dates, paths and physical file formatting, so it is **not** the roster file's own checksum |
| `managed_start_utc` | canonical 5m-aligned UTC start equal to every instrument's first row; a prefix update may only decrease it |
| `last_request` | closed object `{start_utc, end_utc}`, canonical, aligned and nonempty, with `start_utc == managed_start_utc`; the `latest-closed` token never appears here |
| `operation_id` | the operation that last published semantic changes |

A no-op leaves `operation_id`, `last_request` and the revision untouched. A new
publication keeps the frozen requested end even when actual tails fall short:
actual coverage lives in each instrument entry and is never inferred from
`last_request`.

Every collector-managed instrument entry carries this closed `instrument_rules`
object. Unmanaged archival entries keep their existing opaque-mapping behavior.

| Key | Type and contract |
| --- | --- |
| `schema_version` | integer `1` |
| `source_reference` | the public instrument endpoint this was read from |
| `as_of_utc` | the actual metadata observation time |
| `contract_type` | literal `linear_perpetual`, only after source identity verification |
| `base_currency`, `quote_currency`, `settlement_currency` | source-verified currency codes; quote and settlement are `USDT`. The base is read from the source (OKX `ctValCcy`, Bybit `baseCoin`), never inferred from the display symbol |
| `quantity_unit` | `contracts` (OKX) or the base currency (Bybit) |
| `quantity_step`, `minimum_quantity`, `price_tick` | positive finite decimal strings preserving the source spelling, validated with `Decimal` |
| `minimum_notional` | nonnegative finite decimal string, or null when the source does not publish one |
| `listed_at_utc` | canonical UTC instant, or null when unavailable; a listing need not sit on the 5m grid |
| `trading_status` | the original validated source status: `live` (OKX) or `Trading` (Bybit) |
| `raw_contract_fields` | the source-specific closed object below; values stay strings, and an explicitly absent optional value is null |

OKX raw keys are `instType`, `ctType`, `settleCcy`, `ctVal`, `ctValCcy`, `ctMult`,
`lotSz`, `minSz`, `tickSz`, `listTime`, `state`. SWAP/linear/USDT identity is
required; `ctVal`/`ctValCcy` establish the base-denominated contract value and an
optional `ctMult` is retained without inventing a multiplier. Spot-only
`baseCcy`/`quoteCcy` fields are not required for a swap. Bybit raw keys are
`contractType`, `baseCoin`, `quoteCoin`, `settleCoin`, `launchTime`, `status`,
`qtyStep`, `minOrderQty`, `minNotionalValue`, `tickSize`, taken from the
instrument and its nested filters.

`raw_contract_fields` is **closed per venue**: exactly those keys, with the
required ones carrying a nonblank source string and only the explicitly nullable
ones (`ctMult`/`listTime`, `launchTime`/`minNotionalValue`) allowed to be null. An
empty mapping fails. Every normalized value must agree with the source field it was
derived from — product and contract type, currencies, trading status, quantity
unit, and the listing instant — and quantities are compared **numerically while
both spellings are preserved**, so a source `"0.100"` matches a normalized `"0.1"`
while a `qtyStep` of `"999"` beside a `quantity_step` of `"0.1"` is rejected. The
base currency is read from `ctValCcy`/`baseCoin` and is never inferred from the
display symbol. A managed pack contains only OKX and Bybit entries; `live` is
required for OKX and `Trading` for Bybit. Required identity or quantity fields are
never guessed.

The `collector.roster` must match the published entries on **all six** roster
fields, not only identities and roles, and `managed_start_utc` must equal every
instrument's first stored row as well as the start of the last effective request.

Only a change to a **relevant** value counts as new rules: a refreshed
`as_of_utc` alone preserves the stored object. M4 owns interpretation and
enforcement, including contract conversion; current metadata are not historical
rules, and stored tick sizes or order minimums enable no extra simulation. This
collector adds no funding, slippage, liquidation or order simulation, and keeps
numerical sizing outside these schemas.

## Coverage, closure and gaps

- Coverage is per instrument. A lagging instrument is never hidden behind a
  nominal pack end, and one instrument never truncates another.
- `missing_bar_policy` is `no_fill_v1`: absent 5m slots stay absent. They are
  reported as gaps and segment breaks, never as fabricated flat candles.
- A research read requires `volume_quote_verified` true and a `closed_before_utc`
  at or after the requested exclusive end. That prefix certification covers warmup
  rows as well as research rows. There is no ignore-verification switch, and a
  later wall clock never promotes unverified rows.
- **A publication never withdraws certification from rows it keeps.** When a
  prefix extension is requested with an end older than the cutoff that already
  certifies the stored tail, the published cutoff is the **maximum justified** of
  the previous and current ends: retained rows keep the certification they had,
  newly fetched rows carry this operation's evidence, and the closure evidence and
  source record both when they differ. The older request is never presented as
  having certified the old tail, and an unverified archival row is never upgraded
  merely because time passed.
- **The retained certification lives in `verification.retained_closure`.**
  `updates.jsonl` records revisions, membership and a per-operation source
  summary; it has never stored a previous generation's per-instrument closure
  evidence, so that is where the retained justification is kept instead. The
  field is optional and collector-owned: `null` when this operation's own fetch
  certifies every stored row, or a flat object with exactly
  `closed_before_utc`, `closure_evidence` and `closure_source` copied from the
  generation that actually published them. Its cutoff must equal the published
  winning cutoff, and its evidence and source must be nonblank; a malformed
  supplied record is rejected rather than repaired. A second older-end extension
  **carries the existing record forward unchanged** rather than nesting a record
  inside a record or concatenating another generation's generated explanation,
  and a rebuild whose own cutoff wins — including equality — sets the field to
  `null` so no obsolete record survives. Entries published before this field
  existed remain valid with it absent; evidence an earlier implementation
  discarded is never invented retroactively, so such a legacy entry keeps only
  the cutoff it published. The record is frozen with the rest of the target
  metadata in the normal staging/applying path, so recovery republishes exactly
  those bytes.
- A collector-managed entry must therefore satisfy
  `closed_before_utc >= coverage_end_utc`; a manifest that would leave stored rows
  uncertified is refused before publication. **Stored coverage is not the
  requested end**: a short requested tail is legitimate and is reported as a tail
  shortfall, not as a certification failure.
- An archival M1a pack may still carry a cutoff earlier than its stored coverage.
  That is exposed honestly as a research limitation naming the uncertified rows,
  and it blocks neither the pack as a whole nor the earlier intervals the cutoff
  does certify. An unknown cutoff remains a blocker, as before.

## Python API

```python
from tools.pattern_lab import data as pack_data
from tools.pattern_lab import manifest as pack_manifest

sources = [
    pack_data.InstrumentSource(
        symbol="LINK", venue="OKX", contract="LINK-USDT-SWAP", quote_currency="USDT",
        roles=["trading"], timestamps=timestamps_ms, ohlcv=ohlcv_array,
        source=pack_manifest.build_source_metadata(
            input_format="npz", input_dtype="float32",
            source_reference="prototype pack 5m/LINK.npz",
            volume_unit_evidence="OKX swap volCcyQuote; fetch_base.py reads candle field 7.",
        ),
        verification=pack_manifest.build_verification(
            volume_quote_verified=True,
            volume_quote_evidence="OKX swap volCcyQuote",
            closed_before_utc="2026-07-01T00:00:00Z",
            closure_evidence="Every retained bar precedes the recorded fetch cutoff.",
            closure_source="Prototype fetch log reviewed at import time",
        ),
    ),
]
pack_data.publish_pack(output_root, sources, universe=pack_manifest.build_universe())

loaded = pack_data.load_slice(
    data_root, "OKX_LINK-USDT-SWAP",
    start="2025-07-01T00:00:00Z", end="2026-07-01T00:00:00Z",
    warmup_start="2025-06-24T00:00:00Z", timeframe_minutes=30,
)
frame = loaded.bars                       # UTC index, float64 OHLCV columns
research = pack_data.research_bars(loaded)  # research interval only
metadata = pack_data.slice_metadata(loaded)
```

The collector operations mirror the commands exactly, and take an injectable
request transport and clock/sleeper so tests drive the real adapters without a
network:

```python
from tools.pattern_lab import collect as pack_collect

pack_collect.collect_pack(
    data_root, start="2025-06-01T00:00:00Z", end="latest-closed",
    roster_path="tools/pattern_lab/configs/universe.json",
    options={"okx_rps": 2, "bybit_rps": 2, "timeout_seconds": 20},
    progress=print,
)
pack_collect.update_pack(data_root, end="2026-10-01T00:00:00Z")
pack_collect.update_pack(data_root, end="latest-closed", start="2025-01-01T00:00:00Z")
pack_collect.recover_pack(data_root)
pack_collect.abort_update(data_root)

with pack_data.read_session(data_root) as session:      # one pinned generation
    first = session.load_slice("OKX_LINK-USDT-SWAP", start=..., end=...)
    second = session.load_slice("BYBIT_ENAUSDT", start=..., end=...)
```

The event-study API is documented under [Event studies](#event-studies):
`study.run_study`, `study.load_results`, `study.summarize_results`,
`study.render_report` and `study.regenerate_report`, plus the feature,
hypothesis, model and metric descriptors.

Reusable building blocks, all independently callable:
`validate_series`, `series_from_frame`, `write_ohlcv_file`, `read_ohlcv_rows`,
`parquet_column_names`, `resample_complete_groups`, `fingerprint_header`,
`input_fingerprint`, `prepare_series` (the in-memory resample-and-fingerprint
helper the study coordinator and `load_slice` share), `inspect_pack`,
`verify_instrument_files`, plus the manifest
serializer (`build_manifest`, `validate_manifest`, `read_manifest`,
`write_manifest`), README renderer (`render_readme`), update history
(`build_update_record`, `render_update_line`, `append_update_record`), roster
helpers (`validate_roster_entries`, `canonical_roster_bytes`, `roster_sha256`),
schema validators (`validate_collector`, `validate_instrument_entry`,
`validate_instrument_rules`) and the durable write primitives (`write_text_atomic`, `fsync_path`, `fsync_directory`).

### Process exclusion and read sessions

One coarse, exclusive OS file lock at `<data-root>/.pack-lock` guards **every**
public pack-level operation: `collect`, `update`, `recover`, `abort-update`,
`publish_pack`, `import-npz`, `inspect_pack`, `load_slice` and `read_session`.
Linux uses `flock`; Windows locks one fixed byte range with `msvcrt`. Opening the
file never truncates or replaces it.

- Acquisition is always **nonblocking**: a busy root is reported with exit `3` and
  the rejected caller mutates nothing. There is no wait option and no shared-lock
  mode in this milestone, so **two independent readers conflict deliberately**.
- The guard is process-lifetime only. OS process exit releases it; there is no PID
  lease, no expiry and no lock stealing. A pending journal still blocks reads after
  such an exit, so a crashed writer cannot be mistaken for a finished one.
- Every pack-level operation, **including a read**, needs permission to create or
  open `.pack-lock` inside an existing root. A fully read-only mounted pack is
  therefore unsupported by this cooperative API; the failure names the path and the
  permission requirement rather than bypassing the lock. No write ever goes to the
  root's parent, and a read never creates a missing root.
- `read_session(root)` holds the guard across several related reads so they all see
  one pinned generation. Hold it while loading inputs and release it before a
  lengthy RAM-only computation. **A session's lifetime is exactly its context.**
  It is bound to the live guard it was created with and is deactivated on normal
  and exceptional exit, after which every `load_slice` and `inspect` call on it is
  refused with `expired_read_session`. There is no public constructor that turns a
  path alone into a working unlocked session, so a saved reference can never read a
  root that another guard now owns.
- Public entry points are thin lock-owning wrappers around module-private unlocked
  cores, and only cores call cores: `import-npz` never takes the lock twice through
  `publish_pack`, and `update` never calls a second locked `inspect_pack`. There is
  no public `skip_lock` flag or bypass token.
- The root is resolved to `normcase(str(Path(root).resolve()))` and that identity is
  journalled. Lock, staging and journal symlinks, unsafe paths and resolved escapes
  are rejected. A root cannot be renamed, moved, deleted or replaced while an
  operation or read session is active; a moved **pending** root is refused before any
  write, and the fix is to restore its original location or to collect into a new
  root, never to edit the journal's recorded path. A ready idle pack without a
  journal can move and be used at its new location.
- Local NTFS and Linux filesystems are supported. There is no filesystem detection.

The implemented M2a study coordinator owns this session for the whole run: it
reads each selected instrument's consumed 5m slice once, prepares every requested
timeframe in memory, and then runs its sequential jobs on RAM-only inputs. A
competing reader or writer is therefore reported as busy while a study is running.
The planned M2b pool keeps that boundary — workers receive prepared in-memory
payloads and never open the pack — so **no worker-private read, inherited OS
handle or bypass token exists or is needed**. The earlier prospective statement
that M2's workers would call the private read core themselves is superseded.
**M2a exposes no worker pool**; M2b must implement and test spawn execution,
including parent failure, before any parallel execution is exposed.

### Read and write boundaries

- `publish_pack` creates a **new** directory exclusively. A pre-existing
  destination (even an empty one) and overlapping source/output roots are refused.
  Each instrument's verification metadata is checked before its file is written:
  publication requires `volume_quote_verified` to be the boolean `True`, so a
  missing, false or mistyped flag fails with no ready manifest. Unknown closure
  stays publishable as archival provenance.
  Each file is written to a sibling temporary name, closed, re-read, validated and
  then replaced; the README and update record follow, and the `ready` manifest is
  published atomically **last**. A failure leaves no ready manifest and no
  recursive cleanup of caller directories, so partial output survives as evidence.
- `write_ohlcv_file` defaults to refusing replacement. `replace_existing=True`
  exists for a caller-owned file, does not update a ready root's manifest and
  offers no concurrency safety. The new-pack command never enables it.
  The directory is created exclusively, locked immediately and then **rechecked**
  under the lock, so a competing initial collect that created it first can never be
  overwritten by a process that merely got there earlier.
- `write_ohlcv_file` and `write_text_atomic` write to a same-directory temporary,
  flush and `fsync` it **before** the atomic replace, and flush the containing
  directory **after** it. Windows offers no supported directory flush, so that step
  is a documented no-op there and interruption recovery relies on the retained
  journal instead. Tested process-interruption recovery is guaranteed; protection
  from arbitrary disk corruption or from power-loss behavior the host does not
  support is **not** claimed.
- Readers fail on a missing or `incomplete` manifest and on any pending operation,
  including the initial journal temporary. `load_slice` compares the pending state
  and the manifest revision/state before and after the read and fails rather than
  returning a mixed result. That check remains, and is now backed by the exclusion
  lock rather than standing alone.
- A multi-file update is still not one atomic filesystem transaction. What is
  guaranteed is the staging/applying journal contract below: no live file changes
  before every target is ready, and an interrupted operation is recoverable.

### Fixed-range reads

Times are timezone-aware ISO-8601 strings or datetimes with an explicit offset;
naive values and not-a-time are rejected. `warmup_start <= start < end` is
required, an omitted warmup means `warmup_start = start`, and **all three**
boundaries must be aligned to the requested timeframe on the UTC epoch grid. The
timeframe is a positive integer multiple of 5 minutes; booleans, floats,
fractional splits and implicit latest/all-history requests are rejected.

The consumed interval is `[warmup_start, end)`. Range and column filters are
pushed into Parquet, and the logical interval is asserted again so physically
decoded neighbours never reach the frame, the computation or the fingerprint.
Requested outer coverage must exist: insufficient history or end coverage fails
rather than shifting dates, dropping the instrument or shortening warmup.

`resample_complete_groups` validates its input at the public boundary through the
same 5m series rules used for storage, because its count-based algorithm is only
correct once uniqueness, ordering and grid alignment hold. Duplicate, unsorted,
off-grid, fractional or shape-invalid input fails instead of being sorted,
deduplicated, truncated or repaired; a well-formed empty input returns empty
outputs and zero omissions.

A group is aggregated only when it contains exactly the expected unique source
timestamps from its open to its last 5m slot: first open, max high, min low, last
close, summed quote volume. Incomplete groups are omitted and counted; no partial
leading or trailing group is promoted to a full candle. A 5m request returns the
canonical values unchanged. If no complete research bar remains, the read fails
with a coverage error. The reader computes no indicators and no outcomes.

`DataSlice` exposes the sorted bars, the normalized request and resolved warmup
start, `research_mask`/`research_start_index`, `segment_start` (first row true,
and true whenever spacing exceeds the timeframe), `base_row_count`,
`base_gap_count`, `omitted_group_count`, the input fingerprint and a `physical`
provenance record. There is no global validity flag and no forward-looking label.

Every `physical` field is what the manifest **declared**, copied verbatim:
`declared_file_sha256`, `declared_row_count`, `declared_first_open_utc`,
`declared_coverage_end_utc` and `declared_missing_bar_count`. A slice read
deliberately does not hash the file it read, so `declared_file_sha256` is
provenance, not proof that the bytes were checked. Only `inspect --verify`
compares the digest and coverage against the actual files.

## Research input identity versus physical provenance

Keep the two separate:

1. **Physical provenance**: manifest revision, file SHA-256, source evidence and
   the verification cutoff. Appending data or changing writer bytes changes these.
2. **Research input identity**: a versioned SHA-256 over canonical metadata and
   the actual consumed 5m input, including warmup and gaps, before resampling.

Encoding v1 is frozen. The closed header has exactly these keys and JSON types;
integer fields never accept booleans or floats, and there are no nulls, lists or
extra keys:

| Key | Type and value |
| --- | --- |
| `fingerprint_version` | integer, `1` |
| `instrument_id` | string, normalized instrument ID |
| `venue` | string, normalized venue |
| `contract` | string, normalized exact contract |
| `quote_currency` | string, declared quote currency |
| `volume_unit` | string, `quote_turnover` |
| `base_timeframe_minutes` | integer, `5` |
| `timeframe_minutes` | integer, requested timeframe |
| `start_ms` | integer, requested start in UTC epoch milliseconds |
| `end_ms` | integer, exclusive end in UTC epoch milliseconds |
| `warmup_start_ms` | integer, resolved warmup start in UTC epoch milliseconds |
| `resampling_policy` | string, `utc_epoch_complete_v1` |
| `missing_bar_policy` | string, `no_fill_v1` |

Reference encoder. It assumes an already validated v1 header and 5m series —
`input_fingerprint` performs those checks itself — and it copies the OHLCV array
so a caller's data is never rewritten:

```python
import hashlib, json, struct
import numpy as np

payload = json.dumps(
    header, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
).encode("utf-8")
rows = np.array(ohlcv, dtype="<f8", order="C")            # (N, 5), interleaved by row; always a copy
rows[:, 4][rows[:, 4] == 0.0] = 0.0                       # normalize signed zero on the copy
digest = hashlib.sha256()
digest.update(struct.pack("<Q", len(payload)))            # header byte length
digest.update(payload)                                    # header bytes
digest.update(struct.pack("<Q", len(timestamps)))         # raw consumed row count
digest.update(np.ascontiguousarray(timestamps, dtype="<i8").tobytes())
digest.update(rows.tobytes())
fingerprint = digest.hexdigest()                          # 64 lowercase hex, no prefix
```

`input_fingerprint` validates before hashing: the header must be exactly the
closed 13-key v1 mapping above with the documented JSON types, the frozen
constants, canonical venue/contract/instrument identity (the ID must equal
`<VENUE>_<CONTRACT>`), a supported timeframe and
`warmup_start_ms <= start_ms < end_ms` with all three boundaries aligned to that
timeframe. The raw arrays pass the same 5m series rules as storage, and nonempty
rows must lie inside `[warmup_start_ms, end_ms)` — outside rows are invalid input,
not silently filtered. Gaps and incomplete groups remain valid, and a well-formed
empty input (a 1-D empty timestamp array with a `(0, 5)` OHLCV array) is accepted.
Validation never mutates the caller's header or arrays.

Timestamps encode missing slots, so raw rows are hashed even when an incomplete
aggregate was omitted: repairing that slot later must change identity.
Verification is an admission check; neither its true flag nor the growing closure
cutoff is hashed. Absolute paths, mtimes, full-file digests, pack generation
date/revision, unrelated instruments or columns, environment versions, roles and
universe membership are all excluded — adding a factor role does not alter the
candles. M2 composes the per-series data fingerprint with the selected universe,
roles and settings into run identity.

The golden vector pinned in `tests/pattern_lab/test_pattern_lab_identity.py` uses
`TEST_AAA-USDT` / `TEST` / `AAA-USDT` / `USDT`, `start_ms=warmup_start_ms=0`,
`end_ms=600000`, `timeframe_minutes=5`, raw timestamps `[0, 300000]` and OHLCV
rows `[[10, 12, 9, 11, 100], [11, 13, 10, 12, 0]]`. Its canonical header is 325
bytes, the total payload is 437 bytes, and the digest is
`260319787a122516ce732bf93bf8b5c68aec4881e2d47e8e23911d3c161548b7`.

## Historical NPZ import

The importer is a bounded, one-way archival adapter for the prototype layout:

```text
<source-root>/MANIFEST.json
<source-root>/5m/<SYMBOL>.npz
```

`ts` is a 1-D int64 array of UTC milliseconds; `ohlcv` is `(N, 5)` float32 or
float64 in open/high/low/close/quote-turnover order. Optional zero-dimensional
`ex`/`sym` Unicode scalars are read without pickle and checked against the
manifest. Archives are opened with `allow_pickle=False`; no prototype module is
ever imported or executed. Shapes, timestamps, values, manifest counts/ranges and
source SHA-256 digests are verified. Stable timestamp sorting is permitted and
recorded; duplicate timestamps fail. float32 is converted to float64 exactly — no
recovered precision is claimed. Legacy roles map `trading -> trading`,
`research_only -> research_only`, `factor -> factor`. Old fractional splits,
gap-fill policy, free-text USD labels and untouched-holdout claims are not copied
into the new contract.

The prototype manifest carries no accepted structured quote-unit evidence, and its
free-text USD label is not USDT evidence. Every import therefore requires
`--source-metadata`, whose closed schema is:

```json
{
  "schema_version": 1,
  "instruments": {
    "BYBIT_ENAUSDT": {
      "quote_currency": "USDT",
      "volume_unit_evidence": "Linear ENAUSDT turnover; fetch_base.py reads kline field 6.",
      "evidence_source": "Source review plus the Bybit V5 kline field definition",
      "closed_before_utc": null,
      "closure_evidence": null,
      "closure_source": null
    },
    "OKX_LINK-USDT-SWAP": {
      "quote_currency": "USDT",
      "volume_unit_evidence": "OKX swap volCcyQuote; fetch_base.py reads candle field 7.",
      "evidence_source": "Source review plus the OKX candle field definition"
    }
  }
}
```

Top-level keys are exactly `schema_version` and `instruments`. **Every** source
series needs an entry: the instrument keys must match the normalized
`<VENUE>_<CONTRACT>` identifiers derived from the source manifest exactly, so a
full import of the 54-series prototype pack needs all 54 keys. Required entry
fields are `quote_currency` (uppercase ASCII code), `volume_unit_evidence` and
`evidence_source`. Closure fields may be omitted or all null; a non-null
`closed_before_utc` requires both nonblank closure fields and an aware,
UTC-normalizable, 5m-aligned timestamp. Partial closure evidence, unknown keys,
wrong types, duplicate JSON keys, missing or extra instrument IDs and unknown
versions are rejected. The example describes evidence; it is not a closure proof.

Missing closure evidence does not prevent archival conversion: all validated rows
are preserved with `closed_before_utc = null`. Such a pack is structurally ready
but not verified for research reads, and every read of those instruments is
refused. No last-bar trimming, shared shortest-series cutoff, or inference that an
old candle must have closed because today is later. Re-collect an archival pack
into a separate managed root to obtain verified closure evidence; `update` never
adopts an imported pack in place.

## Roster configuration

`tools/pattern_lab/configs/universe.json` is the tracked roster: **configuration,
not market data**. It preserves 54 exact venue/contract entries (44 `trading`,
9 `research_only`, one factor-only BTC). Its closed shape is `schema_version=1`,
`universe` and `instruments`; each entry requires `instrument_id`, `symbol`,
`venue`, `contract`, `quote_currency` and `roles` with consistent normalized
identity. v1 allows only OKX USDT linear SWAP (`<BASE>-USDT-SWAP`) and Bybit USDT
linear perpetual (`<BASE>USDT`) contracts. Duplicates, unsafe identifiers,
unsupported products or currencies, unsorted entries and unknown keys are rejected.

Custom explicit rosters are supported; pass any validated file to `--universe`.
No count is hardcoded and membership is never inferred from directory contents.
Dates, paths and HTTP options are **not** part of the roster.

Its canonical semantic digest, `collector.roster_sha256`, is
`bdf28da2fdecc83df9c70791741de75e33f1eb12d95ebb1454018497591b8beb`. That is the
hash of the roster's semantic bytes, not of the configuration file itself
(`63515750970411ec22b1404220707631cc205fa95f387b8611b3d3d3ef1d1e22`).

## Source adapters and closure evidence

| Venue | Candle request | Accepted fields and pagination |
| --- | --- | --- |
| OKX | `GET /api/v5/market/history-candles`, exact `instId`, `bar=5m`, `limit=300` | Array indices 0..4 are timestamp/OHLC, index 7 is `volCcyQuote`, index 8 is the completion flag. Only rows with flag `"1"` are retained. Paged backwards with `after`, advancing to the oldest timestamp |
| Bybit | `GET /v5/market/kline`, `category=linear`, exact `symbol`, `interval=5`, `limit=1000` | Array indices 0..4 are timestamp/OHLC, index 6 is `turnover`. Paged backwards with `end = oldest_timestamp - 1`, filtered to the fixed requested interval |

Instrument metadata comes from `GET /api/v5/public/instruments` (`instType=SWAP`)
and `GET /v5/market/instruments-info` (`category=linear`); server clocks come from
`GET /api/v5/public/time` and `GET /v5/market/time`.

**One frozen end per operation.** At operation start both required venues' server
clocks are sampled and the end is frozen at
`floor((min(server_times_ms) - 60000) / 300000) * 300000`. The 60-second lag is
our conservative publication-latency allowance, **not** an exchange guarantee.
The samples, the observed time and the resolved end are recorded. A failed server
time request blocks the operation, and recovering a staged operation preserves its
original end. `latest-closed` is a collector-only convenience resolved once to a
concrete end; it never enters `load_slice` or a frozen research configuration, and
an explicit end beyond the safe cutoff **fails rather than being shortened**.

Both adapters retain only rows whose open plus 5m is at or before the resolved end.
For Bybit the fresh fetch after the recorded server cutoff is the time-based
closure basis; it has no per-row completion flag. OKX additionally requires its
flag. An old imported row is never upgraded merely because the clock advanced.

Numeric strings are parsed directly to float64 and validated by the same rules as
storage: no float32 intermediate, no quote approximation, no mark or index-price
candles. Page responses may descend in time and overlap; downloaded rows are
sorted stably, identical duplicates collapse and conflicting duplicates fail.
Cursor progress must be strictly backward: a repeated or non-progressing page is a
protocol error, never a silently completed interval. A short nonempty page is
**never** an exhaustion condition; only a successful empty response or reaching the
requested lower boundary ends the walk.

### Preflight

Before any bulk paging, identity, rules, status and listing metadata are fetched
for **all** roster entries and every explicit failure is collected. An available
supported live contract is required (OKX `live`, Bybit `Trading`), and a known
listing after the requested managed history start is rejected. An unknown listing
time is recorded as null, never treated as proof of availability.

Metadata alone cannot prove candle retention depth, so an initial collection and
an earlier-start extension also make **one bounded start-boundary probe** per
otherwise eligible instrument through the same adapter: one page ending just after
the requested first slot, which must contain that slot. Years of history are never
walked for this check, and an ordinary append needs no historical probe because its
start is already verified in the pack. All detected preflight failures are reported
before any bulk download; final merged coverage is still checked afterwards. Probe
success is not a promise that a later request cannot fail. There is no separate
preflight command and no cache.

### HTTP policy

TLS verification stays on. Each request has a finite timeout (20s by default) and
conservative per-venue pacing (`--okx-rps` / `--bybit-rps`, default 2
requests/second each, counting retries and metadata requests, with a documented
ceiling of 10). The effective pacing values are frozen in the journal and reused by
`recover`. There is no adaptive scheduler.

**One bounded attempt budget per request.** Transport failures, HTTP status codes
and HTTP-200 venue business codes are classified by the same code and share the
same budget: a maximum of **five attempts** in total, with simple bounded
exponential backoff and `Retry-After` honored within a bounded wait budget of 60
seconds. There is no nested retry loop, so a transient venue code costs one extra
request, not another five. The attempt count is an integer in `[1, 5]`, enforced
(never clamped) at the exposed options, at the client boundary and again when a
journal's frozen options are restored; booleans, non-integers and out-of-range
values are rejected.

Only documented transient public-REST conditions are retried:

| Class | Retried | Not retried |
| --- | --- | --- |
| Transport | a timeout, or a temporary connection/DNS failure | a TLS/certificate failure or a transport configuration error, which fail on the first response |
| HTTP status | 429 and 5xx | every other non-200 status, including 4xx access restrictions |
| OKX business code | `50004` endpoint request timeout, `50011` rate limit, `50013` systems busy, `50026` system error | everything else, including `50113`, which is an invalid-signature configuration error rather than a throttle |
| Bybit business code | `10000` server timeout, `10006` too many visits, `10016` server error | everything else, including `10002` (request time window) and the WebSocket-only `10429`; HTTP 429 is already classified from the status line |

**One documented status-line exception.** OKX publishes `50004` ("API endpoint
request timeout") with **HTTP 400**, a status this policy otherwise treats as
permanent. The OKX adapter alone parses a 400 body for exactly that code in a
valid OKX error envelope and retries it inside the same attempt budget; the same
code inside an HTTP-200 envelope is classified by the ordinary business-code
allowlist. A malformed 400 body, any other code, any other status, and another
venue's body quoting the same digits all keep failing on the first response: the
classification follows the adapter that made the request, never a string match.
The retried codes are the ones each venue documents for these public read-only
GET operations; no order-placement retry semantics, endpoint registry or SDK is
involved. OKX `50001` is documented at HTTP 503 and is therefore already retried
from the status line, and `50013`/`50026` are documented at HTTP 429/500, so
their presence in the HTTP-200 allowlist is defensive rather than load-bearing.
Bybit `10018` (IP rate limit) is **struck through in the current official
table**: its bounded handling is retained as legacy compatibility and is labelled
as such in `BYBIT_LEGACY_RETRYABLE_CODES`, not claimed as a current required API
condition.

Invalid symbols, invalid parameters and access restrictions therefore fail on
their first response and are never treated as empty history. API success codes are
checked even on HTTP 200. Malformed JSON — including a bare JSON `null` — is
reported as a clear source/protocol error naming what arrived. An exhausted budget
reports the final underlying error together with the exact number of attempts
made, so a diagnostic never claims retries that did not happen.

**First-load timing is an estimate, not a benchmark.** 470 days at 5m is about
135,360 rows per instrument: roughly 22,100 OKX pages at 300 rows and 680 Bybit
pages at 1000. At 2 requests/second that is about 3.2 hours of pacing alone, before
network latency, retries and metadata. A 30-day update is about 13 minutes of pacing
alone. Effective smaller pages increase these estimates. Bounded instrument and page
progress is logged to stderr so a multi-hour job is visibly progressing.

## Monthly refresh convention

Unless the owner explicitly specifies a different date, monthly data refreshes
target **00:00 UTC on the second day of the new month, exclusive**. For example,
the November 2026 refresh uses `2026-11-02T00:00:00Z`, retaining the entire first
day so the owner can select November 1 as the UI end date on timeframes through
1D. Native collector and read APIs retain their existing half-open `[start, end)`
semantics; this convention does not change UI or engine date conversion.

Before declaring OHLCV ready, verify pack integrity and coverage, plus all 288
5m rows and one complete 1D candle for that first day for every included ticker.
The target must be safely closed under the collector's existing rules; never
publish partial or future candles to satisfy the convention. Refresh only the
data families authorized for the task: an OHLCV refresh does not authorize
Funding/OI acquisition. This is an operational default, not an automatic schedule
or permission to use additional dates in a frozen experiment.

## Update, merge and no-op semantics

Before updating, the existing managed manifest is validated and every declared
file's integrity is verified under the operation lock. An update refuses a file
carrying unknown extra OHLCV columns, because the six-column writer would silently
discard them; **reading** such a file remains supported.

The new tail is fetched with one hour (12 base bars) of overlap. An earlier
requested start also fetches the missing prefix plus one hour inside existing
coverage, and overlapping requests are coalesced. The effective start is
`min(previous managed start, any requested earlier start)`; a later start never
trims stored data and an older end never truncates the tail. Both are simply
already covered, and no inverted fetch range is manufactured.

Duplicate timestamps are compared by all five canonical float64 values with signed
zero normalized: **no tolerance, no dedup-last, no averaging**. Identical overlaps
preserve the existing row. Newly observed timestamps may be added, including holes
inside the explicitly fetched ranges; inserted historical slots are reported
separately because they legitimately change affected slice fingerprints.

Any differing existing row is a **conflict**. The instrument, timestamp and old/new
values are reported in a bounded sample with a total count, every live file is left
intact, and the whole publication is blocked. There is no force or
overwrite-history switch: an intentional historical-value repair needs its own
reviewed operation. The error says to abort the staging operation to unblock the
unchanged pack, then investigate the source discrepancy, and — if it persists — to
collect a separate new root or wait for a reviewed repair operation. Deleting the
marker or changing the overlap to conceal a conflict is never advised.

Data outside the fetched ranges is unchanged, and per-instrument coverage and
closure certification are never shrunk. A **semantic no-op** preserves the OHLCV
files, the manifest, the revision, the README and `updates.jsonl` byte for byte; a
new wall-clock fetch time alone is not a reason to rewrite the pack, and the latest
checking time is returned only in the command's own result. Existing rule and
evidence timestamps are preserved when their relevant values did not change.

The requested first slot must exist for every instrument after merging: an empty
series, an unavailable prefix, listing or retention limit, or a source/protocol
error blocks the whole publication. A missing exact first candle has **several
possible causes** that this operation cannot tell apart — a gap at exactly that
slot, candle retention that does not reach back that far, or a later listing than
the metadata reports — so the error names all three rather than guessing. Dates are
never silently shifted, no member is omitted and no venue is substituted. A successfully queried but **short tail** does
not block publication: each actual `last_open_utc`/`coverage_end_utc` is recorded
and `tail_shortfall_bars = max(0, (requested_end_ms - coverage_end_ms) // 300000)`
is reported, with exit status `1` whenever any shortfall exists — including a no-op
with no newly available rows. A structurally ready pack can therefore have a short
requested tail; that is not full research or reserve coverage. Research reads still
reject requests outside an instrument's actual coverage. Internal missing slots stay
gaps, reported separately with counts and bounded range samples; candles are never
fabricated.

## Staging, commit and recovery

`.update-in-progress.json` is the durable operation journal and one
operation-owned staging directory under the same data root holds every completed
replacement. There are no whole-pack snapshots, no general transaction engine and
no backup service. The old ready manifest may remain while staging, but the marker
blocks research reads.

The journal freezes the operation ID and kind, the canonical root identity, the
resolved roster, request and options, `operation_started_utc`, the base
revision/manifest digest (null for a new pack), the old README and history digests,
the target revision, the phase, completed preflight evidence, and one record per
completed staged file with its relative final and staged paths, old digest if any,
new digest, row/coverage facts and source/rules/verification evidence. On entering
`applying` it also fixes the complete target manifest, README and history artifact
digests. The journal is validated before any journal-driven data or metadata write; opening
the lock file is the one necessary coordination exception. Validation checks the
promised relationships, not only container types:

- the closed request, options, closure, preflight and staged-record shapes with
  their scalar types; canonical aligned ranges; agreement between the effective
  request and the frozen closure evidence; roster membership for every staged and
  preflight record; and options that are valid frozen HTTP options;
- **closure evidence** whose clock samples cover exactly the distinct venues of
  the frozen roster — a missing venue is never accepted because the remaining
  samples happen to give the same cutoff — the fixed publication allowance, the
  derived safe cutoff, and `latest-closed` resolving to that cutoff;
- **restored preflight evidence** that is usable as it stands: each record's
  rules pass the same venue-aware managed-rule validator the manifest uses; the
  closed probe object has a boolean `checked`, the effective requested start as
  its aligned `slot_utc` and a nonblank `reason`, with `available` true when
  checked and null when not; `listing_known`, the normalized `listed_at_utc` and
  the rules' own listing agree; and a known listing after the effective requested
  start is rejected. An initial collect requires successful checked probes.
  Preflight is checkpointed for the whole roster at once, so a recorded preflight
  must cover every member, and any completed instrument — or the applying phase —
  requires it; the legitimate state before preflight is an empty mapping with
  nothing completed and no frozen targets. Invalid saved evidence fails with
  `invalid_journal` **before** any network call, staged write or live
  replacement, and is never fabricated or quietly re-run;
- an initial collect at target revision 1 with the required null base facts, and an
  update at exactly base revision + 1;
- deterministic final and staged paths, instrument identity, row/coverage facts and
  old/new digest agreement with the recorded base and the staged manifest entry;
- **derived facts that follow from the saved request and entry**:
  `tail_shortfall_bars == max(0, (request_end_ms - coverage_end_ms) // 300000)`,
  so a stored tail reaching past an older requested end is zero rather than
  negative; `changed` agreeing with the record; `added_rows` equal to
  `prefix_rows + inserted_rows + appended_rows`, with no additions when the data
  are unchanged (a rules-only update is still legitimate, and initial collection
  counts its new rows as prefix rows); `gap_bar_count` equal to the entry's
  `missing_bar_count`, with consistent nonnegative range counts; fetch ranges
  carrying exactly `start_utc`/`end_utc` as aligned nonempty intervals inside the
  effective request, sorted and coalesced, with an empty list valid for an
  already-covered older request; and gap samples carrying exactly
  `from_utc`/`to_utc`/`missing_bars` as aligned nonempty half-open intervals
  inside the stored coverage, sorted, nonoverlapping, counted from the interval
  length, and numbering `min(gap_range_count, 10)`. A truncated sample stays
  valid without summing to the full total, and the positions or counts of
  unsampled gaps are never inferred;
- for the applying phase, the complete expected instrument set and the complete
  frozen metadata targets, with no duplicate or foreign record;
- agreement between the journal and the **frozen target manifest** — revision,
  roster, collector operation and request, entries and artifact digests — read from
  staging or, when the staged file was already consumed by a completed rename,
  from the published destination that carries the recorded new digest.

The whole applicable plan is validated **before the first live replacement**, so a
valid-looking subset is never published ahead of discovering that another planned
target is inconsistent. Commands and arbitrary journal paths are never executed,
and there is no journal signing, corruption repair or pack migration.

1. **staging** — the operation is recorded before any work. Each instrument is
   fetched and merged in RAM, written through the verified writer to its staged
   replacement, validated, flushed, and then checkpointed. Completed artifacts are
   reused by digest on recovery, so only the currently unfinished instrument is
   ever downloaded again. Live OHLCV and authoritative metadata stay unchanged
   throughout, so failed or conflicting work remains recoverable or abortable.
2. **applying** — entered durably only once every required instrument and target
   metadata artifact is ready and verified. Changed final files are replaced
   sequentially, then the target history and README, then the manifest **last**.
   All targets are verified, only recorded staging artifacts are deleted, and the
   marker is removed **last**. Cleanup is idempotent: an already-consumed artifact
   may be absent when its destination matches the recorded target digest.

One further check needs the base manifest and therefore lives at the collector
boundary, where that manifest is already required and verified: when a restored
staging **update** is resumed, an unchecked probe — which records an
already-covered start — is refused for an instrument whose stored history begins
after this operation's effective start. Nothing re-reads a data file to make that
check, and it is not required of the applying phase, where the old generation may
already have been consumed.

Before each replacement the destination must match either the recorded old digest
(the step has not run) or the recorded new digest (it completed before the crash).
A third value is unexpected modification and blocks recovery. Unchanged files are
verified against their target facts before final publication. Recovery never
re-downloads during `applying`; if the target manifest is already published but the
marker remains, the targets are verified and cleanup finishes without creating a
second revision. Exactly one revision and one operation-ID-tagged history event are
published however often recovery runs.

`abort-update` is allowed only while staging. It verifies that live files and
metadata still match the recorded base, removes only that operation's artifacts,
and removes the marker last. For an aborted initial collect it removes
task-created empty subdirectories only while they are still empty and retains the
root and its persistent `.pack-lock`, so the result is a reusable lock-only root. A
caller's root is never recursively deleted.

**Applying cannot be aborted**: finish forward with `recover`. No rollback copy is
needed, because there are no live changes before applying and afterwards the
verified staged targets provide the forward path. **Unrecoverable-loss limit**: if a
required applying-stage artifact is lost and its destination is not already the new
digest, recovery stops. Restore the exact missing staged artifact from an available
copy, or collect a separate new root. Preserve the failed root and its journal;
never clear the marker to make a partially replaced pack readable.

If a crash leaves a completed-but-uncheckpointed staged file, or an uncheckpointed
temporary, it is incomplete work for that operation and is never adopted as a live
instrument. The set of names an operation owns inside its staging directory is
derived from the validated frozen roster and the fixed metadata target plan: each
instrument's `<INSTRUMENT_ID>_5m.parquet`, the three target artifact names, and
their exact temporary conventions. **Abort and cleanup therefore remove a durable
file written just before its journal checkpoint**, while every entry that is not
one of those exact names — an unrelated hidden file, a directory, or a symlink
that merely borrows an owned name — is preserved and reported, never deleted or
followed, and the journal is retained so the operation fails closed. A name only
identifies incomplete owned work for removal and re-download; **only a validated
checkpoint and digest ever permit a staged file to be reused** instead of fetched
again. A caller's directory is never recursed into or recursively deleted. The journal owns its exact
`..update-in-progress.json.tmp` text temporary and its named staging directory, and
Parquet temporaries use the existing `.<file>.tmp-<uuid>` convention inside that
directory only. A crash during the **very first** journal write leaves that
temporary: status reports it, ordinary mutating commands refuse it, and `recover`
promotes it only after full journal and root validation — an initial collection
requires the otherwise lock-only destination, and an update requires the recorded
base manifest, data and metadata to match. A ready old pack is never mistaken for a
new ready generation. A malformed temporary blocks `collect` and is reported for
manual inspection, never silently adopted or deleted.

## Operational recipes

Replace `<data-root>` with the destination you selected; there is no default.

```bash
PL=tools/pattern_lab/configs/universe.json

# First load: a June 2025 buffer before the [2025-07-01, 2026-07-01) research year.
python -m tools.pattern_lab collect --universe "$PL" --data-root <data-root> \
    --start 2025-06-01T00:00:00Z --end latest-closed

# Monthly update to a concrete closed end.
python -m tools.pattern_lab update --data-root <data-root> --end 2026-10-01T00:00:00Z

# Earlier-start backfill: adds missing prefix history only.
python -m tools.pattern_lab update --data-root <data-root> --end latest-closed \
    --start 2025-01-01T00:00:00Z

# Status, including a pending operation without a manifest.
python -m tools.pattern_lab inspect --data-root <data-root>
python -m tools.pattern_lab inspect --data-root <data-root> --verify

# After an interruption: finish forward, or discard a staging operation.
python -m tools.pattern_lab recover --data-root <data-root>
python -m tools.pattern_lab abort-update --data-root <data-root>
```

On a **conflict** (exit `2`, `error_code` `historical_conflict`): run
`abort-update`, then investigate the reported timestamps at the source. If the
discrepancy persists, collect a separate new root or wait for a reviewed repair
operation. Do not delete the marker and do not change the overlap.

**Any failure after the journal was written keeps that journal.** The error
explains the operation ID, its phase, that research reads of the root are refused
until it is resolved, and which of `recover` or `abort-update` applies. Nothing is
deleted automatically, and an apparently empty operation is never auto-aborted,
because a durable staged file can already exist without its checkpoint. A failure
*before* the journal exists — a server-clock failure, for example — leaves no
pending operation and says so.

**An unavailable or delisted roster member blocks the whole all-roster update.**
Preflight requires an available supported live contract for every entry, and the
roster of a managed pack is fixed: `update` cannot add, drop or relabel an
instrument, and no roster-editing command exists. Re-running the same command with
the same roster fails the same way. The bounded workaround is to collect into a
**separate new root** with an explicitly corrected roster, keeping the old root
with its historical revisions and `updates.jsonl` evidence intact.

The June 2025 buffer above is a collection default example, not a universal
indicator warmup guarantee: the APIs take explicit dates and M2 records its actual
warmup independently. The reserved interval `[2026-07-01, 2026-10-01)` is not
authorized for analysis, September 2026 cannot be called complete until its candles
have closed, and re-fetching prototype data does not erase its prior analytical use.

### Bounded public smoke, before the first full download

Run this once, manually, **after code acceptance and before the operational
download**. It is not part of pytest, it authorizes neither a market study nor a
bulk download, and it writes no pack. It requests 1100 closed 5m bars per venue
through the real adapters at production page limits, so OKX (limit 300) needs four
pages and Bybit (limit 1000) needs two: a single page would prove nothing about
pagination.

A thin transport wrapper keeps **one** raw successful candle page per venue from
that same fetch, so the decoded quote turnover can be compared with the documented
raw field directly: OKX array index 7 (`volCcyQuote`) and Bybit index 6
(`turnover`). Only that small sample is retained, and no candle is re-fetched for
the comparison — a second response could legitimately differ.

```bash
python - <<'SMOKE'
import json
import numpy as np
from tools.pattern_lab import exchange_data as ex
from data_provider.manifest import BASE_STEP_MS, format_epoch_ms

BARS = 1100


class Capture:
    """Pass every request through, retaining one raw candle page per venue."""

    def __init__(self, venue):
        self.venue = venue
        self.sample, self.pages, self.attempts = None, 0, 0

    def __call__(self, url, timeout):
        response = ex.urllib_transport(url, timeout)
        if "candles" in url or "kline" in url:
            self.attempts += 1
            if response.status != 200:
                return response
            try:
                body = json.loads(response.body)
            except ValueError:
                return response  # the adapter owns malformed-response diagnostics
            if not isinstance(body, dict):
                return response
            rows = None
            if self.venue == "OKX" and body.get("code") == "0":
                rows = body.get("data")
            elif self.venue == "BYBIT" and type(body.get("retCode")) is int and body["retCode"] == 0:
                result = body.get("result")
                rows = result.get("list") if isinstance(result, dict) else None
            if isinstance(rows, list):
                self.pages += 1
                if rows and self.sample is None:
                    self.sample = body
        return response


for adapter, contract, quote_index, rows_of in (
    (ex.OkxAdapter(), "BTC-USDT-SWAP", 7, lambda body: body["data"]),
    (ex.BybitAdapter(), "ENAUSDT", 6, lambda body: body["result"]["list"]),
):
    capture = Capture(adapter.venue)
    client = ex.HttpClient(transport=capture, rates={"OKX": 2.0, "BYBIT": 2.0})
    server_ms = adapter.server_time_ms(client)
    end_ms = ex.safe_closed_cutoff_ms([server_ms])
    start_ms = end_ms - BARS * BASE_STEP_MS
    rules = adapter.instrument_metadata(client, contract)
    stamps, values = adapter.fetch_candles(client, contract, start_ms=start_ms, end_ms=end_ms)
    assert stamps.size == BARS, (contract, stamps.size)                  # exact count
    assert list(stamps) == sorted(stamps), contract                      # ascending order
    assert all(int(s) % BASE_STEP_MS == 0 for s in stamps), contract     # 5m UTC grid
    assert int(stamps[0]) == start_ms and int(stamps[-1]) + BASE_STEP_MS == end_ms
    assert values.dtype.name == "float64" and values.shape == (BARS, 5)
    assert np.isfinite(values).all(), contract                           # no NaN or inf
    assert (values[:, :4] > 0).all()                                     # positive OHLC
    assert (values[:, 2] <= values[:, [0, 3]].min(axis=1)).all()         # low <= min(open, close)
    assert (values[:, [0, 3]].max(axis=1) <= values[:, 1]).all()         # ... <= high
    assert (values[:, 4] >= 0).all()                                     # quote turnover

    # The quote-field check: one retained closed bar from the captured page,
    # compared with the documented raw index of that very response.
    raw = {int(row[0]): row for row in rows_of(capture.sample)}
    matched = [int(s) for s in stamps if int(s) in raw]
    assert matched, contract
    stamp = matched[0]
    decoded = float(values[list(stamps).index(stamp), 4])
    assert float(raw[stamp][quote_index]) == decoded, (contract, raw[stamp])
    print(adapter.venue, contract, "candle pages", capture.pages, "attempts", capture.attempts,
          format_epoch_ms(int(stamps[0])), "->", format_epoch_ms(end_ms),
          "| quote field", format_epoch_ms(stamp), decoded,
          "| server", format_epoch_ms(server_ms), "| unit", rules["quantity_unit"],
          "| step", rules["quantity_step"], "| status", rules["trading_status"],
          "| http requests", client.request_count)
SMOKE
```

The raw-versus-decoded equality is the quote-field evidence: it shows the adapter
read the documented **quote-currency** turnover index of the response it actually
decoded. A median-turnover plausibility print is a useful sanity check but is
**not** independent proof of field selection, so it is no longer used as one.
`np.isfinite(values).all()` is the finiteness check; the `> 0` assertions alone are
not one. With full pages, four (OKX) and two (Bybit) are expected; smaller pages
can increase those counts. Retries increase the separate attempt counter and
API error envelopes never become candle samples. Confirm that the server time
is close to the host clock and that the rules
match the venue's published contract page. Then run the full-roster preflight by
starting the real `collect` and letting its preflight pass before the bulk download
begins.

The snippet's comparison logic is covered synthetically by
`tests/pattern_lab/test_pattern_lab_collector.py::TestQuoteFieldEvidence`, using a
fixture whose base and quote volumes differ so a wrong-index comparison fails.
That is evidence about the snippet only: it certifies nothing about the live
endpoints, which this recipe alone can exercise.

## Event studies

M2a turns a frozen study request into reproducible evidence and one offline HTML
report. It is an event study, not an executable strategy or an equity backtest:
events may overlap, and the outputs describe what happened after an event.

```bash
python -m tools.pattern_lab study --spec STUDY.json --data-root PACK \
    --output-root NEW_RUN --workers 1
python -m tools.pattern_lab study --spec STUDY.json --data-root PACK \
    --output-root NEW_RUN_2 --workers 2
python -m tools.pattern_lab report --run-root NEW_RUN
```

`--output-root` is **exactly** the run directory; no run-ID subdirectory is
created inside it, the target must not exist, and it may not overlap the pack.
`report --run-root` takes that same directory. The CLI is a thin wrapper around
the Python API, which agent scripts call directly:

```python
from tools.pattern_lab import study

result = study.run_study(
    request="tools/pattern_lab/configs/example_study_two_green_30m.json",
    data_root="data/parquet-data/market-data",
    output_root="runs/two-green-30m",
    workers=1,
)
results = study.load_results(result["run_root"])          # a completed run
partial = study.load_results(result["run_root"], allow_partial=True)
summary = study.summarize_results(results)
html = study.render_report(summary)
```

### Study request and protocol

Protocol remains strict JSON at `schema_version=1`; studies accept historical v1
and explicit v2 described in the M3b section. Unknown semantic keys,
duplicate JSON keys, duplicate IDs or cases, non-finite values, booleans used as
integers and unsupported versions are rejected, and every error names its field.
Relative `protocol` and `extensions[].source_root` paths resolve against the
**declaring request file**; CLI `--data-root` and `--output-root` resolve against
the current directory and are recorded as provenance only.

| Request key | Contract |
| --- | --- |
| `study_name` | Nonblank label shown in the report |
| `notes` | Free-form text, kept outside semantic identity |
| `protocol` | A path to a protocol document, or an inline protocol object |
| `study` | `start_utc`, `end_utc` (exclusive) and `warmup_start_utc`, all aligned to **every** selected timeframe |
| `instruments` | Exactly one of `{"roles": [...]}` or `{"ids": [...]}`; selectable roles are `trading` and `research_only` |
| `timeframes_minutes` | Positive integer multiples of 5m, deduplicated and sorted |
| `hypotheses` | Explicit variants: `id`, `hypothesis`, `parameters`, `occurrence` |
| `models` | Explicit instances: `id`, `model`, `settings`; the model owns its case axes |
| `metrics` | Optional declared summary metrics: `id`, `metric` |
| `extensions` | Optional trusted modules: `module`, `source_root`, `helpers` |

The tracked protocol `configs/protocol_development_v1.json` records the
development interval `[2025-07-01, 2026-07-01)`, the reserved interval
`[2026-07-01, 2026-10-01)` and the earliest permitted warmup `2025-06-01`. The
study interval and the consumed warmup are validated against it in both the CLI
and the Python API **before** any computation; there is no holdout mode and no
bypass flag. Changing the protocol changes the experiment identity — it never
establishes untouched historical data, and the earlier prototype already consumed
part of the reserve. `configs/example_study_two_green_30m.json` is the tracked
example: the full development year, June warmup, 30m, both directions, horizons
60/120/240/480 with primary 240, the built-in condition, `every_qualifying_bar`
and every `trading` instrument of the supplied pack.

A factor-only series is context, not a standalone target. A research-only target
is allowed when it is explicitly selected. Missing IDs, unsupported roles, an
empty selection and unsupported execution scope all fail before work. V2 context
features use the explicit coordinator API above; hypotheses/models remain
instrument-scoped.

### Features, hypotheses and occurrence

A feature declares its ID, version, parameters, dependencies, required prior
bars, initialization and instrument or explicit context scope, and returns aligned float64 values
with a boolean validity mask. A hypothesis returns an aligned boolean condition
and its own validity mask from declared features. **Unknown is invalid, not
false.** Shapes, dtypes and finite valid values are checked, duplicate IDs and
unsupported dependencies are rejected, and a shared feature is computed once per
instrument, timeframe and parameter set.

Each candle is known at its close, and only current or past observations may
affect a feature or a condition there. A lookback never crosses a gap: state
resets and re-warms at every contiguous segment. Each parameterized
feature/hypothesis declares the prior observation bars it needs at the first
research bar as a **total, including its dependencies**. The transitive feature
closure is resolved before a run is created — checking registration, instrument
scope, normalized dependency parameters and dependency cycles — and the
effective requirement is the **maximum** of the hypothesis's own declared total
and every transitive dependency's declared total. Totals are never added, which
would count one shared lookback twice, and a hypothesis that understates its own
lookback still gets its dependencies' requirement. The declared elapsed warmup is
validated against that resolved requirement for every timeframe and recorded in
`spec/family.json`; an insufficient warmup is refused rather than shortening a
lookback. A downstream rolling transformation must still declare the total
history its own calculation needs: the framework cannot infer an arbitrary
Python lookback. Calendar
sufficiency does not prove contiguous observations: actual validity masks still
re-warm after a gap, and early gap-affected anchors can be invalid without
invalidating an otherwise usable study. The entire declared consumed warmup
enters input identity, so a repaired consumed June bar changes that identity.
Warmup bars are consumed but emit no study event.

The built-in condition `two_green_rising_quote_volume` is, at bar `i`:

```text
close[i-1] > open[i-1] and close[i] > open[i] and volume_quote[i] > volume_quote[i-1]
```

Both candles must be contiguous and valid. Equal open/close is not green and
equal volume does not rise. This is **at least two**, not exactly two: a longer
green run qualifies on several closes.

An **eligible study anchor** is a complete bar whose open is `>=` the study start
and whose close is strictly `<` the study end; its signal timestamp is that
close. The final bar closing exactly at the end therefore emits no event, while
an earlier event's outcome may end exactly at the end.

| Occurrence policy | Emission rule |
| --- | --- |
| `every_qualifying_bar` | Every eligible anchor whose condition is valid and true |
| `state_entry` | Only where the immediately preceding contiguous observation is valid and **false** and the current one is valid and true |

`state_entry` uses warmup history across the study start. A true condition after
unknown history, a gap or an invalid boundary is conservatively **not** a
false-to-true transition and does not emit.

An **episode** is a maximal contiguous run of a valid, true condition; gaps and
invalid regions break it. Episodes intersecting eligible anchors are recorded
separately from events, with their observed bounds, left/right censoring and
eligible-anchor count. Episode identity never depends on future duration, and
later duration or censoring fields are descriptive labels, never features. None
of these counts estimates an independent sample size.

Condition identity covers the hypothesis semantics, parameters and dependencies
but **not** the occurrence policy. Emitted-event identity adds the occurrence
policy to the condition identity, instrument, timeframe and signal time, so two
otherwise identical every-bar and state-entry variants can never collide.
Direction, horizon and model availability do not enter event identity: adding a
horizon or a metric cannot change an existing event, and an event is emitted even
when every requested outcome is invalid.

### The built-in fixed-horizon and path model

Models own their case axes. A model descriptor validates its own settings and
resolves a finite ordered list of cases per selected timeframe, each with a
stable semantic ID, JSON parameters and declared outcome names and units. A model
with no direction or horizon resolves one axis-free case and never invents dummy
axes. Fees belong to the models that use them.

```json
{
  "directions": ["long", "short"],
  "commission_pct_per_side": 0.05,
  "by_timeframe": {
    "30": {"horizons_minutes": [60, 120, 240, 480], "primary_horizon_minutes": 240},
    "120": {"horizons_minutes": [120, 240, 480], "primary_horizon_minutes": 240}
  }
}
```

One entry is required for every selected observation timeframe and no extra
entry is allowed. Every horizon must be a positive integer multiple of **its own**
timeframe — there is no global common-multiple restriction and no silent
rounding — and the primary horizon must belong to that timeframe's list.

Timing uses the real resampled OHLC, never Heikin-Ashi or another transform. For
a bar `i` opening at `t` with observation duration `D` and horizon `H = k*D`: the
event is known at `t+D`, notional entry is `open[i+1]` at `t+D`, the exit is
`close[i+k]` at `t+D+H`, and the path is bars `i+1..i+k` inclusive, excluding the
signal bar. A 30m bar opening at 10:00 closes at 10:30; entry is at 10:30 and the
1h outcome exits at 11:30 using the close of the 11:00 bar, with path extremes
from the 10:30 and 11:00 bars. This is a measurement convention, not a promise
that a market order would fill at that close.

Exact expected timestamps and contiguous complete bars are required from the
signal to the exit. No horizon may cross a gap, an invalid price region or the
study end; an exit at the study end is allowed when its last bar opens before it.
**Validity is per model, outcome and horizon**: a short horizon is never trimmed
to the longest horizon's support. Unavailability is recorded with a bounded reason
enum whose deterministic precedence is `terminal_study_end`, then
`missing_entry_bar`, then `incomplete_path`. Known input prices are retained and
unavailable prices and extrema are null — never zero.

For entry `P`, exit `X` and direction `d = +1` (long) or `-1` (short), with a
per-side commission rate `c` (`commission_pct_per_side / 100`):

```text
gross_return      = d * (X / P - 1)
commission_return = c * (1 + X / P)
net_return        = gross_return - commission_return

long  MFE = max(0, U/P - 1)   long  MAE = max(0, 1 - L/P)
short MFE = max(0, 1 - L/P)   short MAE = max(0, U/P - 1)
```

`U` and `L` are the highest high and lowest low of the same path. Commission is
charged on the entry notional and separately on the exit notional for a constant
quantity; the fixed 0.1% approximation is not used, and an unchanged exit price
still pays both sides. Values are stored in fractional-return units, and any
percent or basis-point rendering is labelled. Excursions are nonnegative
fractions of the entry price, gross of fees: a non-flat path that never rises
above entry has a long MFE of exactly zero. They describe price movement — they
are not realized profit, an R multiple or evidence of stop/target hit order.
Gross returns are sign mirrors on common support; **net returns are not**, and
the short side is computed from its own formulas rather than as `-net_long`.

Slippage and funding are excluded by explicit decision. The 10,000 USDT deposit,
the 2% risk setting and the 8x cap belong to M4 sizing and are not implied here.

### Evidence layout and identity

```text
<run-root>/
  spec/request.json spec/protocol.json spec/family.json spec/source.json
  spec/snapshots/<module>__<file>.py     inert copies of declared custom source
  admitted/<INSTRUMENT_ID>.json          per-job input identity and state
  jobs/<INSTRUMENT_ID>/                  conditions/episodes/emissions/primitives
  jobs/<INSTRUMENT_ID>/bundle.json       the job's own file digests and counts
  provenance.json status.json metrics.json
  completion.json                        written last
  derived/summary.json derived/report.html
```

Tables are versioned Parquet with UTC epoch-millisecond times, float64 numerical
evidence and explicit null/validity; JSON is strict, with no NaN or Infinity. An
empty table keeps its declared schema. There is no SQLite registry.

| Evidence | Contents |
| --- | --- |
| Frozen spec/protocol/family | All normalized settings, the exact selection, the model-owned resolved cases, warmup requirements and source references |
| Per-job identity/status | Per-timeframe admission fingerprints, declared coverage, gaps and groups, and the completed/failed/not-started state |
| Conditions | Anchor open and signal time, condition identity, value, validity and episode link, for **every** eligible anchor |
| Emissions | One row per emitted event, with its variant, occurrence policy, event ID and episode link |
| Episodes | Stable identity, observed bounds, bar and eligible-anchor counts, and left/right censoring |
| Fixed-model primitives | Instrument, timeframe, model instance, anchor, horizon, intended entry/exit times, entry `P`, exit `X`, path high `U`, path low `L`, and separate return/path validity and reasons |
| Custom model evidence | The common instrument/timeframe/model-instance/case/anchor envelope plus that model's own declared typed outcomes |

**A custom model's returned evidence is admitted before it is published, and the
same structural and value validator runs again whenever a saved custom table is
decoded.** The returned evidence kind must match the registered descriptor and
the frozen family. Exactly one row must exist for every `(resolved case,
eligible anchor)` pair of that instrument and timeframe, including explicitly
unavailable outcomes; duplicate, missing and unknown keys all fail rather than
silently changing the sample or being inner-joined away. Anchor timestamps must
be exact integer UTC milliseconds — a boolean, a fractional or a string
timestamp is not an integer timestamp. Every declared outcome keeps the float64
contract: `available` requires a finite value, an unavailable value is null with
a nonblank non-`available` reason, and an infinity, a null marked available or a
finite value marked unavailable is rejected. Unavailable reasons stay
model-owned strings; no build hardcodes a future model's reason enum. When a
model's cases declare different outcomes, each row is validated against its own
case's declarations and the union columns that case does not declare stay null
with an explicit nonavailable reason. Empty eligible anchors produce the declared
empty schema, not an exception and not a schema-less table.

On read, the expected anchors come from the run's own saved all-anchor
conditions table and the resolved cases from the frozen family — never from the
emissions, the market pack or rerunning the model. **A matching file hash proves
the bytes, not the rows**, so a missing or duplicated row, a non-finite available
outcome or an inconsistent reason fails observation, summary, metric and report
reading with an instrument- and model-specific error even when every recorded
digest matches. Valid older evidence stays readable: nothing is filtered,
repaired or migrated.

`signal_time_ms = anchor_open_ms + timeframe_minutes * 60000` is part of the
common custom observation view and is **derived on read** by the core, so valid
evidence saved before this rule gains the column with no pack read, no migration
and no fabricated fixed-horizon field. `EVIDENCE_VIEW_VERSION` stays `1`: the
column is additive and derivable, and no existing value or formula changed.

**The built-in's physical rows are direction-independent.** One primitive row is
saved per model instance, instrument, timeframe, anchor and horizon — not
duplicated long and short rows — and the case registry maps both directional
cases to that row. Every eligible anchor is kept, including non-events and
invalid outcomes, so M3 can obtain aligned event and non-event evidence with
distinct masks. Condition validity is separate from model availability, and
conditions do not determine it.

A versioned public evidence-expansion function derives the directional outcomes
from `P`/`X`/`U`/`L` and the frozen case settings. It reads no market data and
executes no hypothesis. `load_results` exposes both the raw primitives and that
documented observation view per job and group, so a report or a custom metric
never materializes every directional row of the universe at once.

Four identities are kept apart:

1. **Specification/family identity** — the normalized semantic request, the
   protocol and the complete planned family.
2. **Data-input identity** — composed at successful completion from the ordered
   per-timeframe fingerprints, the semantic settings, the selected universe with
   its roles, and the protocol.
3. **Implementation identity** — consumed core source digests, declared
   extension digests and the numerical library versions actually used.
4. **Physical/environment provenance** — manifest revision and digest, the
   `integrity_scope=full_pack` record, the source snapshot, commit and dirty
   state, Python and platform, worker count, roots and timings.

Adding data outside the consumed interval, moving only the market-data/output
root, changing worker count or making unrelated Git edits leaves fixed-input
identities unchanged. Under policy 2, moving identical declared extension bytes
also preserves all three identities, subject to the snapshot and environment
requirements below.
Relevant code changes stay visible in implementation identity. An incomplete
run keeps its planned identity and its known job identities, never a complete all-input identity. There
is no resume or reuse in this milestone: retained bundles are evidence, not a
cache.

#### Identity policy and portability

Historical policy 1 includes physical extension locations in all three study
identities. M5 was accepted at `d423016` with that limitation. Prospective policy 2
and verified extension relocation are accepted at `9db9402` for the scope below;
they do not change historical pilot identifiers or acceptance. Request schemas 1/2 and
analysis methods 1/2 are independent of identity policy. New runs store one
integer `identity_policy_version: 2` in sealed `spec/source.json`. An absent
marker means historical policy 1; explicit 1 or any malformed marker is rejected
by strict and partial readers. Readers do not recompute study identities.

Policy 2 excludes only `source_root` from top-level extension declarations and
`source_root`/`module_path` from attributed extension records. Saved request and
source files retain those paths for provenance. Module names, ordered helper
membership, relative file names, exact SHA-256 digests, parameters, context,
computed context output digests and bracket rules remain inputs. A numerical
parameter called `path`, `source_root` or `label` is still meaningful. Every
policy-2 hash includes the discriminator, even without extensions: do not compare
policy-1 and policy-2 digests as equivalent generations.

Validation retains the **whole parsed candidate snapshot** in request execution
and the family. Moving that same candidate and byte-identical source preserves
the study identities and therefore the downstream analysis identities under the
same environment. Reformatting its JSON is harmless; independently freezing an
otherwise identical candidate can change freeze provenance while retaining the
same candidate ID, and then changes study and analysis semantic identities.
Physical provenance, completion seals, timestamps and serialized file hashes
need not agree. Compare decoded numerical tables and metrics as well as IDs.

Study implementation identity hashes the exact Python version string and the
recorded NumPy, pandas and PyArrow versions, along with consumed source bytes.
SciPy is not part of that version mapping. Windows Python 3.13.7 and the VPS
Python 3.11.0rc1 therefore have different implementation identities by design.
Do not change either environment just to force a match. Analysis implementation
identity instead hashes attributed modules, evidence-view version and artifact
version; library versions are recorded separately and are not hashed there.
Candidate required-code admission checks source bytes, not environment versions.

Exact-byte integrity is unchanged. Scoped `.gitattributes` rules require LF for
tracked Pattern Lab Python, shared `src/data_provider/**/*.py` (including root
modules), and the seven attributed V2 sources. They do not
normalize external extensions, historical snapshots or runtime hashes. LF and
CRLF extension copies have different implementation identities and fail a frozen
generation's byte check. Transfer main modules and every declared helper without
text conversion. Attributes do not rewrite files already present in an older
checkout. Before freezing or replaying a generation there, inspect
`git ls-files --eol` and use the scoped CR-free source test. If conversion is
needed, preserve local edits and change only the scoped files' CRLF endings to
LF; do not delete/reset a working directory or edit frozen digests to force a match.
This portability update expires affected required generations. T10 coordinator
changes are accepted at `4dcfb9e` for their documented scope, with the owner
confirming correct appearance of both rendered HTML reports. The agreed core
development is complete and ready for research experiments. These changes alter
required source bytes: create operational research candidates from fresh
post-T10 fixed-only evidence.
Historical evidence remains readable offline, and old discovery artifacts can
still be frozen with their original requirements.

Matching identities are not a universal bitwise numerical guarantee. The C-04
audit found Python-minor-version differences in built-in `sum()` affecting bracket
ATR seeds near short warmup or gaps, and small derived money sums. The audited
pilot's trading bars were unaffected; convergence within 103 bars was an observed
probe result, not a general bound. ATR and money arithmetic remain unchanged.
Frozen candidates remain fixed-horizon only; bracket candidates are unsupported.
Custom context code can also depend on environment arithmetic; computed context
outputs enter data-input identity. Trusted extensions may use their location in
their own calculations, so removing a locator from a hash is not a sandbox.
The Windows-frozen synthetic candidate was successfully replayed on Ubuntu 22.04
at `9db9402`, through `validate-candidate --extension-root` with two spawn workers
and unavailable original roots. The candidate was unchanged; public offline
receipt reads passed after relocation. Decoded results, specification/data-input
identities and analysis identities matched. Study implementation identities
differed only through the recorded Python versions, as confirmed by in-memory
diagnostic recomputation without changing saved evidence. This verifies that
fixed-only synthetic fixture; it does not certify arbitrary context features,
bracket arithmetic or native Windows symlink behavior.

For scale, a full-year 44-instrument 30m run with four horizons produces about
**3.08 million** primitive rows, representing about 6.17 million logical
directional observations. Actual bytes depend on the schema and compression;
measure a bounded run rather than assuming a size.

### Admission, execution and failure states

`workers` accepts any **positive integer**, default `1`. A boolean, `0`, a
negative number, a float and a string are actionable validation errors **before**
any output is created; nothing falls back silently and nothing is capped to a
detected CPU count. See
[Workers and the bounded spawn pool](#workers-and-the-bounded-spawn-pool).

**Every accepted public request form passes the same execution-boundary
validation.** A request file, a request mapping and an already normalized
`StudyRequest` all reach one semantic path. A frozen dataclass is not trusted on
its own: `dataclasses.replace` never revalidates, and a frozen request's nested
parameter and settings mappings stay mutable. At the boundary the semantic
settings are resolved again through the same validators, the protocol bounds are
rebuilt from the protocol document rather than read from its private `_bounds`
cache, and the condition identities, resolved cases, warmup and subsequent
identities are recomputed. A supplied derived fact that contradicts that fresh
resolution is rejected. The result is a **fresh validated value**: a caller's
mapping is never mutated, and a valid normalized request keeps working
unchanged.

Protocol **provenance** survives that revalidation. A normalized request that
came from a protocol file keeps recording that file in `spec/request.json`,
because `protocol_source` is retained as non-semantic caller-supplied provenance,
while the consistency check validates the protocol document itself. Carrying it
never reopens the path or lets the file's current contents replace the normalized protocol,
which is still rebuilt inline; an inline protocol stays `inline`. A request
supplied as a file, as a mapping and as an already normalized object with
equivalent settings therefore keeps one semantic identity. For a caller-created
normalized object, the recorded source path is not independently authenticated.

Before the run directory exists, and before any study feature or outcome is
computed, the coordinator validates the request, protocol, extension
declarations, resolved cases, feature warmup requirements, selection and
input/output path separation; then, under one pinned read session, it collects
**all** metadata admission failures across the selected instruments and
timeframes — state, declared coverage, closure, quote verification and boundary
alignment — and finally calls `inspect(verify=True)` **once for the entire pack**.
A corrupt *unselected* file therefore blocks the run too. Any preflight failure
exits `2` and leaves no run directory; a busy or pending pack keeps exits `3`
and `4`.

**Metadata cannot prove that a timeframe contains complete research groups or
that warmup is contiguous.** After preflight the run is created and instruments
are admitted one at a time, reproducing `load_slice`'s per-timeframe check on the
actual resampled inputs: no complete research bar is a data-admission failure,
not a successful empty series. A valid timeframe with no eligible anchor or no
event is different and finishes with explicit empty evidence.

Each timeframe's fingerprint is computed over the raw consumed 5m rows, including
rows in subsequently omitted aggregate groups, and matches
`load_slice(..., timeframe_minutes=tf)` exactly. An admitted job's input identity
is persisted **before** calculation, so even a failed numerical job retains what
was observed.

**The coordinator tracks the instrument it is working on from the first base
read.** **Every** exceptional exit from that read, preparation or the admission
record write marks that exact instrument failed with its phase and the actual
diagnostic — an ordinary
exception and a control-flow exception such as `KeyboardInterrupt` alike, not
only an already actionable data error. The metadata context that was known is
recorded: a successful read's consumed context is kept when preparation then
fails, and prepared fingerprints survive a subsequent admission-write failure
(phase `admit`). No input fingerprint is invented for rows that were never read.
On the first job or admission failure the coordinator stops dispatching, marks that
job failed and the remaining jobs not started, retains completed bundles and
exits `2`. A user interrupt keeps its own type, records the interrupted state
and exits `130`. **No completion marker is published for these states**; the
coordinator's own view is updated before anything is written, so a secondary
admission, per-job or status write failure can neither replace the original
diagnostic nor prevent the outer failure handling and pool cleanup. Best-effort
writes are not a recovery guarantee for an unwritable filesystem or an arbitrary
process kill.

**Immutable evidence and regenerable reports are separate.** The completion
record hashes the frozen spec, protocol and source evidence, the admitted job
identities, the complete raw job bundles and the final terminal status; it never
hashes itself and never hashes `derived/summary.json` or `derived/report.html`.
It is written last, only after every planned job, all immutable metadata, every
declared metric and the initial derived report have succeeded, and the terminal
status is not rewritten afterwards. The initial summary is built through a small
internal prepublication path, so a run's own first report and every later
regeneration describe it identically without the public partial reader ever
claiming premature success. There is no public `skip_verify` or `assume_complete`
flag and no second hash registry.

`report` verifies the raw evidence and the completion record **once**, through
the same loading path the public reader uses, regenerates the derived outputs
from the saved observations and frozen settings, and atomically replaces only
those two files. It needs no pack and imports no saved custom module. A
regeneration failure leaves the evidence and the original completion record
intact and never reclassifies a successful study; raw corruption blocks it
entirely. Regenerated derived files are not required to be byte-identical across
code versions — the frozen semantics are.

**An existing completion record is verified in every reader mode.**
`load_results(run_root)` and `report` require a verified completed run: the
record, the immutable evidence it names and a consistent terminal state and
planned-job count must all agree. `load_results(run_root, allow_partial=True)` is
the explicit partial-inspection API: it reconciles the planned, admitted,
completed, failed and not-started counts from the committed per-job records,
published bundles and run-level status conservatively, verifies and loads only
intact completed bundles, and always reports `complete=False` without a verified
record — including when the terminal status says `completed`. A job claimed
completed whose bundle is missing or corrupt **fails** rather than disappearing,
an unfinished staging directory is never completed evidence, and partial loading
is read-only: it repairs nothing, resumes nothing and promises no power-loss
recovery. Partial inspection is **not** a corruption bypass, and malformed or
unsupported completion metadata gives an actionable validation error rather than
an incidental `KeyError`.

**What a completion record must actually say.** The whole published schema-v1
record is validated, not only the fields the file-digest pass happens to touch.
A supported integer `schema_version` — a boolean is not an integer — a completed
terminal state, the `evidence_sha256` map, `evidence_set_sha256`,
`derived_files`, `counts`, `identities` and `run_root` must all be present and
well formed; digests use this evidence's SHA-256 representation and counts are
nonnegative integers, never booleans or floats. `evidence_set_sha256` is
**recomputed** from the verified file map and compared by value, so a missing
digest, a valid-length wrong digest and 64 zeroes all fail. The required count
keys are `planned`, `admitted`, `completed`, `failed` and `not_started`, and the
required identity keys are `specification_sha256`, `implementation_sha256` and
`data_input_sha256`. A completed run cannot record a failed, unstarted or merely
admitted job, its counts must agree with the reconciled per-job records, terminal
status counts and the family's planned job count, and its identities must agree
with the same run's verified provenance: duplicated
metadata is not accepted merely because its types are valid. `derived_files`
must name exactly the supported regenerable outputs, without duplicates or
arbitrary paths; those files are **not** hashed and may legitimately be absent
or edited. `run_root` is a recorded provenance string that is never resolved,
required to exist on this host or required to match this host's path syntax, so
a valid run stays readable after it is moved between directories or hosts.
Anything else is a `corrupt_evidence` error in strict loading, in explicit
partial loading and in report regeneration — raised **before** any derived
output is replaced, leaving the raw evidence, the status and the existing
derived outputs untouched. A missing record keeps its existing meaning: strict
loading reports an incomplete run and partial loading can inspect intact
progress without certifying completion. Validation needs no market data, no
custom import and no agreement between the historical run's implementation
identity and today's checkout.

A completed job's published bundle and its committed record are discoverable by
explicit partial inspection **before** the final run status is written, so
durable progress is visible at the moment it becomes durable.

**Handled publication failure and the point of no return.** If the initial
publication fails before a valid completion record exists, the coordinator
removes only this run's own generated `derived/summary.json` and
`derived/report.html` on a best-effort basis — never a recursive directory
removal — retains all raw evidence, reports any cleanup failure separately in the
recorded status, and keeps the original diagnostic. Once the completion record
has been atomically replaced the run is sealed: a later exception never
overwrites that sealed status, never deletes its published derived report and
never reclassifies the run. These are handled-error contracts, not promises about
`SIGKILL` or an unwritable filesystem.

**Failure, cancellation and process lifetime.** On the first observed
admission, job, source or publication error, or on a user interrupt, admission
and dispatch stop immediately and already published bundles are retained; no
further result is published once the run enters abort handling. Unstarted work
cancels and this run's workers are shut down within the bounded cleanup deadline
described under [Internal deadlines](#internal-deadlines): graceful cleanup is
attempted, then owned processes are terminated and, if necessary, killed, with
bounded joins and closed IPC handles. Unsubmitted
instruments remain `not_started`; a dispatched job without an accepted result
becomes `failed` with an explicit aborted reason **distinct** from the original
computation error. A worker initialization error before any dispatch is a
run-level failure with every instrument not started — no instrument is invented.
An abrupt child exit, a serialization failure, a lost job or a stopped result
transport is an actionable failed run, never an infinite wait or a silently
replaced job, and there is no automatic resubmission and no silent serial
fallback.

During teardown, pending transfers are consumed before waiting for a producer
that may be blocked flushing a large message; during an abort, received results
are discarded rather than published. A broken channel is abandoned and its
owners are bounded-joined instead of being drained indefinitely — "drain before
join" is not an unconditional obligation once a producer has died mid-message.
See the [Python multiprocessing programming
guidelines](https://docs.python.org/3.11/library/multiprocessing.html#programming-guidelines).

For an arbitrary coordinator termination only the smaller existing contract
holds: the OS releases its pack guard, no child reads or writes the pack, no
child publishes, and no completion marker exists unless publication had already
finished. Immediate orphan CPU cleanup and a freshly written terminal status
cannot be guaranteed after `SIGKILL`/`TerminateProcess`, and there is no parent
heartbeat, lease or watchdog service.

**Bounded evidence reuse.** During ordinary summary aggregation each needed raw
table is decoded at most once per instrument, reused across every declared group,
and released before the next instrument; the summary read count therefore does
not grow with the group count. The public observation API and the summary share
one expansion implementation, and no all-instrument or all-directional cache is
kept. Internal analysis masks and summary episodes use the reader's private
cached tables; public tables, evidence tables and eligible-anchor arrays remain
caller-owned copies. Public mutation cannot change later observations.

Declared metrics use contiguous batches with a default **64 MiB additional
retained-input budget**. Each instrument is decoded once per batch. Each metric
declaration owns its selected columns and index, including when one instrument
supplies the entire group. Callbacks still receive the whole group, in family
group/declaration order, with instrument order, column order and dtypes preserved.
This is not a total RSS bound: instrument tables, expanded observations, the
transient incoming part, Python overhead, arbitrary callback allocations and
exact summary samples are outside it.

The pure planner uses saved per-condition `events_by_variant` counts, falling
back to emissions `row_count`. An absent variant is zero only inside a valid
events mapping; absent/malformed parents and boolean counts are not zero hints.
Hints never skip observations or validate artifacts. Retained parts are owned
copies measured with `memory_usage(deep=True, index=True)`, multiplied by three
for parts, pooled input and copy headroom. If actual storage would exceed a
multi-group budget, the unfinished batch is discarded before any callback runs
and its groups are computed individually. Unknown/custom column widths and
oversized groups also use the single-group path. One oversized group may exceed
64 MiB because the existing callback contract requires all its rows. Executed
callbacks are never retried; there is no persistent cross-batch cache. With
multiple independent defects, which error is observed first is not guaranteed.

Exact summary quantiles still retain compact per-group sample arrays across
instruments: that is a separate memory cost from the one live instrument's
frames, and it is not covered by any per-job bound.

Both standalone reports put every table in a local horizontal scroll container.
Long prose, headings and code can wrap; table cells retain normal wrapping so
numbers remain legible. Resolved settings display an absent maximum stop width
as "disabled (not applied)". Normalized BYBIT rules display absent `ct_val` and
`ct_mult` as "not applicable", and an absent, unenforced minimum notional as
"not published by venue (not enforced)". Raw venue fields, snapshots, coverage
and missing diagnostics retain their literal unavailable disclosure. Rendered
1440px/390px automated browser verification was blocked by the unavailable browser
in the implementation session. The owner subsequently opened both reports and
confirmed correct appearance, closing manual visual acceptance. Exact viewport
measurements and per-control results were not separately recorded.

Pool interruptions while polling or waiting for the next result have no current
instrument, including after another job has completed. Preparation and publication
failures retain their known instrument. Tests inject handled interrupts at those
boundaries; they do not measure responsiveness inside native calculations.

### Workers and the bounded spawn pool

`--workers N` / `workers=N` accepts any positive integer and defaults to `1`.
Effective parallel capacity is `min(requested_workers, selected_instruments)`;
both counts are recorded in `provenance.json` under `execution`, together with
the start method, the coordinator PID, the worker PIDs and the thread settings.
The capacity is never silently reduced to a detected CPU count, and no arbitrary
backend cap is invented: on the supported platforms the chosen public
`multiprocessing` facilities impose no further documented worker-count limit,
and the only clamp is the selected instrument count.

`workers=1` calls the same top-level numerical job **directly**, with no child
process. `workers>1` uses an explicit **spawn** context on both hosts, including
when the selection reduces effective capacity to one. The global start method is
never changed. CLI help and ordinary imports start no job, spawn nothing, read
no pack and import no user module. Spawned children re-import the calling
module, so an agent script must stay importable with its work behind an
`if __name__ == "__main__"` guard;
`tools/pattern_lab/examples/run_example_study.py` shows that shape and takes its
own `--workers`.

One job owns one instrument and all of its requested timeframes, variants and
models. There are no nested pools, no per-case processes and no configurable
task types: transport bookkeeping uses an opaque job ID and a prepared payload,
while instrument selection, OHLC/timeframe semantics and evidence publication
stay in the coordinator. Explicit `Process` handles and two bounded queues are
used rather than a higher-level executor, because on the supported Python
version cancelling a future does not cancel a running call and returning from
`shutdown(wait=False)` is not process termination.

**Coordinator ownership and backpressure.** Request and metadata admission,
every collected metadata error and exactly one full-pack `inspect(verify=True)`
still happen before any output. One coordinator-owned pinned read session covers
every input read of one pack generation; each admitted instrument's consumed 5m
slice is read once and its timeframes are prepared in RAM with the shared M1
helper and unchanged fingerprints. With `W` the effective parallel capacity, at
most **W submitted, running or returned-but-not-published instrument jobs
combined** are retained, plus at most **one** instrument being prepared. A free
slot is filled only after ready results have been drained and published and
failures have been checked; nothing eagerly prepares the whole universe, maps
over it or accumulates finished results. A slot stays occupied from dispatch
through accepted publication or abort: its input transport buffers and its
returned result are parts of the same job, not separately free slots. The
coordinator drops its extra reference to a prepared payload once transport owns
it, but retained IPC buffers still belong to that slot, and serialization is not
claimed to keep only one physical copy. This supersedes the earlier prospective
`2*workers` payload wording; it is a job-count bound with a bounded constant IPC
factor, not a universal byte or RAM guarantee.

Admitted input identity is persisted before dispatch. Publication and every run
output write happen in the coordinator, once per completed instrument plus small
status updates and the final reports. Children never receive an open session, a
lock handle or a market-file path as a reading instruction, never call the pack
API and never publish; no temporary file is used for payload transport. The read
session is held while further pack reads are possible and is released before
final aggregation: in practice the coordinator keeps it through pool teardown
for simpler ownership, which is its actual documented lifetime. A spawned child
inherits no lock file descriptor, so it cannot extend the guard's lifetime after
the coordinator dies; no reader bypass or lock redesign is needed.

**Worker initialization and numerical threads.** Each worker explicitly calls
the idempotent `register_builtins()` and then initializes the declared extension
set, rather than relying on an unused import or a package import order to
populate the registry. **Every** declared module *and helper* file is checked
against the coordinator's frozen records — which travel with the declarations as
private worker settings, not as a second registry or manifest format — **before**
anything is imported or registered, and again after import. The declaration and
the frozen record must cover exactly the same files, so a helper the coordinator
never froze is as unusable as one that changed; a helper-only edit fails even
when the main module is untouched, an edit made during import is caught by the
recheck, and a child never substitutes its own freshly observed hashes for the
coordinator's generation. The required descriptors must then be present, and a
missing built-in or custom registration is a named initialization error. An
initialization failure is run-level: every instrument stays not started, no
instrument is invented, no job output is accepted and the pool is cleaned up
within its bounded deadline. Only serializable settings and numeric arrays cross
the boundary, reconstructed cases and descriptors are checked against the frozen
job semantics, and input arrays are marked read-only again after IPC
reconstruction — serialization does not preserve the flag. The same protection
is applied to direct execution: a feature or model may allocate its own working
arrays but never mutates the shared bars.

Numerical-library inner thread limits are pinned to one in workers. The startup
variables are set in the caller's environment **before** a child can import
NumPy or BLAS — an initializer running after those imports cannot reliably
retune an already loaded library — and the override is scoped to the whole pool
lifetime, including any lazy initial spawn, and restored in a `finally` clause
after teardown, including the absence of a variable. Arrow's own pools are
additionally set through `set_cpu_count`/`set_io_thread_count` in the child.
Requested settings and the values each child could actually read back are both
recorded, and they are distinguished: environment variables are **startup policy
evidence**, while BLAS runtime thread limits are not observable from Python here
and are not claimed to be measured. A default `pyarrow.cpu_count() == 1` on a
one-core host proves nothing by itself, which is why the check seeds the
caller's variables with non-1 values and verifies that every initialized child
still sees `1` while the caller regains its original mapping after success and
after failure. The embedding application's environment, global start method and
parent thread pools are not permanently changed; the temporary process-global
change is serialized inside this tool's startup helper, and concurrent
independent startups from unrelated threads are **not supported**. None of this
permits replacing a failed worker or retrying a job.

A worker ignores `SIGINT` before importing or executing any trusted extension,
so the coordinator owns handled Ctrl+C and no worker races it to publish an
interrupted status, and a worker's Python stdout is redirected to stderr before
extension import, so a printing extension cannot corrupt the machine-readable
CLI stdout. Neither is a sandbox against arbitrary native file-descriptor
writes.

**A stopped result transport is a run-level failure.** A daemon pump thread
moves results off the IPC channel, because a worker killed mid-message can leave
a truncated frame that no timeout can recover from once its length prefix has
been consumed. If that pump ever exits while the pool is still open — only
teardown may end it — no further result can arrive, so both the coordinator's
blocking wait and its nonblocking progress check report an actionable
`transport_failed` error with the underlying diagnostic instead of waiting out
the result deadline. If an owned worker is also known to have exited, both
receive paths prefer `worker_lost` and preserve any known orphaned-job attribution.
A transport-only failure names no instrument: already published bundles are kept,
no further result is accepted, dispatched work without an accepted result is
marked aborted, no completion is published and the existing bounded cleanup
runs. Normal teardown and the pump's own sentinel are not failures, and a
*blocked* pump is not an *exited* one: worker-loss detection and the outer
deadlines still cover that case. Nothing here drains a broken channel, restarts
the pump or a worker, or redesigns the IPC. Abandoning a pump that is stuck on a
truncated frame remains exceptional and is honestly incomplete: it does not
guarantee that every daemon thread and buffer is reclaimed inside a long-lived
embedding process.

#### Internal deadlines

These are failure detectors, not performance budgets or configuration, and none
of them is a per-instrument or total study duration limit.

| Bound | Value | What it measures |
| --- | --- | --- |
| Worker startup | 300 s | Waiting for every child to report itself initialized |
| Result wait | 3600 s | One `take()` call's own wait, measured from that call |
| Graceful cleanup | 10 s | The whole graceful stop before forceful steps begin |
| Terminate join | 2 s per worker | Waiting after `terminate()` before `kill()` |
| Kill join | 2 s per worker | Waiting after `kill()` |
| Pump join | 0.5 s | Waiting for the daemon pump before abandoning it |

An abort skips graceful waiting entirely and goes straight to the forceful
steps. The 10-second constant is therefore **not** an absolute bound on the
entire teardown: the bounded per-worker joins and the pump join follow it.

**Determinism.** For identical inputs, source and library versions on one host,
`workers=1` and `workers>1` produce identical canonical numerical evidence,
event and episode identities, resolved family, data-input identity,
implementation identity, counts and descriptive metrics, whatever the completion
order. Fingerprints are composed in frozen planned order, saved instruments are
consumed in stable order, and no completion-order-dependent floating-point
reduction exists. Execution provenance may differ: worker counts, PIDs, roots,
timestamps, timings and thread observations. The completion record's
`evidence_set_sha256` therefore **can** differ between a direct and a pooled run
of the same study, because it covers `provenance.json` too; Parquet byte
identity is not a substitute for decoded row and value equivalence.

### Agent extensions and source integrity

Extending Pattern Lab needs no core dispatch edit and no inheritance: ordinary
importable functions plus small frozen descriptors and explicit registration are
enough. `tools/pattern_lab/examples/custom_extension.py` is a complete working
example — a causal SMA feature, a `close_above_sma` hypothesis, an axis-free
custom model and a descriptive metric — and
`tools/pattern_lab/examples/run_example_study.py` runs it through the public API
with explicit paths. Tracked examples work in a fresh clone once the caller
supplies their own valid pack; they never download data and never assume an
ignored local artifact exists.

The caller names each trusted module, its explicit source root and its local
helper dependencies. There is no directory-wide discovery, no `eval`, no
pickle-based configuration, no silent built-in replacement and no runtime
monkeypatching. A declared module must expose `register(context)` and register
its own descriptors.

**Every descriptor a study actually uses must come from a declared, verified
source generation.** The used set is resolved explicitly — the requested
hypotheses, their transitive feature dependencies, the model instances and the
declared metrics — and each non-built-in member of it must be attributable to an
extension this request declares and verifies. A registration with no source, an
unknown source or a mismatched generation fails **before** the run directory is
created. A source generation is a digest, not a path, so two declarations of
byte-identical source are the same generation. Registry entries this study does
not use are not consulted, so an unrelated leftover registration cannot block a
built-in run.

**One source-integrity mechanism is used: digest verification, with inert
snapshots.** Declared module and helper files are hashed before import and
registration, verified again before each job, before that job's result is
accepted and around parent-side custom metric computation, and — in a spawned
child — against the coordinator's frozen generation both before and after the
child's own import, and any detected change fails the run. Copied source in
`spec/snapshots/` is provenance only and is never executed. Only registrations
whose recorded digests match a currently declared file are reused; a module this
interpreter imported by another path cannot have its source generation
established, so the error asks for a fresh interpreter. This checks cooperating
stable source files — it is **not** a sandbox against an adversarial filesystem
or hidden dependencies of trusted Python.

An already imported extension cannot switch roots in the same interpreter,
even with identical bytes. Start a fresh process for relocation. Candidate-bound
requests compare every declared main/helper file with frozen requirements before
any extension import or registration, including file, mapping and normalized
request routes. Required core checks and actual loaded-generation checks still
run at the later execution boundaries.

A metric declares the saved columns it requires, its value and unit. When a
group's observation view does not expose them the metric is recorded as
explicitly unavailable; nothing is guessed. Declared metric values are stored in
the immutable `metrics.json`, so normal report regeneration reuses them without
importing any saved module. Recomputing a custom metric requires supplying its
registration again. Missing future per-bar information may require a new explicit
study rather than fabricated data.

### The descriptive report

`derived/report.html` is a standalone light-theme page with no CDN and no network
dependency: escaped HTML tables plus a few lines of local JavaScript. It shows
the study question, exact dates and warmup, universe and roles, timeframes and
horizons, the signal/entry/exit convention, the occurrence policy and the costs,
and displays conspicuously:

> Descriptive event study — statistical validation is not implemented in M2.

It lists working offline **relative** links to the run's machine-readable
evidence — the frozen spec, the provenance, the status, the completion record,
its own `derived/summary.json` and each completed job's bundle — resolved from
`derived/report.html` with escaped paths. It states explicitly that authoritative
completion is a matching verified `completion.json` and that opening the page is
not a completion check.

It also discloses overlapping observations, unknown historical universe
membership, prior use of the reserve and the excluded slippage and funding.
Results are grouped by **resolved model case**, not by an assumed global
direction or horizon axis, and a custom model's own declared outcomes and units
are reported rather than fabricated fixed-model values. Each declared outcome
group shows events, episodes, valid outcomes, invalid counts by reason and ticker
coverage; returns show the arithmetic mean, median, 10th/25th/75th/90th empirical
percentiles (NumPy's linear convention) and the fraction strictly above zero,
with gross and net separate; MFE and MAE show the same location statistics. No
standard error, confidence interval, Sharpe, CAGR, WFE, compounded balance or
leveraged profit appears in this event model.

Primary pooling is event-weighted over the valid emitted-event observations.
Beside it the report shows the equal-ticker **mean of defined per-ticker means**
for the same outcome; averaged per-ticker quantiles are never called pooled
quantiles. Minimum support for descriptive inclusion is one valid event per group
and ticker, zero-support tickers and actual denominators are reported, and no
inferential adequacy is claimed. Zero-event and all-invalid groups stay visible
with null metrics rather than zero profit, and raw all-anchor observations are
never counted as signal events. The default order follows the declared family,
not performance, and the declared primary horizon's emphasis never hides the
other horizons or directions.

## Sequential ATR bracket probes (M4)

Request v2 supports the built-in `atr_bracket` version `1`, alone or beside
`fixed_horizon_path`. Request v1 refuses brackets. The tracked
[`example_study_bracket_30m.json`](configs/example_study_bracket_30m.json) uses the
existing protocol, two-green/rising-volume hypothesis and an explicit one-month
development interval. Run it with the ordinary `study` CLI or `run_study` API.
Every request form, including a caller-created normalized dataclass, goes through
the same admission. Another leverage cap or RR needs only settings; another
hypothesis or occurrence policy uses the existing hypothesis/extension API.

Defaults are `directions=["long","short"]`, `reward_risks=[1,2,3]`,
`atr_length=14`, `swing_lookback=2`, `atr_multiplier=2`,
`initial_capital=10000` USDT, `risk_pct=2`, `commission_pct_per_side=0.05`,
`max_leverage=8`, and `max_holding_days=4`. All become explicit in identity.
Directions are ordered long then short; RRs ascend and semantic duplicates fail.
The case label (for example `long_rr1.5`) identifies direction/RR; a changed cap
changes settings/identity without renaming that label. Unknown settings fail.
Trailing off, no maximum stop-width filter, no price rounding, rejection rather
than resizing, strict boundary closure, no slippage and no funding are fixed
versioned semantics in each case, not additional configurable keys.

Each `(instrument_id, timeframe_minutes, variant_id, model_instance_id, case_id)`
is an independent account. Long/short never reverse each other and cases never
share capital. `state_entry` uses actual emitted transitions; ending a trade does
not re-emit a persistent condition. Missing context stops new emissions while
existing positions continue to be managed against observed prices.

The local Pine ATR uses first-bar high minus low, an arithmetic seed of the first
`atr_length` true ranges, then `(previous*(length-1)+TR)/length`. It resets at each
gap; full declared pre-start warmup is consumed. Required prior grid slots are
`max(atr_length-1,swing_lookback-1)` (13 by default); gaps can still leave research
signals indicator-unavailable. Finite warmup does not eliminate recursive seed
effects. Swing extrema include the completed signal bar. Stops are swing low
minus ATR multiplier for long, swing high plus ATR multiplier for short; target
is signal close plus/minus RR times that close-to-stop distance.

Risk quantity is the generic reference's float-floor result based on current
realized balance. Its known decimal-boundary residual is preserved: risk cash
23, distance 10, step 0.1 produces 2.2, while exact-decimal flooring gives 2.3.
Integer lots are reconstructed and checked, not floored again. Huge
unrepresentable lot counts fail. OKX linear-USDT swaps require base-denominated
positive ctVal and finite ctMult=1; base step/minimum equal contract lot/minimum
times ctVal. Bybit uses its validated base-unit quantity directly. Minimum lots
use decimal metadata; optional minimum notional uses the actual fill open.
An unknown minimum notional stays unknown. Current snapshots are not historical
rule history. Unrounded prices and a provenance-only tick do not certify live
exchange order admissibility.

Entries fill at the next contiguous observation open with signal-close size and
levels unchanged. Both commissions use actual notionals. Entry leverage is
`abs(q*open)/(balance-proposed_entry_fee)`; equality to the cap is admitted,
strictly greater rejects without fee, occupancy or resizing. Nonpositive
denominator/nonfinite fill arithmetic has a separate undefined reason. This is
an entry-only cap, with no continuous margin or liquidation model. Planned 2%
risk is not a realized-loss ceiling after fees/gaps.

Execution uses the generic V2 reference ordering and re-entry suppression on the
selected observation OHLC (30m means 30m execution). Open nearer high takes
O-H-L-C; otherwise O-L-H-C, including ties. Entry-bar protection is active: a
gap through a level fills and exits at the same open, with zero gross PnL and two
fees. The configured `max_holding_days` (four by default) is the reference elapsed-time trigger, followed by a next-open
exit, not an exact 96-hour fill deadline. Strict final-close precedence reads no
future bar. The final study bar emits no event. At gaps, survivors close at the
last observed segment close, capital carries, indicators reset and pending orders
do not cross. This missing-data convention is not a claim of live foreknowledge.

Saved `sequential_attempts`, `sequential_trades` and `sequential_path` tables use
explicit Arrow schema version 1, including empty tables. The ordinary observation
view remains version 1; brackets have no per-anchor observation table.
`load_results(root).sequential_account(instrument_id, timeframe_minutes=30,
variant_id="two_green_every", model_instance_id="bracket", case_id="long_rr2")`
returns checked `attempts`, `trades`, and `path` DataFrames as a fresh-read
convenience. For repeated account lookups, open one `instrument_reader(id)`,
iterate `sequential_keys()`, and use that reader's `sequential_account(...)`
with the same four account selectors. It validates/groups once for the instrument
and returns caller-owned copies. `sequential_tables()` also returns copies;
caller mutations cannot poison subsequent checked account access. Call `release()`
to drop tables and indexes before proceeding to another instrument. A new reader
or public load freshly verifies evidence; there is no process-global cache. See
[`rank_bracket_accounts.py`](examples/rank_bracket_accounts.py) for agent-defined
sorting from public saved evidence, without execution-code edits.

Attempts preserve one terminal reason per event/case. Filled plus cap-rejected
attempts form the finite-cap denominator; undefined leverage is separate. Reports
show all accounts, disposition counts, both pre-cap and executed leverage maxima,
net-PnL wins/losses/breakeven, fees, planned R, holding duration, stop widths,
exit/ambiguity counts and distinct realized-balance/bar-close-MTM drawdowns.
Drawdowns include initial capital and may exceed 100%. Net R divides net PnL by
rounded quantity times original signal-close risk distance. Durations use the
entry open and exit-bar open for open/intrabar exits, or terminal bar close.
An intrabar instant is unknown; saved phase and bar interval remain explicit.
Profit factor uses net winning PnL / absolute net losing PnL; no losses yields
null with `no_losses`, or `no_wins_or_losses` when neither exists. This differs
from Merlin's zero-loss convention and changes no Merlin metrics. No-trade
accounts retain capital and zero PnL, with unavailable trade means/win rate.

Readers check full model/version/kind dispatch, physical types, membership,
coverage, links, chronology and money reconciliation (absolute tolerance 1e-8,
relative 1e-9). Resealing contradictory records does not make them valid; these
checks do not authenticate a coherent rewrite. Filled notional, proposed/actual
entry fee and guarded leverage use exact version-1 expressions and cap decisions;
only accumulated money and the other existing reconciliations use the tolerance.
Stage-specific nullable fields, positive sizing capital/minimum lots, signal-close
anchors, price/phase/reason and the floating expiry clock are checked from saved
facts. Indicator causes, intrabar highs/lows and ambiguity, independent flat-bar
closes, and relabels consistent with every saved fact cannot be reconstructed.
Rejected attempts lack an actual fill price: their saved arithmetic is checked,
not the authenticity of that omitted price. Reports regenerate from checked
saved evidence without pack, network, core or extension execution. Tables are
batched once per instrument through the existing bounded direct/spawn job path.
Only the built-in sequential descriptor is allowed; custom per-anchor models,
hypotheses and saved-result ranking remain supported.

The path is built and checked as typed columns. Per-account entry/exit and
occupancy indexes support a chronological balance sweep, avoiding per-bar or
per-attempt scans of all trades. Emissions are grouped once per timeframe/variant.
Validation is O(B+A+T log B) per account (expiry uses bounded search), with bounded
instrument memory. The coordinator always checks before publishing. The owned
built-in child no longer duplicates that check. Normal direct execution retains
three instrument validation passes (publication, prepublication load, summary);
report regeneration retains two (fresh load, summary). Separate public account
convenience calls each validate freshly; repeated loops should use one reader.

Raw schema-v1 `study_end` and `terminal` mean the last observed row/segment close,
even if final grid slots before the requested end are missing. They do not prove
complete tail coverage. Derived summaries and
`reader.sequential_coverage(timeframe_minutes=..., variant_id=...,
model_instance_id=..., case_id=...)` share one calculation returning
`requested_end_ms`, `last_observed_close_ms`, `tail_complete`, `missing_tail_slots`,
and `terminal_exits_before_requested_end`. A complete tail does not certify no
internal gaps. The report warns about early last-observed closures without
reclassifying them as internal gap exits or changing raw values/PnL. Older summaries
without coverage show unavailable; historical raw tables derive it offline.

Saved classification follows the evidence kind. A historical ordinary per-anchor
model named `atr_bracket` stays readable, including offline frozen candidates;
new runtime registrations still reserve that name for the owned built-in.
Strict reads and publication share table/family coverage checks. Sequential kind
requires the exact supported triple and three tables; custom per-anchor instances
require their own custom table. Version-1 normalization/cases and exact entry
expressions are saved-reader contracts; changes require explicit version handling.

Declared observation metrics cover only per-anchor groups in a mixed study;
sequential-only studies cannot declare those metrics. Bracket inference is
unsupported; M3 analysis may explicitly select fixed models in a mixed study.
Any sequential model prevents freezing the entire study into a candidate.
Old studies, analyses, candidates and receipts stay readable and their reports
regenerate offline. Changed pinned modules deliberately prevent old candidates
from executing under T07: rerun fixed-only development study and analysis under
one new generation, then freeze a new candidate. Do not mix old/new generations.

Bracket evaluation alone imports repository core lazily with scoped/restored
`src` path and cached-module origin checks. Registration, fixed-only studies,
hashing and offline reports do not import core or strategies. The existing
origin checks cover `core` modules, not every transitive top-level package (for
example a preloaded foreign `indicators`). This is not a general import sandbox.
Existing core
initialization imports storage/Optuna/WFA, chooses a database path and can create
an absent empty `src/storage/` directory; it opens no database here. Pattern Lab
calls no storage APIs. Bracket code attribution hashes an explicit list of
consumed reference/adapter/rule/evidence files by path; snapshot timestamps and
unused price tick stay provenance while normalized execution rules enter data
identity. No resume/reuse or new compiled mode is implemented.

## Reusable account Python API (T01A)

Accepted at `41b1f34` after the T01A-1 and T01A-2 follow-ups. The focused
account suites passed 135 tests on both Windows and Linux. The complete Windows
preservation gate (`tests/pattern_lab` and `tests/v2/test_v2_kernel_execution.py`)
passed 1882 tests with a symlink-capable token. Its one existing read-only-directory
environment skip is accepted and covered by the final Linux lock suite (15
passed, no skips). This acceptance covers the library API, not T01B integration.

`tools.pattern_lab.accounts` provides the separate schema
`pattern-lab.account.v1`. This is a library API for one independent ticker
account, with one balance and at most one position, including shared long/short
execution. It is **not registered in `run_study`, the CLI, saved readers or
reports**. The separate [account-study route](#native-account-studies-t01b) adds
disk evidence and reporting around this executor without another numerical loop.
Accepted `atr_bracket` v1 settings, identities, schemas and results are unchanged.

The public operations are `prepare_inputs`, `build_commands`, `execute_account`
and `validate_result`. The latter checks supplied evidence without executing a
second strategy or searching for the first possible exit. A runnable synthetic
example, using no market pack or ignored work files, is:

```powershell
python -m tools.pattern_lab.examples.account_synthetic
```

Use the repository-configured interpreter on Windows. The example exposes
`run()` returning an `AccountResult`; its module entry point prints only a small
JSON summary. It performs no file writes, downloads or worker creation.

### Preparation and providers

The caller prepares each timeframe independently from consumed **5m** OHLCV
using `data.prepare_series`. Bind it as
`PreparedInput(inputId, series, header)`, retaining the canonical header supplied
through `data.fingerprint_header`. All bindings share `warmup_start_ms`,
`start_ms`, and exclusive `end_ms`, aligned to every timeframe. Supply a target,
a tuple of source bindings and a tuple of `AccountFeatureRequest` objects:

```python
from tools.pattern_lab.accounts import (
    AccountFeatureRequest, HARecipe, AccountWindow, ExecutionPolicy,
    prepare_inputs, build_commands, candle_filter, execute_account,
)

requests = (
    AccountFeatureRequest("targetHA", "ha", "1", "target30m", {}, 64),
    AccountFeatureRequest("targetATR", "atr", "1", "target30m", {"length": 14}, 13),
    AccountFeatureRequest("F06", "candleDirection", "1", "btc4h",
                          {"candleType": "real", "confirmationBars": 2}, 28),
)
prepared = prepare_inputs(target30m, (btc4h,), requests)
commands = build_commands(
    prepared, HARecipe("targetHA", "realSwingAtr", entryRunLength=6,
                       atrRequestId="targetATR"),
    mode="fixedBracket", stopUpdates=False,
    entryFilter=candle_filter(prepared, "F06"),
)
policy = ExecutionPolicy("fixedBracket", "both", 3., False, 4.)
result = execute_account(prepared, commands, policy,
                         AccountWindow(startMs, endMs), normalizedRules)
```

Here `target30m`, `btc4h`, bounds and `normalizedRules` are caller-supplied;
the standalone example shows complete construction. `normalizedRules` is the
existing `bracket_rules.normalize_rules` output. F04 is another explicit source
request: BTC 2h, `candleType="ha"`, `confirmationBars=2`, `priorBars=28`.
F04/F06 illustrate reviewed mechanics, not recommended profitable filters.

HA and Pine ATR restart at each gap. HA initializes open from real `(O+C)/2`,
then averages previous HA open/close. Neutral colour breaks runs. HA entry is
exact `run == entryRunLength`; a run that passed that length before eligibility
does not re-emit. Signal-managed exit uses opposite colour with
`run >= exitRunLength`. Warmup is the referenced HA request's declared prior
bars, not a universal 64-bar rule. Stop providers are `haLast`, `haSwing2`, and
`realSwingAtr` (default two-bar real swing and ATR multiplier 2; explicitly
declare the ATR14 request). Dependencies must already exist on the target grid.
HA is computed independently from real complete bars at each timeframe.

`StateRows` / `align_states` implement latest-available state lookup. Observation
must precede or equal availability; availability is inclusive, validity end is
exclusive. There is no fallback from an unknown/expired latest row. Candle
states expire at the next **scheduled** close: a 04:00 four-hour state is unknown
at exactly 08:00 if that update is missing. Alignment retains chosen source
index/times and reason codes: 0 known, 1 before first availability, 2 unknown
source row, 3 expired. Known neutral is distinct from unknown.

Preparation owns copied, bytes-backed read-only arrays. Pickle/spawn restores
their read-only storage; caller aliases cannot change later windows. It retains
the native consumed-5m fingerprint rather than hashing aggregated OHLCV again.
Structural checks do not authenticate a caller-forged native fingerprint.
Local recursion sharing ends with preparation; there is no global cache.

### Commands, modes and chronology

Generic providers can construct `SideCommands` and `CommandBundle` directly.
Each side has separate entry, initial-stop, exit and proposed-stop arrays with
known masks. Decisions equal target bar close. Known NaN, infinity, wrong dtypes,
bad shapes and active disabled streams fail validation before execution.
`entryFilter` accepts exactly one `EntryFilter` or `None`, never a list. There
is no implicit permission stored in preparation. Permissions gate fresh pulses
at their decision close only, and never close a position.
Generic `EntryFilter` permission flags are meaningful only where `known` is
true; the executor rejects unknown states before checking permission. The
built-in `candle_filter` emits both flags false on unknown rows, preserving raw
aligned values and source evidence. Known neutral also has both flags false,
but remains distinct through its true `known` mask.

| Policy | fixedBracket | signalManaged |
| --- | --- | --- |
| direction | long / short / both | long / short / both |
| rewardRisk | finite positive | None |
| stopUpdates | False | False / True |
| explicit exits | inactive | next real open |
| maxHoldingDays | explicitly positive or None | explicitly None |
| protection | fixed stop and target | initial or tightening stop, no target |

Defaults: capital 10000, risk 2%, commission 0.05% per side, entry leverage cap 8.
`maxHoldingDays` has no implicit default: `None` disables expiry; 4 preserves
the native trigger and its 96.5-hour exit on continuous 30m bars.

Sizing uses realized balance at decision and native V2 float-floor/lot recovery.
Next-open admission checks minimum notional and leverage using actual open and
entry fee. Cap equality passes; rejected orders consume their pulse, pay no fee
and create no occupancy. No resizing, price rounding, funding, slippage,
liquidation or capital replenishment is modeled.

Carried bracket expiry precedes opening protection. Signal-managed opening stop
precedes a pending explicit exit; simultaneous trigger facts are retained and
only one exit fee is charged. Entry-bar protection is active. Intrabar fills
use real OHLC and native O-H-L-C when open is strictly nearer high, otherwise
O-L-H-C including ties. Stop/target touching is inclusive. Surviving positions
close at the last observed segment/window close. The last in-window observation
always has `terminal` precedence over `gapBoundary`, including missing tails.
This retrospective strict-boundary convention does not claim live foresight.

Stop proposals apply at the next open and only tighten; crossing the current
close is allowed. Unavailable, nonpositive, equal and looser proposals have
distinct trace statuses. Entry bars and neutral bars can propose updates.
Original risk, quantity and target never change. Signals while occupied or on
an exit bar are consumed; there is no same-bar reversal or deferred pulse.

Admission disposition order is disabled side, unknown/blocked filter, conflict
between both remaining eligible sides, no next contiguous in-window bar,
occupied/exit-bar suppression, then stop/risk/capital/target/sizing and actual
open admission. Conflicting eligible sides both reject. This differs deliberately
from legacy long-first priority. Other deliberate differences are positive
stop/target requirements, explicit null expiry, and the new camelCase reason
vocabulary (`stopUnavailable` maps to legacy `indicator_unavailable` on compatible
fixtures). Legacy parity excludes conflicting eligible pulses and nonpositive
levels accepted by the legacy route.

### Windows, identities and evidence

Windows are `[startMs,endMs)` on the target grid within the header's research
interval. Each execution restarts flat at initial capital, retaining feature
history but importing no pending pre-window event or position. Features and
commands are reusable across windows without recalculation. A missing first or
last slot never expands the window. Empty subwindows return initial capital,
`noObservedBars` and an empty path; native preparation still rejects a whole span
with no complete research bar.

Preparation identity includes sorted native fingerprints/headers, aliases,
feature requests, seed origin and preparation/alignment versions. Command
identity adds provider parameters/versions, mode, update setting, explicit filter
identity/null, and a versioned digest of actual named command/permission arrays.
Arrays hash in sorted-name order, canonical little-endian C bytes, canonical
unknown NaNs, preserving signed zero. Digests are constructor-computed, not
caller-supplied. Account identity adds the complete policy/window and normalized
rule semantics. Paths, worker counts and snapshot provenance are not economic
IDs. `ExecutionRules` has no snapshot provenance field; the coordinator retains
the original rule snapshot separately. Changed future bytes change whole-span
identities even when earlier decisions are unchanged.

`AccountResult` holds schema/identities, typed policy/window/rules and coverage,
final balance, the shared immutable command bundle (including masks/provenance),
and Arrow tables with explicit schemas in `accounts/evidence.py`: `attempts`,
`trades`, `proposals`, `exitCommands`, `path`. Nullability is explicit. Exit traces
include known false and unknown decisions on surviving position closes;
`unknownExitDecisions` records their unknown count explicitly. Paths
retain float64 balances/equity, real closes, position and stop state, segment and
window-end flags. Initial capital is separate; no missing path row represents
zero equity. MTM adds unrealized gross PnL without an unpaid closing fee.
Intrabar holding time uses bar open; close-boundary exits use bar close.

`execute_account` calls `validate_result` before returning. Validation checks
identities, chronology/links, original sizing/admission, exact single-event
expressions, stop activation, permissions/occupancy, real-price fill plausibility,
coverage and full cashflow/path reconciliation. Accumulated money uses symmetric
`math.isclose(rel_tol=1e-9, abs_tol=1e-8)`, with finite values required.
The independent forward-search oracle is test-only. This is consistency checking,
not authentication of a coherent rewrite or a proof of tradability.

The numerical library starts no pools. One explicit Windows spawn child is
covered along with pickle, failed array mutation and same-host equality. The
account-study coordinator owns integrated workers, disk codecs, metrics and
reports; local research remains capped at six workers. No universal cross-host
bitwise parity or bracket inference/candidate support is added here.

## Native account studies (T01B)

`tools.pattern_lab.account_study` adds a separate native request, coordinator,
reader and offline report around the accepted account API. It never enters
legacy `run_study`, inference or frozen-candidate routes. The existing numerical
executor and validator are unchanged. The only existing runtime extensions are
CLI routing and a typed account-job branch in the existing bounded spawn pool.
The pool's default legacy dispatch and extension-generation checks remain.
Changing the worker module changes implementation attribution for new legacy
runs; the required/context candidate modules and candidate policy remain
byte-identical, preserving existing candidate generations.

```python
from tools.pattern_lab.account_study import (
    normalize_request, run_account_study, load_account_study,
    verify_account_study, rebuild_account_report,
    export_account_bundle, import_account_bundle,
)
reader = run_account_study(request, data_root=pack, output_root=new_run,
                           workers=6, retention_profile="standard")
record = reader.account(reader.accountKeys[0])
result, target_view = record.result, record.prepared
summary = reader.summary
verification = verify_account_study(new_run)
rebuild_account_report(new_run, output_root=new_report)
export_account_bundle(new_run, zip_path=new_zip)
relocated = import_account_bundle(new_zip, output_root=new_import)
```

`normalize_request` accepts a mapping, JSON path or immutable
`AccountStudyRequest`; all forms pass the same validation. Its `document`
property returns a fresh mapping. `run_account_study` returns an `AccountStudy`
reader with `root`, `study`, `status`, `accountKeys`, `key_for(instrumentId,
allocationId, windowId)`, `account(key)` and `summary`. Each account access
decodes independent immutable arrays/tables; no mutable reader cache is exposed.
Every output must be a new directory and must not overlap its input. Rebuilds
write a separate derived directory and never alter the original seal.

```powershell
python -m tools.pattern_lab account-study --request request.json --data-root PACK --output-root NEW_RUN --workers 6
python -m tools.pattern_lab account-report --run-root RUN --output-root NEW_REPORT
python -m tools.pattern_lab.examples.account_study_synthetic --output-root NEW_EXTERNAL_ROOT --workers 6
```

Use the required interpreter and external temporary storage from `tests/README.md`.
The last command creates only a small deterministic synthetic pack, request,
36 accounts, checked standard bundle and report. Six gapped synthetic targets
use a fixed synthetic BTC four-hour candle filter, with trade-bearing bracket
and ATR-based trailing allocations across overlapping windows. It downloads nothing. The
example's `build_inputs(packRoot)` returns the complete illustrative request.

### Request and admission

Schema is `pattern-lab.account-study-request.v1`, with closed camelCase keys:
`studyId`, `protocol`, `preparationStartUtc`, `instruments`, `sources`, `windows`,
`allocations`, and optional descriptive `notes`. The embedded existing protocol
keeps its snake_case fields; it may be an explicit document or file path
(relative to the request JSON). Targets are explicit, unique and canonically
sorted. Windows have `windowId`, `startUtc`, `endUtc` and must be within protocol
development; the entire consumed envelope must avoid reserve and respect the
warmup floor. No later bars, automatic shifted windows or downloads are added.

An allocation declares `allocationId`, `timeframeMinutes`, native
`AccountFeatureRequest` records in `features`, `provider`, explicit `entryFilter`
or null, and native `ExecutionPolicy` fields in `policy`. Defaults are expanded;
`maxHoldingDays` remains required, including explicit null. The first provider
is `{providerId:"haRun", version:"1", recipe:{haRequestId:..., ...}}`, using
native `HARecipe`. All three native stop providers and both account modes are
reachable. `atrRequestId` must be null unless `stopProvider` is `realSwingAtr`;
an unused ATR dependency is rejected before pack access or output creation.
A filter is `{providerId:"candleDirection", version:"1",
requestId:...}`. Stacked filters and unknown versions are rejected.

`target` is the per-job input alias. Each source has `inputId`, `instrumentId`,
`timeframeMinutes`; `instrumentId:"target"` means the current job's ticker at
that source timeframe. Explicit fixed sources may be factor-only. Targets must
be trading/research-only admissible and have supported instrument rules.
Coverage, closure, blockers, integrity and rules fail admission without dropping
targets. Unused or equivalent duplicate source bindings are rejected. Each
allocation includes only its referenced sources/features in preparation.

The common preparation header starts research at the earliest window start and
ends at the latest window end. Exact input/feature sets and commands are reused
inside each target job. Each window starts flat at its declared initial capital.
Declared warmup checks feature `priorBars`, ATR length, candle confirmations,
entry/exit runs and stop windows before output or pack access. The source check
uses its last *completed* bar at the first target decision, not elapsed source
slots. Internal gaps remain valid and reset native features; per-enabled-side
unknown-entry, unknown-initial-stop and union counts disclose actual readiness
over observed in-window bars, including the final bar, independent of attempts.

Only the coordinator reads/publishes. Raw 5m rows are reused across timeframes;
common fixed sources are read once per consumed span. Children receive RAM-only
typed jobs. At most the effective worker count of instrument payloads is in
flight. Requested/effective workers and thread observations are operational
status, never financial parameters. There is no retry, restart or silent CPU cap.
Failures retain phase/job diagnostics and partial artifacts without completion.
`allow_partial=True` returns diagnostic metadata only, with no account/aggregate
success claim. Default readers reject incomplete runs.

### Retained formats and verification levels

New account studies use formatVersion 3 with the existing semantic root schema.
Explicit supported pairs are v1/1 and v2/2 (retained account directories), and
v1/3 and v2/3 (per-ticker containers), where v1/v2 abbreviate
`pattern-lab.account-study.v1`/`pattern-lab.account-study.v2`. Study and completion
must agree; missing index/container files never select an older layout. Record schema:
`pattern-lab.account-record.v1`. Separate specification, data-input and
implementation identities retain native preparation/command/account IDs.
Paths, workers, clocks and implementation byte digests never enter those native
economic IDs. Exact source digests and library versions are implementation
attribution; physical pack/rule snapshots remain separate provenance.

Format 3 seals `account-index.json` with schema
`pattern-lab.account-container-index.v1` and sorted `containers` records:
`instrumentId`, `path`, sorted unique `accountKeys`. Each path is
`accounts/<semantic_digest(["account-container.1", instrumentId])>.zip`.
Each STORED ZIP contains exactly `accounts/<key>/account.json` and
`attempts.parquet`, `trades.parquet`, `proposals.parquet`, `exitCommands.parquet`,
`path.parquet` per key, ordered by key then filename. Timestamps/platform fields
are fixed, ZIP64 is supported, and there are no directory entries or inner
manifest. Shared grids, commands, debug and auxiliary evidence retain their
existing layouts and deduplication.

The coordinator streams each existing worker batch directly into a temporary
ZIP, closes it, checks exact round trips, then renames it only to an absent
final destination. The index is written once after all tickers succeed.
Completion remains last. Failed writes never publish their temporary ZIP.
No whole-container buffer, per-account staging tree, new worker pool or resume
mechanism is involved; publication does not promise power-loss durability.

Readers do not extract inner members. Each reader/pass retains bounded immutable
central-directory metadata for interleaved ticker access, without retaining
payloads or open handles. Local headers, non-overlapping extents, ZIP64 sizes and
full member CRCs are checked. Parquet reads use one bounded member buffer; returned
tables/arrays own their data. Standalone root/key calls, including each funded job,
re-read study/completion metadata and, for format 3, the index and relevant ticker
directory. All capital variants within that job reuse the decoded account.
Reader-scoped reuse does not provide a shared cross-job parent metadata cache.
Physical SHA-256 sealing and exact logical member admission are separate.
JSON envelopes, index and account JSON are limited to 16 MiB. The 100,000 logical
member ceiling expands the ZIP members and excludes the new index; a planned
six-member-per-account lower bound is checked before execution. Legitimate binary
tables have no new arbitrary small size cap.

Outer exports store inner ZIPs without recompression; imports preserve their
bytes. Old directories and seals remain readable and are never converted.
The private strict-bool `_legacy_directory` runner keyword exists only for
runtime compatibility tests and storage measurements; it is not a request/CLI
option. The public default and examples always produce format 3. Selection
requests still pin exact parent identities and completion SHA-256. Rebinding a
new physical parent changes selection specification and data-input identities;
native preparation, command and account economics remain unchanged.

Standard retains exact float64 target OHLCV (including quote volume), timestamps,
research/segment masks and coverage once per distinct grid; complete commands
once per identity; and every account's five native result tables, parameters,
coverage, final balance and unknown-exit count. NPZ arrays use no pickle;
Parquet tables use lossless Zstandard compression. Path timestamp/close columns
are reconstructed exactly from the retained grid and bar indices. There is no
float32 money, rounded path or monthly-only substitute. Every original input
header/fingerprint, feature request and seed/version rule is retained to
recompute preparation identity even when source arrays are absent.

Saved attempts add `filterPresent`. Without a filter, source facts are null and
both `filterKnown`/`filterAllowed` are true. The reversible adapter restores the
native `sourceIndex=-1`, `sourceReason=0` sentinels on decoding. With a filter,
all native source facts and unknown-first permissions remain authoritative.

Debug additionally retains source grids and feature/aligned-state arrays for
built-in command regeneration. Standard reconstructs a target-only preparation
view, not a full prepared feature/source object. Its identities establish saved
binding consistency, not authentication of missing original 5m rows or arbitrary
provider signals. Arbitrary caller-built commands round-trip through the private
record codec; no artifact names executable providers or imports code.

Strict loading checks the exact completion/member set, hashes/sizes, schemas,
IDs, roster, shapes, nullability, chronology/links and flat-cash gap invariant.
It is not a second financial-state sweep. `verify_account_study` explicitly
calls the unchanged T01A validator for every reconstructed account. Publication
already has mandatory execution validation and additionally checks codec equality;
ordinary loads, rebuilds and ZIP operations do not silently rerun full validation.
Neither level authenticates a coherently forged bundle or searches for first exits.

`completion.json` is the sole non-self-hashed sealing envelope. It lists every
other run file, including original derived tables/HTML and final `status.json`.
Completion is published last. Missing, extra, duplicate or changed members fail.
Later verification receipts belong outside the sealed run. ZIP import/export
uses the same member set and directory verifier, canonical portable paths,
collision/type/CRC/size/hash checks, bounded extraction and fresh staging; no
`extractall`, code execution or automatic remote deployment is involved.

### Metrics, synchronized gaps and report

Newly derived summaries use `pattern-lab.account-metrics.v2`; sealed v1 summaries
remain readable as stored. Money is USDT, durations are
milliseconds and returns are percentages. Net return uses initial capital;
full-path MTM DD includes initial capital as the first peak and every bar-close
equity point, without clipping at 100%. This differs from Merlin's realized DD.
No main-return annualization, Sharpe, significance or automatic ranking verdict
is added. Trade wins/losses/PF use net trade PnL; PF without losses and win rate
without trades are null with explicit status/counts. Forced gap/terminal exits
and PnL remain separate from ordinary exit-reason counts.

`timeInMarketPct` uses native holding milliseconds/requested duration; intrabar
exits use the open clock. `occupiedBarSharePct` counts the union of touched
observed bars, including same-open entry/exit, excluding later opening-exit bars.
Return per exposure-day is descriptive and null at zero exposure. Aggregates
use mean account exposure-days, not total exposure across the roster.

Aggregates use the complete canonical roster, matching allocation/window/grid
and equal starting capital. Equity is summed on the expected grid before DD.
Missing slots carry only demonstrably flat cash after a gap/terminal closure or
initial cash before the first observation; never prices/open-position marks.
Synthetic slots are marked market-unobserved. A wholly unobserved account makes
its full-roster aggregate unavailable rather than silently shrinking the roster.

UTC monthly rows are `continuousContribution`: opening/closing equity, PnL,
PnL/initial-capital contribution and PnL/positive-opening-equity return. A close
at midnight closes the preceding month. Partial edge months and stale/nonexact
boundaries are disclosed. Contributions reconcile to total PnL; monthly returns
are not added. Unobserved months have null returns and are excluded from breadth;
aggregate full-month breadth requires all planned accounts to have observations.
Legacy `fullMonths` counts all-account-observed months; `partialMonths` counts
incomplete account coverage, not calendar clipping. These values remain unchanged.
These are not T03 monthly restarts.

Concentration divides top-five positive ticker PnL or largest positive monthly
PnL by aggregate net PnL only when positive; ratios may exceed 100%. Passive
long price change and its negative fixed-quantity short reference use first
real open/last real close, with boundaries/coverage. They exclude fees, funding,
liquidation and sizing and are not matched controls or fake strategy trades.

One offline light-theme report embeds only summaries/monthly points, safely
escaped. Curves start at zero and use actual calendar endpoints. Window selection
never mixes equity windows; explicitly selected allocations can be compared.
Only otherwise identical bracket allocations receive RR grouping labels.
Numeric sort is descending first, nulls last, with canonical ticker ties;
selection, dropdown and clamped arrows follow the displayed order. Unrelated
controls keep their keys. Node state tests do not claim browser/focus coverage;
appearance remains owner review. Same-host rebuilds are deterministic for
`derived/summary.json` and `derived/report.html`; cross-host exactness must be
checked on the specific fixture, not assumed.

Native-account summaries use Python's floating-point `sum()` for some aggregates.
Different Python versions can therefore rebuild slightly different `fees` or
`grossPnl` values from identical saved evidence. For a code-preservation check,
compare baseline and current code exactly on the same interpreter/libraries and
record cross-host differences separately. This does not relax saved identities,
source attribution or repeated same-host report equality.

### Descriptive account robustness (T02)

The normal study publication and `account-report` rebuild now add six descriptive
views: all declared windows and exact overlaps, monthly strategy matrix, monthly
passive price context, positive ticker/month removal, long/short attribution,
and an explicitly selected allocation pair in the local window. No account is
re-executed. No p-values, confidence intervals, combined stability score,
parameter search, automatic winner or validated-edge label is produced.

New summary fields use camelCase:

- Top-level `robustness.windows` has `windowId`, `startMs`, `endMs`, `durationMs`,
  sorted by start/end/ID. `robustness.overlaps` has `windowA`, `windowB`, `sharedMs`,
  `sharedPctOfA`, `sharedPctOfB`. Shared duration is the positive intersection
  of half-open intervals; each percentage uses that window's duration. Overlap
  is not independent replication. Legacy arrays/selectors keep their old order.
- Each account's `robustness.sides` has long/short `trades`, `grossPnl`, `fees`,
  `netPnl`, `holdingMs`, `contributionPct`, `timeInMarketPct`, and `status`.
  Fees include entry and exit; closed trades retain their actual side, including
  forced exits. Zero-trade sides remain present. Capital contribution uses the
  original capital. This is attribution within the executed account, not a
  separately executed side strategy or side drawdown.
- Account `robustness.passiveMonths` records each clipped `month`, `startMs`,
  `endMs`, `partialEdgeMonth`, `returnPct`, `direction`, status/reason,
  `expectedBars`, `observedBars`, `interiorGap`, `openingExact`, `closingExact`.
  It requires an observed real open exactly at the left boundary and real close
  exactly at the right. Missing/nonaligned endpoints return null with a reason;
  no observations are borrowed. Interior gaps remain disclosed but do not
  invalidate an endpoint price change. This is a resetting monthly long-price
  reference, excluding fees/funding/liquidation/sizing, not alpha or a matched
  execution benchmark. It is distinct from continuous-window passive metrics.
- Aggregate `robustness.passiveMonths` averages the whole equal-weight declared
  roster only when all endpoints exist; otherwise return/direction are null.
  `usableAccounts`, `plannedAccounts`, `unavailableInstruments`, expected/observed
  counts and interior gaps disclose why. Strategy months retain independent
  availability. A missing market reference never erases strategy evidence.
- Aggregate `robustness.sides` sums side facts; time in market divides summed
  holding time by account count times window duration. The two sides reconcile
  to existing totals. Unavailable aggregate side metrics remain null.
- Aggregate `robustness.partialEdgeMonths` counts declared calendar clipping,
  including unavailable windows. `incompleteAccountMonths` preserves the legacy
  incomplete-account coverage meaning. `observedMonths`, `totalMonths`,
  `nonExactBoundaryMonths` and `coverageStatus` keep these concepts distinct;
  unavailable coverage counts are null. Each existing aggregate monthly row adds
  `pairEligible`: finite available return AND all accounts observed AND exact
  opening and closing boundaries. Matching calendar edge months can be eligible.
- Aggregate `robustness.removals` has `tickerExTop` (requested 1/5 positive
  contributors), `tickerProfitErasure`, `monthExBest`, `monthProfitErasure` and
  explicit statuses/counts/IDs/denominators. Rankings descend by positive net
  contribution, with ID/month ties canonical. New sums use stable summation;
  existing aggregate net PnL P stays the authoritative total. Ticker ex-top return
  is `100*(P-removedPnl)/((N-removedCount)*C)`. No remaining account means null
  `emptyRemainingRoster`. No losers are removed to reach a requested count.
  For positive P, profit erasure uses the smallest positive prefix leaving a
  nonpositive remainder and at least one account; otherwise
  `noNonemptySubsetErasesProfit`. Nonpositive P gives `originalNetNonpositive`
  and null erasure count. This is an ex-post subset, not a selection strategy.
  Month removal divides remaining accounting net by original capital. It can
  remove all months, marked `allRemoved`; no positive month means zero removed.
  Both month diagnostics are "Accounting removal; no account re-execution" and
  retain original sizing, entries, fees and subsequent PnL. Calendar/coverage
  flags and totals remain visible. There is no trade-removal variant.

The global overview and monthly matrix use their own allocation selector and
retain all windows when the old local window control changes. The local controls
apply to existing views, removals and sides. Baseline/Candidate start unselected;
identical choices, unavailable aggregates or unequal per-account capital are
incompatible. The pair shows candidate minus baseline: return/DD/time-in-market
percentage points, net USDT, trades, per-ticker returns and per-month differences.
Different settings are disclosed, not treated as a controlled filter experiment.
Monthly breadth intersects Python `pairEligible` and identical intervals, with
explicit exclusions and separate calendar-edge/gap flags. Ticker/month breadth
is descriptive, not an inferential sample size. Null is never a tie; monthly
percentage differences are never added to derive the aggregate difference.

For finite a/b, Python and JS use
`abs(a-b) <= max(1e-9*max(abs(a),abs(b)),1e-8)`. A paired tie compares the original
candidate and baseline returns, not their difference to zero. Passive direction
is flat iff close(return,0). Removal stops at a remainder <=0 or close(remainder,0).
Calculations are unrounded; displayed rounding does not determine classification.

Top-level `derivation` records `metricSchema`, sorted `sources` hashes for every
`.py`/`.js` directly in `account_study/`, `inputStudy` (original schema/identities),
`python` and `libraries` (numpy/pandas/pyarrow/numba). It includes no timestamps,
absolute paths or hostnames. New logic stays in this directory and is included
in automatic implementation attribution without editing legacy digest lists.
Same-source/environment rebuilds are byte-identical. Cross-host source/version
metadata may differ; numerical comparisons use the stated tolerances, while
same-artifact identities and original member hashes remain exact.

Old v1 summaries and archived HTML are read as stored. Strict loading, full
validation, import/export and seals are unchanged. Rebuild writes v2 summary/HTML
in a fresh separate directory; it never reseals or adds members to an old run.
Only compact summaries/monthly points are embedded. No all-pairs archive, market
pack access, network dependency or additional execution is needed. Owner visual
review is separate from Node pure-function checks; no browser/focus claim is made.

## Matched comparisons and calibrated inference

M3a analyses a **completed** M2 study offline. It measures the difference
between signal outcomes and comparable control outcomes, quantifies that
difference's uncertainty, and reports the declared multiple-testing family. It
runs no new backtest, generates no equity and certifies no profitable strategy.
Every T05 analysis, including a rerun, is an **exploratory development
analysis**: the family is frozen for one execution, which is not historical
preregistration.

```bash
python -m tools.pattern_lab analyze --run-root COMPLETED_STUDY \
    --spec ANALYSIS.json --output-root NEW_ANALYSIS
python -m tools.pattern_lab analysis-report --analysis-root ANALYSIS
```

```python
from tools.pattern_lab import analysis

result = analysis.run_analysis(
    request="analysis.json", run_root="completed-study", output_root="new-analysis"
)
saved = analysis.load_analysis("new-analysis")
saved.comparisons()   # estimates, intervals, p-values and availability reasons
saved.strata()        # every stratum, including zero-event and excluded ones
saved.daily()         # the daily counts and sums that reproduce the estimator
analysis.regenerate_report("new-analysis")
```

These helpers execute no hypothesis module, no saved Python snapshot and no
metric plugin. Report regeneration needs **only** the sealed analysis artifact:
not the original study, not its market pack and not any saved source. That
deliberately differs from M2's `report`, which recomputes its summary from raw
evidence; `analysis-report` only renders the sealed analysis summary.

### The analysis request

Strict JSON with mandatory integer `schema_version`: **2** for new monthly
analyses, **1** for explicit legacy bootstrap compatibility. Accepted as a file path or as a mapping
through one normalization path. There is no trusted normalized-object bypass: an
already normalized request is rendered back into this schema and revalidated.
These are new-execution checks. Reading a sealed artifact instead validates its
recorded version's saved request format, as described below.

```json
{
  "schema_version": 2,
  "analysis_name": "Two green candles: matched comparisons",
  "model_instances": ["fixed_horizon"],
  "pairwise": [
    {
      "id": "volume_filter",
      "target_variant": "two_green_volume",
      "control_variant": "two_green_plain"
    }
  ],
  "notes": null
}
```

| Key | Contract |
| --- | --- |
| `schema_version` | Exactly integer `1` or `2`; checked before version-specific keys |
| `analysis_name` | Nonblank label, outside semantic identity |
| `model_instances` | Nonempty, unique model-instance IDs of the source study |
| `pairwise` | Optional explicit comparisons; defaults to an empty list |
| `resamples` | v1 only: integer `B` in `[1999, 99999]`; unsupported in v2 |
| `seed` | v1 only: integer in `[0, 2**32-1]`; unsupported in v2 |
| `notes` | Free-form text or null, outside semantic identity |

Unknown keys, duplicate JSON keys, duplicate IDs, duplicate semantic pairs,
self-comparisons, non-finite values and unknown references are all rejected, and
every error names its field. Pairwise IDs may not use the reserved
`baseline__` prefix. For v1, cost scales linearly in `resamples` and family size;
batching bounds intermediate RAM, not total computational work.

Version 1 **fixes** the method: `calendar_score_cbb_v1`, matching
`instrument_utc_month_v1`, block length **7 days**, two-sided alpha **0.05**,
pointwise confidence level **0.95** and the support rules below. These resolved
values are recorded in the frozen family and in the analysis identity even
though they are not request switches. Version 2 fixes
`monthly_cluster_jackknife_v1` with the same matching, family and nominal levels.
It has no seed, resample count or block-length switch: these keys are rejected,
including null values. Unknown versions and Boolean versions are rejected;
normalized objects are revalidated, including contradictory v2 bootstrap fields.

**Explicit legacy recipe:** read the tracked v2 example as a mapping, set
`schema_version=1`, add `resamples=9999` and `seed=20260920`, and pass it to
`analysis.run_analysis`. Existing v1 JSON remains valid without migration.
`ANALYSIS_REQUEST_SCHEMA_VERSION`, `ANALYSIS_SCHEMA_VERSION` and `METHOD_ID`
remain legacy aliases. Use `CURRENT_REQUEST_SCHEMA_VERSION=2`,
`CURRENT_ANALYSIS_SCHEMA_VERSION=2`, `SUPPORTED_REQUEST_VERSIONS=(1, 2)`,
`SUPPORTED_ANALYSIS_SCHEMA_VERSIONS=(1, 2)` and `V2_METHOD_ID` for current contracts.

### Admission

Before any output directory exists:

- The source run is loaded **strictly** through the existing reader. A partial
  run, a missing or invalid completion record, inconsistent counts or identities
  and corrupt evidence are errors. A caller-supplied results object does not
  bypass this check: `run_root` must be a path.
- Every selected model must be the built-in fixed-horizon contract: the exact
  triple `model_id="fixed_horizon_path"`, `model_version="1"` and
  `evidence_kind="fixed_horizon_path_v1"`, plus evidence view version `1`, and
  its saved settings and resolved cases must agree with the built-in validator
  and resolver. **Evidence kind alone is insufficient** — an extension may
  legally declare the same kind — and no source extension is imported to decide
  it. A selected custom model is rejected clearly; return and holding semantics
  are never guessed from column names. Unselected custom models may remain in
  the source run.
- The saved study bounds are rechecked against the study's own saved development
  protocol. M3a introduces no reserved-period bypass.
- The output root must be new, must not contain or sit inside the source run,
  and must not overlap the recorded pack root. Paths are compared resolved,
  including symlinks.

All source instruments, observation timeframes and cases of the selected models
participate. There is **no** result-driven ticker, horizon or direction filter in
this interface.

Once admitted, the normalized request, the source binding, the resolved family
and an initial status are written **before** any outcome aggregation. Those four
writes are the `freeze` phase and sit **inside** the protected region, so a
failure or interrupt in any of them records the same honest terminal status,
phase and analysis root as a later failure. Output-root admission and creation
stay **outside** it: an admission failure keeps its own cause and never reaches
status writing with a root this operation does not own.

### The declared family

A nonsignal baseline comparison is generated for **every** saved hypothesis
variant, with the ID `baseline__<source_variant_id>`, followed by the explicitly
declared pairwise comparisons. All of them are then expanded across the selected
model instances, timeframes and cases. The canonical order and the stable
semantic IDs depend only on the semantics, never on the request's list order, on
filesystem traversal or on worker order; labels are preserved separately and
identifiers are never truncated.

| Comparison | Target E | Control C |
| --- | --- | --- |
| Nonsignal baseline | That variant's saved emitted events with a valid return outcome | Anchors with a known-valid **false** condition for that variant and a valid return outcome |
| Explicit pairwise | The target variant's saved emissions | The control variant's saved emissions, on the **common** availability of both conditions |

For `state_entry`, a known-true nonemitting anchor belongs to **neither** group,
and unknown history or an unknown condition is never a false control. Overlap
between E and C is allowed, counted and reported: an inclusive two-green parent
genuinely contains some target events, the two means are not independent, and
the overlap is neither removed nor pretended away. Valid overlap and empty
support are both accepted rather than rejected.

This delivery implements **inclusive parent** comparisons; there is no
additional disjoint-complement mode. A report calls a comparison an inclusive
parent only where that relationship actually holds in the retained strata, and
logical implication is never inferred from a variant name.

### Masks, time ownership and one checked alignment

The analysis uses the reader's **all-anchor** case view and owns one checked
alignment stage that joins the saved conditions and emissions to those anchors.
The existing M2 `join_events` inner merge is not used for admission, and M2's
event-filtering semantics are unchanged. Join keys are normalized losslessly
(saved timeframe values may be `int32`); a coercion from a boolean, a float or a
string is rejected. Duplicate or missing evidence fails; it never disappears
into a merge. Every selected emission must join a known-valid, true condition at
the expected saved anchor. Each saved condition and emission row's
`signal_time_ms` is checked **row-wise** against that same row's
`anchor_open_ms + timeframe`: the two columns are never sorted independently, so
a permutation of signal times across different anchors is rejected, while a
legitimately reordered but intact table is still admitted.

Saved conditions and emissions are used as they stand: the hypothesis is never
reevaluated. UTC day and calendar-month membership use the **signal close time**
`signal_time_ms`. The existing next-open entry, horizon, fees and per-outcome
validity are unchanged; an outcome may cross a month boundary when M2 considered
it valid, but never the source study end, and a short horizon is never trimmed
to the longest one's support.

Only anchors that are a target or a control of the comparison are materialized
as records. An anchor that is neither contributes to no statistic; the
eligible-anchor counts and the availability and validity losses stay recorded in
the artifact rather than carried as inert rows. Each raw table is decoded once
per instrument and reused across every case and comparison, then released.

### Strata, exclusions and weights

A stratum `s` is `(instrument_id, UTC signal month)` inside one resolved
comparison, model instance, timeframe and case. A stratum is retained only when
it has at least **20** valid target and **20** valid control observations, and
target observations on at least **10** distinct UTC days and control
observations on at least **10** distinct UTC days.

These are explicit support safeguards, not assertions of independent samples.
They depend on availability and counts, **never** on return values. Every
stratum is recorded — including zero-event and excluded ones — with its counts,
days and reason codes (`target_count_below_minimum`,
`control_count_below_minimum`, `target_days_below_minimum`,
`control_days_below_minimum`). There is no fallback to another month, no zero
fill of outcomes, no inferred missing control and no performance-based
exclusion. The retained strata define the supported population.

For retained strata, with counts `nE_s`, `nC_s` and net-return sums `a_s`, `b_s`:

```text
N       = sum_s nE_s
muE_s   = a_s / nE_s
muC_s   = b_s / nC_s
w_s     = nE_s / N
signal  = sum_s w_s * muE_s       # equivalently sum_s a_s / N
control = sum_s w_s * muC_s
lift    = signal - control
```

Gross means use the **same** masks and support and fees are preserved
separately. Returns are fractions internally; the HTML labels percentages and
percentage points explicitly. Signal, control, net and gross are distinct
fields; overlapping observation returns are never summed into profit. An empty
supported population produces null estimates with reasons, never zeros and never
an exception.

The artifact reports retained and available valid target counts and their ratio,
lost target counts by availability and support reason, retained control counts,
unique overlapping anchors, included and excluded instruments and months, and
the original source family counts. A support-filtered mean is never labelled the
mean of all original signals, and the raw valid target summaries before matching
are shown separately.

For a supported stratum where E is a subset of C, the artifact publishes
`nE_s/nC_s` and the attenuation identity

```text
lift_s = (1 - nE_s/nC_s) * disjoint_lift_s
```

when that complement is nonempty. This is a **stratum-level** identity: different
stratum shares are exactly why one pooled attenuation factor may not be applied
to the weighted aggregate, and no additional unplanned contrast is estimated.

Ticker and month diagnostics use the same retained stratum definition. The
equal-ticker descriptive companion averages defined per-ticker estimates, where
each ticker's own months use its target-count weights; a missing ticker is
omitted with its denominator disclosed, never assigned zero. These diagnostics
carry **no** p-value and no significance badge.

A per-case fingerprint of the retained target anchors and their support is
stored. Fingerprints are compared within one comparison, model instance,
timeframe and direction across horizons: when they differ, the report states
that those horizon rows use different populations even where the counts happen
to agree. There is no automatic common-support retrimming. Occurrence variants
that share one condition also share its known-false control population; those
comparisons are named and are not independent tests.

### Versioned statistical methods, with an explicit approximation

**Version 2 (new workflow).** The shared `analysis/monthly.py` kernel deletes one
whole retained signal UTC month at a time, jointly across instruments. For each
deletion it recomputes the same event-weighted signal, matched control and lift
from retained stratum counts and sums. If `theta[-g]` is the deletion vector and
`theta_bar` its mean, covariance is `(G-1)/G * sum((theta[-g]-theta_bar)
(theta[-g]-theta_bar)^T)`. Standard errors are its diagonal square roots. The
reported point is the full-sample estimate, not the deletion mean. Pointwise
95% intervals use Student t with `df=G-1`; the two-sided lift p-value uses the
same t reference. Joint deletion retains signal/control covariance.

The existing full-sample support gates apply once. Mathematical validity adds
G>=2, positive deletion denominators, finite arithmetic and a nondegenerate
contrast. Deleted samples are not subjected to a new year-length gate. There
is no G=12-only availability rule. G=13 and other supported counts may produce
inference, but the declared calibration covers G=12 only. Unknown geometry is
null; known non-12 geometry is explicitly outside that calibration.

The measured G=12 synthetic screen had eight nulls with 2,000 attempts each:
raw error 4.15-5.70%, family Holm error 0.9-2.4%. Its gate used exact one-sided
95% upper bounds against an **8%** envelope and at least **95%** primary
availability. Tests and interval noncoverage are correlated checks, not
independent confirmations. Passing this screen does not certify nominal 5%
control, arbitrary dependence across months, a validated edge or production
acceptance. At df=11 a 95% interval half-width is approximately 2.20*SE; this is
not a minimum detectable effect or a power calculation.

`estimator.py` owns both method assemblies, Holm and compact evidence tables;
research calls a thin adapter to this same implementation. Evaluating either
method leaves accumulated results and numerical arrays unchanged.

**Version 1 (legacy compatibility).** The following bootstrap description and
its historical failure measurements apply only to explicit v1 requests.

The estimand is the supported, event-weighted **mean net-return difference**
above. It is not causation, an equity curve, a random-direction strategy or
every possible use of the pattern. Matching is conditional on instrument and UTC
month only; it does not remove every market regime or historical
universe-selection bias.

Inference is a calendar block bootstrap of the **joint linearized estimator**,
computed from daily counts and sums. It includes control uncertainty, changing
event weights and their covariance, without materializing bar tables repeatedly
and without bootstrap ratios that can have empty control denominators. It is an
asymptotic approximation that requires weak dependence, adequate moments and
support and a reasonably stable centered influence process. Seven days is a
declared research setting, not a guarantee against arbitrary long memory or
regime change.

Saved results carry `inference_scope="approximate_development_screen"`, and the
qualification is visible next to every inferential output. More calendar days do
not prove those assumptions, and this build does **not** assert that a 7-day
block controls error under long dependence; see
[known limits](#milestone-handoff-and-known-limits). Holm cannot repair an
invalid or anti-conservative individual p-value. Nothing here advertises
guaranteed 5% family-wise error or an independently validated edge.

**The calendar grid** is every UTC day intersecting the source study interval,
sorted, including days with no eligible observation. Precisely, day `d` is
included iff `[d, d+1 day)` intersects the half-open study interval, so
`[2025-07-01, 2026-07-01)` contains **365** days, not 366. Partial boundary days
stay explicit. A missing contribution means count and sum zero for aggregation
only: it fabricates no valid market bar and no zero-return observation, and
zero-contribution padding is never counted as supported inference history. The
same day grid and the same resampled day indices serve all instruments and all
comparisons.

For each retained stratum and day the artifact saves `e_sd`, `c_sd` (counts),
`a_sd`, `b_sd` (net-return sums), the gross sums and the overlap counts.
Outside a stratum's month its contribution is zero, and the table is stored in
compact sparse form with that rule and the complete grid recorded beside it.
Excluded stratum diagnostics are preserved as well.

**Joint daily influence contributions.** For each calendar day `d`:

```text
uE_d = [sum_s a_sd - signal * sum_s e_sd] / N

uC_d = sum_s [
           (muC_s - control) * e_sd
         + (nE_s / nC_s) * (b_sd - muC_s * c_sd)
       ] / N

uD_d = uE_d - uC_d
```

Each vector sums to zero up to floating-point error; its tiny empirical mean is
subtracted before bootstrap evaluation, and a residual that is material against
the absolute contributions that produced it is an implementation failure rather
than something centering conceals. Counts stay exact integers and sums are
float64. The `e_sd` terms matter: omitting them silently freezes the estimated
event weights. Overlapping E and C observations contribute to both vectors on
the same day, preserving their covariance.

**Resampling.** Method `calendar_score_cbb_v1` uses a fixed-length circular
block bootstrap **of the day vectors**, not circular shifting of a signal mask.
With `T` days, `L=7` and `K=ceil(T/L)`: each replicate independently draws `K`
starts uniformly from `[0,T)`, expands each to `L` consecutive indices modulo
`T`, concatenates them and keeps the first `T`. That *same* index sequence is
applied to every instrument's joint contributions and to every comparison —
there is no per-ticker, per-side, per-event or per-case independent resampling.
For each estimator, `z_b = sum_d u[index_b[d]]` is the centered bootstrap error;
it is not divided by `T` again, because the contributions already include `N`.

Draws come from `numpy.random.Generator(numpy.random.PCG64(seed))` in a stable
**replicate-major** order, so processing replicates in bounded batches never
changes the drawn sequence. The implementation uses block prefix sums over two
concatenated copies of the day vector; the tests keep a slow index-based oracle.
No `resamples × anchors × cases` tensor is materialized and no replicate
intermediate is written to disk.

**Intervals and the p-value.** For each of signal, control and lift the 95%
pointwise **basic** interval is

```text
[theta - quantile(z, 0.975), theta - quantile(z, 0.025)]
```

with NumPy's linear quantile convention. Intervals may be asymmetric and are
never recentred by a normal approximation. They are **not** simultaneous
Holm-adjusted intervals.

Only lift is tested, against `H0: lift = 0`, two-sided:

```text
p_upper = (1 + count(z_D >= observed_lift)) / (B + 1)
p_lower = (1 + count(z_D <= observed_lift)) / (B + 1)
p_raw   = min(1, 2 * min(p_upper, p_lower))
```

Ties count inclusively. The finite-draw correction avoids a zero p-value; it
does **not** make bootstrap inference exact. `B`, the seed, the method version
and the minimum two-sided resolution `2/(B+1)` are all recorded. Net
profitability is not inferred from the lift p-value, and no gross-return,
MFE/MAE or subgroup p-value is reported.

### Inference availability and the declared family correction

Beyond the retained-stratum requirements, an inferential result additionally
requires all of:

| Gate | Requirement |
| --- | --- |
| Day grid and supported span | `T >= 336` **and** `supported_span_days >= 336` |
| Joint active days | `joint_active_days >= 252` |
| Supported blocks | `supported_blocks >= 48` |
| Retained coverage | `>= 80%` of valid target observations on common condition and outcome availability retained after stratum support exclusions |
| Horizon ceiling | case horizon `<= 8 hours` |
| Method validity | v1: finite, nondegenerate bootstrap contrast; v2: monthly validity above |

A **joint active day** has at least one retained E and one retained C
observation in the pooled population. `supported_span_days` is the inclusive
calendar distance between the first and last joint active days, and zero when
there are none. The full calendar grid is partitioned into non-overlapping
7-day bins anchored at its first UTC day; `supported_blocks` counts **full**
seven-day bins with at least 4 joint active days, and an incomplete last bin is
not one. These are coverage diagnostics, not independent-sample-size estimates.
Neither extra tickers nor empty padded days may turn an 84- or 180-day
population into a near-year inferential claim, and the gates are not
stationarity tests.

There is **no** minimum ticker count: an explicitly selected single ticker is a
valid population with that scope named, and a day count is never multiplied by a
ticker count and called independent support.

`T`, `L`, `K_draw = ceil(T/L)`, `supported_span_days`, `joint_active_days`,
`supported_blocks` and the retained months and counts are published for every
member. **`K_draw` is the number of bootstrap block draws, not the amount of
supported data.** A sparse near-year population that fails any gate keeps its
point estimates and descriptive results with null inferential fields. There is
no warnings-only bypass.

Reason codes are explicit and every applicable reason is reported in a fixed
order: `no_matched_support`, `insufficient_span`, `insufficient_active_days`,
`insufficient_supported_blocks`, `insufficient_retained_coverage`,
`unsupported_inference_horizon`, `degenerate_contrast`.

A constant contrast — including identical E and C — keeps its point estimate and
gets no inferential claim. The numerical rule is fixed: with
`sigma = std(z_D, ddof=1)` and
`scale = sqrt(T) * max(max|uE|, max|uC|, max|uD|)` over the centered vectors, the
contrast is degenerate when every `z_D` is identical or
`sigma <= 128 * finfo(float64).eps * scale`. This detects cancellation relative
to the **component** uncertainty, not merely relative to the already cancelled
`uD`. There is no fixed economic epsilon, no jitter and no variance floor. Each
computed bootstrap records its standard deviation and both interval quantiles
for all three estimators; an unsupported member keeps null bootstrap diagnostics
while its coverage geometry stays present.

**One family** comprises all resolved comparison, model, timeframe and case lift
tests frozen above. Both directions remain explicit members; there is no
mirrored-direction deduplication. Unavailable members stay in the family size
`m` with `p = 1` used internally for the adjustment and null inferential fields
in the output. No member is removed after seeing support, effects or p-values.

Holm sorts by `(p, stable_id)`; for rank `i` from 1 the adjusted value is the
running maximum of `(m - i + 1) * p_i` clipped to 1, then mapped back to the
stable IDs. An available member has `nominal_reject_holm=true` only when its
adjusted `p <= 0.05`. The sign of a detected difference is labelled: a negative
difference is not a positive edge. The artifact states whether
`2/(B+1) > 0.05/m` prevents any first rejection; `B` is never increased
silently.

There is no automatic practical-effect threshold, practical rejection verdict,
candidate promotion or winner sorting. A non-rejection means insufficient
evidence for that test, not proof that the effect is absent. Holm covers only
this declared family, never an agent's unrecorded adaptive search across earlier
runs.

### The sealed analysis artifact

Request v1 produces artifact v1; request v2 produces artifact v2. Completion,
status, summary and provenance must agree on exactly integer 1 or 2. Artifact
version participates explicitly in semantic and implementation identities; v1
retains its original digest payload. Readers use saved attributed hashes, not
the current checkout, so genuine historical and relocated artifacts remain
readable. Historical request validation is separate from today's launch policy:
it checks required fields, closed version-specific keys, types, IDs and pairs,
and v1's original integer domains (`1999..99999` resamples, `0..2**32-1` seed).
It does not apply subsequently tightened launch limits or rebuild saved method
metadata from current defaults. New execution still uses strict normalization.

The saved request/family/summary method objects must agree with each other, and
their ID must match `1 -> calendar_score_cbb_v1` or
`2 -> monthly_cluster_jackknife_v1`. A descriptive addition in another generation
does not invalidate internally consistent old metadata. Method metadata remains
part of the saved semantic identity. Both publication and reading use the same
artifact-agreement checks, including all four version stamps, hashes, identities,
counts and family order. Rehashed contradictions fail before derived HTML is
replaced. Historical validation neither reopens the source nor runs inference,
and successful rendering never rewrites immutable evidence.

V2 omits seed, resamples and Monte Carlo resolution, calendar bootstrap fields,
member `bootstrap`, `p_upper`, `p_lower`, top-level `degeneracy` and `k_draw`.
Common point estimates, intervals, support, p-values and Holm fields remain.
Each member adds `monthly_inference`: method, three standard errors, informative
months, degrees of freedom, balance, degeneracy, t statistic/critical value,
covariance note and `month_count_in_calibration` (true for known G=12, false for
other known counts, null when unknown). Point/interval/p-values have one owner
in the common fields. Shared monthly source is attributed by ordinary artifacts.

`saved.comparisons()` adds method, informative months, degrees of freedom,
`standard_error_lift`, `month_count_in_calibration`, `effect_sign` and
`nominal_reject_raw`. Legacy monthly columns are null; its raw rejection is
derived from saved p/alpha if absent. Loading and rendering perform no inference.

The analysis writes into its own output root and never mutates an input study
file, including that study's derived report.

```text
request.json          normalized analysis request
family.json           resolved comparisons/cases/method/support constants
source.json           source study identities, completion and evidence-set hashes
strata.parquet        included/excluded strata and support/point-estimate facts
daily.parquet         counts/sums sufficient to reproduce the estimator
summary.json          immutable result rows, intervals, p-values and disclosures
provenance.json       paths, environment, timings and implementation attribution
status.json           terminal state and planned/processed comparison counts
completion.json       validated hash manifest, published last
derived/report.html   regenerable; outside the immutable hash set
```

Each artifact and table carries a documented schema version, stable keys, units
and availability rules. Strict JSON uses `null` rather than NaN or Infinity. The
existing serialization and path helpers are reused, but the completion record
carries its own `analysis_schema_version` and `artifact="pattern_lab_analysis"`
so it can never masquerade as, or be validated as, an M2 study completion
record.

The artifact is bound to the source's exact completion and evidence-set hashes
and to its specification, data and implementation identities. It also records a
**semantic analysis identity** over the canonical request, the family, the
method and the source's semantic inputs, and an **analysis implementation
digest** of the modules actually used — including the shared expansion and
statistic code, explicitly `study/builtins.py`, `study/observations.py` and the
resolved `EVIDENCE_VIEW_VERSION`. Paths, labels, wall-clock timings and worker
provenance are physical metadata, not numerical identity. Artifact version is
also hashed in the analysis implementation identity. Dependency versions are
recorded separately, not hashed into that identity. The complete embedded
validation candidate remains in the source semantic inputs. Bitwise
cross-platform equality is not claimed universally.

Source runs from `workers=1` and `workers=2` may have different physical
evidence hashes while their semantic identities and numerical results are
identical; both facts are preserved. A relocated source or analysis stays
readable, because paths are recorded provenance and not integrity proofs. Saved
source code is inert provenance and is never imported by this workflow.

Analysis performs one initial strict admission, including semantic checks of
unselected bracket accounts. Before final publication it re-hashes the complete
immutable evidence set, checks that binding against the admitted set, and checks
completion schema, identities and counts against the admitted facts through the
same agreement validator as the strict reader. This final check neither decodes
instrument tables nor repeats bracket-account validation. Changed immutable
evidence or contradictory completion-only edits fail without a completion seal.
Relocation, additive completion metadata and excluded derived regeneration remain
allowed. Cooperative immutable input is assumed; this is not
an adversarial filesystem security model, and no lock or recovery journal is
added to an otherwise immutable study run.

Publication uses atomic writes with the completion record last. A normal failure
or interrupt leaves an honest `failed` or `interrupted` status and no valid
completion, and the original cause survives even when the status write also
fails. An output directory this operation already created may remain
inspectable, but there is **no** automatic retry, overwrite or resume: a failed
output root cannot be reused, so choose a new root or remove the failed artifact
explicitly. The completion record is the point of no return: once it has been
atomically published, a later exception never rewrites that sealed status, and a
sealed successful analysis is never retroactively failed by a report-regeneration
exception.

`load_analysis` and `analysis-report` verify the complete versioned seal and its
file hashes before trusting a result or rewriting the HTML, and they validate
counts, identities and result/family membership agreement rather than matching
bytes alone. An unsealed, truncated or inconsistent artifact is rejected before
any derived file is altered. There is no partial-inference bypass.

### The offline analysis report

The renderer dispatches from the saved method. V1 retains its failed-calibration
warning and bootstrap settings. V2 shows monthly G/df/standard errors and
balance, the measured synthetic scope and non-12 disclosure, without seed/B or
bootstrap claims. An unavailable member retains its known geometry and reasons;
no missing standard error or p-value is fabricated.
The 2.20-SE half-width at G=12 (df=11) is explicitly labelled a calibration
reference example only, not the current run's geometry or a power-based MDE.
Actual G/df and availability remain visible for each member, including zero or
unknown retained months.

`derived/report.html` is a standalone light-theme page with no CDN, no network
dependency and no required JavaScript package: escaped HTML tables only. It
shows the source identities and interval, the analysis family and method
settings; signal and control net means, net lift, gross means and the fee
assumption; support, exclusion and overlap counts, inclusive-parent shares, the
retained target share, per-member calendar and block geometry and
differing-horizon support; pointwise intervals, raw and adjusted lift p-values
and availability reasons; every declared case with primary-horizon emphasis that
never hides the alternatives; ticker and month descriptive diagnostics with the
equal-ticker companion; and explicit exploratory, overlapping-observation and
method-assumption disclosures. Nominal-level labels, the approximation
qualification and the documented long-dependence limitation sit adjacent to the
inference table. Commission is included; funding and slippage are excluded, and
no equity or profit claim appears.

Artifact completion and statistical availability are distinguished. All labels,
IDs and notes are escaped. The default order is the canonical family, not best
return or smallest p.

The banner, the approximation qualification and the long-dependence limitation
are rendered by the **current** renderer, while the disclosure list is the
artifact's own saved text. Regenerating an older sealed artifact therefore shows
corrected current wording beside its historical saved disclosures. That is
provenance, not a contradiction: the sealed bytes are never rewritten, and
regeneration still needs only the artifact — no research script, no saved module
and no market data.

### Memory, performance and the extension boundary

One pure numerical entry point, `analysis.evaluate_observations`, accepts
per-observation aligned records — one table or an iterable of per-instrument
tables — with the closed column set

```text
member_id, instrument_id, signal_time_ms, is_target, is_control,
available, net_return, gross_return, return_valid
```

plus the frozen family, the declared instruments and the study interval. It runs
the **same production** calendar stratification, support exclusions, weighting,
daily aggregation, joint influence, inference gates, bootstrap and Holm, and
returns numeric results and compact tables. It publishes no artifact and
certifies no source provenance. Dimensions, exact key types, masks and finite
valid returns are validated at this boundary; an invalid row must be null and is
never silently removed.

`run_analysis` obtains those records through its checked evidence alignment and
calls this function, so a large calibration repetition enters here rather than
at precomputed means, selected strata, daily sums or influence vectors. Lower
level helpers remain suitable as unit-test oracles but never substitute for
end-to-end numerical calibration.

Compact day and stratum aggregates are retained and bootstrap replicates are
processed in bounded batches. Memory may scale with the declared family and the
daily evidence, and that cost is honest: there is no `O(B × bars × cases)`
tensor, no per-replicate Parquet scan, no repeated hypothesis computation, no
worker retry and no hidden parallel layer. M2's workers remain available for
generating studies; offline M3a aggregation is a vectorized coordinator-side
calculation and takes **no** worker-count option.

Agent scripts can read the saved tables and add their own descriptive metrics
and sorts without editing inference internals. An unsupported inferential model
fails explicitly. The comparison aggregation and numerical functions stay
reusable for a later model adapter, but no speculative interface and no
arbitrary inferential plugin system is provided. Source-study report behavior is
descriptive and backward compatible.

### Calibration

The declared calibration experiments live in
`tools.pattern_lab.analysis.calibration` and run through
`evaluate_observations`, so every repetition exercises the production path:

```bash
python -m tools.pattern_lab.analysis.calibration --output-root EXTERNAL_TEMP_DIR
```

The module freezes every generator setting — a 30m grid, four instruments,
`SeedSequence([20260920, scenario_id, repetition_id, stream_id])` with stream 0
for data and stream 1 for the bootstrap seed, actual UTC calendar months, the
common and individual factor loadings, the daily AR(1) coefficient and level
scale, the bar innovation scale and law, the signal chain transition
probabilities and their stationary initialization, and the bar-level target
probabilities — and records them, with their digest, beside the results.

The generators produce **synthetic outcome and mask records**, not coherent OHLC
backtests: a horizon outcome is an additive path sum and the per-observation
cost is a constant, which leaves the tested lift unchanged because a constant
cancels in a difference of means. No distributional claim about real markets
follows from any setting.

Acceptance is an **empirical screen**, not a test that the true error equals 5%.
For each admitted scenario the raw primary rejection rate, the primary
nominal-95% interval noncoverage and the nominal Holm family-wise rejection rate
are published with Wilson 95% intervals and exact denominators, and each needs a
one-sided 95% exact binomial upper bound at or below **0.08**. That ceiling is a
declared maximum empirical error envelope on these fixtures — **not** a new test
alpha, a 92% interval or a certification of exact 5% control. Alpha stays 0.05
and the reported intervals stay nominally 95%. The checks are an intersection of
individual bounds and are not jointly 95%. At least 95% primary inferential
availability is required, and every refusal reason is reported, because refusal
cannot manufacture a passing rate.

#### Rate checks, run completeness and the release gate

Passing rate checks are not acceptance. `score_acceptance` scores exactly the
admitted records it is handed and publishes
`all_requested_checks_passed` with `scope="requested_subset"`: one passing
fixture, or the same fixture supplied twice, legitimately satisfies it. The
release decision belongs to `legacy_protocol_state`, the versioned gate of the
named **`legacy_bootstrap_v1`** protocol, which answers three separate questions
and never collapses them:

| Field | Meaning |
| --- | --- |
| `diagnostic_checks_passed` | Every rate and availability check of the records actually present passed |
| `complete_run` | This document is a complete, eligible run of the named protocol |
| `accepted` | A complete run whose checks passed, with `accepted_reasons` otherwise |

Eligibility is bound to the **driver**, never to result-supplied names, counts or
`admitted` flags. `LEGACY_PROTOCOL_SCENARIOS` pins the protocol's fourteen
fixtures in their original order and is also the CLI default, so a fixture added
to the registry later changes neither. Eligibility compares shared settings and
exactly those required fixture configurations, retaining their multiplicity and
checking the recorded contract's own digest; unrelated registry additions do not
invalidate historical runs. `build_run_plan` resolves those names into
the exact entries the run executes, listing the padded 365-day refusal variants
the driver generates itself. Each executed entry carries an **attempt ledger**
with its fixture ID, padded or unpadded variant, configuration digest, declared
and requested repetition counts, resamples, and the attempted and completed
repetition IDs as compressed ranges. The gate requires every planned entry
exactly once at its declared configuration and contiguous ID block, self-
consistent counters and denominators, actual refusal from the refusal fixtures,
and the required evidence and state-entry replays with their declared count and
agreement. Stress and planted fixtures are required disclosures whose rates sit
outside the admitted-null ceiling by design; they are not extra error checks and
the planted results are not a power gate.

Any subset, any `--repetitions` smoke override, an omitted or disagreeing replay
and any unfinished run are **diagnostic-only** and can never return `accepted`.
Exit status 0 means complete acceptance of this named protocol and nothing more;
exit 2 is every other completed run and **deliberately does not distinguish** a
diagnostic run from a statistical failure — read `complete_run`,
`diagnostic_checks_passed` and the two reason lists in the JSON.

`CALIBRATION_SCHEMA_VERSION` is **2**, because the release-facing Boolean changed
meaning and a complete run now carries a run plan and attempt ledgers. Saved
schema-v1 documents stay readable historical records: they carry no ledger, so
they are ineligible under this contract, they are never rewritten, and they gain
no retrospective verified status. The delivered T05 document is ineligible on
that ground **and**, independently, fails its own rate checks 11 of 15. Its
`evidence_replay` and `state_entry_replay` fields are null, so that release run
never embedded the replay; separately retained replay evidence is not proof that
no replay was ever performed and is not injected into the saved document.

**The delivered run passed 11 of those 15 checks.** Availability was 100% on
every admitted scenario and all five Holm family-wise rates passed (2.55-2.85%).
The independent scenario (5.30%) and the conditional-confounding scenario
(5.20%) are at the nominal level. The two scenarios whose generator combines
AR(1) daily factors with a **persistent daily signal-state chain** failed: the
dependent Student-t scenario measured 8.05% rejection and 8.30% noncoverage
(bounds 9.12% and 9.39%), and the 336-day admission-boundary scenario measured
7.45% and 7.65% (bounds 8.49% and 8.70%). The cause is still under
investigation. One measured scale diagnostic of that same 2000-repetition run:
the bootstrap-implied **standard error** (mean interval width / (2 x 1.96)) is
about 0.99 of the empirical **standard deviation** of the primary lift across
that scenario's own repetitions on the two iid-signal scenarios — including the
one with AR(1) daily returns — and about 0.90 on the two failing
persistent-signal scenarios. Those are standard-deviation ratios on the named
scenarios' own repetitions; they are neither a variance factor nor an
established cause. **M3a's statistical acceptance is therefore open**; the
method needs a reviewed revision before its inferential output can be treated
as an accepted screen.

A bounded follow-up compared estimated variance with the true variance under a
**known synthetic generator** on scenarios 1, 2, 3, 4, 5 and 12 at 400 repetitions
each. Conditional on the realized masks, availability and retained strata, the matched estimate is a
fixed linear combination of the generator's bar returns, so its exact sampling
variance is computable on those fixtures. That is a **synthetic oracle**: it needs
the data-generating process and is never available on market data. Against it, the
exact calendar-block variance of the production influence vector averaged
**0.97, 0.87, 0.97, 0.94, 0.86 and 0.87** of the true variance on scenarios 1, 2,
3, 4, 5 and 12. These are **means of variance ratios**, not the standard-deviation
ratios above; taking their square roots does not reproduce that earlier statistic.
Using the generator's known means in the daily reference removes only part of
each average deficit. On scenarios 2, 5 and 12, the fitted-score and
block-calculation discrepancies are each about half of the deficit and are tied
at 400 repetitions. These six fixtures differ in signal persistence, matching
shape and innovation law at the same time, so they isolate no single cause.
The count of named fitted mean terms (2 + retained strata) alone does not explain
the differences and is **not** a degrees-of-freedom correction. It does not rule
out an effect of estimating means from dependent observations or of their
alignment with daily count patterns. These are descriptive diagnostics at
that repetition count: they are not a universal undercoverage factor, not a
calibrated inflation, not a correction, and they neither revise the delivered
2000-repetition result nor accept M3a.

#### Versioned fixtures: the confounded null

Scenario 3, `null_conditional_confounded`, assigns its event probability from the
**anchor's own bar month**, while matching owns the **signal-close** month. The
23:30 anchor of a month's last day signals at 00:00 in the next month, so 44
anchors per repetition carry the previous month's probability and the fixture's
population null is not exactly zero. At the 240m primary horizon the exact
row-mixture contrast is at most `4.1254148207e-08` per stratum and
`1.4622196520e-08` event-weighted, against a per-repetition lift standard
deviation of order `1e-4`. The fixture, its draws and its original evidence are
retained unchanged; its `caveat` field carries this limitation with every record
that reports it. **The caveat qualifies the interpretation of a rate; it is never
a waiver for a failed rate.**

Fixture **101**, `null_confounded_signal_month_v2`, is the corrected version. It
keeps scenario 3's return law, comparison, calendar, support, family and
generator parameters and assigns the target-event probability by the anchor's
signal-close UTC month, so the probability is constant inside every actual
matching stratum and the deterministic row-mixture target and control population
means agree to roundoff (at most `3.5e-18` at the 480m horizon). The
deterministic return-mean schedule keeps its original **bar-time** ownership, and
production UTC ownership is unchanged. Its seed is keyed on fixture ID 101, so it
is an independent realization of that law rather than a paired correction of
scenario 3's draws, and rate comparisons between the two are unpaired.

Fixture 101 is **not** part of `LEGACY_PROTOCOL_SCENARIOS`: adding it left the
legacy command's run, its gate and its numerical outputs untouched. It does
change the scenario list embedded in `generator_contract`, and therefore that
contract's `generator_digest`, for every run including legacy ones; legacy
equivalence is demonstrated by comparing the legacy generators' actual masks,
returns, availability and results, never by digest equality.

#### The experimental monthly-jackknife candidate

`tools.pattern_lab.analysis.calibration_monthly` is the **research-only driver**
for `monthly_cluster_jackknife_v1`. The numerical method is now integrated in
ordinary request/artifact v2 through a shared kernel; ordinary analysis never
imports the driver or its resource/environment policy. Explicit v1 preserves the
seven-day bootstrap. Historical experiment results below remain unchanged.
No research PASS accepts M3a or starts M3b.

Research source attribution revision 2 includes `analysis.monthly` in addition
to the original five research modules. Older format-2 evidence without this
revision retains its five-source scope and a disclosure; it does not silently
acquire the new source guarantee. New revision-2 evidence missing the shared
module is ineligible.

Offline acceptance guards the actual consumed envelope/availability floor from
`calibration`, rate set, ordered matrices (including attempts, kind and required
flags), impossibility thresholds and maximum main attempts before any scoring
or stopping proof. These must match frozen plan-1 fingerprints. Generator
source drift remains a historical-attribution limitation, independently of
verifier drift. Unknown frozen scenario names raise an explicit data error.

**Reconstructing the pinned reference.** The tracked constants in
`analysis/calibration_evidence.py` were derived from accepted commit `d47dfa4`
and checked against the delivered format-1 manifest; accepted integration
baseline `437e13620e1ac5e9f38b72a085448b88b36a29aa` retains them. To verify without
ignored scripts or evidence, export that Git tree to an external temporary
directory with `git archive`, import its `calibration_monthly` in a fresh Python
process and obtain `candidate_manifest()` (no generation). Project the named
sections using `_PLAN1_FIELDS`, and hash with `study.contracts.semantic_digest`:
the whole `method`/`scope`, projected family/seeds/decision/budget/validity,
ordered projected main/supplementary arrays, record/candle contracts; compare
with `_PLAN1_DIGESTS`. Scenario projections omit only `note` and `caveat`, and
must match `_PLAN1_SCENARIOS`; family member IDs/primary match `_PLAN1_FAMILIES`.
The separate maximum-main pin is 16,000 (eight main fixtures * 2,000); compare
the manifest's `matrix.max_main_attempts` with `_PLAN1_MAX_MAIN_ATTEMPTS`.
Do not regenerate these acceptance pins from mutable current settings merely
to make a drift failure pass.

```bash
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
python -m tools.pattern_lab.analysis.calibration_monthly --output-root EXTERNAL_TEMP_DIR
python -m tools.pattern_lab.analysis.calibration_monthly --output-root EXTERNAL_TEMP_DIR \
    --summarize-only
```

The first command runs the frozen matrix; the second rebuilds `summary.json` and
`summary.md` from the saved manifest and records alone, generating no data and
running no inference. Exit 0 is a PASS of the synthetic contract; exit 2 covers
both FAIL and INCOMPLETE, which the JSON names explicitly.

**Platform and diagnostic runs.** Import, pure calculations and offline scoring
work on Windows and Linux. The full driver samples native Windows working-set
current/peak resident bytes (`GetProcessMemoryInfo`) and available physical bytes
(`GlobalMemoryStatusEx`); Linux uses `getrusage` and `/proc`. Current RSS and swap
are diagnostics. Required peak RSS or available physical measurements missing on
either host stop generation with INCOMPLETE and an explicit reason. Windows commit
limits are not reported as swap or resident memory. Offline scoring never calls
these APIs. The three-hour / 1 GiB ceiling, 512 MiB initial headroom requirement
and 192 MiB reserve remain sampled guards, not OS allocation limits.

Use a **new external output directory** for a small diagnostic run:

```powershell
& $py -m tools.pattern_lab.analysis.calibration_monthly --output-root <new-external-smoke> `
    --fixtures 002_null_dependent_t5 102_null_causal_ohlc_v1 --attempts 2
```

The positive integer override projects only requested work and pilots at most
`min(5, attempts)` draws per selected main fixture, reusing each completed ID.
It requests that exact count for **each selected entry**. Before creating output
or doing any work, the driver rejects counts above any selected entry's frozen
limit and names the limiting labels/counts. For example, refusal entries allow
200 attempts, while a main-only selection allows 2,000; unselected entries do
not limit a diagnostic request. No count is silently capped.
The full experiment still uses five pilot attempts, its original IDs and counts.
A diagnostic subset, attempt override or skipped supplementary/replay work cannot
earn PASS even when the requested work completes. Replay cleanup failures name
the retained owned directory. Existing caller thread settings remain respected;
changing environment variables after NumPy import cannot reconfigure its pools.

**Evidence admission.** Plan version **1** fixes 17 entries and **19,400** matrix
attempts: eight main nulls in order 2, 5, 1, 4, 3, 12, 101, 102 at 2,000 each;
10/11 unpadded and padded to 365 days at 200 each; stress 20/21 at 1,000 each;
planted 30/31/32 at 200 each. IDs are contiguous from 20000 within each entry,
master seed 20260920. An unrelated registered fixture does not extend this plan.
An intentional change to experiment membership/settings needs a later plan version.
The evidence helper owns immutable plan-1 semantic fingerprints, derived from the
accepted baseline and checked against the historical manifest. They pin required
scenario parameters, global generator/family settings and the existing admission
settings, excluding source hashes and explanatory prose. Fresh generation checks
both its manifest and actual scenario lookup/families against this reference before
creating output. Offline scoring uses the pinned reference, family identities and
fixture truths, independently of the current registry. An unrelated fixture or
prose edit neither extends the plan nor invalidates historical evidence.

Evidence format **2**, plan version **1**, decision policy **2** and mathematical
method `monthly_cluster_jackknife_v1` are separate identities. The driver and
offline CLI share one admission/decision path: the manifest's own digest is checked
alongside frozen plan-1 semantic settings, never against today's source hashes or
explanatory prose. Run method, format, plan, manifest reference, terminal state and
declared work must agree. Counts are rebuilt from admitted records, including
integer IDs, ordered family identities, primary selection, finite/null values,
p-values in [0,1], raw/Holm flags, interval noncoverage against fixture truth,
and the existing Holm adjustment over the full family. Unavailable members keep
their places and null external inference.

PASS needs every entry, all eight main gates, every required refusal withholding
inference, completed stress/planted disclosures, and both named replays
`candle_disk_replay` / `candidate_evidence_replay`. Each replay requires IDs
`[20000, 20001]`, one comparison per ID, empty mismatch lists, Boolean agreement
and finite nonnegative differences at most `1e-12`, with a consistent aggregate.
Format 2 additionally records/checks both ordered member lists, their counts and
the expected family. Missing or contradictory evidence is INCOMPLETE; contradictions
are listed separately as `integrity_problems`. A completed valid main failure,
actual refusal failure or record-proven impossibility stop can establish FAIL
before later fixtures finish, even if a later resource stop leaves the run or
replays incomplete. Integrity contradictions still take precedence; a resource
stop without admitted failure proof is INCOMPLETE. An attempt override remains
diagnostic INCOMPLETE. A stop message alone proves nothing. There is no
early acceptance and no new stress or planted rate ceiling.

Derived summaries use full fixture labels consistently: `required_plan_entries`
lists all 17 entries in frozen order and `required_main_fixtures` lists the eight
main rate-gated fixtures. `missing_plan_entries` and `incomplete_plan_entries`
identify absent and admitted-but-unfinished work. `failing_plan_entries` contains
completed main failures and proved refusal violations without duplicates. Early
impossibility proofs remain in `stops` and decision reasons. The CLI names its
main result list `required_main_fixtures_scored`. These derived names replace
the former ambiguous `required_fixtures` names without changing evidence format,
plan identity, decision policy or statistical thresholds.

`records.sha256` is optional. When supplied, every consumed record must have one
unique known safe label in `<64-hex SHA-256><two spaces><label>.json` format, hashing
the exact **uncompressed bytes** in `records/`. Missing expected records mean
incomplete evidence; malformed/mismatching supplied checksums mean an integrity
problem. An absent checksum file is disclosed as `not supplied`, not a PASS blocker.
Having both plain and gzip files for the same entry is always ambiguous and
rejected. Equal hashes across distinct padded/unpadded refusal entries are valid.
Invalid DEFLATE, bad gzip and truncated compressed records become labelled
integrity diagnostics (INCOMPLETE, CLI exit 2) at the reader boundary.

**Historical provenance.** Delivered format-1 manifests without a plan field map
explicitly to plan 1 and undergo the same semantic/record checks. Their missing
research source hashes and absent replay member/count evidence remain labelled
limitations, not fabricated historical verification. Future manifests freeze an
explicit research dependency hash list, including candidate, generator and extracted
memory/admission helpers, separately from production `ATTRIBUTED_MODULES`.
Summaries retain the input file/archive and original manifest identities, producer
attribution, current verifier hashes, environment and policy version separately.
Current verifier hashes need not match producer hashes. Any recovered commit
attribution must be labelled retrospective; it cannot prove a pre-run freeze.
Missing, non-file or unreadable required research sources produce an explicit
module-specific error; required hashes are never silently omitted.
Before re-scoring an archive, copy it to external scratch and save its original
summaries separately: `--summarize-only` replaces that copy's top-level summaries.

**The method.** For each family member the candidate keeps the production
retained instrument x signal-month strata, their target and control counts
`e_s`, `c_s` and their net sums `a_s`, `b_s`, with `r_s = e_s/c_s`. It aggregates
them to whole signal months,

```text
N_m = sum_{s in m} e_s
Q_m = [sum a_s, sum r_s b_s, sum (a_s - r_s b_s)]
N   = sum_m N_m            theta = sum_m Q_m / N
```

where `theta` is (signal, matched control, lift) and equals the production point
estimate. With `G` informative months it deletes each month in turn,

```text
theta_(-m) = (sum_l Q_l - Q_m) / (N - N_m)
V_J        = (G-1)/G * sum_m outer(theta_(-m) - mean, theta_(-m) - mean)
CI_j       = theta_j +/- t(.975, G-1) * sqrt(V_J[j,j])
p_lift     = 2 * t_survival(|theta_lift| / SE_lift, G-1)
```

and reports the **full-sample** `theta`, never the deletion average. Holm uses
the candidate's own p-values over the entire unchanged declared family with the
existing deterministic tie handling; unavailable members keep internal `p = 1`.
No seed and no resample count governs this formula.

`V_J` is positive semidefinite and **singular by construction**, because the lift
column is the signal column minus the matched-control column. Only its diagonal
is used: it is never inverted, Cholesky-factored or ridged, and its off-diagonal
entries do not add an independent dimension. The `t` reference is an explicit
approximation — months need not be independent in real data. The monthly
cancellation removes the need to estimate a fitted within-stratum imbalance term
at a block scale smaller than its own stratum; it does **not** remove
control-mean uncertainty, which stays in the variation of `A_m`.

**Support and validity.** The existing full-sample strata, span, active-day,
block, retained-coverage and horizon gates are applied once, by the shared
accumulation, and are never reapplied to a deleted-month sample. Partial
endpoint months, unequal counts and outcomes crossing month boundaries are
preserved, and each outcome belongs to its signal month; there is no equal-month
reweighting, trimming, post-hoc concentration gate or selection of successful
months. On top of them the candidate adds only mathematical validity rules: at
least two informative months, a positive remaining target count after every
deletion, finite inputs and results, and a nondegenerate contrast under the fixed
float64 rule

```text
mass          = sum_s (|a_s| + |r_s b_s|) / N
amplification = max_m N / (N - N_m)
scale_lift    = max(|theta_lift|, mass * amplification)
degenerate   <=>  SE_lift <= 128 * finfo(float64).eps * scale_lift
```

which uses pre-cancellation component mass and the deletion-denominator
amplification rather than already-cancelled sums. An exact zero stays unavailable
even when the threshold is zero. Refusals publish explicit reasons and nulls,
never an epsilon-filled SE, a NaN or `p = 0`; a non-finite input is a correctness
error and raises, rather than hiding in availability.

**The shared pre-inference stage.** `estimator.accumulate_observations` is the
one owner of accumulation, matching, support and the per-member point estimates.
`evaluate_observations` keeps its exact signature, behaviour, table schemas and
numerical results and now continues from that object into the bootstrap, Holm and
the published tables; the candidate consumes the same object. Candidate
availability is therefore decided **before** any resampling and can never depend
on a sampled bootstrap degeneracy. Editing `estimator.py` changes
`artifacts.ATTRIBUTED_MODULES` digests and the implementation provenance of
future sealed artifacts. That is expected: `artifacts.semantic_identity`
deliberately excludes the implementation digest, so analysis semantic identity is
preserved, and numerical equivalence is demonstrated by comparing results on
fixed synthetic sources rather than by preserving an obsolete hash.

**Fixture 102.** `null_causal_ohlc_v1` is a coherent synthetic candle null that
the candidate module owns, because it produces OHLCV and runs the real study job
rather than outcome records. Four instruments on a 30-minute grid cover the same
365-day research year as fixture 1 with seven preceding warmup days. Each bar
draws a shared Rademacher sign `C` and per-instrument signs `E_i`, giving the
simple return `r_i = 0.001 * (0.8*C + 0.6*E_i)`; the initial open is 100, the
close is `open*(1+r)`, the next open is the previous close, and
`high = max(open,close)*1.0002`, `low = min(open,close)*0.9998`. Quote volume is
`exp(0.25*Z_i)` with `Z_i` standard normal and independent of the return
innovations. The RNG order is pinned: PCG64 from `SeedSequence([20260920, 102,
repetition_id, 0])` draws `C` for every chronological warmup and study bar first,
then, in the frozen instrument order, each instrument's `E_i` signs followed by
its `Z_i` normals.

Because `|0.8| > |0.6|` and both draws are +/-1, a bar is green exactly when
`C = +1`: the two-green component of the condition is **identical on all four
instruments by construction**. The fixture therefore deliberately tests a fully
common price signal with strong cross-sectional event clustering; the independent
volume filter still gives distinct event masks and the return magnitudes still
differ. Common signs do not invalidate the null. Rademacher innovations are
bounded, which is what guarantees strictly positive price paths; Gaussian return
innovations would lose that guarantee.

The fixture runs the actual built-in two-green/rising-volume condition in
occurrence mode, the existing nonsignal comparison, the next-open fixed-horizon
model and the real price-ratio fee expansion, with
`commission_pct_per_side = 0.05` pinned in both the model settings and the
family metadata — `f = 0.0005` as a fraction. The legacy record families keep
their zero commission. Entry is `open[i+1] = close[i]` and exit is `close[i+k]`,
so the gross ratio has conditional mean one given the past and the expected fee
is `2f`; the condition is measurable with respect to the past, so the target and
control populations have the same zero expected net difference. This is a
coherent population-null construction, not a claim that a finite
random-denominator estimate, or an expectation conditional on the whole
endogenous mask, is exactly zero: the exogenous-mask oracle of the record
fixtures does not apply here.

A small research-local in-memory table provider replaces only the verified table
read, so `InstrumentReader`, the shared case expansion, the checked condition and
emission alignment, the all-anchor case view and the membership mapping are the
production ones. A bounded two-case disk replay writes the same evidence as
Parquet, reads it back through the normal reader and requires identical results.

**The frozen matrix.** Master seed 20260920, repetition IDs 20000-21999 only,
eight required fixtures of 2,000 attempts each in the fixed order 2, 5, 1, 4, 3,
12, 101, 102 — at most 16,000 main attempts, one candidate and no second formula.
All family members are computed on every attempt. After the main matrix passes,
the refusal fixtures 10 and 11 with their padded variants, the long-dependence
fixtures 20 and 21 and the planted fixtures 30, 31 and 32 run at their original
declared counts with fresh IDs from 20000, followed by the bounded replay and
adapter checks. Every setting — the formula, both generator contracts and their
digests, the numerical rules, the support contract, the family and primary
definitions, the ordering, the seeds and the decision criteria — is written to
`manifest.json` with its own digest **before** any outcome is inspected.

The experiment has a three-hour wall-clock and 1 GiB process-RSS budget,
measured rather than assumed, with a fixed five-attempt pilot per required
fixture whose completed records are reused in the final matrix. Host available
RAM and swap are read first; on a small host the ceiling is tightened to leave a
system reserve, which never loosens the declared limit. A sampled RSS reading is
a guard, not an OS-enforced allocation limit. Reaching the ceiling, inadequate
headroom or a projected cost that cannot fit stops the run as **INCOMPLETE**
rather than reducing attempts; a budget stop is not a statistical rejection.
Statistical early stopping is allowed only where success is impossible: 140
errors in any required rate cannot pass at the largest denominator 2,000, and 101
unavailable primary attempts cannot meet the availability floor. There is no
early acceptance.

**Reading the result.** The candidate's interval and test are an exact inversion
of one another, so on a zero-truth fixture raw rejection and nominal-95%
noncoverage are the same event apart from boundary conventions; both columns are
kept for compatibility, and the 24 displayed rate checks are not 24 independent
confirmations. Constant-cost long and short lifts are exact sign mirrors with
equal candidate p-values, and fixture 102's fixed proportional fee makes them
near-exact mirrors with `lift_short = -(1+f)/(1-f) * lift_long` and an SE scaled
by the same positive factor. Holm over tied pairs is conservative, so the
family-wise rate is limited global-null evidence rather than proof of strong
family-wise control. Legacy fixture 3 is a hard compatibility gate whose
documented tiny population-null mismatch qualifies its number without waiving it.
Refusal, long-dependence and planted fixtures are required disclosures whose
rates are never added to the admitted-null envelope.

The 252 active-day support gate implies at least nine occupied calendar months,
so a `G = 2` case is mathematically valid but is not admitted inference, and that
lower bound does not prove that every `G >= 9` population passes the other
support gates. **The frozen matrix covers `G = 12` only.** A PASS therefore
supplies no calibration evidence for other month counts or for all admitted
support geometries, and broader production adoption remains a later decision.

**The delivered decision: PASS on this synthetic contract.** The frozen matrix
ran once, on repetition IDs 20000-21999, in 2.04 hours against the three-hour
budget with a 352 MB peak RSS. All eight required fixtures completed their 2,000
attempts and passed availability and all three rate checks, so the 24 required
rate checks passed — the original 15 and the nine supplementary ones, kept
separately visible and not pooled.

| Fixture | Availability | Raw rejection (95% UB) | Noncoverage (95% UB) | Holm FWER (95% UB) | Mean SE / empirical SD |
| --- | ---: | --- | --- | --- | ---: |
| 002 `null_dependent_t5` | 100.00% | 5.70% (6.63%) | 5.70% (6.63%) | 2.05% (2.65%) | 0.954 |
| 005 `null_admission_boundary_336` | 100.00% | 4.65% (5.50%) | 4.65% (5.50%) | 1.55% (2.09%) | 0.989 |
| 001 `null_independent` | 100.00% | 5.25% (6.15%) | 5.25% (6.15%) | 2.40% (3.04%) | 0.992 |
| 004 `null_inclusive_parent` | 99.95% | 5.25% (6.15%) | 5.25% (6.15%) | 1.90% (2.48%) | 0.962 |
| 003 `null_conditional_confounded` | 100.00% | 5.00% (5.88%) | 5.00% (5.88%) | 1.75% (2.31%) | 0.992 |
| 012 `null_dependent_gaussian_companion` | 100.00% | 4.15% (4.96%) | 4.15% (4.96%) | 0.90% (1.33%) | 0.990 |
| 101 `null_confounded_signal_month_v2` | 100.00% | 4.60% (5.45%) | 4.60% (5.45%) | 1.95% (2.54%) | 0.974 |
| 102 `null_causal_ohlc_v1` | 100.00% | 5.60% (6.52%) | 5.60% (6.52%) | 2.35% (2.99%) | 0.982 |

Every fixture measured `G = 12` informative months, so **only twelve clusters are
calibrated by this run**. The two rate columns coincide exactly on every fixture,
as the interval/test duality requires, and each long/short pair produced
identical marginal rates, as the mirror property requires; neither doubling is
independent evidence. The longest 480-minute horizon of fixture 102 measured a
5.95% marginal raw rejection rate, the highest of its eight members.

The required disclosures completed as declared. Their **rates** are outside the
admitted-null ceiling; completion and actual refusal remain required for PASS. All
four refusal runs, including both zero-contribution-padded variants, published no
p-value and no interval on any of their 200 attempts. The long-dependence
fixtures at daily AR 0.9 measured 3.60% and 4.50% raw rejection at signal
persistence 0.70 and 0.97, against the 8.3% and 11.1% the tracked long-dependence
experiment measured for the seven-day bootstrap on the same two fixture
definitions and the same rate. Those runs used different repetition IDs, so the
pair is unpaired rather than a matched comparison. Either way this is a
disclosure about these two fixtures, **not** a claim that the candidate controls
error under long memory. The strong planted effects
were detected in 100% of attempts and the modest one in 5.00%; those are wiring
checks, not a power result. Both bounded checks agreed: the fixture-102 disk
replay to `0.0` and the checked-joins replay to `3.0e-15`.

**What this PASS does and does not mean.** It means the candidate met the
unchanged declared synthetic screen that the seven-day block bootstrap failed
11-of-15, on eight fixtures at twelve monthly clusters, and that on each
fixture's own repetitions its mean standard error is 0.954-0.992 of the
empirical spread of the primary lift. That last figure is **not** a paired
comparison with the delivered bootstrap run: that run predates the
`bootstrap_scale` field and published no direct standard-error ratio, only an
interval-implied one — mean width / (2 x 1.96) — of about 0.99 on the iid-signal
scenarios and about 0.90 on the two persistent-signal ones. Those are different
statistics on different methods, so they indicate a direction and nothing
sharper. The PASS is **not** adoption, not a validated market edge, not error
control under dependence longer than these fixtures', and not calibration for
any other month count or support geometry. The owner subsequently authorized
ordinary v2 integration of this method. **M3a was accepted at `9fe7816` after
integration and compatibility review**, for the documented approximate
development-screen scope; the research PASS itself is not milestone acceptance.

Alongside the acceptance scenarios the driver runs short-population refusal
checks at 84 and 180 days — including the same records embedded in a 365-day grid with
zero-contribution padding, which must stay unavailable — a **required
long-dependence limitation experiment** at daily AR 0.9 with two signal
persistences, planted strong and modest effects, a default-`B` smoke, and a
bounded replay that routes fixed repetitions through the production checked
joins as evidence-shaped frames and compares them with the numerical boundary.
The long-dependence results sit **outside** the admitted-null envelope: they are
a disclosed limitation, not a claim that a seven-day method handles long memory,
and the software does not detect such dependence automatically in a real run.

Each repetition also retains the primary lift's **already computed** bootstrap
standard deviation and its two error-distribution quantiles; all three are null
when primary inference is unavailable, including a degenerate contrast. No second
bootstrap runs and no extra random draw is consumed. Each scenario record publishes a
`bootstrap_scale` block: the diagnostic count, the empirical standard deviation
of the available-primary lifts, the mean and RMS bootstrap standard deviation,
and the mean-bootstrap-SD / empirical-SD ratio. Numerator and denominator use
exactly the same available samples, and the block reports its own count and
scope because the existing `effect.*` fields keep their own wider population of
every repetition with a non-null lift. An undefined ratio is published as null
with its count. These are standard-deviation diagnostics, never variance
factors. They were introduced additively at `CALIBRATION_SCHEMA_VERSION` `1`,
which changed no existing field's meaning; the version moved to `2` later, for
the acceptance semantics above. Read these diagnostic fields,
including `bootstrap_scale`, as optional: records saved before their introduction
do not contain them, and the same applies to `ledger` and `caveat` in schema-v1
documents.

The direct bootstrap-SD ratio differs from the interval-implied SE ratio above.
Both depend on the sampled repetitions and their empirical SD; shorter runs have
greater sampling uncertainty, especially with heavy tails. Compare the statistic,
scenario and available population, and record the repetition count and seeds.
A different ratio in a smaller experiment does not revise the delivered
2000-repetition result or imply that empirical SD must increase with sample size.

### Reading the saved tables

| Helper | Contents |
| --- | --- |
| `comparisons()` | One row per family member: estimates, interval endpoints, raw and Holm-adjusted p-values, the nominal rejection flag, availability reasons and the calendar geometry |
| `strata()` | Every stratum of every member, retained or not, with counts, distinct days, overlap, net and gross sums and means, the inclusive-parent share, the disjoint-complement mean and the exclusion reason codes |
| `daily()` | Retained strata's daily target and control counts, net and gross sums and overlap counts, with the day index and its UTC date |

`AnalysisResults` also exposes the verified `request`, `family`, `source`,
`summary`, `provenance`, `status` and `completion` documents.

## Explicit context and frozen validation (M3b)

M3b is accepted at `908efb4` for the documented research scope and supported
extension-loading routes. M3a remains accepted at `9fe7816`.
This mechanism supplies reproducible later-period evaluation, not a new statistical
method or a claim of unseen data. No collector runs implicitly.

| Version domain | Contract |
| --- | --- |
| Study request/run | Historical v1 unchanged; v2 adds required `context` and `execution` |
| Study summary | Study v1 produces summary v1; study v2 produces summary v2; other study versions are refused |
| Protocol | v1, with original development/reserved/warmup dates |
| Source binding | Schema 1 for v1 studies; schema 2 for v2 studies |
| Analysis request/artifact | v1 bootstrap; v2 monthly jackknife, unchanged gates |
| Candidate / required-code policy | schema 1; required-code policy 1 (historical) or 2 (post-A1) |

The old `REQUEST_SCHEMA_VERSION` and `RUN_SCHEMA_VERSION` aliases remain 1.
For study summaries, the historical `SUMMARY_SCHEMA_VERSION` alias remains 1
and `CURRENT_SUMMARY_SCHEMA_VERSION` is 2; `SUMMARY_VERSION_BY_STUDY` explicitly
maps study v1 to summary v1 and study v2 to summary v2.
`CURRENT_REQUEST_SCHEMA_VERSION` and `CURRENT_RUN_SCHEMA_VERSION` are 2;
the corresponding `SUPPORTED_*_VERSIONS` tuples contain `(1, 2)`. Version is
passed explicitly into identity payloads, immutable-file enumeration and seals.
V1 recipes/families/source bindings acquire no context or execution fields.
Per-instrument table and bundle versions remain unchanged.

### Study v2 and causal context

Start with the complete tracked [context study](configs/example_study_context_30m.json)
and [analysis request](configs/example_analysis_context.json). Their canonical
roster IDs select ETH and SOL targets, factor-only BTC context, and an explicit
ETH/SOL panel. Each target includes itself in that panel. No operational data
execution is implied by these examples. Development is still
`[2025-07-01, 2026-07-01)` UTC; reserve remains `[2026-07-01, 2026-10-01)` UTC.

V2 adds `context={"btc":{"ids":["OKX_BTC-USDT-SWAP"]}}` and
`execution={"kind":"development"}` to the ordinary request. Empty context is
permitted. Every alias must be used; its IDs must be nonempty, unique and explicit.
No roles, implicit BTC, wildcard membership, mixed observation timeframe or
implicit leave-one-out is supported. A factor-only source cannot be a target.
The request path, mapping and normalized-object forms all revalidate nested fields.

`FeatureDescriptor(scope="context", context_aliases=callback)` declares alias
names from normalized parameters. Optional `context_source_count=1` constrains
each declared alias at admission. `evaluate(grid, parameters, dependencies)`
receives a `study.context.ContextGrid` with `timeframe_minutes`, dense
`timestamps_ms` and `sources[alias][instrument_id]`. Each `ContextSeries` contains
ordinary `BarSeries` and its validity array. It returns aligned `FeatureValue`
float64 values and Boolean validity. Mappings and input arrays are read-only.
The [custom extension](examples/context_extension.py) demonstrates registration
and dependency consumption without changing dispatch. Declare its module,
source directory and every imported local helper in `extensions`; source bytes
are hashed and verified before context computation and before accepting output.
Ordinary namespace and scalar imports (`import helper`, `from helper import VALUE`)
and calls through the public `importlib.import_module` installed during the
loading window are checked within the declared source root, including transitive
helpers and cached modules. This includes aliases obtained during that window,
absolute imports and package-relative calls for declared package helpers.
Resolution caches are invalidated before loading so newly created helpers are
visible even when the directory timestamp is unchanged; cached runtime objects
are neither reloaded nor accepted on that basis. A temporary import observer
lasts through the main module, helper loading and registration and is restored
even on interruption. Fresh local Python modules
execute the verified source bytes directly, bypassing stale bytecode caches
without deleting them. Cached modules need an established runtime generation
from this loader; unknown or changed cached generations require a fresh
interpreter. Successful registration commits the verified records. Failed
attempts remove only their newly introduced local modules and registrations,
so correcting a declaration can be retried in the same interpreter when no
unknown preloaded generation remains. Previously accepted extensions and
unrelated preloaded modules remain intact. Third-party imports are outside local
helper declarations. The observer is process-wide during this window: serialize
extension loading/registration and do not overlap it with other threads' imports.
Spawn workers are separate processes, not evidence of thread safety. The entire
previous `sys.path` is restored afterward, including removal of extensions'
own import-time path changes; extensions must not rely on those changes persisting.

An importlib callable captured before the window, `importlib.__import__`, private bootstrap APIs, custom
loaders, manual module execution, deliberate `sys.modules` manipulation and
arbitrary later dynamic loads/file reads are outside this bounded observer.
Authors must declare dependencies and keep ordinary local loading within the
supported routes/window. This is neither dependency discovery nor a sandbox.
Archived snapshots are inert and never executed.

Aliases captured during loading refer to a module-level dispatcher. Outside a
window they perform ordinary Python imports; inside a later window they use that
window's checks and declarations. They retain no expired root or declaration.
An outside-window lazy import does not establish a verified source generation
for a later study. This correction does not cover aliases of the ordinary Python
callable captured before observation or introduce concurrent loading support.

Hypotheses and models remain instrument-scoped. Instrument features may depend
on context outputs through the ordinary dependency mapping; context features
may depend on other context features, but cannot depend on target features.
One transitive closure validates scope, parameters, aliases and cycles and takes
the maximum declared total prior-bar requirement. A rolling transform declares
its total history, including its inputs. The worker restores read-only NumPy
flags after deserialization. Missing injected context fails by feature name;
it never causes a provider to be evaluated against target bars.

The coordinator builds each dense UTC epoch grid in `[warmup_start, study_end)`
using the target's own observation timeframe and the existing complete-bar
resampler. Source close at signal close T is allowed; a later close is not.
Missing slots stay invalid, with no fill or compact-row zipping. Gaps rewarm
the relevant lookback. Warmup yields no evaluated events; the slot closing at
the exclusive end is ineligible. State-entry and terminal outcome boundaries
retain the existing conservative behavior. Unknown context never becomes a
known-false nonsignal control. Arbitrary trusted Python prefix causality cannot
be proved by the framework; test each provider with suffix perturbations.

Every epoch slot exists in `ContextSeries.bars`, including missing observations.
`bars.contiguous_with_previous()` therefore describes slot adjacency; it cannot
detect missing context data. `ContextSeries.valid` owns availability. A rolling
feature must require validity across its entire declared lookback and re-warm
after every invalid slot. For example, a three-observation return declares two
prior bars and uses:

```python
for i in range(2, series.bars.row_count):
    valid[i] = series.valid[i-2:i+1].all()
    if valid[i]:
        values[i] = series.bars.close[i] / series.bars.close[i-2] - 1
```

Initialize `valid` to false and `values` to NaN; also apply the feature's numerical
domain checks. With valid slots `[1,1,1,0,1,1,1]`, output validity is
`[0,0,1,0,0,0,1]`: recovery needs three consecutive available observations.

Built-in `btc_close_return` computes `close[t]/close[t-1]-1` from one explicit
source, requiring contiguous valid slots and positive previous close.
`two_green_volume_btc` adds its strict `> threshold` filter to the existing
two-green/rising-quote-volume condition. Threshold defaults to `0.0`, a return
fraction. `panel_green_fraction` uses all declared members at each slot, with
green defined as `close > open`; doji is not green. `two_green_volume_panel`
adds strict `> threshold`, default `0.5`; equality is false. The panel threshold
must be a finite fraction in `[0,1]`; BTC threshold must be finite. Neither
feature accepts a separate timeframe parameter. Reports disclose membership,
roles, self-inclusion, thresholds, valid slots and policy. Comparing the child
with the inclusive parent is an association, not the filter's causal effect.

Admission order is request/extensions, pinned ready/nonpending pack, exact
target/context resolution, union metadata coverage/units/roles, full-pack
integrity, new root, protected metadata freeze, numerical `context` phase, then
target jobs. Metadata failure creates no root. Context failure/interruption
leaves every target not started, names its context cause and writes no seal.
V2 additionally seals `spec/context.json` admission facts and `context.json`
computed diagnostics. Final data identity includes consumed context fingerprints,
aliases, roles, feature parameters/versions and alignment/missingness policy.
Changing a consumed context value changes identity; an irrelevant append, pack
relocation or worker count does not. `condition_id` retains its existing algorithm;
its global reference is the pair `(run identity, condition_id)`.

Each distinct context source is read once per preparation pass, all selected
timeframes are prepared once, and each distinct feature/timeframe is evaluated
once. Aliases may overlap. A target used as context is read once per role. Raw
context arrays are released after context outputs are built. Workers receive
only target bars and compact aligned feature arrays, without panel cubes or
pack paths. Context memory is additional to the existing W-job bound:
`raw_context_bytes` and `output_bytes` report array sizes, not peak process RSS.
The raw count totals the owned dense grids; transient 5m input/resampling buffers
and Python overhead add memory beyond that count. Provider views are copied into
owned compact outputs, and the recursive evaluator releases its source mapping
without waiting for cyclic garbage collection.

### Freeze and validation API

```python
from tools.pattern_lab.candidate import freeze_candidate, load_candidate, load_validation, run_validation

# Completed development artifacts must already exist. Dates are explicit.
frozen = freeze_candidate(
    study_root=development_study, analysis_root=development_analysis,
    start=evaluation_start, end=evaluation_end, warmup_start=evaluation_warmup,
    output=new_candidate_json,
)
checked = load_candidate(new_candidate_json)  # mapping input is also accepted
receipt = run_validation(
    candidate=checked, data_root=verified_pack, output_root=new_validation_root,
    workers=2,
)
verified_receipt = load_validation(new_validation_root)  # also works after relocation
```

`run_validation` / `validate-candidate` uses recorded extension roots by default.
The optional API `extension_roots={"module": absolute_directory}` overrides only
declared modules in a private recipe copy. Values are nonempty absolute local
directory strings or text `os.PathLike` objects. Partial maps are allowed; two
modules may share a directory. Unknown modules, relative API paths and missing
main/helper files fail before extension import, pack access or output creation.
`None` and an empty map retain the default behavior.

The repeatable CLI option `--extension-root MODULE=LOCAL_DIRECTORY` resolves
relative directories from the current working directory, splits on the first
equals sign, and rejects duplicate keys. Quote values containing spaces. It never
edits the candidate, its ID, required digests or discovery bindings. Copy every
declared helper byte for byte and start a fresh interpreter. For example:

```powershell
& $py -m tools.pattern_lab validate-candidate --candidate C:\research\candidate.json --data-root C:\research\pack --output-root C:\research\validation-new --extension-root "signal=C:\research\moved sources" --workers 2
```

```bash
python -m tools.pattern_lab validate-candidate --candidate /research/candidate.json --data-root /research/pack --output-root /research/validation-new --extension-root signal=/research/sources --workers 2
```

The equivalent API is `run_validation(candidate=snapshot, data_root=pack,
output_root=new_root, extension_roots={"signal": Path("/research/sources")})`;
on Windows use `Path(r"C:\research\moved sources")`. Substitute the candidate's
actual declared module name. The original Windows directories need not exist on
Linux when all unavailable roots are explicitly overridden. Effective roots are
saved in the child request/source records; the parent and embedded candidate
snapshots remain unchanged. Output must not overlap effective source directories.
Receipt publication re-hashes those effective files, including unchanged-location
declarations, so an edit after admission cannot produce a successful receipt.

An absent recorded extension directory now reports the module names and points
to `extension_roots` / `--extension-root`, preserving its original error code and
cause. Changed source bytes still fail the required-generation check; the hint
does not permit a substitute implementation. The
[agent Python example](examples/run_frozen_candidate.py) checks malformed,
duplicate and nonexistent/file-valued override directories before freezing and
supplies an importable main guard for spawned workers. Equivalent commands are:

```text
python -m tools.pattern_lab freeze-candidate --study-root DEVELOPMENT_STUDY --analysis-root DEVELOPMENT_ANALYSIS --start UTC --end UTC --warmup-start UTC --output NEW_CANDIDATE.json
python -m tools.pattern_lab validate-candidate --candidate NEW_CANDIDATE.json --data-root PACK --output-root NEW_VALIDATION_ROOT --workers 2
python -m tools.pattern_lab analysis-report --analysis-root NEW_VALIDATION_ROOT/analysis
```

Both commands emit structured JSON: success 0, invalid input/dependency/failure 2,
busy pack 3, pending update 4, interrupt 130. Freeze verifies metadata and complete
file digests without a pack, table decoding or unconditional PyArrow probe.
It accepts only completed development study v1/v2 plus completed monthly-v2
analysis bound to that exact generation by specification/data/implementation
identities, evidence-view version and evidence map/set. Relocated discovery
artifacts are allowed. Partial, mismatched and validation-origin sources fail.
V1 lifts to v2 with empty context and the same normalized numerical recipe.

The candidate has explicit `schema_version`, `required_code_policy_version`,
`candidate_id`, `recipe`, `split`, `discovery`, `required_code`, `prior_use` and
`provenance`. Recipe contains the external study, resolved semantic study and
family, context admission, full saved analysis request/method and family.
Selection is frozen as explicit canonical IDs with contracts and roles.
Discovery records exact completion digests, source binding and analysis
identities. The candidate ID hashes the acyclic recipe/split/discovery/code
payload and both versions, excluding its own ID, `provenance`, `prior_use`,
names/notes/labels and physical source roots. Numerical parameter and model
setting dictionaries are retained in full, even when a key resembles a label.
The snapshot contains discovery facts, never a future validation seal or a
validation request embedding itself. Loading rechecks shape, consistency and ID.

Historical required-code policy 1 lists `data`, `manifest`; `study.contracts`, `builtins`,
`spec`, `validation`, `extensions`, `observations`, `job`, `runner`, `results`;
`analysis.request`, `family`, `estimator`, `monthly`, `source`, `runner`,
`artifacts`; `study.context` when used; declared extension modules/helpers.
The exact constants are in `candidate.py`. Digests come from producing artifacts;
shared required modules must agree. Missing historical attribution leaves the
artifact readable but requires a fresh discovery generation before freezing.
Validation compares current file bytes before numerical work. Even a comment
edit in a required module expires the generation. Evidence serialization,
transport, locking, candidate orchestration, HTML and Git state are recorded
provenance; report-only changes do not expire a candidate. This is a reproducibility
contract, not a signature, registry or anti-tampering service.

The shared study boundary checks declared bytes before import, then compares the
actual loaded module/helper records with the frozen requirement before pack
preparation, context computation, jobs or output creation. Module names, declared relative paths and exact digests must
agree with unique, complete coverage. Physical roots remain provenance: an
identical direct-study source relocation works even if the old root is absent;
changed bytes fail with the module/helper and expected/actual digests. Strict
saved-study loading and analysis source admission repeat this comparison using
saved attribution only, without current code, imports or original files.

Evaluation must be nonempty, start at or after discovery end, and use aligned,
sufficient warmup no earlier than the protocol floor. Internal reuse stays
entirely in development outside reserve. Reserved evaluation must equal the
whole reserve, later than and disjoint from development. Earlier warmup may
initialize causal features; it cannot contribute events, outcomes or fitting.
Validation embeds the verified candidate and must match its exact recipe,
protocol and split. A bare label, ID string or edited normalized object cannot
bypass admission. Execution and strict source analysis share that policy;
historical reports use saved metadata without a registry, external candidate,
original source, market pack, current method defaults or inference rerun.

Full-year discovery leaves only the full reserve for later evaluation under this
protocol. Shorter discovery permits later internal reuse but does not guarantee
near-year inference support. Short validation remains descriptive; no support
gate is lowered.

Runtime overrides are only physical locations and worker count. Updated packs
are allowed with the frozen membership/contracts/roles/units and adequate
coverage; consumed validation fingerprints are recorded separately from
discovery. The new parent contains `candidate.json`, `status.json`, ordinary
`study/` and `analysis/` children, and final `receipt.json`. Only verified child
seals permit the atomic receipt, which binds exact completion/evidence-set
hashes and candidate ID. A later analysis failure preserves a completed study.
`candidate.load_validation(output_root)` is the supported completion check. It
returns the verified schema-1 receipt only after checking the saved candidate,
period/family metadata, both strict child seals, their source agreement and exact
completion/evidence-set digests. A missing receipt means incomplete even when
`status.json` says completed; malformed or contradictory evidence is a named
data error. Status is diagnostic, never the commit point. The reader needs only
the relocated parent's saved files, without table decoding or execution inputs.
The atomic receipt remains the last publication write. If that write commits
and then raises, an ordinary exception recovers the verified result; interruption
propagates while retaining completed evidence. Without a valid receipt, failure
status preserves the original cause and any completed children.
There is no overwrite, retry, reuse or resume. HTML and the flat
`analysis.load_analysis(...).comparisons()` API include candidate identity,
discovery/evaluation/warmup periods, fixed family and prior-use limitations.

Three-month evaluation retains the 336-day span, 252-active-day and 48-bin
inference gates. Supported matched means/lifts and counts remain useful;
unavailable p-values have named reasons. Unsupported strata retain exclusions
and counts instead of becoming zero. Every declared member stays in the Holm
family, including unavailable ones. No automatic significance or edge verdict
is produced. Fees remain 0.05% per side in the examples, with 1/2/4/8-hour
horizons, primary 4 hours, both directions, no slippage/funding/equity claim.

The operational reserve is prospective, not historically certified untouched:
prototype diagnostics reached approximately 2026-07-19 12:30 UTC, and global
volume ranks/correlations used reserved observations. Freezing does not erase
that use. Actual reserve execution needs a later explicit user instruction and
complete data; the M3b implementation uses synthetic fixtures only.

Saved analysis method validation checks the consumed per-version field shapes
and finite probability domains while allowing additive descriptive metadata.
`SAVED_V1_*` numeric limits are the historical format; launch policy may tighten.
Widening launch domains beyond the saved format requires an explicit format
decision and never changes historical readability.

## Commands

```bash
python -m tools.pattern_lab --help
python -m tools.pattern_lab collect --universe JSON --data-root NEW_PATH \
    --start UTC --end UTC_OR_latest-closed [--okx-rps RATE] [--bybit-rps RATE] \
    [--timeout SECONDS] [--note TEXT]
python -m tools.pattern_lab update --data-root PATH --end UTC_OR_latest-closed \
    [--start EARLIER_UTC] [--okx-rps RATE] [--bybit-rps RATE] [--timeout SECONDS] [--note TEXT]
python -m tools.pattern_lab recover --data-root PATH
python -m tools.pattern_lab abort-update --data-root PATH
python -m tools.pattern_lab import-npz --source-root PATH --output-root NEW_PATH --source-metadata JSON
python -m tools.pattern_lab inspect --data-root PATH [--verify]
python -m tools.pattern_lab slice --data-root PATH --instrument ID --start UTC --end UTC \
    [--warmup-start UTC] [--timeframe-minutes INT]
python -m tools.pattern_lab study --spec STUDY.json --data-root PACK --output-root NEW_RUN \
    [--workers N]
python -m tools.pattern_lab report --run-root NEW_RUN
python -m tools.pattern_lab analyze --run-root COMPLETED_STUDY --spec ANALYSIS.json \
    --output-root NEW_ANALYSIS
python -m tools.pattern_lab analysis-report --analysis-root ANALYSIS
```

`collect` accepts an absent destination, an empty one, or one containing nothing
except the persistent `.pack-lock` file; its parent must already exist and is named
if missing. A ready manifest, a pending journal or any other artifact prevents a
new collect. `update` uses the collector-managed manifest's own roster and cannot
add, drop or relabel instruments, or adopt an archival NPZ-imported pack.

All four collector commands return structured JSON with the operation ID, the
resolved request, the revision before and after, per-instrument added rows, gaps
and coverage, the changed files, and the completion or no-op status. `import-npz`
prints a concise JSON summary. `inspect` is read-only and prints pack metadata,
coverage and verification limitations, checking the pending marker **before** a
manifest is required so an interrupted initial collect still reports its operation,
phase and completed staged instruments; `--verify` additionally checks file hashes,
schema and actual coverage for every declared file. It is an integrity check, not a
promotion of unknown evidence; a normal slice read hashes nothing and loads no
unrelated file. `slice` prints metadata, coverage and the input fingerprint, never
rows or files. `study` runs one event study into a new run directory and `report`
regenerates that run's derived summary and HTML; neither reaches the network, and
help and imports start no job, spawn no process, scan no pack and execute no
extension.

`analyze` reads one completed study strictly, writes one sealed analysis into a
new output root and never modifies the study it read; `analysis-report`
re-renders a sealed analysis from its own artifact alone. Neither reaches the
network, reads a market pack, starts a worker or imports a saved module, and
neither takes a worker count.

JSON goes to stdout and is never polluted by progress logs; diagnostics and
progress go to stderr. A failed collector command prints a JSON object carrying a
stable `error_code` on stdout alongside its stderr explanation; the `study` and
`report` commands do the same; `import-npz`, `inspect` and `slice` keep their
stderr-only error behavior. Exit status:

| Code | Meaning |
| --- | --- |
| `0` | success, including a semantic no-op without a coverage shortfall |
| `1` | inspection verification problems, or a completed publication or no-op with a reported tail shortfall — published does not mean the requested range is complete |
| `2` | invalid request, data or dependency; source failure; missing start coverage; historical conflict; invalid or unrecoverable journal; a `study`/`report` preflight, job, data-admission or report failure, or a recorded failed or partial study; an `analyze`/`analysis-report` invalid request, refused source admission, computation failure or unsealed artifact |
| `3` | pack busy; the rejected caller mutated nothing |
| `4` | a valid pending operation must be recovered or aborted before the requested action, including a research `slice`, a `study`, and a pending **initial** collect that has no manifest yet |
| `130` | a user `KeyboardInterrupt` during `study`, `report`, `analyze` or `analysis-report`, after a best-effort status write and cleanup |

Exit `1` keeps its existing data-command meaning and is never the study-failure
default. A `study`, `report`, `analyze` or `analysis-report` translates an
unexpected execution failure — extension import, an ordinary job exception, a
storage or report error — into a structured JSON status naming the operation,
the phase and the job or analysis identity, while preserving the original
exception as its cause. They share one dispatch set rather than a parallel
exception handler, and collector command behavior is unchanged. A **completed**
analysis artifact exits `0` even when every comparison lacks inferential
support: that is a published result, not a failure.

A detected conflict returns `2` even though it leaves a valid staging journal
behind; a subsequent ordinary update then sees that journal and returns `4`. A plain
`inspect` of a valid pending journal returns its status with `0`, while
`inspect --verify` returns `1` with `checked=false`, `ok=false` and a
pending-operation problem — never a passing certification. Every other read,
including `slice`, checks the pending state **before** requiring a manifest, so a
pending first collect and the known initial journal temporary both return `4`
rather than looking like a missing pack. A malformed journal is invalid input and
returns `2`; a busy root returns `3` before the pending state is consulted. There is no hidden default data root, no default output directory and
no environment-wide output location.

## Verification commands

```bash
export MERLIN_TEST_ROOT="${TMPDIR:-/tmp}/merlin-tests"
python tools/run_tests.py -- tests/pattern_lab
python -m tools.pattern_lab inspect --data-root <pack> --verify
```

```bash
# The declared M3a calibration experiments, once, into an external root:
python -m tools.pattern_lab.analysis.calibration --output-root "${TMPDIR:-/tmp}/pattern-lab-calibration"

# The research-only monthly-jackknife candidate experiment, once, into its own
# external root, and its offline summary rebuilt from that root alone:
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
python -m tools.pattern_lab.analysis.calibration_monthly \
    --output-root "${TMPDIR:-/tmp}/pattern-lab-monthly"
python -m tools.pattern_lab.analysis.calibration_monthly \
    --output-root "${TMPDIR:-/tmp}/pattern-lab-monthly" --summarize-only
```

The event-study cases live in `tests/pattern_lab/test_pattern_lab_study_events.py`,
`_study_model.py`, `_study_admission.py`, `_study_extensions.py`,
`_study_report.py`, `_study_contracts.py` and `_study_workers.py`. The M3a cases
live in `test_pattern_lab_analysis_estimator.py` (the numerical core, with
independent row-level, finite-difference and index-based oracles),
`_analysis_contracts.py` (the request, the resolved family and source
admission), `_analysis_artifact.py` (publication, failure, the seal, relocation,
regeneration and the CLI) and `_analysis_calibration.py` (the calibration
machinery, its versioned protocol gate, its attempt ledger and the corrected
fixture 101; the large declared experiments run once through the command above).
`test_pattern_lab_analysis_v2.py` owns ordinary v2 request/artifact/report
integration, order independence, supported G=13 and research-import isolation.
The monthly admission tests exercise consumed-verifier drift and versioned
research attribution. Run these alongside all existing analysis modules and
`test_pattern_lab_cli.py`; no new Monte Carlo experiment is needed.
`test_pattern_lab_analysis_monthly.py` owns the shared method's focused
checks: the point and monthly-score identities, direct deletion recomputation,
the equal-count reduction and the interval/test inversion, every refusal, the
fixture-102 candle law, its actual condition, emission, outcome and fee
pipeline, the bounded disk-replay proof of its in-memory adapter, the causal
prefix and suffix invariance of the built-in condition and the custom example,
and the frozen matrix's own stopping arithmetic.
`_study_contracts.py` owns the enforced boundary contracts: custom-model evidence
admission and read-side revalidation, completion and partial-inspection
integrity, every accepted request form, used-source attribution, resolved
dependency warmup, failure attribution and bounded evidence reuse.
`_study_workers.py` starts real spawn children through the production
coordinator and owns worker parity, effective capacity, out-of-order completion,
the retention bound, child isolation, the thread policy, failure and
cancellation mapping and coordinator death. Because pytest `monkeypatch` state
is not inherited by a spawned interpreter, its child-local guards live in a
declared temporary test extension that installs them only inside a worker; there
is no production test mode or hook. They generate synthetic packs and trusted extension modules at
runtime under the launcher's external temporary root and never read market data.

```powershell
$py = 'C:\Users\mt\Desktop\Strategy\S_Python\.venv\Scripts\python.exe'
$env:MERLIN_TEST_ROOT = Join-Path $env:LOCALAPPDATA 'Temp\merlin-tests'
& $py tools/run_tests.py -- tests/pattern_lab
& $py tools/run_tests.py -- tests/pattern_lab/test_pattern_lab_lock.py tests/pattern_lab/test_pattern_lab_recovery.py
```

The Windows commands matter because a Linux run does not certify the Windows
`msvcrt` byte-range lock branch or the documented absence of a directory flush.
Ordinary pytest never calls an exchange API. Every response is generated at runtime
through the injectable transport, and the suite additionally installs a default
network denial: the package's default transport and `urllib.request.urlopen` both
fail loudly, so a forgotten injection cannot reach a real venue. The guard is
installed outside `monkeypatch`, so a test's own `monkeypatch.undo()` restores the
guard rather than the real socket path.

## Milestone handoff and known limits

### M5 development prior use, 2026-09-24

The frozen pilot examined 44 explicit trading targets over
`[2025-07-01, 2026-07-01)`, with June 2025 warmup: two-green/rising quote volume
and prior-high breakout (lookback 20), 30m/60m, long/short, fixed horizons
60/120/240/480 minutes (primary 240), and independent ATR brackets at RR 1/2/3.
The 32 fixed comparisons form one Holm family; 1,056 bracket accounts remain
descriptive. This records development data use, not a first-ever-use claim;
historical use is not fully known. Any later hypothesis selected from these
results is post-selection on this development period. The existing disclosure
of prototype use of reserved observations remains in force. This pilot performs
no reserve calculation, candidate freeze or reserve validation.

The full study's recorded identities are:

- Specification: `8a94fac508e6defa488385076101c8f4380bb0b8c0ed6df3687046ed23bd6dd8`
- Data input: `b305e7ad3110d425b69da736f98aa41dda12bc8d7bdcf5fda524ec8fc5cd79f3`
- Implementation: `30b03a64357fabd25beb13ec7740e64157e1843ce4e43daa9c1dd448cd9fcca6`

Local ignored evidence lives at
`docs/_work/pattern-lab-runs/T08-260924T115803Z/full` and
`docs/_work/dev_02_pattern-lab/T08_evidence/artifact-index.json`;
the local handoff `docs/_work/dev_02_pattern-lab/T08_agent-answer.md` and acceptance
review `docs/_work/dev_02_pattern-lab/T08_tech-lead-review.md` record verification,
resources, comparisons and limitations. These ignored artifacts may be absent in
another checkout; the tracked requests and extension define the reusable workload,
subject to the identity limits above. M5 is accepted at `d423016` for this workflow.
The subsequent whole-architecture audits informed T09 and T10; their accepted
implementation scopes are described above. Resume remains deferred.

The Windows source binding was checked before acceptance: all 38 raw source
hashes match the pilot, and their content matches the committed Git blobs after
CRLF-to-LF comparison. This review comparison does not change runtime digest rules.
The full pilot took about 348 seconds through verification; about 216 seconds
followed the final job bundle. T10 bounds coordinator metric batching and removes
the duplicate final analysis admission; these changes are accepted at `4dcfb9e`
for their documented numerical and integrity scope. Windows subset measurements
and Linux saved full-pilot metric recomputation confirm exact result preservation
and reduced decoding. These measurements do not rerun or revise the historical
trading pilot.
The owner later confirmed correct appearance of both T10 HTML report previews;
this does not retroactively certify rendering of the original M5 pages.
The Windows offline probe observes
Python audit events/imports, not Arrow-native filesystem opens; the independent
Linux review separately reports zero pack/extension accesses in a syscall trace.
Stop probes establish interrupted status and cleanup at job/publication entry;
their short latency does not measure interruption of long native calculations.
Monitoring overhead was not isolated from the reported wall time.

For this fixed-model nonsignal family, the 32 directional members form 16
long/short mirror pairs with effectively equal two-sided raw p-values. These are
16 distinct contrasts, still dependent across horizons and signals, not 32
independent confirmations. Both negative directional net means reflect costs as
well as small gross effects. The frozen 32-member Holm family remains unchanged;
any future deduplication must be predeclared rather than selected after results.

M1a defines the schemas and the reader; M1b adds the collector, the exclusion lock
and the recovery contract; M2a adds the sequential event study, its evidence and
its report, and composes the per-series data fingerprint with the selected
universe, roles and settings into run identity. M2b adds the bounded spawn pool
and `workers=1/2` equivalence. **M3a adds matched controls and calibrated
inference over a completed study**; M3b implements explicit external-series/panel
feature context and a frozen-candidate validation path, accepted at `908efb4`
for its documented research scope and supported extension-loading routes.
M4 owns bracket execution, sizing, leverage, expiry and the interpretation of the
stored instrument rules. M2b block A enforces the boundary contracts M2a
advertised but did not check; block B adds the bounded spawn pool and the
`workers=1`/`workers>1` equivalence.

Known limits of these milestones:

- **M3a is accepted at `9fe7816` for its approximate development-screen scope.**
  New v2 analyses use monthly jackknife, which passed the declared synthetic
  screen at twelve monthly clusters against an 8% upper-bound envelope, not
  certified nominal 5% control. Arbitrary dependence across months is uncovered.
  Explicit v1 keeps the legacy failure: 11/15 checks, about 7.5-8.3% rejection
  and noncoverage on persistent-signal fixtures. A nominal Holm rejection from
  either method is not a validated edge. M3b is accepted at `908efb4` within its
  documented limits; M4 sequential brackets are accepted at `c26334e` for their
  descriptive scope. Bracket inference and frozen-candidate validation remain
  unsupported. Windows symlink checks were unverified at those historical
  milestone acceptances; the T01A preservation gate at `41b1f34` subsequently
  verified them with a symlink-capable token (see the T01A section above).
- **A seven-day block does not control error under dependence substantially
  longer than a week**, and the measurements above show it is already
  anti-conservative at the declared signal persistence. The tracked
  long-dependence experiment measures the worse case at daily AR 0.9 (8.3% and
  11.1% rejection at signal persistence 0.70 and 0.97); it sits outside the
  admitted-null envelope, and the
  software does not detect such dependence automatically in a real run. No
  automatic AR fitting, ACF-based refusal rule, alternate block length or
  runtime sensitivity menu exists, and a longer block is not automatically a
  cure because it also reduces the number of draws.
- M3a admits only the built-in fixed-horizon model. A custom model is rejected
  clearly rather than interpreted, and there is no inferential plugin system.
- Matching is conditional on instrument and UTC calendar month only. It does not
  remove every market regime or historical universe-selection bias, and the
  support gates are not stationarity tests.
- The near-year admission window (336 grid and supported-span days, 252 joint
  active days, 48 populated full seven-day bins) is a bounded-usage decision.
  Shorter or sparser studies stay descriptively usable and publish no p-value or
  confidence interval; zero-contribution padding never restores availability.
- Reusing the scalar aggregation later does not validate M4 sequential trading
  comparisons: occupancy, controls and sizing need their own model-specific
  estimand.
- An analysis assumes cooperative immutable input. The source binding is
  verified twice, but this is not an adversarial filesystem security model, and
  there is no lock, recovery journal, retry or resume for an analysis.

- Parallelism is a bounded instrument-job pool, not a scheduler: there is no
  adaptive scheduling, no automatic worker-count tuning, no worker replacement,
  no task retry and no resume or reuse of an earlier run.
- The retention bound counts jobs, not bytes. IPC and pickle copies add a
  bounded constant factor, and exact summary quantiles keep separate per-group
  samples, so it is not a whole-run RAM guarantee.
- Child thread evidence is startup policy plus what Arrow reports. BLAS runtime
  thread limits are not observable from Python here and are not claimed to be
  measured on either host.
- Cleanup guarantees cover handled failures and interrupts. After a `SIGKILL` of
  the coordinator only the smaller contract holds: the OS releases the pack
  guard and no child reads, writes, publishes or completes anything.
- The internal deadlines above are failure detectors and are not configurable.
  A single instrument job that needs more than one `take()` wait, or a pool that
  cannot start within the startup bound, fails the run rather than continuing.
- Abandoning a result pump blocked on a truncated IPC frame is a deliberate
  exceptional exit. It bounds the coordinator, but it does not guarantee that
  every daemon thread and buffer is reclaimed inside a long-lived embedding
  process; passing process-exit tests are not proof of that.
- Read-side custom-evidence validation is structural and value-level. It proves
  that a saved sample is complete and coherent against the run's own frozen
  family and saved anchors; it cannot prove that a model's numbers are right.
- Metric batching bounds additional retained inputs as described above; a single
  oversized group and exact summary samples across instruments remain outside a
  total-process memory guarantee.
- M2a is descriptive: no p-value, confidence interval, significance badge, edge
  verdict, matched control or automatic winner selection exists there. Those
  live only in an M3a analysis artifact, which adds no automatic practical-effect
  threshold, practical rejection verdict, candidate promotion or winner sorting
  either.
- Source integrity is a digest check over cooperating stable files. It is not a
  sandbox: trusted Python can still open paths of its own, and arbitrary
  causality cannot be proved by shape checks.
- A study's real-pack evidence covers only the intervals its protocol admits;
  gap, feature-reset and omitted-group behavior is covered by synthetic fixtures.

- No historical-value repair operation: a conflict is reported and blocks
  publication, and there is no force or overwrite-history switch.
- No roster editing: an unavailable or delisted member blocks the whole all-roster
  update, and the bounded workaround is a corrected roster in a separate new root.
- Recovery covers tested process interruption, not arbitrary disk corruption or
  unsupported power-loss behavior. A lost applying-stage artifact whose destination
  is not already the new digest is unrecoverable in place.
- Windows has no supported directory flush, and the Windows OS lock branch is not
  certified by a Linux test run.
- Fully read-only mounted packs are unsupported, because every pack-level operation
  opens the in-root `.pack-lock`.
- No downloader worker pool, adaptive request scheduler, CSV adapter or second
  NPZ research reader. Funding/OI use the separate auxiliary snapshots below.
- Unknown source closure for the prototype NPZ pack is unchanged; only re-collected
  data carries verified closure evidence.
- Existing Merlin CSV behavior is unchanged, and Merlin still does not import
  Pattern Lab.

## Auxiliary snapshots and composable account entry filters (T03)

`tools.pattern_lab.auxiliary` provides `collect_auxiliary(request, output_root=...,
previous_root=None, client=None)`, `load_snapshot(root)`,
`inspect_auxiliary(root, verify=False)` and `publish_snapshot(series,
output_root=..., provenance=None)` for explicit normalized offline inputs.
Only collection accesses HTTP. Studies, readers, verification and reports are
offline. Bybit USDT linear perpetual Funding/OI are the initial live adapters;
no collection is implicit in a study. Funding never changes cashflows.

### Collection and snapshot contract

Collection request `pattern-lab.auxiliary-collection-request.v1` is closed:
`schema`, `provider` (`bybit`), `series` (nonempty list). Every series has exactly
`seriesId`, `contract`, `typeId`, `interval`, `startUtc`, `endUtc`, `tailMarginMs`,
`baseMultiplier`. Names and UTC-qualified `[startUtc,endUtc)` bounds are explicit.
`typeId` is `settledFunding` or `openInterest`. Funding interval is null; OI
requires `5min`, `15min`, `30min`, `1h`, `4h` or `1d`. OI observations must be epoch
multiples of the selected interval. Live preparation sampled only 5min/1h/4h phases;
fixtures establish the implemented convention for all six, not live certification.

Example bounded collection request (execution needs a separate data assignment):

```json
{"schema":"pattern-lab.auxiliary-collection-request.v1","provider":"bybit","series":[
  {"seriesId":"pepeFunding","contract":"1000PEPEUSDT","typeId":"settledFunding","interval":null,
   "startUtc":"2025-07-01T00:00:00Z","endUtc":"2025-07-03T00:00:00Z","tailMarginMs":3600000,"baseMultiplier":1000},
  {"seriesId":"pepeOI","contract":"1000PEPEUSDT","typeId":"openInterest","interval":"1h",
   "startUtc":"2025-07-01T00:00:00Z","endUtc":"2025-07-03T00:00:00Z","tailMarginMs":3600000,"baseMultiplier":1000}
]}
```

```text
python -m tools.pattern_lab aux-collect --request auxiliary-request.json --output-root NEW_SNAPSHOT
python -m tools.pattern_lab aux-collect --request extension-request.json --previous-root OLD_SNAPSHOT --output-root NEW_SNAPSHOT
python -m tools.pattern_lab aux-inspect --snapshot-root SNAPSHOT --verify
```

The shared `exchange_data.HttpClient` provides finite timeout (20 s), default
2 requests/s and at most five attempts, including documented business errors;
the adapter adds no nested retry budget. Metadata and server time use existing
Bybit methods. Explicit ends later than server time minus the declared margin
refuse rather than shorten. Minimum margin: one OI interval or one hour for
Funding. These are assumptions, not measured maximum publication delays.
Funding pages descend with oldest-1; a short nonempty page is not exhaustion.
OI uses bounded fixed ranges and progressing cursors. Each attempt records URL,
parameters, time, response size/hash and outcome, without persistent raw responses.
Collection is serial with 200-row pages, at most 10,000 pages/2,000,000 rows per
series. Failures after output admission leave a small failure receipt and no seal.

Snapshot schema is `pattern-lab.auxiliary-snapshot.v1`. Exact members are
`manifest.json`, `provenance.json`, `completion.json` and each series'
`series/<seriesId>/{series.json,rows.parquet,receipt.json}`. Tables are typed
int64 timestamps and nullable float64 fields; synthetic event types also have
stable string event IDs. JSON is bounded at 16 MiB and a table/member at 512 MiB.
Readers reject unsafe/colliding names, symlinks, extra/missing members, invalid
schema/units/values and hash/size mismatches. Parquet/NPZ never deserialize pickle.

Normalized Funding rows: `observedAtMs`, `fundingRate` (signed dimensionless
**rate per settlement**, not hourly/annualized). OI rows: `observedAtMs`,
`singleOpenInterest` and `openInterest` (nonnegative native base-unit levels,
respectively one-sided and two-sided). The selected feature initially uses
`singleOpenInterest` with no half-of-other-field fallback. Null is unavailable;
present nonfinite/malformed values refuse the page. Exact doubling is not assumed.
Contract multipliers are explicit metadata, never applied to Funding rates or
silently converted level units. Bybit `1000PEPEUSDT` and `SHIB1000USDT` mappings
must be explicitly supplied; target names are not an automatic mapper.

Series descriptors have closed fields `seriesId`, `provider`, `providerVersion`,
`venue`, `contract`, `market`, `baseUnit`, `baseMultiplier`, `interval`, `type`,
`units`. Type descriptors declare schema/version, kind, numeric fields, record
key, economic definition, population where relevant, time/coverage semantics,
supported transforms and nonnegative constraints. `model.TYPES` and
`collect.PROVIDERS` are small explicit Python registrations. An alternative
Funding adapter needs no exchange branch in execution/report code. Tests register
a sampled ratio with an explicit population and an event stream with distinct
same-millisecond IDs; they are not production collectors.

Series semantic identity hashes canonical descriptors, sorted normalized rows
(including null masks), and merged observation-time coverage spans. Snapshot
content identity hashes the sorted series IDs/content hashes. Provenance identity
hashes the exact non-seal member size/hash map. Request timing, fetch clocks,
response hashes, page order and transport bytes do not enter semantic content.
Identical content/coverage can therefore have new provenance but the same pin.

Updates always create a new root. Each explicitly extended series re-fetches at
least the prior end's final **prior** margin, clipped to the original start;
wider repairs are permitted. New overlap keys are counted as late arrivals.
Identical duplicates collapse; changed/disappearing old keys and conflicting
duplicates refuse. Populating an old null field counts as a changed record.
Undeclared old series copy unchanged; newly declared series need not re-fetch
others. No-op updates may have new provenance. Coverage is unioned only from
successful requested spans; listing gaps and missing OI slots stay visible.
Finite margins/overlaps cannot prove that no still-later publication is missing.
Inspection reports observed spacing as description, never a historical schedule.

### Closed account-study request v2

`pattern-lab.account-study-request.v2` retains every v1 root field and adds the
required `auxiliaryInputs` list. All allocations also add `auxiliaryFeatures`
(possibly empty). Existing native `features` remain OHLCV-only. All unknown keys
refuse. Native policies, protocol/reserve boundaries and window semantics remain.

Each auxiliary binding has `inputId`, `snapshotId`, `expectedSnapshotContentId`,
`coveragePolicy` (`requireComplete` or `allowUnknown`), and `sources`. `sources`
is either `{"*": source}` for one fixed source or an exact target-ID mapping
covering every target. Each source has exactly `seriesId`, `provider`, `venue`,
`contract`, `typeId`, `field`, `interval`, `unit`, `baseUnit`, `baseMultiplier`.
All facts must match a verified snapshot; no guessed or missing mapping is used.

Each auxiliary feature declares `featureId` (unique local name), `bindingId`,
`transform`, `version` (`1`), `field`, `publicationLagMs`, `maxAgeMs`,
`lookbackMinutes`. `auxiliaryLevel` requires null lookback. `auxiliaryChange`
uses an exact positive OI lookback in minutes, divisible by sampling interval;
the denominator must be positive and all intermediate selected samples valid.
No nearest-neighbour lookback, interpolation or implicit zero is used.

`haRun` declarations stay as in v1. New entry provider:

```json
{"providerId":"scalarCondition","version":"1","featureId":"fundingLevel",
 "long":{"operator":"gt","threshold":0},"short":{"operator":"lt","threshold":0},
 "stop":{"providerId":"realSwingAtr","atrRequestId":"atr","swingBars":2,"atrMultiplier":1}}
```

Scalar entries support fixedBracket only and do not require an HA feature.
Conditions are strict gt/lt with finite thresholds; null disables that direction.
Signals pulse only on consecutive known false-to-true target decisions, never
first-known after a gap. Evaluation spans preparation before applying account
windows, so a window restart cannot manufacture a pulse. ATR and real-price
contiguous swing stops use the existing native preparation/executor.

V2 `entryFilter` is null, a named component, or `{"allOf":[components...]}`.
A candle component adds `componentId` to the v1 candleDirection declaration.
A scalar component has `componentId`, `providerId:"scalarCondition"`, `version`,
`featureId`, `long`, `short` (same conditions, no stop). Groups are flat/nonempty,
with unique IDs and canonical ID order. No component short-circuit hides evidence.
Every component must be known/fresh and allow the side. Unknown yields false
permissions; a null side is blocked, not an unknown bypass. Absent filters remain
unrestricted. Filters affect fresh entries only, never occupied-position exits.

Call `run_account_study(..., auxiliary_roots={"aux": snapshot_path})`, or pass
repeated `--auxiliary-root ALIAS=PATH` to `account-study`. The alias set must match
the request exactly; locators never enter economic identities. Pin/mapping/unit/
path/unused-binding/static warmup errors fail before output or workers. OI change
requires lookback + sample interval + lag of declared warmup; scalar crossing
also reserves the preceding target close. Irregular Funding needs an antecedent
observation, whose presence cannot be guaranteed by a guessed cadence.
`requireComplete` rejects any unknown/stale observed research decision;
`allowUnknown` retains and blocks them. Both reject zero usable research overlap.
These data-dependent checks occur during preparation and leave failed unsealed
runs. Native input prep and bounded direct/AccountJob spawn dispatch are reused.

### Availability, evidence and verification

Availability is observation + declared nonnegative lag; expiry is observation +
positive maxAge, exclusive, with maxAge > lag. Example OI lag is at least five
minutes, an assumption rather than measured latency. Uncovered observation spans,
missing expected samples, invalid fields and final coverage ends create unknown
markers on the same shifted clock. A gap starting at g clips prior validity to
g+lag, never raw g. Unknown wins equal availability; ending a gap cannot revive an
older Funding state. Latest unknown/expired state never falls back to an old valid
one. StateRows' computational envelope includes lagged markers and is distinct
from raw coverage. Component evidence retains real source identities, timestamps,
before-first/unknown/stale reasons and known zero/neutral states.

The event helper counts/sums only fully covered `[b,b+w)` buckets. Covered-empty
is zero; uncovered is unknown. Observation is b+w, availability b+w+lag, and
validity ends by the next bucket availability or nominal expiry. A boundary event
belongs to the next bucket. No event forward-fill or production event feed exists.

V2 projects even one filter onto `derived-target-decision.1`: sourceIndex is the
target ordinal, observed/available times are the decision, validity decision+step,
reason 0 known or 2 unknown. These are **derived evaluation facts**, not exchange
publication times. Real source facts stay in component evidence. Composition and
consumed auxiliary input identities bind commands even when booleans do not change.

V2 study/seal uses `pattern-lab.account-study.v2`: formatVersion 3 for new
containers and formatVersion 2 for retained directories. Closed
account-record.v1/account.json remains unchanged. Required shared members include
`dependency-links.json` (`pattern-lab.account-dependency-links.v1`, `accounts`
keyed by account key), all native source grids, `dependencies/<sliceId>/dependency.json`
and `components/<evidenceId>/{components.json,arrays.npz}`. Links have exactly
`nativeGrids`, `dependencies` (binding->slice ID), `componentEvidenceId`.
Standard and debug both retain everything required for offline provider checks.
Rows, grids and components are shared across windows, not duplicated per account.

`study.inputs` is closed `{native,auxiliary}`. Auxiliary facts include resolved
target/allocation/binding, descriptor/unit/field, transform/availability, consumed
slice fingerprint and parent content pin. `dataInput` hashes the complete object;
readers reconstruct it from links. `provenance.json` separately retains checked
parent content/provenance IDs. Consumed fingerprints exclude parent IDs and
unrelated future rows. Recollection with identical content needs no request edit;
a future parent append changes request/dataInput pins while earlier commands can
stay identical. Full parent provenance is not independently authenticated from a
slice and parent hash alone. No Merkle-proof claim is made.

`verify_account_study` explicitly reconstructs native PreparedInput/features,
auxiliary states/components/projection and all provider commands, checks exact
regenerated identities and reports the first differing named array/metadata, then
calls the unchanged account validator. Ordinary loading verifies integrity,
identities, dependencies and projection without repeating full preparation.
Old v1 reading/rebuild paths stay closed; old saved summaries are not changed.
V1 rebuilds still produce metrics.v2. V2 produces `pattern-lab.account-metrics.v3`
with unchanged T02 formulas and one versioned auxiliary metadata block. New v2
implementation/derivation attribution includes the auxiliary Python closure.

Runnable public example, including from an external directory with PYTHONPATH
unset (use the required interpreter and repository's absolute script path):

```text
python /path/to/merlin/tools/pattern_lab/examples/account_auxiliary_synthetic.py --output-root NEW_EXTERNAL_ROOT --workers 6
```

It creates only deterministic integer/dyadic inputs, two targets, two overlapping
windows and baseline/Funding/OI/combined/scalar allocations, then fully verifies
and exports a standard bundle. It has no test/ignored-work dependency or network
call. Exact Windows bundle identity regeneration on Linux is a required check
for this fixture, not a universal portability claim. Metrics use the existing
1e-9 relative / 1e-8 absolute tolerances; counts/labels/stored IDs remain exact.
Owner visual confirmation is separate from Python/Node checks.

Deferred: Funding normalization/cashflows, slippage, margin/liquidation fills,
automatic mapping/filter search, universe selection, live services, persistent
raw-response diagnostics, production ratio/event/OKX collectors and new statistics.

## Monthly universe selection v1 (T04A)

The v1 route in `tools.pattern_lab.selection` is a separate offline stage over a completed native
v1/v2 account study. It selects instruments for one allocation using completed
calendar-month history. It never reruns an account, changes a trading allocation,
reads a market pack, carries capital or charges another terminal fee. Every
monthly parent account starts flat at its original capital C; profits are
withdrawn and losses replenished before the next month. This is a fixed-reference
monthly-reset experiment, not a self-financing compounded portfolio.

```python
from tools.pattern_lab.selection import (
    normalize_selection_request, run_selection, load_selection, verify_selection,
    rebuild_selection_report, export_selection_bundle, import_selection_bundle,
    Scorer, Score, check_deterministic, check_prefix_invariance,
)
selected = run_selection(request, parent_root=parent.root, output_root=new_run)
verified = verify_selection(selected.root, parent_root=parent.root)
rebuild_selection_report(selected.root, output_root=new_report)
export_selection_bundle(selected.root, zip_path=new_zip)
relocated = import_selection_bundle(new_zip, output_root=new_import)
```

Readers expose `root`, `selection`, `ledger`, `scores`, `results` and `summary`;
document properties return independent mappings/lists. Normalization accepts a
mapping, JSON path or immutable `SelectionRequest` with `document` and `identity`.
Physical parent/output paths are API arguments, not request parameters. All
destinations must be new and disjoint from their inputs, with no symlink paths.

### Closed request and causal scorer interface

The complete request schema is `pattern-lab.selection-request.v1`. The following
example binds an already completed seven-month parent; hashes come from that
exact artifact, not a regenerated equivalent. Every shown key is required except
`notes`. `kValues` applies to every selector.

```python
from tools.pattern_lab.account_study.common import file_hash
request = {
    "schema": "pattern-lab.selection-request.v1", "selectionId": "monthly-review",
    "parent": {**parent.study["identities"],
               "completionSha256": file_hash(parent.root / "completion.json")},
    "allocationId": "monthly",
    "monthWindows": [{"windowId": f"m2020{m:02d}", "month": f"2020-{m:02d}"}
                     for m in range(1, 8)],
    "evaluationMonths": ["2020-05", "2020-06", "2020-07"],
    "pool": {"historyMonths": 4, "minObservedBarsPct": 99.0},
    "selectors": [
        {"selectorId": "consistency", "scorerId": "historicalConsistency4m",
         "version": "1", "parameters": {}},
        {"selectorId": "mean", "scorerId": "meanMonthlyReturn",
         "version": "1", "parameters": {"months": 2}},
        {"selectorId": "positive", "scorerId": "positiveMonthCount",
         "version": "1", "parameters": {"months": 4}},
    ],
    "kValues": [2, 8], "capitalMode": "fixedReference", "referenceCapital": 10000.0,
    "randomControl": {"seed": 2026, "replicates": 12},
    "notes": "Synthetic monthly reset; descriptive only.",
}
```

`parent` has exactly specification/dataInput/implementation/completionSha256.
`monthWindows` rows have windowId/month; UTC `YYYY-MM` labels resolve to full
calendar boundaries, checked against the parent's exact window records. Declared
months and evaluation months are independently contiguous and unique; normalization
sorts them chronologically. Selectors sort by selectorId, K values numerically.
All roster tickers are admitted. The allocation's policy, timeframe and capital
must agree across used accounts; referenceCapital must equal native C.

Reject unknown keys, duplicate equivalent selectors, booleans as integers,
nonfinite/unsupported values and insufficient declared pre-evaluation history
before output. History must cover every declared scorer lookback. A particular
ticker's missing history is ineligibility, not an excuse to move the start or
search further back. Runtime scorer failures leave diagnostic status and no seal.

Built-ins, all version `1`, have descending numeric keys:

| Scorer | Parameters | Ordered key |
| --- | --- | --- |
| historicalConsistency4m | `{}` | strictly positive count, worst monthly return, mean return over four completed months |
| meanMonthlyReturn | positive integer `months` | arithmetic mean monthly return |
| positiveMonthCount | positive integer `months` | strictly positive count |

Keys use unrounded values and canonical month order with `math.fsum`. Exact tuple
equality defines ties; canonical ASCII instrument ID ascending breaks every tie.
historicalConsistency4m is not IS/OOS transfer consistency. No built-in profitability,
minimum-trade or liquidity gate exists. Known zero returns participate normally.

Experiments import their own trusted Python code and pass
`scorers={"x.name": Scorer(...)}` to run/deep verify. A `Scorer` declares scorerId,
version, normalizeParameters callable, lookbackMonths callable, ordered keyNames
tuple, score callable, sourceFiles `{logicalPortableName: localPath}`, and optional
needsBars boolean (default false). Experimental IDs must start `x.` and cannot
override built-ins. Sources are explicit, not discovered or imported from evidence.
The callable receives `(view, normalizedParameters)` and returns one `Score` per
common-pool instrument. `Score` fields are instrumentId, eligible bool, finite key
tuple (or null when ineligible), reason (nonempty only when ineligible), and finite
strict-JSON components. Omissions, duplicates and extra instruments are errors.
Keys/components require plain Python `int`/`float`; convert NumPy scalars with
`int()` or `float()` in the scorer. There is no implicit scalar coercion.

Views expose instruments/monthLabels tuples, cutoffMs, `months(instrumentId)`
immutable mappings and, with needsBars, lazy `bars(instrumentId)`. Each view owns
only its declared lookback, even when common eligibility requires more history.
Monthly views exclude whole-run account hashes. Native bars include immutable
bytes-backed int64 timestamps (opens), float64 OHLCV values, stepMs and coverage
metadata; every bar close is <= cutoff and no earlier-than-lookback row is exposed.
There is no reader/path, future backing array or auxiliary input route. Per-call
digests detect mutated views; copies isolate later calls and the parent. This is
trusted in-process Python, not a sandbox. `check_deterministic` and
`check_prefix_invariance` support bounded scorer tests with supplied causal views.

Experimental parameter normalization runs at admission, never on offline load,
import or rebuild. Those operations validate stored parameters structurally as
strict JSON. Saved contracts retain normalized lookbackMonths, keyNames and
needsBars. Source files are LF-hashed before/after execution; matching deep verify
checks source hashes before normalizing/scoring and rechecks contracts and outputs.
A comment-only source edit changes implementation attribution, not specification
identity. Behavioral changes require a new explicit scorer version. Absent
experimental code is labelled storedOutputsOnly; supplied mismatching code fails.
The entire normalized contract (lookbackMonths, ordered keyNames, needsBars)
must be identical across evaluation months of each selectorId. Different selectors
may have different contracts. Generation and offline validation check this before
portfolio recalculation, without importing absent scorer code.

### Ledger, eligibility, capital and controls

The ledger is keyed by allocationId/instrumentId/month. It reads full-precision
native accounts, one at a time, retaining no full-roster collection of trade
tables. One helper uses `netPnl = finalBalance - initialCapital` and, for observed
accounts, `returnPct = (100.0 * netPnl) / initialCapital` in exactly that order.
NoObservedBars has null economic return even if native cash equals C. Observed
zero-trade and all-rejected months can be valid zero, with diagnostics retained.

Common eligibility requires observed coverage in each immediately preceding
history month. A scorer may add explicit method ineligibility; Top-K, all-eligible
and Random-K then share that same final pool. Freeze membership, ranking and draws
before consulting evaluation results. All three monthly portfolio results use
one pool-wide validity mask: every pool member must be closed, have observed bars
and satisfy `100 * observedBars >= minObservedBarsPct * expectedBars`. There is
no extra edge-exactness veto. Head/tail/interior gaps have the same coverage rule;
their distinct counts and native forced exits remain visible. A missing unselected
pool member also makes Top-K unavailable. Unknown PnL never becomes idle cash,
replacement, a smaller denominator or retrospectively changed membership.

Top-K and Random-K fund min(K,N) native slots at C, retain K-min(K,N) idle slots,
and divide `100 * sum(native netPnl)` by planned K*C. All-eligible divides by N*C
when N>0 and displays that different capital. An empty pool is an explicit valid
zero-return cash month for every series, including zero-funded all-eligible.
Invested-capital returns are secondary. Fees, fills and terminal exits are used
exactly once from the native ledger. No account scaling/reexecution is involved.

`cumulativeReturnPp` is the sum of monthly return percentages, not compounding or
annualization. All-eligible PnL cannot be divided by one arbitrary denominator
when N varies. Full-resolution curves combine native synchronized bar-close equity
minus C over each month's planned capital, add preceding monthly returns and
start at zero. `maxDrawdownPp` is the maximum peak-to-trough difference of this
curve, not ordinary capital-relative Max DD %. Only the accepted synchronizer's
provably flat cash may fill missing price slots.

Any unavailable month makes full-period totals/distributions/DD null. A separate
matchedAvailableMonths block lists the identical valid month set for selected,
all-eligible and every replicate, with omitted reasons and used/requested counts.
It permits labelled subtotal distributions, never bridged drawdown. No valid
months means null returns/quantiles/comparison counts. Display paths are separate
monthly fragments in an incomplete period.

Hash draw v1 is exactly semantic_digest(`["random-k.1", seed, replicateIndex,
month, instrumentId]`), with integer seed/index, zero-based replicateIndex,
UTC YYYY-MM month and canonical instrument ID. Sort lowercase digest then ID
ascending and take min(K,N). Identical pools share order and K variants are nested.
The request's seed/count are never silently changed. Replicates are whole schedules,
not new seeds after outcomes. Quantiles linearly interpolate at `(n-1)*q`.
Descriptive below/equal/above counts use
`abs(a-b) <= max(1e-9*max(abs(a),abs(b)),1e-8)` for equality in Python and JS;
this tolerance does not affect ranking. No p-value or independent-tests claim.

A split boundary tie retains its exact key, all tied members, available slots
and chosen IDs. tieNeutralExpectedReturnPct replaces that group's selected PnL
with `slots/groupSize * sum(group PnL)` plus untied PnL, over K*C. It is a
descriptive expectation, not a separate execution or risk estimate. Without a
split tie it equals selected return; unavailable evaluation remains null.

### Evidence schemas and verification

Selection root/envelope schema is `pattern-lab.universe-selection.v1`, formatVersion
1. Parent schemas, source files and seals are untouched. Required members:

| Member | Closed fields / invariant |
| --- | --- |
| selection.json | schema, formatVersion, request, roster, allocation, identities, implementation; one sorted full roster and exact parent allocation |
| ledger.json | ordered month/instrument rows: allocationId, instrumentId, month, windowId, accountKey, accountId, startMs, endMs, stepMs, initialCapital, finalBalance, netPnl, returnPct, trades, fees, forcedExits, sizingRejections, sizingRejectionCount, terminalStatus, available, reason, requestedStartMs, requestedEndMs, firstObservedOpenMs, lastObservedCloseMs, expectedBars, observedBars, missingBars, missingHeadSlots, missingTailSlots, missingInteriorSlots |
| scores.json | ordered selector/month batches: selectorId, month, cutoffMs, historyMonths, contract, commonPool, commonExclusions, barDependencies, rows; complete one-row-per-common-pool score set |
| paths/YYYY-MM.npz | int64 `times` at every scheduled target close; float64 `pnl` matrix in roster order, native equity minus C; no pickle |
| results.json | schema selection-results.v1, comparisons; selector/K records contain month rows, fullPeriodAvailable/fullPeriod, randomFullReturnPp/randomFullDistribution, matchedAvailableMonths, underfilledMonths, emptyPoolMonths |
| curves.npz | complete selected/all-eligible monthly time/value arrays, named by semantic_digest([selectorId,K,month,series]); unavailable arrays empty; no Random-K bar paths |
| status.json | state complete, ledgerRows, scoreBatches, comparisons, all checked against evidence |
| provenance.json | parentRoot physical locator only; not an economic ID |
| derived/summary.json, report.html | sealed original summary and standalone report; rebuilt only into new directories |
| completion.json | schema, formatVersion, members (bytes/sha256); published last, excludes itself |

ForcedExits has gapBoundary/terminal count/netPnl. Sizing reasons are exactly
zeroQuantity, belowMinQuantity, belowMinNotional, leverageCapExceeded,
leverageUndefined, nonpositiveCapital and invalidRiskDistance. Missing interior
slots equal missingBars-head-tail; when empty-account edge counts overlap the
derived interior count is null. Score barDependencies retain instrumentId,
startMs/endMs, stepMs, rows and sliced timestamp/value hashes. Portfolio month
rows retain pool, ranking, availability/reasons, selected/allEligible/random
membership and capital/PnL/fees/trades/rejections/forced exits, tie evidence,
curve references and common/method exclusions. Random rows have replicateIndex.
Reconstruction checks the closed derived numeric/summary structure, not only
final PnL. HTML member hashes are checked, but a coherently resealed HTML edit is
not independently authenticated by loading. Rebuild regenerates HTML; arithmetic
and summary consistency checks do not imply HTML authenticity.

Specification identity excludes notes and paths. Data-input identity binds exact
parent pins, allocation, ledger, full native monthly path contributions and native
bar dependencies. Implementation attribution records all selection Python/JS,
consumed existing helper source closure, Python/library versions and separately
declared experimental hashes. Original parent identities remain exact. Extending
a parent changes its dependency identity; causal-prefix checks compare earlier
scores/exclusions/schedules rather than whole-run identity.

Load checks exact members, hashes/sizes, schemas, IDs, relationships, ledger/path
shape and coverage, saved score contracts, built-in score recomputation, schedules,
controls/arithmetic, full curve arrays and summary consistency. It imports no
experimental code and reads no parent/market data. Rebuild reconstructs from the
same retained evidence and writes fresh derived files, labelling experimental
logic as stored outputs. Deep verify requires the exact parent, calls the accepted
full account validator, rederives ledger/paths/built-ins and optional matching
experimental scorers, and checks every resulting fact. Retained outputs alone
cannot prove arbitrary external scorer logic or authenticate a forged parent.

ZIP import/export uses the identical sealed member set and directory validator,
checked fresh staging, streamed extraction and SHA/CRC/size checks. Reject traversal,
duplicates, case/NFC aliases, file-directory collisions, symlinks and non-file
members. Bounds: 10,000 sealed members, 16 MiB per JSON, 256 MiB per file/expanded
array archive, 1 GiB total sealed payload. These are resource refusals, never silent
reductions in declared K or replicate counts. Receipts stay outside sealed runs.

### Run capacity planning

`selection.capacity.results_capacity(normalizedRequest, roster)` returns an
internal inspectable planning assessment. Run admission uses the exact parent
roster before ledger extraction, scoring, arithmetic, random draws or output
creation. This policy is not applied to old artifacts during load/import/rebuild/
deep verification and adds no economic request field or schema/identity change.
There is no universal replicate cap.

Let S be selector count, M evaluation months, Q the number of K values, R the
replicate count, N roster size, and L the sum of the UTF-8 byte lengths of each
identifier serialized with ASCII-escaped JSON (including quotes). For each K,
take the min(K,N) longest encoded identifiers; their lengths plus one comma each,
plus two array brackets, give A(K). The planning formula is:

```text
randomBytes = S * M * R * sum(768 + A(K) for each K)
replicateTotalsBytes = S * Q * R * 2 * 33
reservedBytes = 262144 + S * Q * 2048 + S * Q * M * (4096 + 8*L + 256*N)
estimatedBytes = reservedBytes + ceil(1.25 * (randomBytes + replicateTotalsBytes))
supported = estimatedBytes <= 16777216
```

The 768-byte row allowance covers ordinary keys, numeric fields/counts and
forced-exit objects; 33 budgets a 32-byte number plus comma in both retained
full/partial replicate-total arrays. The non-random reserve covers ordinary
comparison/month metadata, pools, rankings, exclusions and selected/all-eligible
rows; 25% adds margin to random evidence. Computation uses integer arithmetic,
roster-length sorting and dimensions, never an R-sized trial list. These are
conservative supported-workload allowances, not proven bounds for arbitrary
legal numbers, experimental explanations or metadata. Some physically fitting
requests may be refused. Errors disclose dimensions, estimated/reserved bytes
and the JSON limit, suggesting fewer replicates or separately declared K/selector
comparisons without changing the research plan.

For 44 IDs `BYBIT_TICKER00USDT` through `BYBIT_TICKER43USDT`, 12 evaluation
months, three selectors, K=6/8/10 and 100 replicates, the estimate is 15,437,026
bytes and fits. Longer IDs, more comparisons/months or larger R increase it.
Parent history preparation is separate. Every new selection JSON payload is
also checked against the actual 16 MiB UTF-8 byte limit before writing, including
its native-platform final newline (CRLF on Windows). Unexpected oversize during
generation leaves failed status without completion. Other file bounds, extreme
metadata and filesystem errors retain ordinary checked refusal behavior.

The report embeds summary/score facts and bounded display paths only. Each curve
preserves monthly endpoints and earliest extrema, with deterministic remaining
index buckets; cap max(2,000, 4*declared evaluation months+1) points. Python computes
metrics from full paths; JS only selects/displays. The light report shows selector/K,
capital/utilization, coverage, exclusions/ties, native diagnostics, attribution and
explicit unavailable wording. Node state checks do not certify appearance/focus.
The monthly financial table displays saved planned/funded capital and net PnL
in USDT, utilization, return and idle slots for selected and all-eligible. Known
capital remains visible when PnL is unavailable; unknown observations are not cash.

```text
python -m tools.pattern_lab selection --request request.json --parent-root PARENT --output-root NEW_RUN
python -m tools.pattern_lab selection-report --run-root RUN --output-root NEW_REPORT
python /absolute/path/to/merlin/tools/pattern_lab/examples/selection_synthetic.py --output-root NEW_EXTERNAL_ROOT --workers 6
```

Use the required interpreter and external temporary storage. The public example
works with PYTHONPATH unset from outside the repo, builds six deterministic native
targets over seven calendar months, all three scorers, K=2/8 and 12 declared random
schedules, then deep-verifies and exports both parent and selection bundles.
It imports no tests/ignored work and calls no network. Linux review uses the exact
transferred Windows ZIPs, preserving IDs/counts/labels/memberships exactly and
comparing numeric metrics at rtol=1e-9/atol=1e-8. Fresh cross-host generated parents
need not share IDs. Owner visual confirmation is separate.

For v2 carried capital and scorer auxiliary inputs, see the section below. Deferred: new trading
execution, production trend/volatility/Funding scorers, optimization and statistical
claims. A fixed parent roster can introduce survivor/coverage bias; selection
software does not reconstruct historical exchange membership or establish an edge.

## Monthly selection v2: carried capital and auxiliary scorer inputs (T04B)

Explicit request `pattern-lab.selection-request.v2` adds required `initialCapital`
and `auxiliaryInputs` to the v1 fields. `capitalMode` is `fixedReference` (initial
capital must be null) or `carried` (positive finite T0). `referenceCapital` remains
the parent's fixed shadow capital C in either mode. Existing v1 normalization,
arithmetic, saved results and summary contracts remain on the v1 dispatch.

```python
selected = run_selection(request_v2, parent_root=parent.root, output_root=new_run,
                         auxiliary_roots={"aux": snapshot.root},
                         scorers={scorer.scorerId: scorer}, workers=6)
verified = verify_selection(selected.root, parent_root=parent.root,
                            auxiliary_roots={"aux": snapshot.root},
                            scorers={scorer.scorerId: scorer}, workers=6,
                            require_scorers=True)
```

Workers default to 1 and must be integers in 1..6. The selection CLI accepts
`--workers` and repeated `--auxiliary-root ALIAS=PATH`; experimental scorer code
is supplied by the caller through the Python API, never imported from an artifact.
Run the public synthetic example by absolute path, with PYTHONPATH unset:

```text
python /path/to/merlin/tools/pattern_lab/examples/selection_carried_synthetic.py --output-root NEW_EXTERNAL_ROOT --workers 6
```

It builds six targets, seven months, a pinned synthetic Funding/OI snapshot,
two selectors, K=2/8 and four random replicates in both modes. The experimental
scorer source is `examples/selection_auxiliary_scorer.py`: dimensionless OI change
illustrates the interface without claiming predictive usefulness. Funding rows
remain rates per settlement; there is no Funding PnL or assumed eight-hour rate.

### Carried arithmetic and retained paths

Top-K, every Random-K replicate and all-eligible start at the same total T0 for
every K. Each month Top/Random slots receive Tm/K, and all-eligible slots Tm/N.
Underfilled slots remain cash. The original decoded preparation/commands,
window, rules and policy are executed at exact slot capital with only
`initialCapital` replaced. Native lot floors, minimums, fees and rejections apply;
shadow PnL is never scaled to approximate these executions. Rankings, ties,
pools and the versioned random hash schedule use shadow history only.

Closing capital is exactly `Tm + math.fsum(finalBalance-slotCapital)`; this saved
float is next month's opening. Cash is `Tm-math.fsum(slotCapitals)`, including a
possible tiny negative residual. Cash plus final balances and native aggregate
endpoints reconcile at rtol=1e-9/atol=1e-8; these alternative expressions never
replace authoritative closing capital. A failed evaluation-coverage member of
the frozen method pool, even unselected, stops all K/controls for that selector.
Later rows retain schedules but have `priorCapitalUnknown`, with no executions
or false zero returns. Full-period metrics are null; only the contiguous common
prefix is reported. Other selectors can continue. A nonpositive balance stays
signed, with later zero PnL/no execution/null monthly return; missingness still wins.

Carried return is percent of T0; drawdown is percent of the running equity peak,
including T0, native intramonth equity and authoritative boundaries. DD may exceed
100%. Display endpoints use authoritative balances; bounded display samples do
not determine financial metrics. Fixed-reference metrics remain additive pp.
Random controls provide scalar returns/distributions only, without random curves
or DD. Native account paths are retained once if Top-K/all-eligible use an execution;
Random-only execution records have null `pathRef`.

Funded tasks are grouped by parent accountKey within a month. Each task decodes
once and executes sorted unique exact capitals with a path-retention flag. The
selection-owned spawn pool submits at most twice the worker count; errors cancel
pending tasks, shut down, and propagate without retry. Scoring, ranking, masks and
capital chains stay in the coordinator. Workers/physical roots occur only in
`provenance.json`; economic and derived members match across one/six workers.

### Causal auxiliary contract

Bindings use the accepted T03 closed `auxiliaryInputs` schema: inputId,
snapshotId, expectedSnapshotContentId, coveragePolicy, and one `*` or complete
per-target sources with explicit provider/venue/contract/type/field/interval/unit/
baseUnit/baseMultiplier. Exact runtime aliases and content pins are required;
unused bindings, mismatches and output/input overlap fail. Snapshots remain
external dependencies, not copies inside selection artifacts.

`Scorer.auxiliaryUses` is an optional callable of normalized parameters, default
empty. It returns closed uses `{useId,bindingId,access,publicationLagMs,antecedentMs}`
plus `feature` only for `access="feature"`. The feature is the exact T03 declaration;
its binding, field and lag must match. IDs are unique; the entire normalized
contract is constant across months. Both raw and feature access need separate uses.

At cutoff D and scorer history start H, raw observations are restricted to
`[H-antecedentMs,D-publicationLagMs+1)`. Features use only
`[D-(maxAgeMs+lookbackMs+sourceStepMs+lag+antecedentMs),D-lag+1)` and T03 decisions
`[D]`. Event source step is 1 ms. Required envelopes must fit the parent's
admitted preparation origin/study end; warmup is never silently clipped. The
right coverage boundary becomes available at D+1. Equality at publication
cutoff is included, and T03 unknown-wins/expiry/exact sampled lookback rules apply.

The immutable view adds `auxiliaryRaw(ticker,useId)` and
`auxiliaryFeature(ticker,useId)` to `months`/`bars`. Raw views contain owned rows,
source units and clipped coverage; feature views contain value, known/reason,
sourceIndex, observed/available/validUntil clocks and identity. Neither exposes a
root, snapshot reader, whole-snapshot pin, future coverage end or future buffer.
Per-cell diagnostics outside the view retain resolved source metadata, bounds,
cutoff, lag, coverage, completeness, availability/reason, slice fingerprint and
feature state. Future snapshot extensions may change the run pin but not an
earlier causal view or score.

Auxiliary content is owned as immutable text per `(instrumentId,useId)`; reads
decode only that cell, and internal fingerprints hash texts without parsing raw
observations. Price/native-bar mutation checks still run. Generation and deep
scorer verification construct and release one selector-month batch at a time;
only compact diagnostics and score outputs survive. Stored-only selectors do
not materialize unused cells. Shared-source reuse ends with the current batch.

Required cells cover each selector/month/common-history-pool ticker, before
method exclusions. `requireComplete` requires the entire envelope's coverage,
every sampled grid row and nonnull required field; covered-empty irregular events
are valid. Feature access additionally needs a known state at D. `allowUnknown`
retains reasons and the coordinator excludes unavailable tickers regardless of
the scorer's eligibility output. Price-history-excluded tickers require no time
cells, while binding/source identity checks still cover the declared roster.

New runs emit `implementation.algorithm="monthly-selection.3"`. For feature
uses under `allowUnknown`, availability means the T03 state at cutoff is known,
even if unrelated older envelope coverage is incomplete. Completeness remains
in diagnostics; an available feature has a null reason, and an unknown feature
retains its actual state reason. Raw uses still require a complete envelope.
`requireComplete` still requires complete coverage and, for features, a known
state. Saved `monthly-selection.2` uses its original complete-and-known rule
for both feature policies during load and scorer replay. Dispatch is explicit;
unknown algorithms are refused. Request/format versions, v1 behavior and saved
summary shapes are unchanged; old artifacts need no reseal or migration.

### V2 artifact layout, budgets and verification

Seal schema remains `pattern-lab.universe-selection.v1` with explicit
`formatVersion:2`. Exact members are `selection.json`, `ledger.json`, `scores.json`,
`results.json`, `account-links.json`, `parts.json`, `status.json`, `provenance.json`,
`completion.json`, `derived/{summary.json,report.html}`, shadow
`paths/YYYY-MM.npz`, and the monthly parts listed in `parts.json`:

- `funded/YYYY-MM/part-NNNNN.parquet`: at most 10,000 rows, sorted accountKey/capital.
  Closed `FUNDED` Arrow schema in `selection/storage_v2.py`: nonnull string execution/
  account/instrument/preparation/command IDs and canonical policy/rules/window JSON;
  float64 capital/finalBalance/fees; int64 trade/attempt/proposal/exit/unknown counts;
  nonnull typed rejection and forced-exit structs; nullable string pathRef.
- `portfolios/YYYY-MM/part-NNNNN.parquet`: at most 10,000 rows, sorted selector/K/
  portfolio/replicate. `PORTFOLIOS` uses nonnull IDs, status, int64 slot counts,
  typed member/slot lists, nullable reason and float64 capital/cash/return/fee facts,
  nullable int64 trades and typed rejection/forced-exit structs. Fixed mode uses
  the closed `FIXED` schema: the accepted fixed-reference portfolio fields plus
  selector/K/portfolio/replicate/month keys. All fields and nested nullability are
  authoritative in these three executable Arrow schemas.
- `funded-paths/YYYY-MM/part-NNNNN.npz`: shared int64 `times` and float64 equity
  vectors keyed by executionKey, sorted and greedily partitioned below 256 MiB
  expanded. No pickle/object arrays. Empty months produce no part files.

Account links bind parent preparation/commands/rules/window and reconstruct the
shadow accountId. Funded records bind those links and the exact replaced policy,
with coverage/status linked to the parent ledger and checked by replay. Results
contain Top-K/all-eligible summaries and replicate totals, without random monthly
or per-slot JSON expansion. Aggregate curves are reconstructed rather than cached.

Pre-run `selection-capacity.2` uses frozen pools/masks, worst-case unique scalar
executions, retained path samples, scalar/membership budgets and part counts;
it does not allocate trial random workloads. It budgets uncompressed data rather
than hoped-for compression. Exact writers still enforce 16 MiB JSON, 256 MiB
members/expanded arrays and 1 GiB total, plus 10,000 seal members. Capacity is a
conservative supported-workload policy, not an exemption from exact byte guards.
No new capacity limit is applied to historical v1 artifacts at load/rebuild.

Before raw materialization, `capacity_v2.auxiliary_plan` checks envelopes from
calendar/roster dimensions and estimates the largest live selector-month batch.
Sampled raw rows use envelope duration/sample interval; irregular event rows use
sealed snapshot record counts. The estimate allows 512 bytes per owned raw row,
192 serialized bytes and another 512 for decoded/frozen copies, plus cell
overhead. It excludes snapshot admission, price views and arbitrary scorer
allocations: it is neither retained artifact size nor a hard RAM guarantee.
No new raw-data RAM cap truncates or disables the four-month 5m OI route.
Necessary score-JSON/shadow-array lower bounds refuse obviously unsupported
dimensions before slicing. A bounded validation pass then checks all required
cells before any scorer runs; each batch is discarded. Scoring reads those
slices again. The existing final eligible-pool capacity admission still runs
after scoring and before output creation/funded work, with unchanged exact
artifact guards and historical-load capacity calculations.

Load/import/rebuild verify seals, closed structure, ordering, IDs/links, scores,
contracts, schedules, exact saved capital chains, native endpoints, DD and summary.
They require no parent/snapshot, executor, network or experimental import. This
cannot prove an individually forged but internally coherent funded result.
Exact-parent verification replays every unique execution at its SAVED capital;
it never feeds replayed balances into later replay inputs. Account IDs, scalar
facts and retained paths must match exactly, on every host. First mismatch reports
the execution key and field; no platform remapping or tolerance-based replay pass.
With supplied matching code/snapshots it also recomputes scorer outputs and
dependencies; missing optional inputs are `storedOutputsOnly`. Set
`require_scorers=True` to refuse missing recomputation dependencies. Offline
report rebuilds never silently raise their verification claim.

`auxiliaryRecomputed` is true only after a selector with declared auxiliary uses
and nonempty required cells was actually recomputed and compared successfully.
It is false for no uses, empty common pools, missing relevant scorer code, or
merely supplying roots. True means some auxiliary recomputation; per-selector
levels remain authoritative for completeness, including mixed stored/recomputed
selectors. Supplied mismatching roots/code still fail.

V2 export responses and HTML derive one dependency description from existing
metadata, without adding fields to stored summaries or changing exported members.
Ordinary reading/rebuilding needs only the sealed selection bundle. Exact funded
replay needs the pinned monthly parent; auxiliary scorer recomputation additionally
needs the snapshot content IDs and explicitly supplied matching experimental
source hashes shown in that description. The caller supplies roots and code;
there is no network fallback or recorded-code auto-import. Export does not include
those dependencies or perform deep/scorer verification. V1 export is unchanged.

Windows review packages and original v1 bundles are explicit handoff evidence,
not ordinary test dependencies. Linux must import those exact bytes for replay;
regenerated parents are not substitutes. Node interaction checks and owner visual/
focus acceptance are separate gates. No new production scorer, optimizer,
statistical claim, market experiment or generic storage framework is introduced.

### Carried execution attribution limit

T06 completes prospective generic execution attribution for legacy bracket,
native account and fixed/carried selection builders. The pure
`study/execution_sources.py` inventory owns these nine repository-relative paths:
`src/core/backtest_engine.py` and `src/core/engine_v2/{kernel,sizing,contracts,
price_rounding,execution_modes,diagnostics,admission,quantity}.py`. The inventory
file itself is also hashed. Missing required paths fail with a named data error.
This is a bounded file-level contract, not a transitive import graph.

Legacy brackets execute `run_reference_kernel`, including quantity validation
whose no-context branch returns `None`; the ordinary bracket fixture invokes no
admission function. Native accounts use `risk_position_size`, `quantity_lots`
and `intrabar_path` from the guarded reference loader, without invoking admission
or quantity functions. Admission is conservatively attributed on both routes;
quantity is conservative for native accounts. Fixed-reference selection does not
re-execute funded accounts but shares the uniform selection inventory.

Bracket attribution contains exactly 14 entries: nine generic files, the
inventory and the four existing bracket/rules/sequential/checks files. Bracket
and account builders retain byte hashing; selection retains LF-normalized
hashing, existing research-relative keys and explicit `src/core/...` keys.
The helper has the existing `study/execution_sources.py` selection key. Scoped
LF attributes include admission and quantity. Existing account generation checks
now cover the added dependencies. Selection still hashes at publication and
assumes stable sources during a run; no run-wide freeze or new worker guard is
provided. Record the revision used for each parent and selection.

The authorized `study/extensions.py` change alters new implementation identities
and a required candidate source pin, including for event studies. Old policy-2
candidates remain loadable but current-source execution refuses the extensions
generation before pack access/publication. Re-freezing old discovery and analysis
retains their old pins and does not repair drift. A fresh current-source candidate
requires new discovery and analysis before freezing; policy-1 behavior is unchanged.
No saved candidate or historical artifact is rewritten or resealed.

Historical artifacts retain their saved source maps, identities and exact parent
pins without requiring the new keys. Offline loading, full verification, transport
and rebuilding remain supported. Account report rebuilds truthfully record current
derivation sources: this patch changes only `account_study/runner.py` in that map;
runtime/version metadata may differ across hosts. Economics stay unchanged and
same-host repeated rebuilds match. Selection rebuilds retain saved metadata and
match sealed originals on the same host. New selection comparisons must use the
same parent to isolate this provenance change; a new parent legitimately changes
selection specification/data identities as well. Exact-parent carried replay
checks numerical facts at saved capital, not universal historical source identity.
Old selections still omit these generic keys and retain that historical limitation.
