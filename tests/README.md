# Tests

## Fixed-RUB MOEX chains

Run the five tracked `tests/pattern_lab/test_moex_chain_*.py` modules together
through `tools/run_tests.py --` with the same external isolation, two-worker
limit, numerical thread limits and resource budgets as the MXI checks below.
They cover guarded synthetic dated packs, revisions across switches, readiness
and withdrawal, mixed boundaries, exact sizing, collateral and claim clocks,
lost support, independent replay of resealed alternative ledgers, source and
identity bounds, and mixed direct/spawn jobs. The three-contract Si example
uses constructed data only. Ordinary tests require no archived announcement
files. Run authorized raw evidence checks separately when qualifying a
reconstruction. Retain the six single-series preservation groups below.

The chain execution and preparation modules exercise both expiry and
previousMainDay with synthetic calendars. Keep all six openings, the H
deadline and freshness ties, cross-owner closure horizons, warmed origins,
signed GL costs, resealed replay, compact spawn, collection tags and borrowed
selectors in scope. Use the approved contained launcher for qualification.
Run archived paired minute controls separately with explicit scenario costs
and calendars. Reprepare inputs when source bindings change.

## Single-series MXI account execution

`test_moex_accounts_positive_support.py` exercises actual v3 Parquet and consistent
MXI fake-ISS collection into v4 accounts: completed leading-zero rejection at
100,000 RUB, successful mixed entry, interior-zero bracket discrimination in both
directions, held 100,196 RUB / terminal 100,182 RUB trailing-close collateral,
zero-volume versus empty time, exact source offsets, signal-bar invariance and
coherent same-input saved-ledger refusals. The provider tests distinguish physical
null from valid NaN, original record keys/types, exact wide volumes, signed zero,
row-implied constraints and the framed positive-group hash. Integrity tests retain
bucket-65 prefixes outside all complete sample caps, equal/growing append,
all-zero no-op/recovery and legacy byte/directory-membership preservation.
Synthetic all-positive financial fixtures explicitly use at least two contracts
for offsets 0/4. General observation fixtures retain original volume totals with
one positive minute on their one-contract first row; intentional fixture edits
update support at source. Publication never fills missing provenance.

For this integration surface run six serial groups: all MOEX accounts and owned
process/support checks; provider/calendar/publication/consumer admission; ISS,
collect/update/collector followup/integrity/CLI; shared data provider/source
attribution and crypto account preparation/execution/verification; complete study
workers; gzip framing plus twice rebuilt eight examples and separate corrected
A01 compact. Validate decoded results independently. Keep the fake bootstrap,
seven native/timer prerequisites, real XML/count inspection and cleanup proof
before dependent gates. Historical artifacts and original failed evidence remain.

The `test_moex_accounts_boundaries.py` matrix adds effective-frame rescission,
latched failure clocks, span-based last openings, first released-origin use and
daily completeness withdrawal/restoration, balanced entry/omission refusals,
phase-correct post-exit-fee debt, exact samples/coverage, scoped provenance and
closed integer field families. The initializer trace and helper mutation bind
the fixed source closure. Five canaries include the −8 RUB post-fee failure.

Windows real worker tests use `_owned_process.py` only in test/support code:
retained creation handles and verified live descendant generations, native wait,
finite owned termination, all-survivor cleanup and explicit query/denial errors.
Bootstrap with explicit fake-only node IDs before the native test in that module.
Every acquired handle stays guarded through metadata and record/registry transfer.
Failed closes remain retryable; rejected handles are cleanup-only obligations
and grant no termination authority. Final close removes successes individually.
Discovered handles require a fresh successful snapshot followed by a live wait
on the same handle and strict parent-generation bounds; a stale PID hint is not
authority. Then prove actual observation/containment/termination before worker
crash cases. Coordinator-death tests kill the marker-identified
lock owner, reacquire the guard while its identified orphan remains alive, then
clean all owned generations. Production pool teardown and POSIX behavior remain
unchanged. Command-backend denial/race controls remain alongside native tests.
Logical ancestry refusals report the failed strict birth/death comparison,
parent/child PIDs, generation times and parent wait state, without a stale native
error. Equality still refuses. Cleanup passes one absolute deadline through all
handles and recomputes remaining wait milliseconds after native calls, rounding
down to zero at exhaustion. A denied termination preserves its original error.

`test_moex_accounts_obligations.py` covers independently eligible replacement,
local missing-window publication, single-defect precedence and separate closure
failures sharing an opening. It includes literal financial/failure inventories,
resealed counterexamples and representative direct/spawn/codec equality.
`test_moex_accounts_geometry.py` separates scheduled whole openings from price
support, checks guarded and complete-geometry alternative ledgers, retained
future extent/identity and maximal semantic publication windows. Date-first
conflicts preserve necessary same-date block comparisons. Guarded pairs cover
connected versus disconnected future relevance (including a translated boundary),
inherited embargo and cutoff notice, date conflicts masked by closure, partial
withdrawal/restoration episodes, exact adjoining edges and fixed extent enlargement.
The 99,972 RUB lawful ledger and coherent 100,112 RUB alternative are checked at
the mandatory-opening obligation, not just identity. Shared account assertions
live in `_moex_account_helpers.py`; maintained account tests do not import other
test modules. Static missing prices remain undated when calendar eligibility
changes expose them. All expectations use literal clocks/money or same-source
invariance relations; fresh source IDs need not match historical artifacts.
Three predecessor pairs additionally fix retained left boundaries at minutes
14/10/5: short/whole predecessor invariance under unrelated older edits, and
sensitivity when a proved inherited opening needs the earlier geometry. They check
frames, attributed schedule, consumed clocks and independently validated money.

The v4 `test_moex_accounts_revisions.py` and
`test_moex_accounts_schedule_evidence.py` preserve the independent reviewer
witnesses and add effective pending lifetimes, closure versus positive reopening,
ordered active-origin witnesses, guarded pre-start publication truth, exact
terminal buckets and provider-family reference rules. Prior v1/v2/v3 compacts must
be re-prepared from original inputs, never automatically resealed.

For controlled Windows crash gates, use a task-owned external monitor with a
private non-breakaway, kill-on-close Job Object. Retain original process/thread
handles, create suspended, assign and confirm containment before resume. Registry
emptiness alone does not establish writer completion. Close admission, require
the original root signaled and a successful zero-active-process job query before
removing a resolved task-owned scratch directory. Keep observation, termination,
query, close, receipt and removal errors, with one shared cleanup deadline.
The caller supplies one monotonic origin before launch/setup/inventory. For
total D, reserve C=min(15,D/4) for cleanup and R=min(2,D/10) for receipt output:
execution ends at origin+D-C-R, cleanup at origin+D-R, total at origin+D.
Sample after observations, including root completion and zero active count;
exact-boundary observations qualify, late proof retains scratch. Continue
independent cleanup after errors without granting fresh waits. Synchronous
native calls are not claimed to be hard-preemptible.
The gate's complete receipt is provisional (`checksPassedBeforeWrite`). It may
exit zero only after successful write/close and a timely post-write observation.
The caller accepts only a matching receipt and zero exit observed within that
same total deadline, recording run ID, elapsed observation, exit and receipt hash.
Receipt positivity alone is insufficient; injected failures remain failed inner
gates with separate enclosing cleanup assertions.
The caller binds its actual invocation, selectors/native mode, case/thread settings
and independently captured nonempty source inventory to the receipt. It checks
finite ordered phase clocks, exact limits, integer sampled resource values,
original payload exit and final source equality. Fast roots still require a real
resource sample. Failed sample-handle closes remain retryable cleanup-only
obligations. Success requires explicit empty registry, launch/job and sample
inventories, timed writer proof and confirmed removal of invocation-owned scratch.
Read, parse and hash the same primary receipt bytes once; later review rehashes
them against the caller record. Expected-negative preflights independently prove
their particular injected failure, invocation/source binding and timely cleanup.
Denied/unknown native prerequisites block dependent crash runs without a skip
or machine-setting change. Job containment does not prove individual ancestry.
The serial final-group driver calls the actual current-source prerequisite checker
before any dependent group. Native ownership admission reads the invocation's
JUnit XML once, checks exactly one passing `tests.pattern_lab.test_owned_process`
case named `test_owned_generation_termination`, consistent suite counters and no
skipped/error/failed outcome, and hashes those same bytes. Orphan admission requires
a strictly positive integer count, excluding bool. Replayed malformed outcomes,
wrong modules, missing/extra cases and invalid count values must prevent dependent
dispatch; valid evidence must reach it. Console summaries alone are insufficient.
Pass `--keep-temp` before the runner's `--`, so it cannot remove scratch first.

The controlled per-case watchdog disables pytest's built-in faulthandler
(`-p no:faulthandler`) and owns one timer in an outer `pytest_runtest_protocol`
wrapper, from entry through all finalizers. Cancel only after the inner protocol
returns; retain the log descriptor throughout. Prove a fast pass, successful call
with stalled finalizer and failed call with stalled finalizer under containment
before crash tests. Expected inner timeout remains a failed inner receipt; only
its independent enclosing timeout/zero-writer assertions pass.

`test_moex_accounts_execution.py`, `test_moex_accounts_calendar.py`,
`test_moex_accounts_validation.py` and `test_moex_accounts_workers.py` cover exact
tick/kopeck hand ledgers, ordering, causal calendar/long-break behavior, unsupported
prefixes, independently checked resealed forgeries and the published-fixture to
direct/two-worker to generic-codec path. The maintained raw MXI reference fixture
is a hypothetical held-contract arithmetic check, not an executed week or broker
cash-history claim. Tests never import ignored work evidence or download data.

Run with `tools/run_tests.py --` and external `MERLIN_TEST_ROOT`, one test process,
at most two spawn workers and one native thread per child. Keep process-tree RAM
under 4 GiB, scratch under 1 GiB and at least 10 GiB free; fixture timeout 120s,
focused group timeout 15m. Relevant preservation includes worker, account
preparation/execution/verification, MOEX reader/calendar/followup/consumer
admission, execution-source attribution and generic codec framing tests. Report
actual host permission failures separately; do not silently waive or elevate
Windows symlink tests. No browser gate is needed for this executor-only surface.

## MOEX data foundation and crypto admission

Observation extension-column regressions inspect actual sparse fill scalars before
public publication, refuse Boolean/temporal/wrong-kind/missing values through
provider errors, and preserve null-free sparse/nullable numeric readback (including
wide integers). Root diagnostics cover absent roots, absent parents and regular
files without mutation. The eleven applicable T03-9 reviewer cases are maintained;
the two deferred B14 offset-validation-order probes remain historical evidence.
Four sparse-volume cases cover signed/unsigned storage and fill combinations,
checking original scalars, physical Parquet and guarded native readback above 2^53.
Mixed-sparse controls retain a named nonmonotone caller index, int64-maximum
acceptance and 2^63 refusal before construction.

`test_moex_data.py` retains the eight applicable provider-review boundaries:
temporal scalar refusal through publication, exact mixed signed/unsigned record
volumes, pending-read membership preservation, idle/historical controls and both
independently validated outgoing-target/A01 same-pack financial cases. Small
matrices cover original and positive fields, explicit object columns, genuine
numeric scalars, integer bounds/empty dtypes and every pending marker with missing
or existing locks. The deferred historical B13 remediation wording is separate.

The v2 follow-up adds revision-local scope/partition admission, incomplete fragments,
withdrawal/restoration identity (including equal-output histories), simultaneous
cross-date notices, historical ambiguity, empty-candidate and overlap release controls,
current-base versus earlier diagnostic targets, selected inclusive trading-date lifetime
checks at all three boundaries, nested metadata isolation, actual non-ASCII manifest
overflow, covered-empty unions and each reserved legacy signature. Historical v1 refusal
is explicit. The weekend card and full-date identity fixture carry matching lifetime/scope
evidence. Fresh-process import tests simulate an absent Arrow wheel without an install;
with Arrow present only parquet decoding, not all top-level imports, is deferred.

`test_moex_calendar_followup.py` adds maintained hand-derived daily transfer/final-
scope checks, empty scope-only identity/warmup/future-cutoff controls, independent
coverage/ownership reasons (including no-row candidates), historical conflict and
aligned 5m tail accounting with clipping and anchor controls. Include this module
with the four MOEX modules below. For an evaluator-only correction, additionally
run `test_data_provider.py` and `test_execution_source_attribution.py`; broader
consumer/CLI and migration campaigns are not implied by that narrow scope.

The separate offline MOEX provider is covered by `tests/pattern_lab/test_moex_data.py`,
`test_moex_calendar.py`, `test_moex_publication.py` and `test_moex_consumer_admission.py`.
Run all four through `tools/run_tests.py --keep-temp --` with external temporary
storage. The gate covers exact integer contract volume, as-of calendar release,
sparse/unknown coverage, scoped identities, manifest-last interruption, locks,
path refusal and real unsupported-consumer admission. R02 retained samples and
actual local consolidation have separate task evidence; maintained tests use only
synthetic fixtures. No network, accounts, browser or MOEX production history.

For shared admission changes also run the provider/manifest/lock/collector/source-
attribution/auxiliary modules; core data-input/workers, Strategy Lab Parquet/filter
and server data-input routes; then `test_pattern_lab_cli.py` with the one documented
`TestImportIsolation::test_pyarrow_is_referenced_only_by_pattern_lab_sources`
deselection. Its obsolete whole-tree textual scan is separate from the provider AST
restriction, which remains active in `test_moex_consumer_admission.py` using the
same scanner. Real link privilege failures/skips must remain explicit; unprivileged
Windows junction coverage does not claim file-symlink capability. No elevation or
security-setting change is part of this gate.

The explicit MOEX collector adds `test_moex_iss.py`, `test_moex_collect.py`,
`test_moex_update.py` and `test_moex_cli.py`. Include them with all five existing
MOEX modules above. Synthetic transports exercise full/short/empty pages, exact
volume, independent wire/decoded/deadline limits, calendar assignment, physical
overlap, preserved prefix evidence, no-op bytes, resealed relationship contradictions
and actual CLI exits/streams. Four small hash-pinned public ISS bodies under
`tests/pattern_lab/fixtures/moex_iss/` test historical metadata/numerics without
importing ignored research. They are never downloaded/refreshed by tests.
Recovery tests terminate real child processes at first-journal, stage, phase,
install, manifest and cleanup boundaries. Foreign files and root/lock identity
remain protected; broad cleanup and privilege changes are not test mechanisms.
B03's overlapping aligned 5m tails count a wall-clock interval once while strict
ownership refusal remains active.

Include `test_moex_collector_followup.py` in the MOEX group. It covers v2 managed
formats, ordered prefixes, retained sample/physical reconciliation, both calendar
clocks, per-bucket unsampled facts, typed source admission, capped writes and actual
completion/phase/no-op process deaths. Resolver tests use a fixed isolated child
that denies DNS/socket access itself; parent monkey-patching cannot constrain a
fresh interpreter. Socket/TLS spies check numeric connect and original host identity.
The stalled-child check allows 0.5 seconds of scheduling/reap tolerance beyond its
0.8-second budget and requires no surviving child. These are offline tests.
Also include `test_moex_collector_integrity.py`: historical unsampled prefixes after
maturation, per-bucket prefix diagnostics, observed daily-reference ownership and
retained cutoffs, changed/no-op pre-commit stage residue, distinct fixed pin costs,
and all retrieval-to-operation bindings. Positive controls retain shared successful
receipts, non-authoritative samples, legal append and unfetched prefix clocks.
This permanent integrity module retains the original 49 cases and adds required-date
changes before no-op (including unchanged completeness), successful exactly typed
receipt joins, bounded same-buffer pin staging and on-demand supplier lifetimes.
Small synthetic probes measure actual read sizes, staged bytes, decode calls and
expanded-object retention; they do not claim an OOM reproduction or comprehensive
peak-memory bound. The older `test_moex_collector_followup.py` remains separate.
All 94 pre-T02-4 integrity cases remain. Added cases cover conflicting resolved-path
pins before transaction creation, named equal-digest controls, exact attempt/receipt
shapes before parsing, nullable failed-attempt digests, real injected timeout/503
retry histories, CLI `invalid_moex` exit 2, and bounded staging I/O domain errors
with initial/update preservation and ordinary abort. T02-4 also reruns the original
reviewer boundary probe and predecessor seven/three-case probes. Its supplemental
runner explicitly selects only `--gates provenance boundaries archives`; retained
calendar, resolver, arithmetic and capacity receipts are historical, not fresh passes.
T02-5 preserves all 176 prior integrity cases and adds compact query/numeric boundary
tables. These cover empty/duplicate/once-decoded query values, full retry/success
provenance, state numeric errors and completion recovery before replacements, with
restoration and actual CLI controls. Its scoped runner selects `--groups moex cli`
and `--gates provenance boundaries archives`, plus the four reviewer/predecessor
probes. Protected shared-provider/consumer receipts and their Windows link-permission
limitations remain historical; those groups are not fresh T02-5 passes.

For this collector, run the shared provider group with both
`test_pattern_lab_collector.py` **and** `test_pattern_lab_recovery.py`, plus provider,
manifest, lock, attribution and auxiliary tests; then data-input/consumer routes
and the legacy CLI group with its sole textual-scan deselection. Run one group
at a time through `tools/run_tests.py`, using an external root and isolated caches.
Capacity (400,000 rows, 400,001 refusal), bounded B01 measurements, retained 49/37
calendar probes and the 901-check independent saved-response collector comparison
have separate source-bound task receipts. No full-suite/Linux/Node/browser claim
follows from these Windows gates. A live ISS smoke requires separate explicit
authorization/bounds and runs only after offline checks; fixtures are not live evidence.

## Offline Strategy Screen report

`test_strategy_screen_report.py`, `test_strategy_screen_report_payload.py` and
`test_strategy_screen_report_js.py` cover full-verification admission, native field
and histogram populations, calendar/availability boundaries, closed presentation,
safe deterministic receipt-last publication and the actual generated JavaScript
in installed Node. Node absence fails this gate. Helpers are maintained synthetic
fixtures independent of ignored work files. Use `tools/run_tests.py --keep-temp --`
with external `MERLIN_TEST_ROOT`; run these three modules with the five Strategy
Screen, four Configuration Study, three Configuration Report and CLI modules.
Only the existing CLI pyarrow import-isolation deselection is assigned; actual
2/6-worker cases remain. No full suite or UAC rerun is implied.

Separate local evidence verifies frozen analytical parity, genuine ordinary and
auxiliary offline API/CLI regeneration with live entry points blocked, installed
Chrome file:// behavior at 1440/1920, and complete 3,200-setting builds/opens.
The compact-only capacity helper includes valid missing observations and is not
native execution. Resource limits, receipt/source attribution and field mapping
are in the [report guide](../tools/pattern_lab/strategy_screen_report/README.md).
Chrome/Node do not replace the owner's Firefox visual/focus review.
The bounded report correction adds publication blind/readable controls, private
interrupt sanitization, a real buffered CLI closed-pipe subprocess, current verifier
attribution and per-observation binary64 interval oracles. Actual generated Node
checks cover legacy/native labels, empty/extreme scatter bounds and paired accessible
availability. Trusted Chrome checks sparse matrix coordinates, Enter activation and
replacement-select focus at nonzero scroll. The corrected helper times a fixed
20-gesture population using fresh per-action sums of drawing callback CPU durations,
with callback-count controls, separate settling/memory and retained target misses.
Those capacity/focus measurements remain historical evidence for the later
command-boundary/literal-label correction. Its assigned vector retains every
inherited case and adds cold-import child failures, short/invalid write counts,
immediate claim ownership/retry, healthy real in-process stdout/stderr pipes,
and exact BigInt decimal label oracles. Keep the standalone buffered closed-pipe
and no-fd controls. Use stored API/API/CLI and legacy view-byte parity plus bounded
Chrome 1920/1440 label/focus/export checks; no new capacity campaign is required.

## Strategy Screen backend

The five `tests/pattern_lab/test_strategy_screen_{contracts,facts,analytics,artifacts,coordinator}.py`
modules exercise sparse/native-v2 projection, monthly direct-array parity,
cross-month trades, signed DD, availability/denominators, compact integrity,
stored-only analysis and publication lifecycle. Worker parity includes exact
economic files for both `[2]` and `[6]`; run both on Windows through
`tools/run_tests.py` with external temporary roots. Maintained tests need no
ignored work fixture or market data.

The current bounded correction gate includes those five modules, the eight accepted
configuration study/report/CLI modules in its release plan, and mandatory installed
Node report checks. Regressions include real-directory ancestor ownership,
status-only failures, native declaration/identity binding, independently resealed
contradictions, signed two-month extraction oracles, terminal timing, reservation
and completion failures, worker attribution, exception context and the real
six-of-twelve empty-span failure. Explicit injected numerical paths exercise
extraction; they are not claimed as executed HA outcomes. The sole baseline
deselection is
`tests/pattern_lab/test_pattern_lab_cli.py::TestImportIsolation::test_pyarrow_is_referenced_only_by_pattern_lab_sources`.
The parent full preservation remains exit 1 (2441 passed, 19 failed, one skipped).
Twelve worker cases passed a source-matching rerun. The released bounded follow-up
adopts exactly seven unchanged WinError 1314 legacy link cases and one permission
skip as environmental limitations. No general link exclusion or green full-suite
claim is made. Probe ordinary-token capability once; run the exact seven if
available, without security changes or elevation. New ownership checks use real
directories and deterministic reparse refusal tests; mocked branches do not
certify real links. No fresh full-suite/capacity rerun is required when protected
sources, storage, retention and analytics remain unchanged and validation stays
bounded per result. Test processes run sequentially.
Native test process-tree budget is 4 GiB, task scratch 1 GiB and free disk at
least 10 GiB; the separate compact-only 3,200-setting case has a 1 GiB tree budget.
Frozen analytical parity and exact ordinary/auxiliary offline archive verification
are separate hash-pinned local review helpers. No Linux/cross-host, new browser,
full application or UAC recertification gate is claimed for this Windows task.

Live evidence format tests mutate the native command builder before execution and
check real preparation/command/account equations, the precise inner rejection,
zero successful appends and sanitized public errors. Linked malformed evidence
digests cannot pass merely because references agree. Empty-window tests combine
genuine native metrics with an explicit synthetic compact envelope and check both
missing edges above/below the full expected count. Size-admission negatives use
valid synthetic packs and observe the real budget reason. Bounded local review
controls bypass only the intended budget/provider guard and require the maintained
test's own assertion to fail; unrelated missing-data or account-ID errors do not
count as coverage. These tests do not depend on ignored review scripts.

## Comparative configuration reports

`test_configuration_report.py` covers the API/CLI, sidecars, publication cleanup,
source preservation, relocation/CRLF determinism and sanitized exceptions.
Presentation tests also cover explicit ordered strategy filters, absent/empty
equivalence, scalar-pointer refusals and unchanged financial blocks. Labels alone
do not enable controls. T01B-1 browser evidence adds stable status-overlay geometry,
base-only/compact chosen controls and one bounded capacity smoke; it does not
recertify the parent's three-sample performance measurements.
`test_configuration_report_payload.py` checks exact native gzip/metric/status/ID
copying, stored-only assembly, public omission, escaping and bounds.
`test_configuration_report_js.py` runs the exact shipped decoder through
`configuration_report_node.cjs`: corruption, bounded streams, native shapes,
identity checks and cache sharing. Missing Windows Node is an explicit skip;
Linux review fails when Node is absent. Existing Web Crypto is preserved on Node
versions exposing a getter; the fallback is defined only when absent. Node checks
do not substitute for a real browser.

The separate maintained `configuration_report_interactions.cjs` harness executes
the actual embedded core/report scripts with a small DOM shim. Its pytest caller
uses synthetic owner, public and unannotated reports with twenty instruments,
multiple timeframes, symbol collisions and deliberately different IS/HO1/HO2
outcomes/statuses. Checks cover chart/table independence, finalist scope,
availability, Save filtered above the limit/in Single View then Reveal with a
real nonpositive-HO2 row, hidden-stage races, route ends, swatches, membership,
empty controls and full instrument search. The fixture has an always-running
Python discrimination test. The UI and decoder Node gates are separate; neither
exact-bundle decoder checks nor a browser shim run certify native Node execution.

Use `tools/run_tests.py` with external storage, these three modules, the four
configuration-study modules below and `test_pattern_lab_cli.py`. The documented
pre-existing import-isolation failure is explicitly deselected in this report
task. Linux additionally deselects the six-worker native case and retains the
small two-worker check. No full preservation/UAC gate is assigned to this renderer.

`_configuration_report_browser.py` drives installed Chrome via trusted CDP mouse/
key input, with configurable executable and task-owned external profile. It
retains Chrome's sandbox. Real-browser delivery checks include file:// CSP,
Crypto/gzip, gestures at 1440/1920x1080, hidden-stage isolation,
async races, metrics/status mapping, gaps, off-screen selection and screenshots.
The unchanged `_configuration_capacity.py` recipe drives three-sample build/open
and 20-action measurements. Record process/heap/cache memory separately; no timing
assertions belong in ordinary CI. Exact saved Windows bundles and output hashes
are additional cross-host inputs, never dependencies of tracked CI tests.
T02 adds default-scroll toolbar checks with twenty instruments at 1024/1440/1920,
native horizontal scrolling in both table regions, trusted checkbox click/Space,
layout-independent physical shortcuts, hover/marker/gap/style checks and stationary
resize invalidation. Native CDP key delivery includes Windows virtual key codes
so browser default actions execute. This browser evidence is source-bound and
reviewed separately when Linux has no browser. T02 uses one bounded capacity smoke
with the unchanged recipe, not a new three-sample certification. Actual public
GEX020 previews are inspectable; actual owner assembly is metadata/hash-only.

## Compact configuration studies

`tests/pattern_lab/test_configuration_{contracts,coordinator,study,artifacts}.py`
cover staged admission, native financial/ID parity, 1/2/6-worker economic bytes,
bounded reorder credits, failure sanitation, calendar/Sharpe/display semantics,
offline public projection and malformed ZIP/gzip/compact consistency refusals.
Run them through `tools/run_tests.py` using the external roots documented below.
`_configuration_capacity.py` is an explicitly synthetic compact-only fixture
recipe (seed 20261112, 3200 configurations/9600 results), not native validation.
The manual capacity and native memory measurements belong in task evidence;
CI has no timing assertions. Linux review uses the focused suite with only the
small 2-worker case, plus exact Windows artifact verification. No Node/browser
gate applies to this backend.

## Saved chart and trade reconstruction (T11)

`server/test_reconstruction.py` observes original strategy executions for CSV
post-split IS/FT/OOS, exact and supported legacy holdout facts, historical V1/V2
full-source replay, CSV/Parquet warmup projection and delayed WFA downloads.
It covers real FT cooldown delay, day/calendar/adaptive composition, offline
no-trade, strict timestamp/coverage refusals and unchanged logical database rows.
Adaptive assertions separate original pre-terminal observations from terminal
rerun behavior. The FT invocation oracle runs the actual worker inline for
observation; existing preservation tests retain real process transport.

`test_js_results_reconstruction.py` executes the actual Results renderer and
handlers for monetary bases, index/time spacing, selection during parameter/JSON
awaits, obsolete replies and refused-to-valid WFA recovery. It requires an installed
Node runtime (or `MERLIN_NODE_EXECUTABLE` plus process-local
`ELECTRON_RUN_AS_NODE=1`). Browser appearance remains a separate owner check.

Use the isolated launcher below, with core/JS and server in separate sequential
processes. The focused regression commands are:

```text
python tools/run_tests.py --keep-temp -- tests/test_js_results_reconstruction.py tests/test_export.py tests/test_execution_capital.py tests/test_oos_selection.py tests/test_storage.py tests/test_js_parquet_input.py tests/test_js_wfa_calendar_ui.py tests/test_js_entry_admission.py tests/test_js_portfolio.py
python tools/run_tests.py --keep-temp -- tests/server/test_reconstruction.py tests/server/test_export.py tests/server/test_data_input_followup.py tests/server/test_runtime.py tests/server/test_portfolio_replay.py
```

The T11 preservation gate additionally includes these bounded server nodes:

```text
tests/server/test_quantity_portfolio.py::test_owned_wfa_quantity_capital_and_missing_envelope
tests/server/test_data_input_routes.py::test_grid_persistence_replay_manual_relocation_and_offline_view
tests/server/test_data_input_routes.py::test_grid_postprocess_uses_resolved_union_with_filter_off
tests/server/test_portfolio.py::test_http_launch_replay_manual_and_offline
tests/server/test_entry_admission.py::test_grid_postprocess_manual_and_offline_diagnostics
tests/server/test_entry_admission.py::test_new_mode_wfa_diagnostics_replay_analytics
tests/server/test_entry_filters.py::test_optimize_workers_manual_reconstruction_and_relocation
tests/server/test_fixed_mode.py::test_parquet_filter_cap_manual_and_pin_refusal
tests/server/test_s07.py::test_optimize_queue_replay_manual_export
tests/server/test_data.py::test_generate_wfa_window_equity
tests/server/test_quantity_portfolio.py::test_each_config_fixed_quantity_replay_and_manual
tests/server/test_quantity_portfolio.py::test_relocation_append_only_offline_and_fail_closed_metadata
```

No full-suite, benchmark, two-thread or Windows symlink waiver is part of this gate.

### Clipped CSV OOS follow-up (T11-1)

The reconstruction module also captures original nonempty Grid/OOS execution for
requested end beyond CSV history and a fully covered control at capital 1000.
Start clipping uses the original period executor plus normal atomic persistence,
because an Optimize split cannot naturally put holdout start before source start.
Both saved routes verify exact frame/index, execution parameters, trades and
retained observations; required-boundary truncation and append into the old
clipped interval refuse without writes. Legacy uncovered OOS and guarded IS remain
refused. Existing malformed-facts, membership, runtime and Parquet tests apply.
The real-JS harness now invokes both stitched callers and checks their explicit
time-scale and reference-100 options, preserving the single-run and async checks.

This narrow follow-up uses these two separate sequential groups (not the full
parent gate), on Windows and Linux through the isolated launcher:

```text
python tools/run_tests.py --keep-temp -- tests/test_js_results_reconstruction.py tests/test_js_wfa_calendar_ui.py tests/test_export.py tests/test_execution_capital.py
python tools/run_tests.py --keep-temp -- tests/server/test_reconstruction.py tests/server/test_export.py tests/server/test_data_input_followup.py tests/server/test_runtime.py tests/server/test_data_input_routes.py::test_grid_persistence_replay_manual_relocation_and_offline_view tests/server/test_data_input_routes.py::test_grid_postprocess_uses_resolved_union_with_filter_off tests/server/test_fixed_mode.py::test_parquet_filter_cap_manual_and_pin_refusal
```

Renderer/layout is unchanged; no new browser preview is required for this slice.

## General invocation

Saved-rule replay coverage (T12) extends `test_entry_admission_integration.py`:
`test_rules_replay_semantics_and_parent_manual`, the explicit saved-policy identity/
null-notional cases, and independent nonempty current-rule execution witnesses.
The existing server admission, quantity portfolio, Fixed and S07 launches cover
saved/manual inheritance, historical provenance, strict Start requests and locator
refusals. Core default and the real Strategy Lab
`test_replay_mutations_relocation_and_immutable_completion` remain strict; include
that slow-marked node explicitly when running the focused shared-consumer gate.

Run from the repository root using the configured project interpreter. On Windows:

```powershell
$py = 'C:\Users\mt\Desktop\Strategy\S_Python\.venv\Scripts\python.exe'
# Required when the default sibling directory is inside an enclosing Git checkout:
$env:MERLIN_TEST_ROOT = Join-Path $env:LOCALAPPDATA 'Temp\merlin-tests'
& $py tools/run_tests.py fast
& $py tools/run_tests.py full -- --durations=30
& $py tools/run_tests.py -- tests/test_metrics.py
& $py tools/run_tests.py -- tests/test_metrics.py::TestMetricsEdgeCases
& $py tools/run_tests.py fast -- -k calendar
& $py tools/run_tests.py full --keep-temp -- --durations=20
& $py tools/run_tests.py -- --collect-only
```

On Linux, activate the configured environment and use the same arguments:

```bash
export MERLIN_TEST_ROOT="${TMPDIR:-/tmp}/merlin-tests"
python tools/run_tests.py fast
python tools/run_tests.py full -- --durations=30
python tools/run_tests.py -- tests/v2
```

## Selection and dependencies

`strategy_lab/test_portfolio*.py` covers the Lab frozen-plan portfolio workflow:
real Fixed/candidate Off/F06 replay, production Fixed/singleton Calendar WFA
parity, a changing-parameter segment oracle, own-account carry, signed depletion,
exact slot rounding, native/compact curves, dense replay, scopes and tamper refusals.
Ordinary reusable request/oracle fixtures live in `_portfolio_helpers.py`.
The bounded T05-1 report/preflight follow-up additionally covers value-level
HTML/CSV associations and nulls, genuine Fixed-history Off/F06 singleton parity,
selected-input detail dependencies, unused/foreign override protection, full-roster
preflight order/counts, at-use drift, exact overflow sampling and earliest DD ties.
Its final gate is all six `strategy_lab/test_portfolio*.py` modules through the
isolated launcher, with `%LOCALAPPDATA%/Temp/merlin-t05-1-code` on Windows and
`/tmp/merlin-t05-1-code-review` on Linux. Parent full Lab/core results are inherited;
do not repeat broad gates for this follow-up without a new shared-boundary concern.
For broader portfolio execution changes, run these focused modules first, then
the parent preservation gates: `tests/strategy_lab` and separately
`tests/test_ticker_selector.py tests/test_portfolio.py tests/test_execution_capital.py
tests/v2/test_v2_fixed_singleton.py` through the isolated launcher. Use external
`MERLIN_TEST_ROOT` (T05: `%LOCALAPPDATA%/Temp/merlin-t05-tests` on Windows,
`/tmp/merlin-t05-tests` on Linux). Linux must execute Windows privilege-skipped
symlink checks. No full server/UI gate is required for this Lab-only surface.

`strategy_lab/test_comparative_reports.py` and `test_saved_comparison_families.py`
own saved field-audit, IS/OOS screen and Fixed comparison witnesses: hierarchical
finite reductions, exact cohorts/periods, frozen filter reselection, common finite
set guards, neighborhood support, additive concentration, detached provenance,
validated account collection, scope authorization, JSON stdout and atomic output.
Follow-up coverage includes Fixed v2 shared-fact joins and denominator contracts,
explicit disjoint-roster refusal, an independent sparse multi-axis edge oracle,
nullable frozen-key equality and field v2 interval groups/tie preservation.
The bounded T07 tests/text gate uses these two comparison modules plus
`strategy_lab/test_portfolio_accounting.py`: same-roster period/stratum fact joins,
a 45-point exact bucket-selection witness and observed-leverage report wording.
Run new tests first, then those three modules; this narrow gate needs no automatic
full Lab/core/UI rerun. Mutant demonstrations target only the two new test nodes.
The synthetic analysis helpers live in `_analysis_helpers.py`; new tests import
ordinary helpers, never other test modules or ignored review probes. Module-scoped
provider packs/results are shared across family checks. Run these two modules with
the existing analysis/allocation/research-input modules first, then unfiltered
`tests/strategy_lab` once on the final tree. Scale/read-count/peak-memory probes
belong to review evidence, without CI timing thresholds. A host lacking symlink
creation privilege reports that specific test as skipped; Linux review must cover it.

`strategy_lab/test_selection_ranking.py` and `test_selection_outcomes.py` cover
Merlin X preparation, frozen evidence and actual random-plan replay, reusable
Fixed transformation, full outcome matrices, saved v3/v4 IS freeze, and guarded
reference-return reports. Their shared varied-ticker fixture has real S07
Off/F06 effects; the default identical-price synthetic pack alone cannot prove
ranking discrimination. Durable tests assert completed Fixed manifests and exact
account joins, including multi-month calendars and executable X-ineligible rows.
For this surface run those two modules with allocation, research-input, Fixed
and saved-comparison modules first, then unfiltered `tests/strategy_lab` once on
the final tree and separately `tests/test_ticker_selector.py`. Use the isolated
launcher below. Bounded scale probes may prepare 44 synthetic tickers and scalar
reports without executing 44 engine accounts just for scaling. Record read counts,
actual warnings/skips, and require Linux execution of Windows-skipped symlink
checks. See [the selection contract](../tools/strategy_lab/SELECTION_SCHEMA.md).

`strategy_lab/test_selection_history.py` adds causal historical scorers, offline
history plans, real S07 Fixed Off/F06 and mixed v3/v4 candidate workflows. Its
extended `_history_helpers.py` fixture covers actual IS abstention and four-row
re-entry, independent history/target scope unlocks, current-payoff perturbations,
saved-array/CSV recomputation, CLI JSON, and the K=8 exact-tie regression. Run it
with the same focused selection/allocation/research-input/Fixed/saved-comparison
gate, then full Strategy Lab once and the separate core selector gate. Linux
must execute `test_history_symlink_ancestors` as well as the existing symlink
checks. Bounded 44-ticker scalar probes and historical formula/byte-preservation
comparisons belong to review evidence, with no imports of ignored probes into
tracked tests and no engine campaign for scale.

`strategy_lab/test_research_inputs.py` covers the separate offline analysis input
extension: strict file snapshots/provenance, saved-order universe restriction,
scope authorization, IS-only policy selection, cross-input freeze, fixed-capacity
preservation, truthful Top-1-only fields and deterministic publication. Its 44-of-104
fixture checks authority without a report benchmark. Existing small v3/v4 family
fixtures cover the new public APIs with live sources unavailable. For this
analysis-only surface run the new module with `test_strategy_lab_analysis.py` and
`test_strategy_lab_allocation.py`, then full `tests/strategy_lab` once on the final
tree; no core/engine or market campaign is needed.

Strategy Lab continuous Fixed coverage is in `strategy_lab/test_fixed.py`,
`test_fixed_parity.py`, `test_fixed_lifecycle.py` and `test_fixed_cli.py`, with
the ordinary `_fixed_helpers.py` fixture and public synthetic provider builder.
It uses no market pack or ignored audit script. Coverage includes application
Fixed/Grid date-only-End parity (every trade/curve and final state), explicit core
Daily Sharpe/MTM calculations, an actual month-crossing position, full/partial
months, scalar/source refusals, a 16-account series, atomic claim recovery,
source-verifying resume/no-op, historical offline reads and resealed contradictions.
CLI tests execute every example cell, follow static report links with the source
pack hidden, and exercise a bounded deterministic core quantity refusal. The
examples use short periods, avoiding long-period synthetic compounding overflow.
T06 integrity/bookkeeping coverage extends existing lifecycle cases with failed
claim CSV semantics and recovery, linear run/resume result-read and filter-summary
counts, and real Fixed-v2 live-plan drift before partial/completed output writes.
Legacy v2 analysis covers original group hash/size/shape/dtype claims, malformed
metadata, offline scope protection and symlink refusal. Portfolio malformed inputs
exit 2; analysis programming errors propagate. Locator tests use each host's core
lexical rules; POSIX UNC behavior must run on Linux, not count as a Windows pass.
For this bounded maintenance patch, run the affected Lab modules including
`test_portfolio_guards.py`, then all `tests/strategy_lab` on Windows and Linux.
Use `%LOCALAPPDATA%/Temp/merlin-t06-tests` or `/tmp/merlin-t06-code-review` through
the isolated launcher. No full core/UI gate is assigned absent a concrete shared
boundary concern. Same-host base/head byte and canonical read-only evidence belongs
in task scratch/evidence; tracked tests require neither canonical packs nor a base
checkout and never import ignored probes.

Generic-filter coverage adds `strategy_lab/test_filters_fixed.py`,
`test_filters_replay.py`, `test_filters_parquet.py`, `test_filter_comparison.py`
and `test_filters_cli.py`, with the public-provider `_filter_helpers.py` fixture.
It exercises the actual Fixed adapter, compiled IS/OOS/reference parity, non-vacuous
M>1 state with identical overlapping candles, retained-origin replay, cross-host
locators, offline schema guards/scope locks and complete ordered Fixed pairs.
The CLI workflow copies all four examples, relocates target/filter roots, hides
the sources and verifies the reports. For filter integration run the full Lab
gate below, followed by `tests/test_entry_filters.py tests/test_entry_filters_v2.py
tests/v2/test_v2_entry_filters.py tests/test_data_input.py
tests/v2/test_v2_fixed_singleton.py`. On Linux set `NUMBA_NUM_THREADS=2` **before**
the core gate and verify capacity for its two-thread test, even on a one-CPU VPS;
this is a test precondition, not a physical-core or performance claim.

The continuous Fixed integration preservation gate is:

```text
python -B tools/run_tests.py --keep-temp -- tests/strategy_lab
python -B tools/run_tests.py --keep-temp -- tests/v2/test_v2_fixed_singleton.py tests/v2/test_v2_s07_ha.py tests/test_data_input.py tests/test_metrics.py
```

Keep compiler cold-start time distinct from warm execution. Use external
`MERLIN_TEST_ROOT` and record actual timings/RSS rather than imposing timing tests
or claiming an input memory budget. The existing warm-cache timeout disposition
below still applies to the IS/OOS two-process test.

Start/Queue source UI preservation uses `test_js_source_workflow.py` alongside
the existing Queue, Parquet, Entry Filters, admission, Fixed, Grid-objective and
strategy-readiness JavaScript checks. It drives actual selection/editor/Queue
handlers with deterministic pending responses and simulated source completion:
typed eligibility, explicit Off, matching Preview counts, late replies, role-based
Ticker Sets, independent filter defaults and actionable partial failures. Server
data-input tests check metadata roles and the default-root template without reading
or creating a production pack. Browser layout remains a separate owner check.

Fixed research coverage is in `v2/test_v2_fixed_singleton.py`,
`server/test_fixed_mode.py` and `test_js_fixed_mode.py` (real JavaScript handlers).
It covers scalar/variant singleton planning, early refusal, successful loss/no-trade
retention, actual Fast/reference metrics, CSV/Parquet OOS/WFA, stored Preview,
manual replay/pins and Queue restoration/fan-out. Use the existing Grid domains,
identity, dispatch/storage, plan-reuse, server Grid/settings/WFA/Queue, OOS selection,
admission integration and UI regression modules alongside these tests. No host
exclusions are implicit. Use external scratch and retain logs/XML; owner browser
appearance is a separate gate. The marker changes no certified execution arithmetic.

Fixed entry-filter coverage is in `test_entry_filters.py`,
`test_entry_filter_workers.py`, `v2/test_v2_entry_filters.py`,
`server/test_entry_filters.py` and `test_js_entry_filters.py`. The synthetic opt-in
strategy stays in `fixtures/admission_strategy/filtered.py`; no production strategy
is registered by these tests. Tests cover causal native-clock permissions, prefix
gaps, bounded replay, hook/worker transport, Fast ranking, HTTP/Queue/WFA/manual
execution and real editor/Analytics handlers. Use the isolated launcher below.
Run `test_filtered_fast_reference_packers_threads[1]` and `[2]` on a host with
those actual Numba thread capacities. The broad T04 one-CPU review excludes exactly:

- `v2/test_v2_entry_filters.py::test_filtered_fast_reference_packers_threads[2]`
- `v2/test_v2_admission_grid.py::test_fast_admission_packers_and_threads[2]`
- `v2/test_v2_grid_compiled.py::test_compiled_grid_v2_worker_count_is_deterministic`
- `v2/test_v2_grid_signal_topology.py::test_compiled_signal_worker_count_is_deterministic`

The narrower invalid-instrument follow-up uses `test_entry_filters.py`,
`server/test_entry_filters.py`, `server/test_analytics.py` and
`v2/test_v2_entry_filters.py`; only the first two-thread selector above is in that
set. Its regressions cover application-error translation, inactive Off controls,
launch 400 without execution and offline Analytics 200/Unavailable for a damaged
row alongside valid records, with unchanged saved configuration and strict writes.
Real two-process spawn checks are distinct from Numba thread capacity and still
run in the broad Linux gate. The filter-root symlink case must run
on a symlink-capable host; Windows privilege failures are not passes. All JS
wrappers in this slice accept the installed `MERLIN_NODE_EXECUTABLE`, including
Electron with process-local `ELECTRON_RUN_AS_NODE=1`; they run from external scratch.
Browser layout/focus remains a separate owner gate. See
[entry filters](../docs/ENTRY_FILTERS.md) for the contracts.

Risk-bracket admission uses `tests/v2/test_v2_entry_admission.py`,
`tests/v2/test_v2_admission_grid.py`, `tests/test_entry_admission_integration.py`,
`tests/test_entry_admission_adaptive.py`, `tests/server/test_entry_admission.py`
and `tests/test_js_entry_admission.py`, plus the affected V2/server/data-input,
Grid/WFA/FT/Stress/storage/Analytics/export/capital suites. The fixture under
`tests/fixtures/admission_strategy/` is explicitly registered only for tests or
an isolated preview. Its spawn wrapper registers the fixture then calls the
production initializer with unchanged arguments; no frame/rule injection or
mock worker execution. Collision checks protect the registry.

The admission follow-up adds zero/null rule and strict replay controls, partial-cap
Fast selection and persisted IS/OOS refusals, and actual SQLite diagnostic UPDATE
counts. `tests/server/test_admission_preview.py` enforces metadata-only Preview,
source/rule/lock errors and full candle admission on launch. These scoped changes
use the admission/data-input/storage/Grid suites; unchanged shared execution and
provider sources do not require another full Pattern Lab preservation run.

The Grid test's `[1]` and `[2]` selectors require those actual Numba thread
capacities; a one-CPU host cannot substitute for Windows two-thread evidence.
Two-process spawn remains a distinct gate. The new JS wrapper also accepts
`MERLIN_NODE_EXECUTABLE` for an existing compatible runtime (for Electron's
bundled Node, use process-local `ELECTRON_RUN_AS_NODE=1`); no installation is
implied. Browser layout/selection remains an owner check.

Preserve the existing Pattern Lab bracket, bracket-consistency, account execution,
account verification, account-study integration, carried selection and identity
tests when shared V2 helpers change. Prospective source hashes change honestly;
unchanged numerical fixtures do not imply unchanged implementation identity or
permission to rewrite sealed artifacts. Strategy Lab's legacy CSV route rejects
the new mode; its v2 request/v3 dataset Parquet route supports admission with Off.
`tests/strategy_lab/test_parquet_v3.py` covers the full synthetic S07 lattice,
reference transport, replay, resume, offline reports and descriptive allocation.
Existing Lab planning/packing preservation tests remain applicable.

For Merlin Parquet input changes, add `tests/test_data_input.py`,
`tests/test_data_input_workers.py`, `tests/server/test_data_input_routes.py`,
`tests/server/test_data_input_timings.py` and `tests/test_js_parquet_input.py` to
the applicable server/Grid/WFA/storage/export and shared provider slice/lock gates.
Fixtures use public provider APIs and external task-owned storage. Exact CSV/Parquet
frame parity precedes adapter trade/metric comparisons. Worker checks use actual
spawn processes while a separate process holds the pack lock. Diagnostic Grid/WFA
timings have no speed threshold; CSV parsing/window buffers remain unchanged.
Node harnesses require an actual Node pass; a missing executable is a pending gate.
`tests/server/test_data_input_followup.py` compares exact Parquet OOS replay with
captured original strategy executions (5m/15m, midnight/intraday/subsecond and
metadata-origin cases), validates atomic metadata persistence and old-record
refusal, and preserves CSV error/no-trade and WFA symbol contracts. Its Queue
regression runs the real restore entrypoint with the Parquet controller in
`tests/js/parquet_input.test.cjs`, including contradictory generic snapshots.
That harness also checks that a pinned replay refusal clears the previous chart
and date labels while retaining its error, and that a valid chart can render again.
Existing CSV OOS-chart and IS-export period inconsistencies are separate legacy
defects; blanket CSV/Parquet export equality is not their acceptance oracle.
Owner browser layout/focus/selection checks remain separate from JS model tests.
Shared-reader preservation guidance below still applies; application integration
alone does not authorize regenerating historical research artifacts.

A1 shared-provider changes use `tests/pattern_lab/test_data_provider.py` for
standalone imports, canonical module/error identity, foreign-provider refusal,
explicit roster admission, exact attribution and candidate policy 2. Existing
candidate, storage/collector/recovery/lock, auxiliary and account/selection tests
remain preservation coverage. Final A1 preservation runs all `tests/pattern_lab`
and `tests/v2/test_v2_kernel_execution.py` through this launcher with retained
logs and external storage. Genuine pre-edit Windows artifacts are separate
review inputs for historical policy-1 freezing/loading/refusal and exact-parent
fixed/carried replay; ordinary tests do not depend on ignored evidence.

The scoped LF and autocrlf tests include shared provider root/nested Python paths,
including new untracked files before commit. They do not stage product files or
change repository/global Git configuration. Guards patch canonical `data_provider`
modules; supported Pattern Lab attributes are those same objects. Old direct
`tools.pattern_lab.data` submodule imports are no longer supported.

The provider ownership check in `test_pattern_lab_cli.py` uses the same AST
predicate for actual files and positive/negative fixtures. It covers direct and
nested imports, `from tools import pattern_lab`, and literal `import_module`
targets with ordinary importlib aliases. Documentation strings remain allowed;
the predicate is not a general analyzer for computed dynamic imports.

T05 `test_account_containers.py` covers direct streamed STORED/ZIP64 records,
physical versus logical admission, local headers/CRC/extents, immutable metadata
reuse across interleaved tickers, failed publication and handle release, transport
byte preservation and explicit schema/version dispatch. Native/auxiliary tests
retain full directory routes through the private writer hook alongside the new
format-3 default, including debug, offline verify/rebuild and fixed/carried
selection with exact spawned replay and original-parent pin refusal. Genuine
pre-edit Windows archives and historical bundles are explicit handoff gates;
ordinary pytest never depends on ignored development evidence.

T05-1 adds explicit ordinary, sentinel and redundant local ZIP64-size fixtures
on every host, plus a coherently resealed format-3 economic forgery that loads
structurally but fails full validation. `account_report_generic.cjs` checks actual
embedded models and real UI view/selection helpers for arbitrary native reports;
`test_account_report_generic.py` covers a plain generated report and broken models.
The strict `account_report_interactions.cjs` fixture assertions remain unchanged.
Node execution/assertion failures fail their gates; missing Node is explicitly
pending until Linux review. The scoped T05-1 gate runs container, study evidence,
study integration, auxiliary, robustness, generic report and selection
integration/carried/auxiliary/storage-v2 modules, plus five corrected explicit
archive cases. This narrow follow-up does not require a new full preservation or
UAC run; the retained T05 preservation receipt certifies its original sources.

T05 preservation requires all `tests/pattern_lab` and
`tests/v2/test_v2_kernel_execution.py` through this launcher, external temporary
roots and real Windows symlink capability. Linux reviews must retain subprocess
exit statuses as well as numerical output. The reviewed Python 3.11.0rc1 /
PyArrow 22 host has an independently observed non-path Parquet shutdown abort;
a recurring failure is an unresolved host/CLI gate, not a pass. Preserve and
isolate it with the supplied probe. Do not use tracemalloc around non-path
Parquet reads or add sleeps, GC workarounds, dependency installs or security
changes. Node and owner browser/focus checks remain separate gates.


T04B adds `test_selection_carried.py`, `test_selection_auxiliary.py` and
`test_selection_storage_v2.py`: native lot-floor execution, exact capital carry,
missing-month stops/depletion, scalar-only random retention, one/six spawn byte
parity, exact-parent replay and coherent forgery detection, causal auxiliary
coverage/lag/ownership, partition guards, bounded failure cleanup and the public
example outside the repository. `selection_carried_report.cjs` accepts generated
v2 HTML and checks both capital modes and selector/K interactions; its pytest
wrapper skips only when Node is absent. Owner visual/focus review is separate.
Run all `test_selection*.py` plus the nine accepted account/account-study/
robustness/auxiliary modules, then all `tests/pattern_lab` and
`tests/v2/test_v2_kernel_execution.py`. Windows symlink tests require a capable
token; use only the task-specific owner-approved UAC procedure, with no security
settings changes. Exact Windows archive compatibility/replay helpers live with
the explicit task handoff and are not discovery dependencies. Linux replay uses
saved exact capitals and requires exact facts/IDs/paths, never tolerance or ID
remapping. Same-host offline rebuilds must match byte-for-byte.

Pattern Lab's `test_accounts_preparation.py`, `test_accounts_execution.py` and
`test_accounts_verification.py` cover the T01A library account API: native 5m
preparation bindings, independent timeframe features, causal state expiry,
immutable transport, generic command modes, shared long/short accounting,
windows and boundary chronology, unchanged bracket/V2 differentials, an
independent scalar forward-search oracle and semantic evidence tampering.
Provider regressions cover canonical false permissions on unknown candle states
and unchanged long/short execution versus the former raw-value permissions.
`_account_helpers.py` and `_account_oracle.py` contain synthetic fixtures only.
The fresh-process public example denies ignored-work reads and removes
PYTHONPATH. One explicit spawn child checks failed mutations and exact same-host
result equality; integrated six-worker account routing belongs to T01B.
The `test_account_study_{integration,evidence,metrics}.py` modules cover the
separate T01B route: native admission/warmup, overlapping windows, fixed/per-target
sources, mode/direction adapters, direct/six-worker equality, failure cleanup,
generic codecs, standard offline validation/rebuild, safe ZIP import and metric
boundaries. Primary parity/offline fixtures assert filtered trades in every
allocation/window and nonempty trailing proposals using a fixed synthetic BTC
source; dedicated own-ticker cases retain blocked/unknown permission and source
subset checks. Unused ATR dependencies are refused before pack/output access.
`node tests/pattern_lab/account_report_interactions.cjs` checks report
interaction state without claiming browser/focus coverage. Synthetic fixtures
are under `_account_study_helpers.py`; the runnable public synthetic example
uses no test/ignored-work imports. Retain a Windows-produced compact bundle for
Linux full verification and rebuild comparison after the owner's Git update.
`test_account_robustness.py` adds independent overlap, passive endpoint, removal,
side reconciliation, calendar/coverage and pair-eligibility checks. The portable
v1 expectation in `fixtures/account_metrics_v1.json` was captured at accepted
`29574bb` before T02 metrics edits with explicit integer prices; it pins metric
values/labels/counts, not freshly generated identities or raw float bytes. The
exact old Windows ZIP is a separate explicit delivery/review gate, never an
ordinary test dependency. The multi-month dyadic fixture asserts both trade sides,
missing passive endpoints, non-exact/calendar edges, tied/differing pairs and a
nonempty profit-erasing ticker subset. Generated HTML remains in external temp.
The Node wrapper locates Node with `shutil.which` and passes that generated HTML
to the existing executable harness. Only this wrapper skips if Node is absent;
record the Node gate pending until it executes on the review host. The harness
also accepts no argument, preserves ticker-navigation checks and reads shared
numeric vectors in `fixtures/robustness_numbers.json`. Neither form certifies
browser layout or focus. Account integration tests retain standard/debug and
one/six-worker exact derived parity. Run the new module plus all six existing
account/account-study modules, then the named preservation gate after final edits.
Preservation gates are all `tests/pattern_lab` and
`tests/v2/test_v2_kernel_execution.py`.

T03 adds `test_auxiliary_data.py` (offline recording transports, immutable typed
snapshots, overlap/late arrivals, strict source units, causal lag/coverage/gap
boundaries and synthetic provider/type extensions) and `test_account_auxiliary.py`
(closed request v2, genuine filtered/scalar trades, one/six-worker and
standard/debug parity, consumed versus parent identities, offline regeneration,
honestly resealed command tampering, CLI and an external-process public example).
No test reads a live API, market pack or ignored work document. Run both new
modules plus the seven existing account/account-study/robustness modules after
final changes, then the same full Windows preservation gate above. Tests retain
real symlink/process permissions; use owner-approved elevation if needed, without
changing OS policy. Keep logs/JUnit, actual case IDs, source/pin hashes and skips.

The report Node harness accepts either the T02 multi-month v2 metrics HTML or
the T03 auxiliary v3 metrics HTML. `test_node_auxiliary_report` skips only when
`shutil.which('node')` is absent; record that Linux Node execution is pending.
The Python example is also executable by absolute script path from outside the
repository with PYTHONPATH unset. Generated outputs must remain external.
Exact old T01B-1/T02 ZIP compatibility and the new Windows bundle's full Linux
semantic check are separate delivery/review gates, not ignored-fixture dependencies
of ordinary tests. For the new dyadic fixture, full checking must regenerate
command/component identities exactly on Linux; metric sums still use rel_tol
1e-9 / abs_tol 1e-8. Do not rewrite sealed inputs or weaken these gates.

T04A adds `test_selection_math.py` and `test_selection_integration.py`, with
independent ledger/path arithmetic, exact ties/hash vectors, past-only immutable
views, explicit missingness/coverage masks, experimental scorer/source checks,
real monthly v1/v2 accounts, offline seals/ZIPs/rebuild/deep verification and
resealed semantic forgery checks. The public seven-month/six-target example is
tested in an external subprocess with PYTHONPATH unset. No live or ignored-work
fixtures are used. `selection_report_interactions.cjs` checks genuinely generated
HTML through a pytest Node wrapper; only missing Node permits that wrapper's skip.
Visual appearance/focus remains an owner check. All 20 candidate pins and 44
protected account/study/auxiliary modules must stay byte-identical.

After final T04A edits run both selection modules and the nine T03/account-study/
account/robustness modules, then all `tests/pattern_lab` plus
`tests/v2/test_v2_kernel_execution.py` through tools/run_tests.py and an external
MERLIN_TEST_ROOT. Keep source/pin inventories, collected IDs, logs/JUnit and actual
skips. Use the established owner-approved symlink-capable Windows run without
changing OS settings. Separate delivery gates check the exact monthly Windows
parent and selection ZIPs on Windows and Linux: deep verification, original member
preservation and two byte-identical same-host rebuilds; cross-host numeric metrics
use rtol=1e-9/atol=1e-8, while IDs/labels/counts/memberships stay exact. Do not replace
the transferred parent with a freshly regenerated fixture. Linux review needs the
selection modules, these archive gates and installed Node; protected module suites
need no additional Linux sweep without a concrete regression reason.

For the narrow T04A-1 follow-up, run the two selection modules plus
`test_selection_capacity.py`. They cover early dimension/identifier-aware
capacity refusal, practical 44-ticker sizing, planning/write byte boundaries,
failed unsealed writes and one offline contract per selector. Genuine x. fixtures
and coherently resealed contract mutations are built by `_selection_helpers.py`;
they require no ignored files. The Node harness checks rendered monthly capital,
utilization and PnL for both series, underfill, empty pools and readable unavailable
states. Exact original T04A ZIP compatibility remains an explicit delivery gate:
unchanged economic identities/results and original hashes, two identical new
rebuilds, expected updated HTML. No full preservation/UAC rerun is required for
this scoped follow-up absent regression evidence or material scope expansion.

Pattern Lab's `test_pattern_lab_pilot.py` covers the M5 breakout loop oracle,
warmup/gaps and future invariance, downside RMS validity/null semantics, public
reader ownership and requested-table copy count, and synthetic study-to-analysis
and saved-report integration. Existing bracket, context, candidate and worker
tests remain preservation gates.

`test_pattern_lab_portability.py` pins pre-T09 policy-1 digest vectors, checks
policy-2 saved-input recomputation and source-only markers, exercises frozen
extension relocation and import/final-receipt refusals, and guards scoped LF
source bytes. Its temporary Git checkout tests `core.autocrlf=true` without
changing repository or global Git settings. Frozen-integrity tests retain the
offline receipt and contradictory saved-attribution checks.

Fast adds `-m "not slow"`. Full includes every normally discovered test with no
cost filter. Focused mode (no mode before `--`) adds no selector. Pytest owns
discovery through `testpaths = tests`; new ordinary tests enter full automatically.
The launcher prints its command. A full command with file targets, `-k`,
`--deselect`, or other filters is useful but is not an unfiltered acceptance gate.
Reserve `-m` for named modes; use focused mode for custom markers:

```powershell
& $py tools/run_tests.py -- -m regression
& $py tools/run_tests.py -- tests/strategy_lab
$jsTests = @(Get-ChildItem tests -Filter 'test_js_*.py' -File |
    Sort-Object Name | Select-Object -ExpandProperty FullName)
if ($jsTests.Count -eq 0) { throw 'No JavaScript pytest wrappers found.' }
& $py tools/run_tests.py -- @jsTests
if ($LASTEXITCODE -ne 0) { throw 'JavaScript wrapper tests failed.' }
```

All JS wrappers belong in fast. They invoke Node with script-specific inputs.
Existing wrappers skip when Node is absent, leaving JS acceptance pending;
the parameter-tie certification wrapper requires Node and fails if absent. Compiled gates
require Numba and actual compiled backend execution, not reference fallback.
Explicit module-level JIT-off and missing-dependency guards remain supported for
focused/raw use; their skips cannot certify compiled execution.

Use static `@pytest.mark.slow` on expensive parity, full-population identity,
numerical oracle, or worker checks based on warm cost and purpose. Keep cheap
baseline/contract checks in fast. A subprocess alone does not justify `slow`.
Full always includes slow tests. Keep the existing `regression` marker for evidence
selection; collection output and in-code markers own the current inventory.

## Test design and server ownership

Test observable behavior, including success, validation failures, and boundaries.
Use isolated mutable state and restore it after each test. Preserve numerical
oracles, tolerances, candidate order, parity checks, and negative cases. V1 supports
Optuna and Grid; new V2 Optimize/WFA requests require explicit Grid, while historical
V2 Optuna reads and supported replay remain compatible. Ordinary helpers must not
mutate global JIT settings; interpreted oracles require separately configured
processes. Tests never write protected application data.

The former server module is now `tests/server`, with these responsibilities:

`test_execution_capital.py` checks capital/default precedence, the S01 fixed-base
exception, hand-calculated realized profit/RoMaD, real FT/stress spawn values,
and Fixed/Adaptive WFA flat/delayed/truncated metrics and normalized stitching.
`server/test_data_input_followup.py` covers non-100 CSV/Parquet OOS/manual storage,
historical source comparisons, real Grid/WFA and offline flat reconstruction,
shared delayed-chart observations and malformed relocation requests. These tracked
regressions use synthetic inputs and do not import ignored task evidence.

| Module | Ownership |
| --- | --- |
| `test_ui_contracts.py` | Source-text UI/readiness, bootstrap and logging |
| `test_run.py` | Strategy/optimizer policy, configuration and cancellation |
| `test_runtime.py` | Runtime adapter, validation precedence, dates and backtest projection |
| `test_grid.py` | Grid metadata and preview HTTP contracts |
| `test_grid_settings.py` | Stored Grid display, constraints and memoization |
| `test_wfa.py` | WFA construction, months, adaptive fields and execution routes |
| `test_data.py` | CSV import and stored WFA details/equity |
| `test_queue.py` | Queue persistence, transport and non-mutating reads |
| `test_analytics.py` | Analytics summary, equity and sets |
| `test_export.py` | Stored execution, trade downloads and Lancelot compatibility |

Keep tests independent of other test modules. The package-local `conftest.py`
provides the function-scoped client for the existing Flask app and restores
`TESTING`; root fixtures continue to isolate storage, journals, Queue and CSV roots.
Keep single-owner builders local. Import shared builders explicitly with
`from ._helpers import ...`; they return fresh mutable values and own the package's
repository-root constant for tracked source/sample reads. Register assertion-bearing
shared modules with `pytest.register_assert_rewrite` in the local conftest **before**
importing them, using their actual qualified name (`server._helpers`). Keep the
package marker empty. Do not import conftest or add test-to-test imports.

`tests/pattern_lab` covers the Pattern Lab data foundation, collector, event
studies, M3a matched comparisons and M3b context/frozen validation with runtime-generated synthetic packs only;
it reads no market data and commits no binary fixtures. The `test_pattern_lab_study_*.py` modules build
hand-calculated bars, write their trusted extension modules into the launcher's
external temporary root, and drive the real coordinator, so admission ordering,
recorded status, retained evidence and exit codes are observed rather than
asserted structurally. `test_pattern_lab_study_contracts.py` owns the enforced
boundary contracts: custom-model evidence admission and read-side revalidation
of saved tables whose file hashes still match, completion and partial-inspection
integrity, every accepted public request form, used-source attribution, resolved
dependency warmup, failure attribution and bounded evidence reuse. It counts
decoded evidence tables to keep the summary read count independent of the group
count, rather than asserting a wall-clock threshold.
`test_pattern_lab_context.py` covers dense-grid arithmetic, missingness, causal
prefixes, explicit aliases, scope/cycle rejection, the custom context extension,
read-only transport, shared reads, identity and worker parity, and context-phase
failure/interrupt status. `test_pattern_lab_candidate.py` covers frozen source
generation, v1 lifting, splits, code policy, CLI status, receipts, short-period
descriptions and relocated offline reporting. Its point-estimate oracle computes
the target-count weighted means independently from checked saved accumulations.
`test_pattern_lab_extension_generation.py` covers fresh/cached namespace and scalar
helper imports, transitive declarations, unknown/stale runtime generations,
verified reuse, stale bytecode avoidance and owned cleanup on failure/interrupt.
It also covers deterministic stale directory-listing caches (by restoring a
task-owned directory's recorded mtime), public in-window `importlib.import_module`
calls at module scope and registration, aliases, relative package imports, all
three cached-generation defects and transitive cached-helper reuse. No sleeps
or caller-side cache invalidation stabilize those tests. Hook/path snapshots
include both public import routes; whole-path restoration is the documented
policy. These process-wide observer tests run serially within each interpreter;
do not overlap extension loading with imports from other threads. Spawn checks
exercise separate interpreters and do not certify thread safety. Fixtures use
unique module names or restore only their task-owned imported state, leaving
unrelated cached modules intact. The dense-grid test also drives the shipped
BTC evaluator and checks independently expected gap/recovery values.
`test_pattern_lab_frozen_integrity.py` checks actual outer-root generation admission
for mapping/file/normalized requests, module/helper drift, source relocation with
direct/spawn parity, strict saved attribution, authoritative parent receipts,
publication faults on both sides of the atomic write, and relocated offline
verification without numerical decoding. The context tests also demonstrate
multi-bar dense validity and the exact recovery boundary after a missing slot.
The compatibility suite also reseals malformed saved method metadata and checks
the separate historical-v1 numeric domains against current launch policy.
Run these focused modules while changing the contracts, then the whole
`tools/run_tests.py -- tests/pattern_lab` suite once after final changes. Windows
process inspection requires usable `tasklist`; a sandbox access denial is a
verification failure requiring an authorized rerun, not evidence of cleanup.
WinError 1314 remains a named unverified symlink boundary where privileges are
unavailable; do not silently skip it or change Windows policy.
`test_pattern_lab_study_workers.py` starts real `spawn` children through the
production coordinator and owns worker parity, effective capacity, out-of-order
completion, the retention bound, child isolation, the thread policy, declared
helper source generations in a fresh child, result-transport liveness, failure
and cancellation mapping and coordinator death. Its small test-local process
helpers distinguish a successful query saying a PID is absent from a failed
`tasklist`/`taskkill` invocation, report the return code and stderr, and clean
up every owned PID even when one operation fails; an unavailable or refused
process tool is never read as proof of death or of successful cleanup. Their
command decisions are exercised with injected responses on any host, which does
not certify actual Windows execution. Because `monkeypatch` state is not
inherited by a spawned interpreter, its child-local network, pack and
publication guards live in a declared temporary test extension that installs
them only inside a worker; there is no production test mode. Its module is
marked `slow`, and its ordering proof uses explicit test-owned handshake markers
rather than sleeps. Each case uses a unique extension module name because a
Python interpreter imports a module once, which is the condition the study's
fresh-interpreter source-integrity error describes. Its import-isolation and missing-dependency checks run in fresh
child processes, because the root fixtures already import storage into the pytest
process. They simulate an absent PyArrow with an import blocker instead of
uninstalling the pinned dependency, so a missing wheel can never turn the suite
into an all-skipped success.

Collector cases never call an exchange API. Every response is generated at runtime
by the synthetic OKX/Bybit protocol fixture in `_helpers.py` and injected through
the adapters' transport boundary, with an injected clock and sleeper so retries are
deterministic and fast. The package-local `conftest.py` adds a default network
denial that replaces the collector's default transport and `urllib.request.urlopen`
for every test in the package, so a forgotten injection fails loudly instead of
reaching a venue. It is installed with plain assignment rather than `monkeypatch`,
so a test's own `monkeypatch.undo()` cannot restore the real socket path; the guard
itself is covered by tests. Shared collector, journal and recovery builders live in
`_helpers.py`, and no Pattern Lab test module imports another test module.
Process-exclusion cases use task-owned child processes with bounded timeouts and
external storage; no production process is signalled. A Linux run does not certify
the Windows `msvcrt` lock branch.

The M3a analysis modules are `test_pattern_lab_analysis_estimator.py` (the
numerical core, checked against an independent row-level weighted oracle, a
central finite-difference derivative of the exact weighted estimator and a slow
index-based resampling oracle), `_analysis_contracts.py` (the versioned request,
the resolved family and source admission), `_analysis_artifact.py` (publication,
failure and interrupt states, the versioned seal, relocation, regeneration and
the CLI) and `_analysis_calibration.py` (the calibration driver's machinery,
including the frozen generator contract and the exact-binomial acceptance
arithmetic). They build studies and analyses under the launcher's external
temporary root and never read market data.

`test_pattern_lab_analysis_v2.py` covers ordinary v2 requests, real sealed
artifacts and relocation, version/method agreement after rehashing, G=13 scope,
method evaluation order and isolation from research imports. Its available and
refused cases use runtime-generated synthetic studies.
`test_pattern_lab_analysis_monthly.py` covers the shared
`monthly_cluster_jackknife_v1` numerical kernel and bounded research pipeline
replays. Companion `_monthly_platform.py`, `_monthly_replay.py`,
`_monthly_admission.py` and `_monthly_provenance.py` cover native memory readings
and injected failures, requested-work projection and pilot reuse, complete replay
families, plan-1 evidence admission and source attribution. Constructed compact
records test PASS/FAIL/INCOMPLETE without running a Monte Carlo matrix. The tests
include historical format 1 and new format 2, optional decoded-byte checksums,
ambiguous plain/gzip rejection and mandatory disclosure/refusal behavior.
Consumed verifier settings are checked before scoring or stop proofs; old
five-source research attribution remains readable while revision 2 requires
the shared monthly module.
Native Windows readings are exercised on Windows; injected Linux results on that
host do not certify native Linux `getrusage` or `/proc` calls. Run the platform
module on each host, and keep the full Pattern Lab suite's worker/platform cases.

The monthly CLI is independent of production analysis requests:

```bash
python -m tools.pattern_lab.analysis.calibration_monthly --output-root NEW_EXTERNAL_DIR \
    --fixtures 002_null_dependent_t5 102_null_causal_ohlc_v1 --attempts 2
python -m tools.pattern_lab.analysis.calibration_monthly --output-root COPIED_ARCHIVE \
    --summarize-only
```

The first command must complete its bounded replays but remains diagnostic
INCOMPLETE (exit 2). The second generates no data and requires no memory API;
preserve the archive's original summaries before it overwrites the copy's
top-level summaries. Exit 0 requires the complete valid 17-entry plan, all main
gates, mandatory disclosures/refusals and both named replays. See the
[Pattern Lab guide](../tools/pattern_lab/README.md#the-experimental-monthly-jackknife-candidate)
for resource, acceptance and historical provenance limits. Candidate evidence
does not accept M3a or start M3b.

The large declared calibration experiments deliberately stay **outside** normal
discovery: they run once for a delivery and save one compact JSON artifact under
an external task-owned root. Their purpose is to measure and bound the
finite-sample error of the approximate inference screen on declared synthetic
fixtures — it is not a certification of exact 5% control, and the required
long-dependence experiment sits outside the admitted-null envelope by design.
**The legacy bootstrap delivery met 11 of its 15 acceptance checks**. Monthly
jackknife passed its declared G=12 synthetic screen, and ordinary v2 integration
awaits M3a tech-lead acceptance. Changes to the formula, support gates or frozen
experiment require an explicit new calibration decision, not an automatic full
experiment during ordinary verification. That saved document is also *ineligible*
under the versioned `legacy_bootstrap_v1` gate, because schema-v1 records carry
no attempt ledger and it embedded no replay; ineligibility is separate from, and
does not excuse, its 11-of-15 rate result. Exit 0 means complete acceptance of
that named protocol; exit 2 covers both a completed diagnostic or subset run and
a completed failing one, so callers read the explicit JSON state.

```bash
python -m tools.pattern_lab.analysis.calibration \
    --output-root "${TMPDIR:-/tmp}/pattern-lab-calibration"
```

```powershell
& $py tools/run_tests.py -- tests/pattern_lab
& $py tools/run_tests.py -- tests/server
& $py tools/run_tests.py -- tests/server/test_runtime.py
& $py tools/run_tests.py -- tests/server --co
& $py tools/run_tests.py -- tests/v2/test_v2_grid_identity.py::test_tz64a_request_runtime_row_digests_and_identity_pins
```

The last case remains slow and preserves request normalization, row digests and
identity pins without requiring the server client.

## Isolation, preflight, and retention

Pattern Lab M4 coverage is in `test_pattern_lab_bracket.py` and
`test_pattern_lab_sequential_evidence.py`: hand-computed bidirectional RR trades,
Pine ATR bitwise parity, quantity-unit conversion, closed settings, warmup,
gap/expiry/occupancy, cap admission, explicit Arrow schemas, resealed semantic
contradictions and offline reports. Fresh subprocess tests unset PYTHONPATH,
parse complete CLI stdout as JSON and compare direct/spawn mixed-study tables.
Fixed-only API/report tests keep core/strategies unloaded. The storage-import
probe copies source to task-owned temporary storage; it never removes or renames
the actual storage directory. Existing worker cancellation/failure and frozen
candidate/receipt suites remain preservation gates. Importer tests include
cross-window retained aliases and resolved-path, unchanged-mtime cache priming.
`test_pattern_lab_bracket_consistency.py` adds exact executed-entry/admission links,
the complete stage/null matrix, saved anchor/exit/expiry invariants, missing-tail
pipeline coverage, historical custom-name/candidate compatibility, table-family
agreement, reader-copy isolation and one grouping/interval/sweep per account.
Source/rule identity composition, actual-open Bybit minimums, overflow at its
reachable boundary, state-entry transitions and context-missing price exits are
durable regressions. Synthetic builders live in `_bracket_helpers.py`; tests
must not import other test modules or ignored benchmark/audit scripts.
Performance comparisons use deterministic month/year inputs, native lifetime
peak RSS with initialized-process baselines and separate fresh processes.
They are review evidence, never CI timing thresholds or weaker semantic checks.

After changing the generic reference policy/trace, run
`tests/v2/test_v2_kernel_execution.py tests/v2/test_v2_stateful_trails.py
tests/v2/test_v2_tick_rounding.py tests/v2/test_v2_s06_b2_parity.py`.
Default-mode preservation and trace-on/off numerical parity do not certify a
new compiled mode. Keep known Windows symlink privilege failures visible; do
not regenerate baselines or rerun calibration for bracket implementation work.


`tools/run_tests.py` uses only the standard library and launches pytest with
`sys.executable`, the repository cwd, and its tracked pytest configuration.
Supported options and targets after `--` are pytest input. Every mode rejects nonblank `PYTEST_ADDOPTS`:
unset it and pass intentional options explicitly after `--`. Named fast/full modes
also reject nonempty `NUMBA_DISABLE_JIT` other than `0`; unset it or use `0`.
The launcher never silently changes JIT or thread counts.

The launcher owns `--basetemp`, `cache_dir`, and configuration selection. Alternate
configs, `addopts` overrides, and argument files are rejected because they can
hide selectors or path overrides. Advanced configuration can use prepared raw
pytest below. Disabling the cache provider (`-p no:cacheprovider`) is allowed.

Use individual short switches or ordinary `-qq`/`-vv` repetitions. The value-taking
options `-k`, `-m`, `-o`, `-p`, `-r`, and `-W` accept separate or attached values:
`-kclock`, focused `-mslow`, `-ra`/`-rs`, `-o console_output_style=count`, and
`-pno:cacheprovider` work. Consumed values are opaque to grouping checks;
`-po:cacheprovider` means the plugin name `o:cacheprovider`, whose existence pytest
decides. Safe ini overrides remain supported. Both exact aliases `--co` and
`--collect-only` work; abbreviations of forbidden long options remain forbidden.
Mixed clusters such as `-qm`, `-qocache_dir=...`, `-qc`, `-vs` and `-sx` are
rejected before run preparation: separate the switches or use prepared raw pytest.
The launcher does not support a second `--` positional terminator. Unfamiliar
advanced forms also belong in prepared raw pytest. This bounded grammar does not
sandbox plugins: explicit `-p` and `PYTEST_PLUGINS` retain pytest semantics.

Default root: `repository_root.parent / "merlin-tests"`. Override with
`MERLIN_TEST_ROOT` when needed. The resolved root must be outside every Git
worktree, including `.git` files for linked worktrees/submodules and enclosing
checkouts. No implicit alternate root is chosen on rejection.

```text
merlin-tests/
  cache/numba/<python-and-numba-version>/
  cache/pycache/<python-version>/
  runs/<unique-run>/
    pytest/
    pytest-cache/
    tmp/
```

Before the child starts, the launcher sets `NUMBA_CACHE_DIR`,
`PYTHONPYCACHEPREFIX`, `TMPDIR`, `TMP`, and `TEMP`, plus pytest paths. Subprocesses
inherit this isolation. Existing storage/journal/Queue/CSV-root fixtures remain
responsible for application state. The Lab two-process determinism test reuses
the configured Numba cache; with an unset/empty value it uses one temporary
`tmp_path / "numba_cache"` shared by its two children, never an in-tree default.

Successful runs delete only their unique run directory unless `--keep-temp` is
set. Failures and handled interruptions retain it and print its location. Cleanup
failure preserves a passing exit code and reports the retained directory. Shared
caches and other runs are never cleaned. The PowerShell `tools/run_pytest.ps1`
shim forwards ordinary pytest arguments in focused mode and supports `-KeepTemp`;
it retains its configured interpreter selection (`MERLIN_PYTHON` override).
Pass pytest switches explicitly as an array: PowerShell otherwise binds bare `-k`
to `KeepTemp` and bare `-v` to its common `Verbose` parameter.

```powershell
.\tools\run_pytest.ps1 -PytestArgs @('-v', '-k', 'core_logger_console_handler_is_configured_once', 'tests/server')
```

Use `-KeepTemp` separately; prefer the Python launcher for ordinary commands.

Numba cache reuse does not guarantee invalidation of dependencies in other files
or compile-time globals; see [Numba caching limitations](https://numba.readthedocs.io/en/stable/developer/caching.html#caching-limitations).
When kernels, relevant dependencies, or compiler versions change, use a fresh
external root for a targeted cold check. Do not delete existing shared caches:

```powershell
$env:MERLIN_TEST_ROOT = Join-Path $env:LOCALAPPDATA ("Temp\merlin-cold-" + [guid]::NewGuid())
& $py tools/run_tests.py -- tests/test_s06_fast_grid.py tests/v2/test_v2_grid_s06_gate.py::test_s06_t1_reference_subset_metrics_match_v1_fast_grid --deselect=tests/test_s06_fast_grid.py
# Use another fresh root for cold fast evidence, then repeat for warm evidence.
$env:MERLIN_TEST_ROOT = Join-Path $env:LOCALAPPDATA ("Temp\merlin-fast-" + [guid]::NewGuid())
& $py tools/run_tests.py fast -- --durations=20
& $py tools/run_tests.py fast -- --durations=20
```

For organization-only acceptance, reuse applicable cold evidence and let focused
checks warm the external shared cache before unfiltered fast/full gates. The Lab
two-process smoke has a 300-second child timeout that has failed on a cold,
constrained one-vCPU host. If that known timeout recurs, retain its failed log,
confirm the unmodified case passes with the warmed cache, then rerun the affected
unfiltered gate successfully. A focused warm pass alone does not repair a failed
suite result. Investigate other failures or a repeated warm failure; do not shorten
the workload, skip it, disable JIT, or change its timeout. Record warmup, cache/host
conditions and failed attempts. Warm acceptance does not certify cold-start timing.

## Prepared raw pytest and coverage

Raw collection, the environment's pytest entry point, and pytest-cov remain
supported. An unprepared bare pytest invocation is not fully isolated. Configure
all paths before Python starts, including the parent for subprocess tests.
Choose a new task-owned directory outside every checkout for each raw run:

```powershell
$raw = Join-Path $env:LOCALAPPDATA ("Temp\merlin-raw-" + [guid]::NewGuid())
New-Item -ItemType Directory -Force -Path $raw, "$raw\tmp" | Out-Null
$env:PYTHONPYCACHEPREFIX = "$raw\pycache"
$env:NUMBA_CACHE_DIR = "$raw\numba"
$env:TMPDIR = "$raw\tmp"; $env:TMP = $env:TMPDIR; $env:TEMP = $env:TMPDIR
$env:COVERAGE_FILE = "$raw\.coverage"
& $py -m pytest --basetemp "$raw\pytest" -o "cache_dir=$raw\pytest-cache" --collect-only
# Or use the configured environment's pytest.exe with the same arguments.
# Coverage: replace --collect-only with --cov=src --cov-report=term-missing.
```

```bash
raw=$(mktemp -d "${TMPDIR:-/tmp}/merlin-raw-XXXXXXXX")
mkdir "$raw/tmp"
export PYTHONPYCACHEPREFIX="$raw/pycache" NUMBA_CACHE_DIR="$raw/numba"
export TMPDIR="$raw/tmp" TMP="$raw/tmp" TEMP="$raw/tmp"
export COVERAGE_FILE="$raw/.coverage"
python -m pytest --basetemp "$raw/pytest" -o "cache_dir=$raw/pytest-cache" --collect-only
# pytest --basetemp "$raw/pytest" -o "cache_dir=$raw/pytest-cache" --collect-only
```

Raw runs own their retention; remove only exact directories you created. Keep
coverage reports external too if requesting HTML/XML output.

## Evidence and external certification

S07 HA synthetic coverage is in `tests/v2/test_v2_s07_ha.py`,
`tests/test_entry_filters_v2.py` and the versioned editor/Queue assertions in
`tests/js/entry_filters.test.cjs`. The full five-axis plan has 840 candidates;
one/two-thread and reference/compiled checks execute a small subset, not a market
parameter sweep. Historical F06 v1 and generic admission gates remain required.

`tests/test_s07_baselines.py` is an explicit external certification gate. Set
`MERLIN_S07_PACK` to the existing market pack and `MERLIN_S07_REFERENCE` to the
sealed `PLH-013-A/reference-evidence` directory, then use the isolated launcher.
Without the pack opt-in it skips; missing or mismatched opted-in inputs fail.
It verifies the hashes in `data/baseline_v2/s07_ha_v01/expected.json`, reads packs
under supported locks and writes comparisons only into retained test scratch.
It never imports the Pattern Lab account runner or rebuilds sealed references.
Keep `--keep-temp` for the two long-TV reports and September decision/trade/attempt
results. The January-origin September core check deliberately exceeds the UI
warmup limit; a separate production preparation with W=500 checks the same gate.
Do not raise the application maximum or call these synthetic CI fixtures.

```powershell
$env:MERLIN_S07_PACK = (Resolve-Path data/parquet-data).Path
$env:MERLIN_S07_REFERENCE = (Resolve-Path docs/_work/pattern-lab-for-strategies/PLH-013-A/reference-evidence).Path
& $py tools/run_tests.py --keep-temp -- tests/test_s07_baselines.py
```

The T04B-1 selection follow-up uses all `tests/pattern_lab/test_selection*.py`
through `tools/run_tests.py` with an external `MERLIN_TEST_ROOT`. Auxiliary tests
cover per-cell parsing, immutable ownership/native-price checks, batch release
in generation and deep recomputation, early envelope/resource refusal, late
required-coverage refusal before any scorer, corrected known-but-incomplete
features, explicit `.2`/`.3` dispatch, and honest auxiliary recomputation for
empty/no-input/stored-only/mixed selectors. New runs emit `monthly-selection.3`;
old `.2` artifacts retain original availability rules without migration. The
Node harness checks rendered dependency pins/roles and the unselected-member
chain-stop explanation separately from owner visual acceptance.

Explicit review helpers and genuine baseline/new F2 archives live in the
task's ignored review inputs; they are not ordinary tracked-test dependencies.
The corrected original-bundle helper uses `math.fsum` without changing expected
fees or exact account/path comparisons. Bounded synthetic 2/4/8-ticker raw 5m OI
probes (four-month history and sequential months) retain parse counts, elapsed
time and Python allocation peaks against isolated baseline code. They have no
CI timing thresholds and do not claim a 44-target runtime or hard RAM bound.
This scoped follow-up requires no full preservation/UAC rerun absent a concrete
regression; protected engine inputs stay immutable. Node and exact archived
Linux replay are separate required review gates when pending locally.

Tracked baselines under `data/baseline/` and `data/baseline_v2/` are immutable
oracles. A mismatch requires review, not baseline regeneration. Preserve numerical
tolerances, candidate order, fingerprints, trades, and meaningful negative cases.
Performance comparisons need the same dataset, plan, workers, warmup, and cache
conditions; see [performance evidence](../docs/engine_v2/PERFORMANCE.md).

Real WFA certification remains explicitly outside normal discovery. It requires
the exact external read-only pack and existing `smoke_one` output; missing
prerequisites fail instead of producing an all-skipped success:

```powershell
$env:MERLIN_STRATEGY_LAB_DATA_ROOT = '<read-only-data-root>'
$env:MERLIN_STRATEGY_LAB_CERT_WORK_DIR = '<absolute-certification-dir>'
& $py tools/run_tests.py -- tests/strategy_lab/phase1b_real_wfa_certification.py
```

Follow the [Strategy Lab manual](../tools/strategy_lab/README.md) for preparation
and authorization. Normalization cases are ordinarily collected without importing
this opt-in module. Ordinary full runs use synthetic SQLite data and require no
operational database. See the [V1](../docs/ADDING_NEW_STRATEGY.md) and
[V2](../docs/ADDING_NEW_STRATEGY_V2.md) guides for strategy-specific test obligations.

### Ticker portfolios

`v2/test_v2_quantity_table.py` checks vectorized position preparation across all
eight S06 variants against both mapping and typed-row oracles, including actual
Fast/selected reference results. Only inactive trail_distance_r/chandelier_atr_mult/
sar_speed array values have the exact mode-masked exclusions; execution equality
has none. Dispatch spies prohibit both row packers and inspect the actual compiled
call. Context/array/trail guards, empty/reordered batches and fresh rebased arrays
are covered. The quantity execution module keeps chunking/sampled/fallback coverage
one-threaded and independently observes one/two threads inside real compiled loops,
restoring incoming state. Insufficient two-thread capacity fails that dedicated
case. The edge module tests bidirectional finite-start, nonfinal equity overflow;
T10 evidence demonstrates each missing guard is detected in isolated source copies.

Quantity-only preservation is covered by `v2/test_v2_quantity_execution.py`
(all five configurations/12 variants, exact neutral-rule comparisons, Grid packers
and conditional identity), `v2/test_v2_quantity_edges.py` (independent arithmetic,
refusals, close independence, exhausted/nonfinite capital), `test_quantity_workers.py`
(real spawned workers with locked sources), and `server/test_quantity_portfolio.py`
(Fixed/WFA actual carry, FT/Stress, ownership, saved/manual replay and relocation).
`test_js_portfolio.py` includes the actual Start/form/Queue/Results quantity handlers;
browser appearance and restoration still require the separate owner check.
Keep all V2 historical identity and baseline tests; do not regenerate frozen oracles.
Because `engine_v2/kernel.py` is shared with Pattern Lab, include its scoped bracket,
consistency, sequential evidence, LF portability and account execution/verification/
integration suites. New source identities are truthful; sealed old evidence is immutable.

`tests/server/test_portfolio_replay.py` covers stored Fixed portfolio allocations
below/above editor bounds, actual carry, manual-source execution and fresh-process
reconstruction against an explicitly selected external DB. It also checks ordinary
and new-user bounds, ownership, invalid capital and replay-pin refusal. Portfolio
modules opt into a per-test DB fixture that restores the prior active DB in `finally`;
run them before `tests/test_storage.py` to retain order-isolation coverage. The ordinary
WFA export cases in `tests/server/test_export.py` retain explicit no-trade skipping
and the header-only empty-export response without rewriting saved windows.

Focused deterministic coverage lives in `test_ticker_selector.py`, `test_portfolio.py`,
`server/test_portfolio.py` and `test_js_portfolio.py` (actual Analytics set/table handlers
under a small Node DOM shim).
`test_js_portfolio.py` also runs `portfolio_loading.test.cjs` against the real
portfolio controller and Analytics coordinator/header renderer. Controlled delayed
detail/projection promises cover stale responses, PF exit/reset, retryable errors,
empty/unavailable results, keyboard navigation and asynchronous counters. The shared
DOM shim models events/selectors, not browser layout: actual main-area scrolling,
short destinations and user scrolling during requests need the separate browser gate.
The adjacent `portfolio_navigation.test.cjs` cases assert cached/uncached single-study
exit completion, current errors/empty curves, superseding selections, and rejected
database switches with successful retries and old-reply invalidation. They run via
the same `test_js_portfolio.py` wrapper and real coordinator completion handlers.
Use `tools/run_tests.py --keep-temp --` with an external
MERLIN_TEST_ROOT. Packs are import-built synthetic fixtures; no production data is needed.
The Node executable may be supplied with MERLIN_NODE_EXECUTABLE. Keep JUnit, failed
attempts and actual commands. Windows symlink boundary cases require host privilege;
report WinError 1314 as a host limitation, never a passing security check.

Relevant preservation includes WFA/Adaptive, execution capital, storage/Analytics,
Parquet workers/routes, admission/filters, FT/Stress, Fixed and Grid plan reuse/storage,
Results/trades/export and Start/Queue JavaScript suites. The portfolio guide documents
the contracts. Owner browser verification of actual layout, focus, inline periods,
Queue execution and Results remains separate from the handler harness.


Strategy Screen correction coverage in the existing facts/artifacts/coordinator
modules isolates live command-to-decision/feature/component/slice links, with a
shared-binding two-feature control and one fingerprint per binding. Endpoint
coverage tests include resealed April/June contradictions, native head/tail gaps,
first-close boundary ownership, unobserved accounts and a two-day period grid.
Production 16 MiB tests independently measure physical CRLF/LF JSON bytes and
exercise prepublication embedded failure versus postpublication plan reference,
including final metadata replacement before seal. Failure tests retain group and
pool attribution, bounded sanitized IDs, native error-origin/I/O discrimination,
and the real two-worker 6/12 empty-span case. Run these sequentially with external
temporary storage; keep failed-run receipts. They do not certify real Windows
symlink capability, browser appearance or Linux portability.
