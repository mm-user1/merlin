"""Pattern Lab data, study and analysis command line.

The CLI calls exactly the Python API that researcher scripts use.  JSON goes to
stdout, diagnostics and progress go to stderr.  Exit status: 0 success, 1
verification problems or a reported tail shortfall, 2 an invalid request,
invalid data, a source failure, a study/analysis/report failure or a missing
dependency, 3 a busy pack, 4 a valid pending operation that must be recovered or
aborted first, and 130 a user KeyboardInterrupt during a study, an analysis or a
report.  A completed analysis artifact exits 0 even when every comparison lacks
inferential support.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Sequence

from . import (
    DEFAULT_ROSTER_PATH,
    PatternLabBusyError,
    PatternLabDependencyError,
    PatternLabDataError,
    PatternLabError,
    PatternLabPendingError,
    PatternLabStudyError,
)
from . import analysis as pack_analysis
from . import collect as pack_collect
from . import data as pack_data
from . import exchange_data
from . import manifest as pack_manifest
from . import study as pack_study
from .import_npz import import_npz_pack, load_source_metadata

def stderr_progress(message: str) -> None:
    """Keep CLI progress on stderr while stdout carries structured JSON."""
    print(f"pattern-lab: {message}", file=sys.stderr, flush=True)


EXIT_OK = 0
EXIT_VERIFICATION_PROBLEMS = 1
EXIT_ERROR = 2
EXIT_BUSY = 3
EXIT_PENDING = 4
EXIT_INTERRUPTED = 130

# Collector operations report a failure as structured JSON on stdout as well as
# an actionable stderr explanation; the older archival commands keep their
# stderr-only error behavior.
COLLECTOR_COMMANDS = ("collect", "update", "recover", "abort-update")
# Study and analysis commands translate unexpected execution failures into a
# structured JSON status; the older data commands keep their existing behavior
# unchanged.  One dispatch set serves both, so no parallel exception handler and
# no remapping of an unrelated command is introduced.
CONFIGURATION_COMMANDS = ("configuration-study", "configuration-verify", "configuration-public")
SCREEN_COMMANDS = ("strategy-screen", "strategy-screen-verify", "strategy-screen-analyze")
STUDY_COMMANDS = ("study", "report", "analyze", "analysis-report", "freeze-candidate", "validate-candidate", "account-study", "account-report", "selection", "selection-report") + CONFIGURATION_COMMANDS + SCREEN_COMMANDS + ("configuration-report", "strategy-screen-report")
JSON_STATUS_COMMANDS = COLLECTOR_COMMANDS + STUDY_COMMANDS


def _add_http_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--okx-rps",
        type=float,
        default=exchange_data.DEFAULT_REQUESTS_PER_SECOND,
        metavar="RATE",
        help=(
            "OKX pacing in requests per second, retries and metadata included "
            f"(default {exchange_data.DEFAULT_REQUESTS_PER_SECOND}, ceiling "
            f"{exchange_data.MAX_REQUESTS_PER_SECOND})."
        ),
    )
    parser.add_argument(
        "--bybit-rps",
        type=float,
        default=exchange_data.DEFAULT_REQUESTS_PER_SECOND,
        metavar="RATE",
        help=(
            "Bybit pacing in requests per second, retries and metadata included "
            f"(default {exchange_data.DEFAULT_REQUESTS_PER_SECOND}, ceiling "
            f"{exchange_data.MAX_REQUESTS_PER_SECOND})."
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=exchange_data.DEFAULT_TIMEOUT_SECONDS,
        metavar="SECONDS",
        help=f"Per-request timeout (default {exchange_data.DEFAULT_TIMEOUT_SECONDS}).",
    )
    parser.add_argument("--note", default=None, help="Optional note stored in the update history.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tools.pattern_lab",
        description=(
            "Pattern Lab: collect and update a Parquet market-data pack from public exchange APIs, "
            "recover an interrupted operation, import the historical NPZ pack, inspect a pack, read a "
            "fixed UTC interval, run a descriptive event study, analyze a completed study with "
            "matched comparisons and calibrated inference (M3a), and regenerate either report. "
            "M3b adds explicit context, freeze-candidate and validate-candidate. M4 bracket execution is not implemented."
        ),
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="command")
    from .moex_commands import register
    register(commands)

    collector = commands.add_parser(
        "collect",
        help="Collect a NEW pack for an explicit roster from the public exchange APIs.",
        description=(
            "The destination must be absent, empty, or contain nothing except the persistent "
            ".pack-lock file; its parent must already exist. Times are timezone-aware UTC values on "
            "the 5m grid; the interval is half-open [start, end). 'latest-closed' resolves once to a "
            "concrete safe closed end and never enters stored metadata."
        ),
    )
    collector.add_argument(
        "--universe",
        type=Path,
        required=True,
        metavar="JSON",
        help=f"Roster configuration; the tracked default is {DEFAULT_ROSTER_PATH}.",
    )
    collector.add_argument("--data-root", type=Path, required=True, metavar="NEW_PATH")
    collector.add_argument("--start", required=True, metavar="UTC")
    collector.add_argument("--end", required=True, metavar=f"UTC_OR_{pack_collect.LATEST_CLOSED}")
    _add_http_options(collector)

    updater = commands.add_parser(
        "update",
        help="Append newly closed bars, and optionally an earlier prefix, to a managed pack.",
        description=(
            "The roster comes from the pack's own collector metadata: an update never adds, drops or "
            "relabels an instrument, and never adopts an archival NPZ-imported pack. An optional "
            "earlier --start adds missing prefix history; a later start never trims stored data and an "
            "older end never truncates the tail."
        ),
    )
    updater.add_argument("--data-root", type=Path, required=True, metavar="PATH")
    updater.add_argument("--end", required=True, metavar=f"UTC_OR_{pack_collect.LATEST_CLOSED}")
    updater.add_argument("--start", default=None, metavar="EARLIER_UTC")
    _add_http_options(updater)

    recoverer = commands.add_parser(
        "recover",
        help="Finish an interrupted collect or update from its recorded journal.",
        description=(
            "Completed staged instruments are reused by digest; only an unfinished instrument is "
            "downloaded again. Once the applying phase has been recorded, recovery finishes entirely "
            "from the staged artifacts and never re-downloads."
        ),
    )
    recoverer.add_argument("--data-root", type=Path, required=True, metavar="PATH")

    aborter = commands.add_parser(
        "abort-update",
        help="Discard a staging operation, leaving the existing pack byte-for-byte unchanged.",
        description=(
            "Allowed only before the applying phase. The data root and its persistent .pack-lock are "
            "always retained, so an aborted initial collect leaves a reusable lock-only root."
        ),
    )
    aborter.add_argument("--data-root", type=Path, required=True, metavar="PATH")

    importer = commands.add_parser(
        "import-npz",
        help="Convert the prototype NPZ pack into a new Parquet pack.",
        description=(
            "One-way archival conversion. The output root must be new and must not overlap the "
            "source root. A source-metadata sidecar declaring quote-unit evidence is required."
        ),
    )
    importer.add_argument("--source-root", type=Path, required=True)
    importer.add_argument("--output-root", type=Path, required=True)
    importer.add_argument("--source-metadata", type=Path, required=True, metavar="JSON")
    importer.add_argument("--note", default=None, help="Optional note stored in the update history.")

    inspector = commands.add_parser(
        "inspect",
        help="Print read-only pack metadata, coverage and verification limitations.",
        description=(
            "--verify additionally checks file hashes, schema and actual coverage against the "
            "manifest. It is an integrity check and never promotes unknown evidence. A pending "
            "operation is reported before a manifest is required, and never certified."
        ),
    )
    inspector.add_argument("--data-root", type=Path, required=True)
    inspector.add_argument("--verify", action="store_true")

    reader = commands.add_parser(
        "slice",
        help="Print the metadata, coverage and input fingerprint of a fixed interval.",
        description=(
            "Times must be timezone-aware ISO-8601 values. The interval is half-open "
            "[start, end); the consumed interval is [warmup-start, end). No rows are written or "
            "printed."
        ),
    )
    reader.add_argument("--data-root", type=Path, required=True)
    reader.add_argument("--instrument", required=True, metavar="ID")
    reader.add_argument("--start", required=True, metavar="UTC")
    reader.add_argument("--end", required=True, metavar="UTC")
    reader.add_argument("--warmup-start", default=None, metavar="UTC")
    reader.add_argument(
        "--timeframe-minutes", type=int, default=pack_manifest.BASE_TIMEFRAME_MINUTES, metavar="INT"
    )

    study_command = commands.add_parser(
        "study",
        help="Run one event study and write its evidence and report into a NEW run directory.",
        description=(
            "The request is a versioned JSON study specification; its relative protocol and "
            "extension paths resolve against the request file, while --data-root and --output-root "
            "resolve against the current directory. --output-root is exactly the run directory and "
            "must not exist. --workers 1 runs the instrument jobs directly; a larger count uses an "
            "explicit spawn pool bounded by the selected instrument count."
        ),
    )
    study_command.add_argument("--spec", type=Path, required=True, metavar="STUDY.json")
    study_command.add_argument("--data-root", type=Path, required=True, metavar="PACK")
    study_command.add_argument("--output-root", type=Path, required=True, metavar="NEW_RUN")
    study_command.add_argument(
        "--workers", type=int, default=1, metavar="INT",
        help=(
            "Positive instrument worker count (default 1). Effective parallel capacity is "
            "min(--workers, selected instruments); it is never capped to the detected CPU count."
        ),
    )

    account_command = commands.add_parser("account-study", help="Run a native account study into a new directory.")
    for flag in ("request", "data-root", "output-root"):
        account_command.add_argument("--" + flag, type=Path, required=True)
    account_command.add_argument("--workers", type=int, default=1)
    account_command.add_argument("--retention-profile", choices=("standard", "debug"), default="standard")
    account_command.add_argument("--auxiliary-root", action="append", default=[], metavar="ALIAS=PATH")
    screen = commands.add_parser("strategy-screen", help="Run a native two-period Strategy Screen.")
    for flag in ("request", "data-root", "output-root"):
        screen.add_argument("--"+flag, type=Path, required=True)
    screen.add_argument("--workers", type=int, choices=range(1,7), default=1)
    screen.add_argument("--auxiliary-root", action="append", default=[], metavar="ALIAS=PATH")
    for command in SCREEN_COMMANDS[1:]:
        offline = commands.add_parser(command, help="Verify or analyze a compact Strategy Screen offline.")
        offline.add_argument("--run-root", type=Path, required=True)
        if command == "strategy-screen-analyze":offline.add_argument("--output-root", type=Path, required=True)
    screen_report = commands.add_parser("strategy-screen-report", help="Render a fully verified Strategy Screen offline.")
    screen_report.add_argument("--run-root", type=Path, required=True)
    screen_report.add_argument("--output-root", type=Path, required=True)
    screen_report.add_argument("--presentation", type=Path)
    screen_report.add_argument("--export-view-data", action="store_true")
    comparative = commands.add_parser("configuration-report", help="Render a verified compact configuration study offline.")
    comparative.add_argument("--run-root", type=Path, required=True)
    comparative.add_argument("--output-root", type=Path, required=True)
    comparative.add_argument("--annotations", type=Path)
    comparative.add_argument("--presentation", type=Path)
    configuration = commands.add_parser("configuration-study", help="Run all configurations on independent IS/HO1/HO2 stages.")
    for flag in ("request", "data-root", "output-root"):
        configuration.add_argument("--"+flag, type=Path, required=True)
    configuration.add_argument("--workers", type=int, choices=range(1,7), default=1)
    configuration.add_argument("--auxiliary-root", action="append", default=[], metavar="ALIAS=PATH")
    for command in ("configuration-verify", "configuration-public"):
        compact = commands.add_parser(command, help="Verify or project a compact result offline.")
        compact.add_argument("--run-root", type=Path, required=True)
        if command == "configuration-public":compact.add_argument("--output-root", type=Path, required=True)
    account_report = commands.add_parser("account-report", help="Rebuild account metrics/report offline into a new directory.")
    for flag in ("run-root", "output-root"):
        account_report.add_argument("--" + flag, type=Path, required=True)

    selection_command = commands.add_parser("selection", help="Select monthly universes from a completed native account study.")
    for flag in ("request", "parent-root", "output-root"):
        selection_command.add_argument("--"+flag,type=Path,required=True)
    selection_command.add_argument('--workers',type=int,choices=range(1,7),default=1)
    selection_command.add_argument('--auxiliary-root',action='append',default=[],metavar='ALIAS=PATH')
    selection_report = commands.add_parser("selection-report", help="Rebuild a selection report offline.")
    for flag in ("run-root", "output-root"):
        selection_report.add_argument("--"+flag,type=Path,required=True)

    auxiliary_collect = commands.add_parser("aux-collect", help="Collect an explicit immutable auxiliary snapshot.")
    for flag in ("request", "output-root"):
        auxiliary_collect.add_argument("--"+flag,type=Path,required=True)
    auxiliary_collect.add_argument("--previous-root",type=Path)
    auxiliary_inspect = commands.add_parser("aux-inspect", help="Inspect auxiliary sources, units and coverage offline.")
    auxiliary_inspect.add_argument("--snapshot-root",type=Path,required=True)
    auxiliary_inspect.add_argument("--verify",action="store_true")

    analyzer = commands.add_parser(
        "analyze",
        help="Analyze a COMPLETED event study: matched comparisons and calibrated inference.",
        description=(
            "Offline analysis of one completed study run. --spec is a versioned analysis request; "
            "--run-root is that completed study's exact run directory, read strictly and never "
            "modified; --output-root is exactly the new analysis directory and must not exist or "
            "overlap the study or its pack. Every declared comparison is expanded across the "
            "selected models, timeframes and cases before any calculation. Inference is an "
            "approximate development screen, not a validated edge."
        ),
    )
    analyzer.add_argument("--run-root", type=Path, required=True, metavar="COMPLETED_STUDY")
    analyzer.add_argument("--spec", type=Path, required=True, metavar="ANALYSIS.json")
    analyzer.add_argument("--output-root", type=Path, required=True, metavar="NEW_ANALYSIS")

    analysis_reporter = commands.add_parser(
        "analysis-report",
        help="Regenerate a sealed analysis artifact's HTML report.",
        description=(
            "The complete versioned seal and its file hashes are verified, then the saved summary "
            "is rendered again. No bootstrap is rerun and neither the original study nor its "
            "market pack is needed."
        ),
    )
    analysis_reporter.add_argument("--analysis-root", type=Path, required=True, metavar="ANALYSIS")

    reporter = commands.add_parser(
        "report",
        help="Regenerate a completed run's derived summary and HTML report.",
        description=(
            "Raw evidence and the completion record are verified and left unchanged; only "
            "derived/summary.json and derived/report.html are replaced. No market pack is read and "
            "no saved custom module is imported."
        ),
    )
    reporter.add_argument("--run-root", type=Path, required=True, metavar="RUN")
    freezer = commands.add_parser("freeze-candidate", help="Freeze a completed development candidate")
    for flag in ("study-root", "analysis-root", "output"):
        freezer.add_argument("--" + flag, type=Path, required=True)
    for flag in ("start", "end", "warmup-start"):
        freezer.add_argument("--" + flag, required=True)
    validator = commands.add_parser("validate-candidate", help="Evaluate a frozen candidate on its declared interval")
    for flag in ("candidate", "data-root", "output-root"):
        validator.add_argument("--" + flag, type=Path, required=True)
    validator.add_argument("--workers", type=int, default=1)
    validator.add_argument("--extension-root", action="append", default=[], metavar="MODULE=LOCAL_DIRECTORY",
                           help="Relocate a declared extension and helpers without editing the candidate; repeat per module. Relative directories resolve from the current directory. Exact frozen bytes are required; use a fresh interpreter.")
    return parser


def _emit(payload) -> None:
    sys.stdout.write(pack_manifest.dumps_json(payload) + "\n")


def _emit_report(payload):
    """One complete text write and flush, only for the Strategy Screen report."""
    text = pack_manifest.dumps_json(payload) + '\n'
    count = sys.stdout.write(text)
    if not isinstance(count, int) or isinstance(count, bool) or count != len(text):
        raise OSError('Incomplete report notification')
    sys.stdout.flush()


def _strategy_screen_report_command(args, failed_streams=None):
    """Generation and bounded notification have separate dispositions."""
    # Startup diagnostics cannot depend on importing the module that failed.
    failure = 'Strategy Screen report generation failed; no completed report was published.'
    interruption = 'Strategy Screen report generation was interrupted; no completed report was published.'
    uncertainty = 'Strategy Screen report publication could not be confirmed; output was preserved for inspection.'
    unknown_types = ()

    def failed(stream):
        if failed_streams is not None:
            failed_streams.append(stream)

    def diagnostic(message):
        try:
            sys.stderr.write('pattern-lab: ' + message + '\n')
            sys.stderr.flush()
        except (Exception, KeyboardInterrupt):
            failed(sys.stderr)

    code = EXIT_OK; message = None; unknown = False
    try:
        from .strategy_screen_report import render_strategy_screen_report
        from .strategy_screen_report.render import PublicationUnknown, PublicationInterrupted
        unknown_types = (PublicationUnknown, PublicationInterrupted)
        pack_data.require_pyarrow()
        path = render_strategy_screen_report(args.run_root, output_root=args.output_root,
            presentation=args.presentation, export_view_data=args.export_view_data)
    except (Exception, KeyboardInterrupt) as error:
        interrupted = isinstance(error, KeyboardInterrupt)
        unknown = isinstance(error, unknown_types)
        code = EXIT_INTERRUPTED if interrupted else EXIT_ERROR
        message = uncertainty if unknown else interruption if interrupted else failure
    if code == EXIT_OK:
        payload = dict(status='complete', command=args.command, report=str(path))
    else:
        payload = dict(status='interrupted' if code == EXIT_INTERRUPTED else 'failed',
            command=args.command, error_code='interrupted' if code == EXIT_INTERRUPTED else PatternLabDataError.error_code,
            error=message)
        if unknown:
            payload['publicationState'] = 'unknown'
    try:
        _emit_report(payload)
    except (Exception, KeyboardInterrupt) as notification:
        if code == EXIT_OK:
            interrupted = isinstance(notification, KeyboardInterrupt)
            code = EXIT_INTERRUPTED if interrupted else EXIT_ERROR
            message = ('Strategy Screen report was published; completion notification '
                       + ('was interrupted.' if interrupted else 'failed.'))
        failed(sys.stdout)
    if message is not None:
        diagnostic(message)
    return code


def _http_options(args: argparse.Namespace) -> dict:
    return {
        "okx_rps": args.okx_rps,
        "bybit_rps": args.bybit_rps,
        "timeout_seconds": args.timeout,
    }


def _collector_status(result) -> int:
    """A published pack does not mean the requested range is complete."""
    shortfall = result.get("tail_shortfall_bars", 0)
    if shortfall:
        print(
            f"pattern-lab: {shortfall} requested 5m bar(s) are missing from the tail of "
            f"{len(result['instruments_with_tail_shortfall'])} instrument(s); the pack is published "
            "but the requested range is not complete.",
            file=sys.stderr,
        )
        return EXIT_VERIFICATION_PROBLEMS
    return EXIT_OK


def _extension_roots(values):
    roots = {}
    for value in values:
        module, separator, directory = value.partition("=")
        if not separator or not module.strip() or not directory.strip():
            raise PatternLabDataError("--extension-root requires MODULE=LOCAL_DIRECTORY with nonempty fields.")
        if module in roots:
            raise PatternLabDataError(f"--extension-root: duplicate module {module!r}.")
        roots[module] = str(Path(directory).expanduser().resolve())
    return roots


def _run(args: argparse.Namespace) -> int:
    if args.command == 'moex-data':
        from .moex_commands import run
        return run(args)
    if args.command == "freeze-candidate":
        from .candidate import freeze_candidate
        result = freeze_candidate(study_root=args.study_root, analysis_root=args.analysis_root,
                                  start=args.start, end=args.end, warmup_start=args.warmup_start, output=args.output)
        _emit({"status":"completed", "candidate_id":result["candidate_id"], "output":str(args.output)})
        return EXIT_OK
    if args.command == "validate-candidate":
        from .candidate import run_validation
        _emit(run_validation(candidate=args.candidate, data_root=args.data_root,
                             output_root=args.output_root, workers=args.workers,
                             extension_roots=_extension_roots(args.extension_root)))
        return EXIT_OK
    # Every data command needs the pinned reader; report the dependency once, up front.
    pack_data.require_pyarrow()
    progress = stderr_progress
    if args.command == "collect":
        result = pack_collect.collect_pack(
            args.data_root,
            start=args.start,
            end=args.end,
            roster_path=args.universe,
            options=_http_options(args),
            progress=progress,
            note=args.note,
        )
        _emit(result)
        return _collector_status(result)
    if args.command == "update":
        result = pack_collect.update_pack(
            args.data_root,
            end=args.end,
            start=args.start,
            options=_http_options(args),
            progress=progress,
            note=args.note,
        )
        _emit(result)
        return _collector_status(result)
    if args.command == "recover":
        result = pack_collect.recover_pack(args.data_root, progress=progress)
        _emit(result)
        if result["status"] == "nothing_to_recover":
            return EXIT_OK
        return _collector_status(result)
    if args.command == "abort-update":
        _emit(pack_collect.abort_update(args.data_root, progress=progress))
        return EXIT_OK
    if args.command == "import-npz":
        metadata = load_source_metadata(args.source_metadata)
        _emit(import_npz_pack(args.source_root, args.output_root, source_metadata=metadata, note=args.note))
        return EXIT_OK
    if args.command == "inspect":
        report = pack_data.inspect_pack(args.data_root, verify=args.verify)
        _emit(report)
        if args.verify and report["verification_check"]["problems"]:
            for problem in report["verification_check"]["problems"]:
                print(f"pattern-lab: verification problem: {problem}", file=sys.stderr)
            return EXIT_VERIFICATION_PROBLEMS
        return EXIT_OK
    if args.command == "slice":
        loaded = pack_data.load_slice(
            args.data_root,
            args.instrument,
            start=args.start,
            end=args.end,
            warmup_start=args.warmup_start,
            timeframe_minutes=args.timeframe_minutes,
        )
        _emit(pack_data.slice_metadata(loaded))
        return EXIT_OK
    if args.command in SCREEN_COMMANDS:
        from .strategy_screen import run_strategy_screen, verify_strategy_screen, analyze_strategy_screen
        from .accounts.contracts import require
        if args.command == "strategy-screen-verify":
            _emit(verify_strategy_screen(args.run_root))
        elif args.command == "strategy-screen-analyze":
            _emit(dict(status='complete',outputRoot=str(analyze_strategy_screen(args.run_root,output_root=args.output_root))))
        else:
            roots={}
            for binding in args.auxiliary_root:
                alias,separator,path=binding.partition('=')
                require(separator and alias and path and alias not in roots,'auxiliary-root requires unique ALIAS=PATH')
                roots[alias]=Path(path)
            result=run_strategy_screen(args.request,data_root=args.data_root,output_root=args.output_root,
                workers=args.workers,auxiliary_roots=roots or None)
            _emit(dict(status='complete',runRoot=str(result.root),counts=result.metadata['counts']))
        return EXIT_OK
    if args.command == "configuration-report":
        from .configuration_report import render_configuration_report
        path = render_configuration_report(args.run_root, output_root=args.output_root,
            annotations=args.annotations, presentation=args.presentation)
        _emit({"status": "complete", "command": args.command, "report": str(path)})
        return EXIT_OK
    if args.command in CONFIGURATION_COMMANDS:
        from .configuration_study import run_configuration_study, verify_configuration_study, export_public_results
        from .accounts.contracts import require
        if args.command == "configuration-verify":
            _emit(verify_configuration_study(args.run_root))
        else:
            if args.command == "configuration-study":
                roots={}
                for binding in args.auxiliary_root:
                    alias,separator,path=binding.partition('=')
                    require(separator and alias and path and alias not in roots,'auxiliary-root requires unique ALIAS=PATH')
                    roots[alias]=Path(path)
                result=run_configuration_study(args.request,data_root=args.data_root,output_root=args.output_root,
                    workers=args.workers,auxiliary_roots=roots or None)
            else:result=export_public_results(args.run_root,output_root=args.output_root)
            _emit(dict(status='complete',runRoot=str(result.root),counts=result.metadata['counts'],
                       identities=result.metadata['identities'],synthetic=result.metadata['synthetic']))
        return EXIT_OK
    if args.command == "account-study":
        from .account_study import run_account_study
        from .accounts.contracts import require
        roots={}
        for binding in args.auxiliary_root:
            alias,separator,path=binding.partition('=')
            require(separator and alias and path and alias not in roots,'auxiliary-root requires unique ALIAS=PATH')
            roots[alias]=Path(path)
        result = run_account_study(args.request, data_root=args.data_root, output_root=args.output_root,
            workers=args.workers, retention_profile=args.retention_profile, auxiliary_roots=roots or None)
        _emit({"status": "complete", "runRoot": str(result.root), "accounts": len(result.accountKeys),
               "identities": result.study["identities"]})
        return EXIT_OK
    if args.command == "account-report":
        from .account_study import rebuild_account_report
        _emit(rebuild_account_report(args.run_root, output_root=args.output_root))
        return EXIT_OK
    if args.command == "selection":
        from .selection import run_selection
        from .accounts.contracts import require
        roots={}
        for binding in args.auxiliary_root:
            alias,separator,path=binding.partition('=')
            require(separator and alias and path and alias not in roots,'auxiliary-root requires unique ALIAS=PATH')
            roots[alias]=Path(path)
        result=run_selection(args.request,parent_root=args.parent_root,output_root=args.output_root,workers=args.workers,auxiliary_roots=roots or None)
        _emit({"status":"complete","runRoot":str(result.root),"identities":result.selection["identities"]})
        return EXIT_OK
    if args.command == "selection-report":
        from .selection import rebuild_selection_report
        _emit(rebuild_selection_report(args.run_root,output_root=args.output_root))
        return EXIT_OK
    if args.command == "aux-collect":
        from .auxiliary import collect_auxiliary, inspect_auxiliary
        result=collect_auxiliary(args.request,output_root=args.output_root,previous_root=args.previous_root)
        _emit(inspect_auxiliary(result.root,verify=True))
        return EXIT_OK
    if args.command == "aux-inspect":
        from .auxiliary import inspect_auxiliary
        _emit(inspect_auxiliary(args.snapshot_root,verify=args.verify))
        return EXIT_OK
    if args.command == "study":
        result = pack_study.run_study(
            request=args.spec,
            data_root=args.data_root,
            output_root=args.output_root,
            workers=args.workers,
        )
        _emit(result)
        return EXIT_OK
    if args.command == "report":
        _emit(pack_study.regenerate_report(args.run_root))
        return EXIT_OK
    if args.command == "analyze":
        # Exit 0 for a completed artifact even when every comparison lacks
        # inferential support: that is a published result, not a failure.
        _emit(
            pack_analysis.run_analysis(
                request=args.spec, run_root=args.run_root, output_root=args.output_root
            )
        )
        return EXIT_OK
    if args.command == "analysis-report":
        _emit(pack_analysis.regenerate_report(args.analysis_root))
        return EXIT_OK
    raise AssertionError(f"unhandled command {args.command!r}")


def _report_failure(command: str, exc: PatternLabError, label: str) -> None:
    """Explain a failure on stderr, and add structured JSON where it is contracted."""
    if command == "strategy-screen-report":
        exc = PatternLabDataError("Strategy Screen report generation failed; no completed report was published.")
    elif command == "configuration-report":
        exc = PatternLabDataError("Configuration report generation failed; no completed report was published.")
    elif command in CONFIGURATION_COMMANDS + SCREEN_COMMANDS:
        # Stored or worker exceptions may contain owner-only outcomes. Never
        # serialize their messages, context, causes or worker traceback here.
        exc = PatternLabDataError("Configuration operation failed; inspect sanitized technical status.")
    if command in JSON_STATUS_COMMANDS:
        payload = {
            "status": "failed",
            "command": command,
            "error_code": exc.error_code,
            "error": str(exc),
        }
        context = getattr(exc, "context", None)
        if context:
            payload["context"] = context
        cause = exc.__cause__
        if cause is not None:
            payload["cause"] = {"type": type(cause).__name__, "message": str(cause)}
        _emit(payload)
    print(f"pattern-lab: {label}{exc}", file=sys.stderr)


def _main(argv, failed_streams=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command = getattr(args, "command", "")
    if command == "strategy-screen-report":
        return _strategy_screen_report_command(args, failed_streams)
    try:
        return _run(args)
    except KeyboardInterrupt:
        if command == "configuration-report":
            _emit({"status": "interrupted", "command": command, "error_code": "interrupted",
                   "error": "Configuration report generation was interrupted; no completed report was published."})
            print("pattern-lab: Configuration report generation was interrupted; no completed report was published.", file=sys.stderr)
            return EXIT_INTERRUPTED
        # An explicit boundary for the study commands only; nothing else changes.
        if command not in STUDY_COMMANDS:
            raise
        _emit({"status": "interrupted", "command": command, "error_code": "interrupted",
               "error": "the operation was interrupted by the user"})
        print(
            f"pattern-lab: {command} was interrupted by the user; completed job bundles are "
            "retained and the run's recorded status reports the interruption.",
            file=sys.stderr,
        )
        return EXIT_INTERRUPTED
    except PatternLabDependencyError as exc:
        _report_failure(command, exc, "missing dependency: ")
        return EXIT_ERROR
    except PatternLabBusyError as exc:
        _report_failure(command, exc, "")
        return EXIT_BUSY
    except PatternLabPendingError as exc:
        _report_failure(command, exc, "")
        return EXIT_PENDING
    except PatternLabError as exc:
        _report_failure(command, exc, "")
        return EXIT_ERROR
    except Exception as exc:
        # Only the study commands translate an unexpected failure; the data
        # commands keep their existing traceback behavior.
        if command not in STUDY_COMMANDS:
            raise
        failure = PatternLabStudyError(
            f"{command}: unexpected {type(exc).__name__}: {exc}", context={"operation": command}
        )
        failure.__cause__ = exc
        _report_failure(command, failure, "")
        return EXIT_ERROR


def main(argv: Sequence[str] | None = None) -> int:
    # An embedding caller owns its streams and subsequent process lifetime.
    return _main(argv)


def _standalone():
    failed_streams = []
    code = _main(None, failed_streams)
    # Only a terminating report invocation suppresses retries of failed buffered
    # streams at interpreter shutdown. Callable main() never changes descriptors.
    if failed_streams:
        import os
        for stream in failed_streams:
            try:
                with open(os.devnull, 'wb') as sink:
                    os.dup2(sink.fileno(), stream.fileno())
            except (Exception, KeyboardInterrupt):
                pass
    return code


if __name__ == "__main__":
    raise SystemExit(_standalone())
