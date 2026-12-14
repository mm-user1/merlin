"""Bounded, guarded offline reads of dated MOEX observations; no crypto dispatch."""
from __future__ import annotations

from contextlib import contextmanager
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from itertools import chain
import hashlib
from numbers import Integral, Real
from pathlib import Path

import numpy as np
import pandas as pd

from . import moex_calendar as calendar
from . import moex_manifest as meta
from .data import require_pyarrow
from .errors import PendingError
from .pack_lock import pack_guard

OBSERVATIONS = ("timestamp", "end", "open", "high", "low", "close", "volumeContracts",
           "firstObservedMinuteOffset", "lastObservedMinuteOffset", "tradingDate", "blockStart")
INTS = ("timestamp", "end", "volumeContracts", "firstObservedMinuteOffset", "lastObservedMinuteOffset", "blockStart")
PRICES = ("open", "high", "low", "close")
POSITIVE_PRICES = ("positiveVolumeOpen", "positiveVolumeHigh", "positiveVolumeLow", "positiveVolumeClose")
POSITIVE_OFFSETS = ("firstPositiveMinuteOffset", "lastPositiveMinuteOffset")
POSITIVE = (*POSITIVE_PRICES, *POSITIVE_OFFSETS)
COLUMNS = (*OBSERVATIONS, *POSITIVE)
TARGETS = ("timestamp", "end", "availableAt", "tradingDate", *PRICES, "volumeContracts")
POLICY = "moex.calendar-one-release.v2"


def arrow_schema():
    pa, _ = require_pyarrow()
    return pa.schema([(name, pa.string() if name == "tradingDate" else pa.float64() if name in (*PRICES, *POSITIVE_PRICES) else pa.int64()) for name in COLUMNS])


def _numeric(value, kind):
    # NumPy durations can satisfy Integral/Real; conversion loses their kind.
    return isinstance(value, kind) and not isinstance(value, (bool, np.bool_, np.datetime64, np.timedelta64))


def _price(value):
    meta.require(_numeric(value, Real), "real numeric prices required")
    try:
        value = float(value)
    except (TypeError, ValueError, OverflowError):
        meta.require(False, "price outside finite float64 range")
    meta.require(np.isfinite(value), "nonfinite price")
    return value


def canonical_rows(rows, *, publish=False):
    if isinstance(rows, pd.DataFrame):
        frame = rows.copy()
    else:
        # Check each original record before inference can invent nulls or coerce
        # exact integral values to floats. Object columns retain native nulls.
        records = list(rows)
        meta.require(len(records) <= meta.MAX_ROWS, "price row limit")
        for row in records:
            meta.require(isinstance(row, Mapping) and set(row) == set(COLUMNS), "price record keys")
            for name in INTS:
                meta.require(_numeric(row[name], Integral), f"{name}: exact integers required")
                meta.require(0 <= int(row[name]) <= (2**63-1 if name == "volumeContracts" else meta.MAX_STAMP), f"{name}: integer range")
            for name in PRICES:
                _price(row[name])
        frame = pd.DataFrame({name: pd.Series(
            [int(r[name]) if name in INTS else r[name] for r in records],
            dtype="int64" if name in INTS else object if name in POSITIVE else None) for name in COLUMNS})
    meta.require(set(frame.columns) == set(COLUMNS) and len(frame) <= meta.MAX_ROWS, "price columns/row limit")
    frame = frame.loc[:, list(COLUMNS)]
    for name in INTS:
        series = frame[name]
        meta.require(series.dtype.kind in "iu" or (len(series) == 0), f"{name}: exact integers required")
        values = []
        for value in series:
            meta.require(_numeric(value, Integral), f"{name}: exact integers required")
            value = int(value)
            meta.require(0 <= value <= (2**63-1 if name == "volumeContracts" else meta.MAX_STAMP), f"{name}: integer range")
            values.append(value)
        # Retain exact admitted scalars; sparse astype can densify through float.
        frame[name] = pd.Series(values, index=frame.index, dtype="int64")
    for name in PRICES:
        meta.require(frame[name].dtype.kind in "fiu" or len(frame) == 0, f"{name}: real numeric prices")
        if not isinstance(frame[name].dtype, np.dtype):
            # Extension iteration retains sparse fill kinds and nullable missing
            # scalars; astype/to_numpy could turn them into valid-looking numbers.
            for value in frame[name]:
                _price(value)
        frame[name] = frame[name].astype("float64")
        meta.require(np.isfinite(frame[name]).all(), "nonfinite price")
        negative = (frame[name] == 0) & np.signbit(frame[name])
        meta.require(publish or not negative.any(), "noncanonical signed zero")
        frame.loc[negative, name] = 0.0
    for name in POSITIVE:
        dtype = frame[name].dtype
        meta.require(dtype == object or isinstance(dtype, np.dtype) and dtype.kind in ('iu' if name in POSITIVE_OFFSETS else 'fiu'),
                     f"{name}: object or nonnullable primitive numeric column required")
        values = []
        for value in frame[name]:
            if value is None:
                values.append(None)
                continue
            numeric = Integral if name in POSITIVE_OFFSETS else Real
            meta.require(_numeric(value, numeric), f"{name}: native numeric value or None required")
            if name in POSITIVE_OFFSETS:
                meta.require(0 <= value <= 4, "invalid positive offsets")
                values.append(int(value))
            else:
                value = _price(value)
                meta.require(publish or value != 0 or not np.signbit(value), "noncanonical signed zero")
                values.append(0.0 if value == 0 else value)
        frame[name] = pd.Series(values, index=frame.index, dtype=object)
    meta.require((frame["timestamp"].diff().dropna() > 0).all(), "duplicate/unordered price rows")
    meta.require(((frame["timestamp"] % meta.STEP) == 0).all() and (frame["end"] == frame["timestamp"] + meta.STEP).all(), "invalid base boundaries")
    meta.require((frame["low"] <= frame[["open", "close"]].min(axis=1)).all() and
                 (frame[["open", "close"]].max(axis=1) <= frame["high"]).all(), "inconsistent OHLC")
    meta.require(((frame["firstObservedMinuteOffset"] <= frame["lastObservedMinuteOffset"]) &
                  (frame["lastObservedMinuteOffset"] <= 4)).all(), "invalid observation offsets")
    meta.require(all(type(v) is str for v in frame["tradingDate"]), "tradingDate strings required")
    for row in frame.itertuples(index=False):
        group = tuple(getattr(row, name) for name in POSITIVE)
        meta.require(all(v is None for v in group) if row.volumeContracts == 0 else all(v is not None for v in group), "positive group/volume presence")
        if row.volumeContracts == 0:
            continue
        op, hi, lo, cl, first, last = group
        meta.require(row.low <= lo <= min(op, cl) <= max(op, cl) <= hi <= row.high, "positive OHLC containment")
        a, b = row.firstObservedMinuteOffset, row.lastObservedMinuteOffset
        meta.require(a <= first <= last <= b, "nested positive offsets")
        meta.require(first == last or row.volumeContracts >= 2, "distinct positive offsets require two contracts")
        meta.require(a != first or row.open == op, "coincident opening price")
        meta.require(b != last or row.close == cl, "coincident closing price")
        if a == b or (b == a + 1 and (first, last) == (a, b)):
            meta.require((row.open, row.high, row.low, row.close) == group[:4], "fully positive observed extent")
    return frame


def validate_references(frame, context, card):
    dates = {d["tradingDate"]: d for d in context["calendar"]["dates"]}
    for trading_date, group in frame.groupby("tradingDate", sort=False):
        meta.require(card["listing"] <= trading_date <= card["maturity"], "price outside dated contract lifetime")
        meta.require(trading_date in dates, "unknown price trading date")
        # Effective historical rows may be quarantined by later known-at corrections.
        spans = [s for r in dates[trading_date]["revisions"] for s in calendar.blocks(r)]
        for row in group.itertuples(index=False):
            meta.require(any(a == row.blockStart and a < row.end and row.timestamp < b for a,b in spans), "price outside referenced block")
    return frame


def read_prices(path, *, start=None, end=None):
    _, pq = require_pyarrow()
    file = pq.ParquetFile(path)
    meta.require(file.schema_arrow.equals(arrow_schema(), check_metadata=False), "noncanonical price schema")
    meta.require(file.metadata.num_rows <= meta.MAX_ROWS, "price row limit")
    filters = None if start is None else [("timestamp", ">=", start), ("timestamp", "<", end)]
    table = pq.read_table(path, columns=list(COLUMNS), filters=filters)
    # Arrow to_pylist preserves validity separately from valid NaN and retains
    # int64 offsets/volumes exactly. Admission runs before pandas inference.
    columns = {name: table[name].to_pylist() for name in COLUMNS}
    for name, values in columns.items():
        meta.require(name in POSITIVE or all(v is not None for v in values), "null observation field")
        if name in (*PRICES, *POSITIVE_PRICES):
            meta.require(all(v is None or np.isfinite(v) for v in values), "nonfinite stored price")
    return canonical_rows(pd.DataFrame({name: pd.Series(values, dtype=object if name in POSITIVE or name == 'tradingDate'
        else 'float64' if name in PRICES else 'int64') for name, values in columns.items()}))


def implementation():
    # Actual closure includes data.py's legacy dependencies; no legacy list is changed.
    from . import READER_MODULES
    from importlib import import_module
    names = (*READER_MODULES, "data_provider.moex_manifest", "data_provider.moex_calendar", "data_provider.moex_data")
    return {name: hashlib.sha256(Path(import_module(name).__file__).read_bytes()).hexdigest() for name in names}


@dataclass(frozen=True)
class MoexSlice:
    instrumentId: str
    card: dict
    base: pd.DataFrame
    bars: pd.DataFrame
    warmupMask: np.ndarray
    decisionMask: np.ndarray
    diagnostics: dict
    inputIdentity: str
    generationId: str
    implementation: dict


def _check_pending(root):
    # Contents confer no recovery authority: even partial/foreign markers bar reads.
    if any((root/name).exists() or (root/name).is_symlink() for name in (".moex-update.json", "..moex-update.json.tmp", ".collection.json.tmp", ".manifest.json.tmp")) or any(root.glob('.moex-stage-*')):
        raise PendingError("MOEX managed update is pending; use explicit offline recover/abort.")
    path = meta.safe_path(root / "manifest.json")
    if not path.is_file():
        raise PendingError("MOEX publication is absent/incomplete; inspect the owned root before retrying.")
    meta.require(not (root / ".moex-incomplete.json").exists(), "incomplete publication", "pending_publication")
    return path


def _assignments(context, clock, start, end):
    """Project calendar ownership alone, merging harmless label boundaries."""
    neutral = [dict(start=start, end=end, state="covered", reason="neutral")]
    parts = calendar.segments(calendar.snapshot(context, clock), neutral, start, end)
    return calendar.clipped(parts, start, end, ("eligible", "tradingDate", "blockStart"))


def _check_price_support(context, instrument, start, end):
    cal = context["calendar"]
    if context["assurance"]["kind"] != "providerRelativeReconstructed" or cal["mode"] != "evidencedAnnouncements":
        return

    step = meta.STEP
    clocks = sorted({r["knownAt"] for day in cal["dates"] for r in day["revisions"]
                     if start < r["knownAt"] <= end})

    def refuse(a, reason, detected):
        meta.fail(f"{instrument} [{a},{a+step}) {reason} at {detected}", "moex_causal_price_support")

    # A clock at bucket end can already have changed the physical assignment.
    # The first such change takes precedence over stale closure in that bucket.
    changed_at = None
    limit = end
    for clock in clocks:
        a = (clock-1)//step*step
        opening = _assignments(context, a, a, a+step)
        if len(opening) == 1 and opening[0]["eligible"] and opening != _assignments(context, clock, a, a+step):
            changed_at = clock
            limit = a
            break

    # Only earlier buckets can beat that detection. Between successive
    # opening snapshots, intersect whole eligible buckets with physical closures.
    closures = (p for p in context["coverage"] if start < p["end"] and p["start"] < limit
                and p["state"] == "covered" and p["reason"] == "calendarClosed")
    closed = next(closures, None)
    # Round up each notice to the first opening whose view includes it.
    left = start
    for t in chain(clocks, (limit,)):
        if closed is None or left >= limit:
            break
        right = min(limit, (t+step-1)//step*step)
        if left < right and closed["start"] < right:
            for part in _assignments(context, left, left, right):
                if not part["eligible"]:
                    continue
                first = (part["start"]+step-1)//step*step
                while closed and closed["end"] <= first:
                    closed = next(closures, None)
                if closed is None:
                    break
                a = max(first, closed["start"]//step*step)
                if a+step <= part["end"]:
                    refuse(a, "stale physical closure", a)
        left = right
    if changed_at is not None:
        refuse(limit, "calendar assignment changed", changed_at)


class _Session:
    def __init__(self, root, guard):
        self.root, self.guard, self.active = root, guard, True
        path = _check_pending(root)
        meta.require(path.stat().st_size <= meta.MAX_JSON, "manifest size limit")
        self.raw = path.read_bytes()
        self.manifest = meta.validate_manifest(meta.read_json(path))

    def check(self):
        meta.require(self.active, "read session has ended", "session_closed")
        self.guard.verify_root_unchanged()
        meta.safe_path(self.root)
        path = meta.safe_path(self.root / "manifest.json")
        meta.require(path.stat().st_size <= meta.MAX_JSON, "manifest size limit")
        meta.require(path.read_bytes() == self.raw, "manifest changed during read", "generation_changed")

    def load_slice(self, instrumentId, *, start, end, warmupStart=None, timeframeMinutes=5, strict=True):
        self.check()
        warmup = start if warmupStart is None else warmupStart
        for value in (start, end, warmup):
            meta.integer(value, "request timestamp")
            meta.require(value % meta.STEP == 0, "5m request boundary")
        meta.require(warmup <= start < end and (end-warmup)//meta.STEP <= meta.MAX_ROWS, "request limit/bounds")
        meta.require(type(timeframeMinutes) is int and timeframeMinutes in (5,60,120,240,1440), "unsupported MOEX timeframe")
        entries = [e for e in self.manifest["instruments"] if e["instrumentId"] == instrumentId]
        meta.require(len(entries) == 1, "unknown dated instrument")
        entry = entries[0]
        context_path = meta.verify_member(self.root, self.manifest, entry["context"])
        context = calendar.validate_context(meta.read_json(context_path))
        price_path = meta.verify_member(self.root, self.manifest, entry["prices"])
        consumed = validate_references(read_prices(price_path, start=warmup, end=end), context, entry["card"])
        # Only wholly eligible base buckets are usable; mixed boundary bins remain in
        # consumed identity and diagnostics, never become clean execution observations.
        target, diagnostics, usable, dependencies = calendar.evaluate(consumed, context, start=start, end=end, warmupStart=warmup,
                                                                     timeframeMinutes=timeframeMinutes, strict=strict)
        mask = np.array(usable, dtype=bool)
        base = consumed.loc[mask].reset_index(drop=True)
        diagnostics["quarantinedBaseCount"] = int((~mask).sum())
        diagnostics["touchedBytesHashed"] = 2 * sum(self.manifest["members"][entry[k]]["bytes"] for k in ("prices", "context"))
        assurance = context["assurance"]
        semantics = dict(version="moex.slice.v3", policy=POLICY, instrumentId=instrumentId,
                         identity={k: entry["card"][k] for k in ("venue", "engine", "market", "board", "secId", "listing", "maturity", "family", "units")},
                         start=start, end=end, warmupStart=warmup, timeframeMinutes=timeframeMinutes,
                         calendarMode=context["calendar"]["mode"], calendar=dependencies,
                         coverage=calendar.clipped(context["coverage"], warmup, end, ("state", "reason")),
                         assurance={k: assurance[k] for k in ("kind", "provider", "overlapChecked", "tailChecked", "omissionAssumption")})
        digest = hashlib.sha256(meta.canonical(semantics))
        # Column-wise little-endian arrays retain integer volume exactly, including >2^53.
        for name in OBSERVATIONS:
            digest.update(name.encode("ascii") + b"\0")
            digest.update(meta.canonical(consumed[name].tolist()) if name == "tradingDate" else consumed[name].to_numpy(dtype="<f8" if name in PRICES else "<i8").tobytes())
        present = consumed['volumeContracts'] > 0
        digest.update(b'moex.positive-volume.v1\0')
        digest.update(len(consumed).to_bytes(8, 'little'))
        digest.update(present.to_numpy(dtype='u1').tobytes())
        for name in POSITIVE:
            digest.update(name.encode('ascii') + b'\0')
            digest.update(consumed.loc[present, name].to_numpy(dtype='<f8' if name in POSITIVE_PRICES else '<i8').tobytes())
        for key in ("prices", "context"):
            meta.verify_member(self.root, self.manifest, entry[key])
        self.check()
        bars = pd.DataFrame(target, columns=TARGETS)
        for name in TARGETS:
            if name != "tradingDate":
                bars[name] = bars[name].astype("float64" if name in PRICES else "int64")
        return MoexSlice(instrumentId, deepcopy(entry["card"]), base, bars,
                         (bars["availableAt"] < start).to_numpy(),
                         ((bars["availableAt"] >= start) & (bars["availableAt"] < end)).to_numpy(),
                         diagnostics, digest.hexdigest(), self.manifest["generationId"], implementation())

    def execution_context(self, instrumentId, *, start, end, warmupStart=None, timeframeMinutes=5, targetIds=(), noticeEnd=None):
        """Owned raw observations/context under the guard, never a final-mask order permit.

        Historical releases use notices strictly before noticeEnd (default end).
        The ordinary inclusive-cutoff reader identity remains provenance.
        """
        meta.require(type(targetIds) in (tuple,list) and len(targetIds)<=calendar.MAX_ROWS and
                all(type(k) is str and len(k)<=64 for k in targetIds),'bounded target identities')
        origins=dict.fromkeys(targetIds)
        sliced = self.load_slice(instrumentId, start=start, end=end, warmupStart=warmupStart,
                                 timeframeMinutes=timeframeMinutes, strict=False)
        entry = next(e for e in self.manifest['instruments'] if e['instrumentId'] == instrumentId)
        context = calendar.validate_context(meta.read_json(meta.verify_member(self.root, self.manifest, entry['context'])))
        warmup = start if warmupStart is None else warmupStart
        rows = validate_references(read_prices(meta.verify_member(self.root, self.manifest, entry['prices']),
                                              start=warmup, end=end), context, entry['card'])
        horizon = end if noticeEnd is None else noticeEnd
        meta.require(type(horizon) is int and end <= horizon <= meta.MAX_STAMP, "notice horizon")
        _check_price_support(context, instrumentId, warmup, end)
        causal = deepcopy(context)
        for day in causal['calendar']['dates']:
            day['revisions'] = [r for r in day['revisions'] if r['knownAt'] is None or r['knownAt'] < horizon]
        causal['calendar']['dates'] = [d for d in causal['calendar']['dates'] if d['revisions']]
        targets, diagnostics, _, _ = calendar.evaluate(rows, causal, start=start, end=end,
            warmupStart=warmup, timeframeMinutes=timeframeMinutes, strict=False,releaseEvidence=origins, noticeEnd=horizon)
        for key in ('context','prices'):
            meta.verify_member(self.root, self.manifest, entry[key])
        self.check()
        return dict(instrumentId=instrumentId, card=deepcopy(entry['card']), rows=rows.to_dict('records'),
                    context=causal, targets=[t for t in targets if t['availableAt'] < horizon],
                    targetEvidence=[v for v in origins.values() if v is not None],
                    diagnostics=diagnostics, readerIdentity=sliced.inputIdentity,
                    generationId=sliced.generationId, implementation=sliced.implementation)


@contextmanager
def read_session(root):
    root = meta.safe_path(root)
    meta.market_version_precheck(root)
    if root.is_dir() and not (root / ".pack-lock").exists():
        _check_pending(root)
    with pack_guard(root) as guard:
        session = _Session(root, guard)
        try:
            yield session
        finally:
            session.active = False


def load_slice(root, instrumentId, **kwargs):
    with read_session(root) as session:
        return session.load_slice(instrumentId, **kwargs)


def verify_contents(root, manifest):
    result = []
    for entry in manifest["instruments"]:
        context = calendar.validate_context(meta.read_json(meta.verify_member(root, manifest, entry["context"])))
        frame = validate_references(read_prices(meta.verify_member(root, manifest, entry["prices"])), context, entry["card"])
        for key in ("prices", "context"):
            meta.verify_member(root, manifest, entry[key])
        result.append(dict(instrumentId=entry["instrumentId"], rows=len(frame),
                           coverage=context["coverage"], calendarMode=context["calendar"]["mode"]))
    return result


def inspect_pack(root, *, verify=False):
    with read_session(root) as session:
        result = dict(manifest=deepcopy(session.manifest), verified=False)
        if verify:
            result["instruments"] = verify_contents(session.root, session.manifest)
            result["verified"] = True
        session.check()
        return result
