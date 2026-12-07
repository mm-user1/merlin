"""Explicit trading dates, coverage and one-release calendar aggregation (no execution)."""
from __future__ import annotations

from datetime import date

from .moex_manifest import STEP, MAX_ROWS, closed, integer, require, sequence, text


def interval(item):
    integer(item["start"], "interval start")
    integer(item["end"], "interval end")
    require(item["start"] < item["end"], "empty/reversed interval")


def ordered(intervals):
    require(all(a["end"] <= b["start"] for a, b in zip(intervals, intervals[1:])), "overlapping/unordered intervals")


def validate_context(context):
    closed(context, "calendar coverage assurance", "context")
    cal = closed(context["calendar"], "mode dates", "calendar")
    require(cal["mode"] in ("reconstructedZeroLatency", "evidencedAnnouncements"), "calendar assurance mode")
    seen_dates = set()
    for day in sequence(cal["dates"], "calendar dates", 10_000):
        closed(day, "tradingDate revisions", "trading date")
        try:
            require(date.fromisoformat(day["tradingDate"]).isoformat() == day["tradingDate"], "noncanonical trading date")
        except (ValueError, TypeError):
            require(False, "invalid trading date")
        require(day["tradingDate"] not in seen_dates, "duplicate trading date")
        seen_dates.add(day["tradingDate"])
        revisions = sequence(day["revisions"], "revisions", 128)
        require(bool(revisions), "missing calendar definition")
        if cal["mode"] == "reconstructedZeroLatency":
            require(len(revisions) == 1 and revisions[0]["knownAt"] is None, "reconstruction has no invented clock")
        previous, clock, ids = None, -1, set()
        for revision in revisions:
            closed(revision, "revisionId supersedes knownAt complete components sourceRefs", "revision")
            text(revision["revisionId"], "revision ID")
            require(revision["revisionId"] not in ids and revision["supersedes"] == previous, "ambiguous supersession chain")
            ids.add(revision["revisionId"])
            previous = revision["revisionId"]
            if cal["mode"] == "evidencedAnnouncements":
                integer(revision["knownAt"], "knownAt")
                require(revision["knownAt"] > clock, "non-increasing announcement clock")
                clock = revision["knownAt"]
            require(type(revision["complete"]) is bool, "complete must be explicit")
            for ref in sequence(revision["sourceRefs"], "calendar sources", 64):
                text(ref, "calendar source")
            components = sequence(revision["components"], "components", 4096)
            require(bool(components), "empty date definition")
            for component in components:
                closed(component, "start end eligible reason", "component")
                interval(component)
                require(type(component["eligible"]) is bool, "eligibility")
                text(component["reason"], "phase/reason")
            ordered(components)
    cov = sequence(context["coverage"], "coverage")
    for span in cov:
        closed(span, "start end state reason", "coverage span")
        interval(span)
        require(span["state"] in ("covered", "unknown", "partialTail", "mixedUnresolved"), "coverage state")
        text(span["reason"], "coverage reason")
    ordered(cov)
    assurance = context["assurance"]
    closed(assurance, "kind provider requestStart requestEnd overlapChecked tailChecked omissionAssumption sourceRefs", "coverage assurance")
    require(assurance["kind"] in ("syntheticDeclared", "providerRelativeReconstructed"), "unsupported coverage assurance")
    text(assurance["provider"], "provider")
    text(assurance["omissionAssumption"], "omission assumption")
    interval({"start": assurance["requestStart"], "end": assurance["requestEnd"]})
    require(assurance["overlapChecked"] is True and assurance["tailChecked"] is True, "coverage checks required")
    refs = sequence(assurance["sourceRefs"], "coverage sources", 128)
    require(bool(refs), "coverage provenance required")
    for ref in refs:
        text(ref, "source reference")
    require(all(assurance["requestStart"] <= s["start"] < s["end"] <= assurance["requestEnd"] for s in cov), "coverage outside assurance bounds")
    final_components = sorted((p for d in cal["dates"] for p in d["revisions"][-1]["components"]), key=lambda p: p["start"])
    ordered(final_components)
    return context


def known_revisions(day, end):
    return [r for r in day["revisions"] if r["knownAt"] is None or r["knownAt"] <= end]


def blocks(revision):
    result = []
    for component in revision["components"]:
        if not component["eligible"]:
            continue
        a, b = component["start"], component["end"]
        if result and result[-1][1] == a:
            result[-1][1] = b
        else:
            result.append([a, b])
    return result


def clipped(spans, start, end, keys):
    result = []
    for span in spans:
        a, b = max(start, span["start"]), min(end, span["end"])
        if a >= b:
            continue
        row = dict(start=a, end=b, **{k: span[k] for k in keys})
        if result and result[-1]["end"] == a and all(result[-1][k] == row[k] for k in keys):
            result[-1]["end"] = b
        else:
            result.append(row)
    return result


def effective(context, start, end):
    phases = []
    for day in context["calendar"]["dates"]:
        revisions = known_revisions(day, end)
        if revisions:
            phases.extend(dict(p, tradingDate=day["tradingDate"]) for p in revisions[-1]["components"])
    phases.sort(key=lambda p: p["start"])
    ordered(phases)
    return clipped(phases, start, end, ("eligible", "reason", "tradingDate"))


def assess(context, start, end):
    """Sweep interval evidence; never infer coverage from observed price rows."""
    phases = effective(context, start, end)
    coverage = clipped(context["coverage"], start, end, ("state", "reason"))
    points = sorted({start, end, *(p[k] for p in phases + coverage for k in ("start", "end"))})
    result, pi, ci = [], 0, 0
    for a, b in zip(points, points[1:]):
        while pi < len(phases) and phases[pi]["end"] <= a:
            pi += 1
        while ci < len(coverage) and coverage[ci]["end"] <= a:
            ci += 1
        p = phases[pi] if pi < len(phases) and phases[pi]["start"] <= a else None
        c = coverage[ci] if ci < len(coverage) and coverage[ci]["start"] <= a else None
        if p is None:
            state, reason = "unknown", "calendarUnmentioned"
        elif not p["eligible"]:
            state, reason = "closed", p["reason"]
        else:
            state, reason = (c["state"], c["reason"]) if c else ("unknown", "coverageUnmentioned")
        result.append(dict(start=a, end=b, state=state, reason=reason))
    return result


def semantic_calendar(context, start, end, timeframe):
    """Only as-of definitions used for this interval; provenance/unused revisions stay physical."""
    result = []
    for day in context["calendar"]["dates"]:
        previous = None
        for revision in known_revisions(day, end):
            if not any(p["start"] < end and start < p["end"] for p in revision["components"]):
                continue
            if timeframe == 1440:
                fact = dict(complete=revision["complete"], components=revision["components"])
            else:
                step = timeframe * 60_000
                fact = dict(components=clipped(revision["components"], start, end, ("eligible", "reason")),
                            boundaries=[dict(anchor=a, nextBoundary=min(b, a + ((min(end, b)-a+step-1)//step)*step))
                                        for a, b in blocks(revision) if a < end and start < b])
            if fact != previous:
                result.append(dict(tradingDate=day["tradingDate"], knownAt=revision["knownAt"], definition=fact))
                previous = fact
    return sorted(result, key=lambda x: (x["tradingDate"], x["knownAt"] or 0))


def _buckets(revision, timeframe, start, end):
    spans = blocks(revision)
    if timeframe == 1440:
        return [(spans[0][0], spans[-1][1], spans)] if spans and revision["complete"] else []
    step = timeframe * 60_000
    result = []
    for a, b in spans:
        # 5m exposes canonical observations, not a session-anchored derived bar.
        anchor = ((a + STEP - 1) // STEP) * STEP if timeframe == 5 else a
        first = anchor + max(0, (start-anchor)//step) * step
        stop = min(b-step+1, end)
        require(max(0, (stop-first+step-1)//step) <= MAX_ROWS, "too many target buckets")
        result.extend((t, t + step, [[t, t + step]]) for t in range(first, stop, step))
    return result


def aggregate(rows, context, *, start, end, warmupStart, timeframeMinutes, strict=True):
    """Rows are validated bounded observations. Return candles, diagnostics and release masks."""
    import numpy as np
    import pandas as pd
    timeframe = timeframeMinutes
    require(type(timeframe) is int and timeframe in (5, 60, 120, 240, 1440), "unsupported MOEX timeframe")
    for value in (start, end, warmupStart):
        integer(value, "request timestamp")
        require(value % STEP == 0, "request must use 5m boundaries")
    require(warmupStart <= start < end and (end - warmupStart) // STEP <= MAX_ROWS, "invalid/unbounded request")
    evidence = assess(context, warmupStart, end)
    bad = [p for p in evidence if p["state"] not in ("closed", "covered")]
    if strict:
        require(not bad, f"unresolved required coverage: {bad[:4]}", "coverage_unavailable")
    diagnostics = dict(intervals=evidence, exclusions=[], eligibleDuration=sum(p["end"]-p["start"] for p in effective(context, warmupStart, end) if p["eligible"]),
                       unresolvedDuration=sum(p["end"]-p["start"] for p in bad), coveredEmptyDuration=0, droppedTailDuration=0)
    for p in evidence:
        if p["state"] == "covered":
            lo = ((p["start"] + STEP - 1) // STEP) * STEP
            hi = (p["end"] // STEP) * STEP
            count = max(0, (hi - lo) // STEP)
            present = int(((rows["timestamp"] >= lo) & (rows["timestamp"] < hi)).sum())
            diagnostics["coveredEmptyDuration"] += max(0, count - present) * STEP
    emitted = []
    for day in context["calendar"]["dates"]:
        revisions = known_revisions(day, end)
        relevant = [r for r in revisions if any(p["start"] < end and warmupStart < p["end"] for p in r["components"])]
        if not relevant:
            continue
        if timeframe == 1440:
            require(relevant[-1]["complete"] or not strict, "incomplete trading date definition", "calendar_incomplete")
        else:
            step = timeframe * 60_000
            diagnostics["droppedTailDuration"] += sum(max(0, min(b, end)-max(a+(b-a)//step*step, warmupStart)) for a,b in blocks(relevant[-1]))
        released = {}
        for i, revision in enumerate(revisions):
            clock = revision["knownAt"] or 0
            next_clock = revisions[i+1]["knownAt"] if i+1 < len(revisions) else end+1
            candidates = _buckets(revision, timeframe, warmupStart, end)
            # A later correction cannot replace an already released boundary/value.
            available_defs = {a: (b, spans) for a,b,spans in candidates}
            for key, old in released.items():
                if available_defs.get(key) != old:
                    diagnostics["exclusions"].append("calendarRevisionConflict")
                    require(not strict, "material post-release calendar correction", "calendarRevisionConflict")
            for a, b, spans in candidates:
                release = max(b, clock)
                key = a
                if key in released or release >= next_clock or release > end:
                    continue
                # Diagnostics preserve the original release even when a correction
                # shifts its anchor. Overlapping replacements are not new decisions.
                if released and (timeframe == 1440 or any(a < old_end and old_start < b for old_start, (old_end, _) in released.items())):
                    continue
                if a < warmupStart or b > end:
                    diagnostics["exclusions"].append("incompleteInputs")
                    continue
                if any(x % STEP or y % STEP for x,y in spans):
                    diagnostics["exclusions"].append("unalignedCalendarBoundary")
                    continue
                if any(p["start"] < y and x < p["end"] for p in bad for x,y in spans):
                    continue
                released[key] = (b, spans)
                # Sorted boundary searches avoid scanning every source row for
                # every target bucket. Daily spans stay separate across closures.
                stamps = rows["timestamp"].to_numpy()
                pieces = [rows.iloc[np.searchsorted(stamps, x):np.searchsorted(stamps, y)] for x,y in spans]
                selected = pd.concat(pieces, ignore_index=True) if len(pieces) > 1 else pieces[0]
                selected = selected.loc[selected["tradingDate"] == day["tradingDate"]]
                if selected.empty:
                    continue
                volume = sum(int(v) for v in selected["volumeContracts"])
                require(volume <= 2**63-1, "aggregated contract volume overflow", "volume_overflow")
                emitted.append(dict(timestamp=a, end=b, availableAt=release, tradingDate=day["tradingDate"],
                                    open=float(selected.iloc[0]["open"]), high=float(selected["high"].max()),
                                    low=float(selected["low"].min()), close=float(selected.iloc[-1]["close"]), volumeContracts=volume))
        if timeframe == 1440 and not released:
            diagnostics["exclusions"].append("notYetReleased" if all(b > end or (r["knownAt"] or 0) > end for r in relevant for _,b,_ in _buckets(r,timeframe,warmupStart,end)) else "incompleteInputs")
    emitted.sort(key=lambda row: (row["availableAt"], row["timestamp"]))
    require(len({(r["tradingDate"], r["timestamp"]) for r in emitted}) == len(emitted), "duplicate target release")
    diagnostics["completeNonemptyTargetCount"] = len(emitted)
    diagnostics["ready"] = bool(emitted) and not bad and not diagnostics["exclusions"]
    return emitted, diagnostics
