"""Explicit trading dates, coverage and one-release calendar aggregation (no execution)."""
from __future__ import annotations

from datetime import date

from .moex_manifest import STEP, MAX_ROWS, MAX_STAMP, closed, integer, require, sequence, text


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
            closed(revision, "revisionId supersedes knownAt complete components sourceRefs dateScope", "revision")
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
            scope = revision["dateScope"]
            require(not revision["complete"] or scope is not None, "complete date requires dateScope")
            if scope is not None:
                closed(scope, "start end sourceRefs", "dateScope")
                interval(scope)
                refs = sequence(scope["sourceRefs"], "scope sources", 64)
                require(bool(refs), "dateScope sources required")
                for ref in refs:
                    text(ref, "scope source")
                require(all(scope["start"] <= p["start"] < p["end"] <= scope["end"] for p in components), "component outside dateScope")
                if revision["complete"]:
                    require(components[0]["start"] == scope["start"] and components[-1]["end"] == scope["end"] and
                            all(a["end"] == b["start"] for a,b in zip(components,components[1:])), "complete date must partition dateScope")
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


def runs(revision):
    """Eligible fragment references and independently established derived anchors."""
    result = []
    previous = None
    scope = revision["dateScope"]
    for p in revision["components"]:
        if p["eligible"]:
            if result and result[-1]["end"] == p["start"]:
                result[-1]["end"] = p["end"]
            else:
                established = (scope is not None and p["start"] == scope["start"]) or (
                    previous is not None and not previous["eligible"] and previous["end"] == p["start"] and bool(revision["sourceRefs"]))
                result.append(dict(start=p["start"], end=p["end"], established=established))
        previous = p
    return result


def snapshot(context, cutoff):
    return {d["tradingDate"]: rs[-1] for d in context["calendar"]["dates"]
            if (rs := known_revisions(d, cutoff))}


def date_applies(revision, start, end):
    """Daily readiness uses the declared extent, falling back only for fragments."""
    spans = [revision["dateScope"]] if revision["dateScope"] is not None else revision["components"]
    return any(p["start"] < end and start < p["end"] for p in spans)


def segments(state, coverage, start, end):
    """Sweep declared ownership and coverage once, retaining reason boundaries."""
    events = {}
    for day, revision in sorted(state.items()):
        eligible = runs(revision)
        for i, p in enumerate(revision["components"]):
            a, b = max(start, p["start"]), min(end, p["end"])
            if a >= b:
                continue
            reference = next((r["start"] for r in eligible if r["start"] <= p["start"] < r["end"]), None) if p["eligible"] else None
            value = dict(day=day, reference=reference, eligible=p["eligible"], reason=p["reason"])
            events.setdefault(a, []).append(((day, i), value))
            events.setdefault(b, []).append(((day, i), None))
    cov = clipped(coverage, start, end, ("state", "reason"))
    points = sorted({start, end, *events, *(p[k] for p in cov for k in ("start", "end"))})
    active, result, ci = {}, [], 0
    for a, b in zip(points, points[1:]):
        for key, value in events.get(a, []):
            if value is None:
                active.pop(key, None)
            else:
                active[key] = value
        while ci < len(cov) and cov[ci]["end"] <= a:
            ci += 1
        c = cov[ci] if ci < len(cov) and cov[ci]["start"] <= a else None
        owner = next(iter(active.values())) if len(active) == 1 else None
        if not active:
            kind, reason = "unknown", "calendarUnmentioned"
        elif len(active) > 1:
            kind, reason = "ambiguous", "calendarOwnership"
        elif not owner["eligible"]:
            kind, reason = "closed", owner["reason"]
        else:
            kind, reason = (c["state"], c["reason"]) if c else ("unknown", "coverageUnmentioned")
        result.append(dict(start=a, end=b, state=kind, reason=reason,
                           tradingDate=owner["day"] if owner else None,
                           blockStart=owner["reference"] if owner else None,
                           eligible=bool(owner and owner["eligible"])))
        if kind == "ambiguous":
            # Private evidence: ownership must not erase required source coverage.
            # The public interval keeps its existing ambiguous state/reason;
            # independent problems are exposed through the exclusion list.
            result[-1]["_coverageState"] = ((c["state"] if c else "unknown")
                if any(p["eligible"] for p in active.values()) else "covered")
    return result


def unresolved_coverage(part):
    return part.get("_coverageState", part["state"]) in ("unknown", "partialTail", "mixedUnresolved")


def intersecting(spans, starts, a, b):
    from bisect import bisect_right
    i = max(0, bisect_right(starts, a)-1)
    while i < len(spans) and spans[i]["start"] < b:
        if spans[i]["end"] > a:
            yield spans[i]
        i += 1


def classify(rows, state, evidence):
    """Same row classifier for current base and each historical release snapshot."""
    starts = [p["start"] for p in evidence]
    by_day = {d: runs(r) for d,r in state.items()}
    result = []
    for row in rows.itertuples(index=False):
        parts = list(intersecting(evidence, starts, row.timestamp, row.end))
        reference = next((r for r in by_day.get(row.tradingDate, [])
                          if r["start"] == row.blockStart and r["start"] < row.end and row.timestamp < r["end"]), None)
        if any(unresolved_coverage(p) for p in parts):
            status = "coverage_unavailable"
        elif any(p["state"] == "ambiguous" for p in parts) or reference is None:
            status = "calendar_reference_unavailable"
        elif not reference["start"] <= row.timestamp < row.end <= reference["end"]:
            status = "eligibilityBoundary"
        elif any(p["state"] != "covered" or p["tradingDate"] != row.tradingDate or p["blockStart"] != row.blockStart for p in parts):
            status = "calendar_reference_unavailable"
        else:
            status = "usable"
        result.append(status)
    return result


def projection(state, relevant, start, end, timeframe):
    """Scoped facts include empty withdrawals; provenance and irrelevant clocks do not."""
    result = []
    step = timeframe * 60_000
    for day in sorted(relevant):
        revision = state.get(day)
        parts = clipped(revision["components"], start, end, ("eligible", "reason")) if revision else []
        if timeframe == 1440 and revision:
            scope = revision["dateScope"]
            fact = dict(complete=revision["complete"], dateScope={k: scope[k] for k in ("start", "end")} if scope else None,
                        components=clipped(revision["components"], 0, MAX_STAMP, ("eligible", "reason")))
        else:
            boundaries = [dict(reference=r["start"], established=r["established"],
                               nextBoundary=min(r["end"], r["start"]+((min(end,r["end"])-r["start"]+step-1)//step)*step))
                          for r in runs(revision) if r["start"] < end and start < r["end"]] if revision else []
            fact = dict(components=parts, boundaries=boundaries)
        result.append(dict(tradingDate=day, definition=fact))
    return result


def candidates(state, timeframe, start, end):
    """Bounded candidates carry their exact contributing date/block intervals."""
    result, exclusions = [], set()
    for day, revision in sorted(state.items()):
        if not any(p["start"] < end and start < p["end"] for p in revision["components"]):
            continue
        blocks_ = runs(revision)
        if timeframe == 1440:
            if revision["complete"] and blocks_:
                result.append((day, blocks_[0]["start"], blocks_[-1]["end"],
                               tuple((r["start"], r["end"], r["start"]) for r in blocks_)))
            continue
        step = timeframe * 60_000
        for r in blocks_:
            a, b = r["start"], r["end"]
            if a >= end or b <= start:
                continue
            if timeframe != 5 and not r["established"]:
                exclusions.add("anchorUnestablished")
                continue
            anchor = ((a+STEP-1)//STEP)*STEP if timeframe == 5 else a
            first = anchor + max(0, (start-anchor)//step)*step
            stop = min(b-step+1, end)
            require(len(result)+max(0,(stop-first+step-1)//step) <= MAX_ROWS, "too many target buckets")
            result.extend((day,t,t+step,((t,t+step,a),)) for t in range(first,stop,step))
    return result, exclusions


def overlaps(left, right):
    return any(a < y and x < b for a,b,_ in left for x,y,_ in right)


def evaluate(rows, context, *, start, end, warmupStart, timeframeMinutes, strict=True, releaseEvidence=None, noticeEnd=None):
    """Evaluate simultaneous notices, then releases; bind these same scoped facts."""
    import numpy as np
    timeframe = timeframeMinutes
    require(type(timeframe) is int and timeframe in (5,60,120,240,1440), "unsupported MOEX timeframe")
    for value in (start,end,warmupStart):
        integer(value,"request timestamp")
        require(value % STEP == 0,"request must use 5m boundaries")
    require(warmupStart <= start < end and (end-warmupStart)//STEP <= MAX_ROWS,"invalid/unbounded request")
    require(type(strict) is bool, "strict must be boolean")
    # Optional bounded collector, keyed only by caller-declared origins. It does
    # not participate in candidate selection, ordinary outputs or identities.
    if releaseEvidence is not None:
        require(type(releaseEvidence) is dict and len(releaseEvidence)<=MAX_ROWS,
                'bounded release evidence requested')
        require(all(type(k) is str and len(k)<=64 and v is None for k,v in releaseEvidence.items()),
                'empty canonical origin slots required')
    # Later announcements may withdraw an already released origin. Keep the
    # candidate and price interval fixed even when following those notices.
    horizon = end if noticeEnd is None else noticeEnd
    integer(horizon, "notice horizon")
    require(end <= horizon and (horizon-warmupStart)//STEP <= MAX_ROWS, "notice bounds")
    evidence_bytes=0
    days = context["calendar"]["dates"]
    relevant = {d["tradingDate"] for d in days if any(
        date_applies(r,warmupStart,end) if timeframe == 1440 else
        any(p["start"] < end and warmupStart < p["end"] for p in r["components"])
        for r in known_revisions(d,horizon))}
    relevant.update(rows["tradingDate"].tolist())
    clocks = sorted({0, *(r["knownAt"] or 0 for d in days for r in known_revisions(d,horizon))})
    emitted, released, history, exclusions, errors = [], [], [], set(), set()
    released_set = set()
    stamps = rows["timestamp"].to_numpy()
    final_state = final_evidence = final_status = None
    previous = None
    for i, clock in enumerate(clocks):
        state = snapshot(context,clock)
        evidence = segments(state,context["coverage"],warmupStart,end)
        statuses = classify(rows,state,evidence)
        facts = projection(state,relevant,warmupStart,end,timeframe)
        if facts != previous:
            history.append(dict(knownAt=clock, dates=facts))
            previous = facts
        next_clock = clocks[i+1] if i+1 < len(clocks) else horizon+1
        defs, local_exclusions = candidates(state,timeframe,warmupStart,end)
        definitions = set(defs)
        # A single snapshot with disjoint candidate envelopes cannot replace an
        # earlier release. Keep the general cross-date/revision fallback otherwise.
        ordered_defs = sorted(defs,key=lambda c:(max(c[2],clock),c[0],c[1]))
        ordered_nonoverlap = len(clocks) == 1 and all(a[2] <= b[1] for a,b in zip(ordered_defs,ordered_defs[1:]))
        evidence_starts = [p["start"] for p in evidence]

        def inputs(candidate):
            day,a,b,spans = candidate
            reasons, indices = set(), []
            for x,y,reference in spans:
                for p in intersecting(evidence,evidence_starts,x,y):
                    if unresolved_coverage(p):
                        reasons.add("coverage_unavailable")
                    if p["state"] == "ambiguous" or (not unresolved_coverage(p) and (
                            p["state"] != "covered" or p["tradingDate"] != day or p["blockStart"] != reference)):
                        reasons.add("calendar_reference_unavailable")
                for j in range(int(np.searchsorted(stamps,x)),int(np.searchsorted(stamps,y))):
                    indices.append(j)
                    if statuses[j] != "usable":
                        reasons.add(statuses[j])
                    elif rows.iloc[j]["tradingDate"] != day or rows.iloc[j]["blockStart"] != reference:
                        reasons.add("calendar_reference_unavailable")
            return reasons, indices

        # A notice can contradict a prior candle even when its replacement has
        # no in-window candidates. Empty evaluations are never in this ledger.
        for old in released:
            reasons,_ = inputs(old)
            if old not in definitions or reasons:
                errors.add("calendarRevisionConflict")
                key=str(old[1])+':'+str(old[2])
                fact=releaseEvidence.get(key) if releaseEvidence is not None else None
                if fact is not None and fact['contradiction'] is None and clock<horizon:
                    fact['contradiction']=dict(knownAt=clock,start=old[1],end=old[2],
                        reason='definitionChanged' if old not in definitions else 'constituentsUnsupported')
        for candidate in ordered_defs:
            day,a,b,spans = candidate
            release = max(b,clock)
            if candidate in released_set or release >= next_clock or release > horizon:
                continue
            if a < warmupStart or b > end:
                exclusions.add("incompleteInputs")
                continue
            if any(x % STEP or y % STEP for x,y,_ in spans):
                exclusions.add("unalignedCalendarBoundary")
                continue
            reasons, indices = inputs(candidate)
            if reasons:
                errors.update(reasons & {"coverage_unavailable","calendar_reference_unavailable"})
                exclusions.update(reasons)
                continue
            if not indices:
                continue
            if not ordered_nonoverlap and any(overlaps(spans,old[3]) or timeframe == 1440 and day == old[0] for old in released):
                exclusions.add("overlappingReplacement")
                continue
            selected = rows.iloc[indices]
            volume = sum(int(v) for v in selected["volumeContracts"])
            require(volume <= 2**63-1,"aggregated contract volume overflow","volume_overflow")
            emitted.append(dict(timestamp=a,end=b,availableAt=release,tradingDate=day,
                                open=float(selected.iloc[0]["open"]),high=float(selected["high"].max()),
                                low=float(selected["low"].min()),close=float(selected.iloc[-1]["close"]),volumeContracts=volume))
            released.append(candidate)
            released_set.add(candidate)
            key=str(a)+':'+str(b)
            if releaseEvidence is not None and key in releaseEvidence and release<horizon:
                # Bound the copied constituent list before allocating it. The
                # fixed reserve covers scalar fields and a future contradiction.
                cost=512
                for x,y,ref in spans:
                    cost+=len(str(x))+len(str(y))+len(str(ref))+40
                    require(evidence_bytes+cost<=8*1024*1024,'release evidence byte limit')
                fact=dict(id=key,start=a,end=b,availableAt=release,timeframeMinutes=timeframe,
                    tradingDate=day,spans=[dict(start=x,end=y,blockStart=ref) for x,y,ref in spans],contradiction=None)
                # Reserve room for the first contradiction before accumulation.
                evidence_bytes+=cost
                releaseEvidence[key]=fact
        # Only the final applicable state supplies current-base readiness. A
        # temporary pre-release withdrawal alone is not a permanent error.
        final_state,final_evidence,final_status = state,evidence,statuses
        if i == len(clocks)-1:
            exclusions.update(local_exclusions)
    for p in final_evidence:
        if unresolved_coverage(p):
            errors.add("coverage_unavailable")
        if p["state"] == "ambiguous":
            errors.add("calendar_reference_unavailable")
    errors.update(s for s in final_status if s in ("coverage_unavailable","calendar_reference_unavailable"))
    dropped = 0
    canonical_tails = []
    for day in sorted(relevant):
        revision = final_state.get(day)
        if timeframe == 1440:
            if revision is None or not date_applies(revision,warmupStart,end):
                continue
            if not revision["complete"]:
                if not any(c[0] == day for c in released):
                    errors.add("calendar_incomplete")
            elif (parts := runs(revision)) and not any(c[0] == day for c in released):
                if parts[-1]["end"] > end:
                    exclusions.add("notYetReleased")
        elif revision:
            step = timeframe*60_000
            tails = [(max(r["start"]+(r["end"]-r["start"])//step*step,warmupStart), min(r["end"],end))
                     for r in runs(revision) if r["established"] and (timeframe != 5 or r["start"] % STEP == 0)]
            if timeframe == 5:
                canonical_tails.extend((a,b) for a,b in tails if a < b)
            else:
                dropped += sum(max(0,b-a) for a,b in tails)
    # Conflicting date owners may describe the same canonical tail. Measure its
    # union, retaining ownership refusal and the full diagnostic interval list.
    through = 0
    for a,b in sorted(canonical_tails):
        dropped += max(0,b-max(a,through))
        through = max(through,b)
    # Merge by ownership/coverage, ignoring reason labels only for this counter.
    covered = []
    for p in final_evidence:
        if p["state"] != "covered":
            continue
        owner = (p["tradingDate"],p["blockStart"])
        if covered and covered[-1][1] == p["start"] and covered[-1][2] == owner:
            covered[-1][1] = p["end"]
        else:
            covered.append([p["start"],p["end"],owner])
    empty = 0
    for a,b,_ in covered:
        lo,hi = ((a+STEP-1)//STEP)*STEP,(b//STEP)*STEP
        count = max(0,(hi-lo)//STEP)
        present = int(np.searchsorted(stamps,hi)-np.searchsorted(stamps,lo)) if hi > lo else 0
        empty += max(0,count-present)*STEP
    exclusions.update(errors)
    diagnostics = dict(intervals=[{k:v for k,v in p.items() if k != "_coverageState"} for p in final_evidence],exclusions=sorted(exclusions),
        eligibleDuration=sum(p["end"]-p["start"] for p in final_evidence if p["eligible"]),
        unresolvedDuration=sum(p["end"]-p["start"] for p in final_evidence if p["state"] not in ("closed","covered")),
        coveredEmptyDuration=empty,droppedTailDuration=dropped,completeNonemptyTargetCount=len(emitted),
        ready=bool(emitted) and not exclusions)
    if strict:
        messages = {"calendarRevisionConflict":"material post-release calendar correction",
                    "calendar_incomplete":"incomplete trading date definition",
                    "coverage_unavailable":"unresolved required coverage",
                    "calendar_reference_unavailable":"unavailable then-effective calendar reference or ownership"}
        for code,message in messages.items():
            require(code not in errors,message,code)
    emitted.sort(key=lambda r:(r["availableAt"],r["timestamp"],r["tradingDate"]))
    dependencies = dict(history=history, rowClassification=final_status,
                        releases=[{k:r[k] for k in ("timestamp","end","availableAt","tradingDate")} for r in emitted],
                        exclusions=sorted(exclusions))
    return emitted,diagnostics,[s == "usable" for s in final_status],dependencies


def aggregate(rows, context, **kwargs):
    bars,diagnostics,_,_ = evaluate(rows,context,**kwargs)
    return bars,diagnostics
