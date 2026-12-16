"""Closed offline MOEX metadata, dated identity and physical integrity primitives."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re

from .errors import DataError
from .manifest import file_sha256

SCHEMA = "merlin.moex-market-pack.v3"
STEP = 300_000
MAX_JSON = 16 * 1024**2
MAX_ITEMS = 100_000
MAX_ROWS = 2_000_000
COLLECTION_BINDING = re.compile(r"moex\.collection\.v3:([1-9][0-9]*):([0-9a-f]{64})")
MAX_STAMP = 4_102_444_800_000  # 2100-01-01, checked before arithmetic/allocation
UNITS = {"MXI": "indexPoints", "CR": "RUBPerCNY", "Si": "RUBPer1000USD", "BR": "USDPerBarrel", "GL": "RUBPerGram"}


def fail(message, code="invalid_moex"):
    raise DataError(message, error_code=code)


def require(condition, message, code="invalid_moex"):
    if not condition:
        fail(message, code)


def closed(value, keys, where):
    require(type(value) is dict and set(value) == set(keys.split()), f"{where}: expected exactly {keys}")
    return value


def text(value, where):
    require(type(value) is str and 0 < len(value) <= 4096 and value.strip() == value, where)
    return value


def integer(value, where, minimum=0, maximum=MAX_STAMP):
    require(type(value) is int and minimum <= value <= maximum, where)
    return value


def sequence(value, where, limit=MAX_ITEMS):
    require(type(value) is list and len(value) <= limit, where)
    return value


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f"duplicate JSON key: {key}")
        result[key] = value
    return result


def read_json(path):
    require(path.stat().st_size <= MAX_JSON, f"metadata too large: {path}")
    try:
        return json.loads(path.read_bytes(), object_pairs_hook=_pairs,
                          parse_constant=lambda value: fail(f"nonfinite JSON: {value}"))
    except (ValueError, UnicodeError, RecursionError) as exc:
        fail(f"invalid JSON {path}: {exc}")


def market_version_precheck(root):
    """Early read-only legacy refusal; guarded admission remains authoritative."""
    path = safe_path(root / 'manifest.json')
    if path.is_file():
        require(path.stat().st_size <= MAX_JSON, 'manifest size limit')
        value = read_json(path)
        require(type(value) is dict and value.get('schema') == SCHEMA,
                'unsupported MOEX market format; preserve original artifacts; recollection requires a new pack',
                'unsupported_format')


def safe_path(root, relative=None):
    """Reject every link/reparse ancestor, including in an absent publication root."""
    root = Path(root).absolute()
    target = root if relative is None else root / relative
    for part in (target, *target.parents):
        require(not part.is_symlink() and not part.is_junction(), f"linked path refused: {part}", "unsafe_path")
        if part.exists():
            require(not (getattr(part.stat(), "st_file_attributes", 0) & 0x400), f"reparse path: {part}", "unsafe_path")
    if relative is not None:
        require(type(relative) is str and re.fullmatch(r"(?:prices|context)/[0-9a-f]{64}\.(?:parquet|json)", relative), "unsafe member name")
        require(target.resolve().is_relative_to(root.resolve()), "escaping member", "unsafe_path")
    return target


def dated_id(card):
    return digest({k: card[k] for k in ("venue", "engine", "market", "board", "secId", "listing", "maturity")})


def matches_maturity(family, sec_id, maturity):
    """Check GL against an already validated ISO date. Other families keep explicit IDs."""
    if family != "GL":
        return True
    code = {"03": "H", "06": "M", "09": "U", "12": "Z"}.get(maturity[5:7])
    return code is not None and sec_id == "GL" + code + maturity[3]


def validate_card(card):
    closed(card, "venue engine market board secId family listing maturity dateEvidence units financial", "instrument")
    require((card["venue"], card["engine"], card["market"], card["board"]) == ("MOEX", "futures", "forts", "RFUD"), "unsupported venue")
    require(type(card["secId"]) is str and re.fullmatch(r"[A-Za-z0-9.-]{1,32}", card["secId"]), "case-sensitive SECID")
    require(card["family"] in UNITS, "unsupported family")
    for key in ("listing", "maturity"):
        require(type(card[key]) is str and re.fullmatch(r"\d{4}-\d{2}-\d{2}", card[key]), key)
        from datetime import date
        try:
            date.fromisoformat(card[key])
        except ValueError:
            fail(key)
    require(card["listing"] <= card["maturity"], "listing after maturity")
    require(matches_maturity(card["family"], card["secId"], card["maturity"]), "GL maturity code")
    require(card["units"] == {"price": UNITS[card["family"]], "volume": "contracts"}, "wrong units")
    evidence = sequence(card["dateEvidence"], "dateEvidence", 64)
    require(bool(evidence), "date provenance required")
    for item in evidence:
        closed(item, "kind value precision source", "date evidence")
        for key in item:
            text(item[key], key)
        require(item["kind"] in ("listing", "historyStart", "maturity", "lastTrading"), "date evidence kind")
        require(item["precision"] in ("date", "instant", "unknown"), "date precision")
    require({"listing", "maturity"} <= {x["kind"] for x in evidence}, "listing/maturity provenance required")
    for key in ("listing", "maturity"):
        require(any(x["kind"] == key and x["precision"] == "date" and x["value"] == card[key] for x in evidence),
                f"selected {key} lacks matching date evidence")
    closed(card["financial"], "availability references", "financial metadata")
    require(card["financial"]["availability"] in ("unavailable", "referenceOnly"), "no execution certification")
    for ref in sequence(card["financial"]["references"], "financial references", 64):
        text(ref, "reference")
    return dated_id(card)


def validate_manifest(raw):
    require(type(raw) is dict and raw.get("schema") == SCHEMA, "unsupported MOEX format; v3 required", "unsupported_format")
    closed(raw, "schema market baseTimeframeMinutes generationId provenance instruments members", "MOEX manifest")
    require((raw["schema"], raw["market"], raw["baseTimeframeMinutes"]) == (SCHEMA, "moexFutures", 5), "unsupported MOEX schema/market/base")
    integer(raw["baseTimeframeMinutes"], "base")
    require(raw["generationId"] == digest({k: v for k, v in raw.items() if k != "generationId"}), "generation digest mismatch")
    for ref in sequence(raw["provenance"], "provenance", 1024):
        text(ref, "provenance reference")
    entries = sequence(raw["instruments"], "instruments", 1024)
    require(bool(entries), "empty roster")
    ids, paths = set(), set()
    for entry in entries:
        closed(entry, "instrumentId card prices context", "roster entry")
        ident = validate_card(entry["card"])
        require(entry["instrumentId"] == ident and ident not in ids, "duplicate/wrong dated identity")
        ids.add(ident)
        require(entry["prices"] == f"prices/{ident}.parquet" and entry["context"] == f"context/{ident}.json", "noncanonical member path")
        paths.update((entry["prices"], entry["context"]))
    require(type(raw["members"]) is dict and set(raw["members"]) == paths, "member inventory mismatch")
    for info in raw["members"].values():
        closed(info, "bytes sha256", "member")
        integer(info["bytes"], "member bytes", maximum=2 * 1024**3)
        require(type(info["sha256"]) is str and re.fullmatch(r"[0-9a-f]{64}", info["sha256"]), "member SHA256")
    return raw


def verify_member(root, manifest, relative):
    path = safe_path(root, relative)
    info = manifest["members"][relative]
    require(path.is_file() and path.stat().st_size == info["bytes"] and file_sha256(path) == info["sha256"],
            f"touched member integrity: {relative}", "member_integrity")
    return path
