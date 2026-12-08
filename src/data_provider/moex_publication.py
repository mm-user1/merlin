"""Manifest-last fixture publication and the shared MOEX member writer."""
from pathlib import Path

from . import moex_manifest as meta
from .data import new_pack_guard, require_pyarrow
from .manifest import write_text_atomic, file_sha256
from .moex_calendar import validate_context
from .moex_data import arrow_schema, canonical_rows, validate_references, verify_contents


def _write_instrument(root, source, checkpoint=lambda name: None, *, _managed_output=None, _managed_check=None):
    """One member writer shared by fixture publication and owned managed staging."""
    meta.closed(source, "card context rows", "publication source")
    ident = meta.validate_card(source["card"])
    context = validate_context(source["context"])
    frame = validate_references(canonical_rows(source["rows"], publish=True), context, source["card"])
    entry = dict(instrumentId=ident, card=source["card"], prices=f"prices/{ident}.parquet", context=f"context/{ident}.json")
    pa, pq = require_pyarrow()
    members = {}
    for key in ("prices", "context"):
        path = meta.safe_path(root, entry[key])
        path.parent.mkdir(exist_ok=True)
        if key == "prices":
            table = pa.Table.from_pandas(frame, schema=arrow_schema(), preserve_index=False)
            if _managed_output is None:
                pq.write_table(table, path, compression="zstd", row_group_size=8192)
            else:
                with _managed_output(path) as output:
                    pq.write_table(table, output, compression="zstd", row_group_size=8192)
        else:
            raw = meta.canonical(context)
            if _managed_check is not None:
                _managed_check(len(raw))
            write_text_atomic(path, raw.decode())
        members[entry[key]] = dict(bytes=path.stat().st_size, sha256=file_sha256(path))
        checkpoint("betweenMembers")
    return entry, members


def publish_pack(root, instruments, *, provenance, _failpoint=None):
    """Publish iterable {card, context, rows}; private failpoint supports crash tests."""
    root = meta.safe_path(root)
    identities = None
    def checkpoint(name):
        if _failpoint is not None:
            _failpoint(name)
        check_owned()
    def check_owned():
        current = []
        for path in (root, root / ".pack-lock"):
            stat = meta.safe_path(path).stat()
            current.append((stat.st_dev, stat.st_ino))
        meta.require(current == identities, "publication root/lock changed", "generation_changed")
    with new_pack_guard(root) as owned:
        identities = [(p.stat().st_dev, p.stat().st_ino) for p in (owned, owned / ".pack-lock")]
        pending = owned / ".moex-incomplete.json"
        write_text_atomic(pending, meta.canonical({"schema": "moex.incomplete.v1", "action": "Inspect this owned incomplete root; publication retries require a new destination."}).decode())
        checkpoint("beforeData")
        entries, members, ids = [], {}, set()
        for source in instruments:
            check_owned()
            meta.closed(source, "card context rows", "publication source")
            ident = meta.validate_card(source["card"])
            meta.require(ident not in ids and len(ids) < 1024, "duplicate/oversized roster")
            ids.add(ident)
            entry, written = _write_instrument(owned, source, checkpoint)
            members.update(written)
            entries.append(entry)
        document = dict(schema=meta.SCHEMA, market="moexFutures", baseTimeframeMinutes=5,
                        provenance=provenance, instruments=sorted(entries, key=lambda e: e["instrumentId"]), members=members)
        document["generationId"] = meta.digest(document)
        meta.validate_manifest(document)
        serialized = meta.canonical(document)
        meta.require(len(serialized) <= meta.MAX_JSON, "manifest size limit")
        verify_contents(owned, document)
        checkpoint("beforeManifest")
        pending.unlink()
        write_text_atomic(owned / "manifest.json", serialized.decode("ascii"))
        checkpoint("afterManifest")
        return document
