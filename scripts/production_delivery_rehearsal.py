"""Rehearse file coverage and global attempt accounting on invented summaries only.

No input paths, real receipts, authority, scheduler or service interface.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass, replace
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile

from stage12_runtime_scenarios import PRODUCTION_ROWS

FILES = 1_411


@dataclass(frozen=True)
class Part:
    first: int
    last: int
    decisions: int


@dataclass(frozen=True)
class Receipt:
    ordinal: int
    content_tag: int
    parts: tuple[Part, ...]


def inventory() -> tuple[tuple[int, int], ...]:
    """Synthetic content tags and logical counts in manifest order."""
    # Two equal-content copies, a single record, an empty file and a large file.
    counts = [100_000, 100_000, 1, 0, 1_000_000]
    remaining = FILES - len(counts)
    base, extra = divmod(PRODUCTION_ROWS - sum(counts), remaining)
    counts.extend(base + int(i < extra) for i in range(remaining))
    return tuple((1 if i == 2 else i, n) for i, n in enumerate(counts, 1))


def receipts() -> tuple[Receipt, ...]:
    """Invent inclusive ranges without allocating individual records."""
    width = 65_536
    return tuple(
        Receipt(
            i,
            tag,
            tuple(
                Part(start, min(start + width - 1, n), min(width, n - start + 1))
                for start in range(1, n + 1, width)
            ),
        )
        for i, (tag, n) in enumerate(inventory(), 1)
    )


def coverage(delivery: Iterable[Receipt]) -> str:
    """Compare final ordered summaries with independent per-file expectations."""
    files = iter(delivery)
    for i, (tag, size) in enumerate(inventory(), 1):
        receipt = next(files, None)
        if receipt is None:
            return "MISSING_FILE"
        if (
            type(receipt.ordinal) is not int
            or type(receipt.content_tag) is not int
            or (receipt.ordinal, receipt.content_tag) != (i, tag)
        ):
            return "FILE_BINDING"
        cursor = 1
        for part in receipt.parts:
            if any(type(n) is not int for n in (part.first, part.last, part.decisions)):
                return "INVALID_COUNT"
            if part.first != cursor or not cursor <= part.last <= size:
                return "RANGE_GAP_OR_OVERLAP"
            if part.decisions != part.last - part.first + 1:
                return "DECISION_COUNT"
            cursor = part.last + 1
        if cursor != size + 1:
            return "INCOMPLETE_FILE"
    return "EXTRA_FILE" if any(True for _ in files) else "COVERAGE_ONLY"


def _encoded(file: Receipt) -> bytes:
    return json.dumps(
        [
            file.ordinal,
            file.content_tag,
            [[p.first, p.last, p.decisions] for p in file.parts],
        ],
        separators=(",", ":"),
    ).encode("ascii")


def _check_prefix(
    db: sqlite3.Connection, files: tuple[Receipt, ...], committed: int
) -> str:
    """Rebuild from the independent synthetic plan, including the empty file."""
    digest = hashlib.sha256(b"SYNTHETIC_DELIVERY_V1\n")
    count = 0
    for ordinal, payload in db.execute(
        "select ordinal,payload from files order by ordinal"
    ):
        if (
            count >= committed
            or ordinal != count + 1
            or payload != _encoded(files[count])
        ):
            raise ValueError("DELIVERY_CHECKPOINT_MISMATCH")
        digest.update(payload + b"\n")
        count += 1
    if count != committed:
        raise ValueError("DELIVERY_CHECKPOINT_TRUNCATED")
    return digest.hexdigest()


def restart_drill(*, stop_after: int = FILES // 2) -> dict[str, int | str]:
    """Drop an uncommitted file, recover the eligible suffix and reopen read-only."""
    if type(stop_after) is not int or not 0 <= stop_after < FILES:
        raise ValueError("INVALID_SYNTHETIC_STOP")
    files = receipts()
    if coverage(files) != "COVERAGE_ONLY":
        raise ValueError("INVALID_SYNTHETIC_PLAN")
    insert = "insert into files values (?,?)"
    with tempfile.TemporaryDirectory(prefix="synthetic-delivery-") as work:
        path = Path(work).resolve() / "summary.sqlite"
        path.touch(mode=0o600, exist_ok=False)
        uri = path.as_uri()
        with closing(sqlite3.connect(uri + "?mode=rw", uri=True)) as db:
            db.execute(
                "create table files(ordinal integer primary key,payload blob not null)"
            )
            db.executemany(
                insert, ((f.ordinal, _encoded(f)) for f in files[:stop_after])
            )
            db.commit()
            prefix = _check_prefix(db, files, stop_after)
            # Explicit transaction. Close before COMMIT to model interruption.
            db.execute("begin")
            next_file = files[stop_after]
            db.execute(insert, (next_file.ordinal, _encoded(next_file)))

        with closing(sqlite3.connect(uri + "?mode=rw", uri=True)) as db:
            db.execute("begin immediate")
            if _check_prefix(db, files, stop_after) != prefix:
                raise ValueError("DELIVERY_PREFIX_CHANGED")
            db.executemany(
                insert, ((f.ordinal, _encoded(f)) for f in files[stop_after:])
            )
            digest = _check_prefix(db, files, FILES)
            db.commit()

        with closing(sqlite3.connect(uri + "?mode=ro", uri=True)) as db:
            if db.execute("pragma integrity_check").fetchall() != [("ok",)]:
                raise ValueError("DELIVERY_INTEGRITY")
            if _check_prefix(db, files, FILES) != digest:
                raise ValueError("DELIVERY_REOPEN")
    return {
        "verified_prefix_files": stop_after,
        "resumed_files": FILES - stop_after,
        "reopened_files": FILES,
        "summary_sha256": digest,
    }


@dataclass(frozen=True)
class Checkpoint:
    """One drained synthetic window. Pending requests have never been sent."""

    planned: int
    with_candidates: int
    empty: int
    failed: int
    uncertain: int
    pending: int
    retries: int
    controls: int
    spent: int
    cap: int
    reserved_extras: int


def monitor(c: Checkpoint) -> dict[str, object]:
    """Reconcile requests and attempts separately. Never issue a restart decision."""
    if any(type(n) is not int or n < 0 for n in vars(c).values()):
        raise ValueError("invalid synthetic counter")
    sent = c.with_candidates + c.empty + c.failed + c.uncertain
    reasons = []
    if c.uncertain:
        reasons.append("RECONCILE_WITHOUT_REDISPATCH")
    if c.failed:
        reasons.append("DIAGNOSE_FAILURE")
    if sent + c.pending != c.planned:
        reasons.append("REQUEST_TOTAL")
    if sent + c.retries + c.controls != c.spent or (c.retries and not sent):
        reasons.append("ATTEMPT_TOTAL")
    margin = None if reasons else c.cap - c.spent - c.pending - c.reserved_extras
    if margin is not None and margin < 0:
        reasons.append("INSUFFICIENT_ATTEMPT_BUDGET")
    return {
        "disposition": "HOLD" if reasons else "PENDING" if c.pending else "COUNTS_ONLY",
        "reasons": reasons,
        "attempt_margin": margin,
    }


def rehearsal() -> dict[str, object]:
    files = receipts()
    first, second = files[0].parts
    shifted = replace(second, first=second.first - 1, last=second.last - 1)
    checkpoint = Checkpoint(
        planned=1_000,
        with_candidates=720,
        empty=80,
        failed=0,
        uncertain=0,
        pending=200,
        retries=8,
        controls=2,
        spent=810,
        cap=1_030,
        reserved_extras=15,
    )
    return {
        "scope": "SYNTHETIC_SUMMARIES_ONLY",
        "execution_authorized": False,
        "release_authorized": False,
        "invented_files": len(files),
        "invented_parts": sum(len(f.parts) for f in files),
        "represented_rows": sum(p.decisions for f in files for p in f.parts),
        "recovery": restart_drill(),
        "coverage": {
            "intact": coverage(files),
            "copy_substitution": coverage((files[0], files[0], *files[2:])),
            "overlap_with_same_total": coverage(
                (replace(files[0], parts=(first, shifted)), *files[1:])
            ),
            "missing_tail": coverage(files[:-1]),
        },
        "checkpoints": {
            "in_progress": monitor(checkpoint),
            "insufficient_cap": monitor(replace(checkpoint, cap=1_024)),
            "uncertain": monitor(replace(checkpoint, with_candidates=719, uncertain=1)),
            "missing_retry": monitor(replace(checkpoint, retries=7)),
        },
    }


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__, allow_abbrev=False).parse_args()
    print(json.dumps(rehearsal(), indent=2))
