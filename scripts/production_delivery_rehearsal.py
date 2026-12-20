"""Rehearse file coverage and global attempt accounting on invented summaries only.

No input paths, real receipts, authority, scheduler or service interface.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from dataclasses import dataclass, replace
import json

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
