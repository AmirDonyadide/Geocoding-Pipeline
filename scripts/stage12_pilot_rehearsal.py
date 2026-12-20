"""Print proposed pilot sizes and rehearse review decisions on invented totals.

No path, approval, launch, service or row input. This cannot qualify a pilot.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass, fields, replace
from fractions import Fraction
from math import ceil

import stage12_runtime_scenarios as timing

SIZES = (("6.1", 100_000), ("6.2", 1_000_000), ("6.3", 5_000_000))


def sizing() -> list[dict[str, object]]:
    """One full pass per scenario. The larger sizes are separate decisions."""
    ratio = Fraction(timing.DEVELOPMENT_REQUESTS, timing.DEVELOPMENT_ROWS)
    return [
        {
            "step": step,
            "proposed_rows": rows,
            "optional": step == "6.3",
            "assumption": name,
            "requests": requests,
            "ideal_seconds_by_global_rps": {
                str(row["global_target_rps"]): row["ideal_capture_seconds"]
                for row in timing.scenarios(requests)
            },
        }
        for step, rows in SIZES
        for name, requests in (
            ("one_per_row", rows),
            ("development_ratio", ceil(rows * ratio)),
        )
    ]


@dataclass(frozen=True)
class Counts:
    """Invented occurrence and request ledgers for a single fixed policy."""

    source_rows: int
    eligible_rows: int
    no_query_rows: int
    request_links: int
    unique_requests: int
    with_candidates: int
    confirmed_empty: int
    failed: int
    uncertain: int
    pending: int


@dataclass(frozen=True)
class Checks:
    """Synthetic outcomes of separate checks. Missing evidence is never a pass."""

    original_scope: bool = False
    lineage_and_ranks: bool = False
    attempt_ledger: bool = False
    monitoring_and_limits: bool = False
    terminal_accounting: bool = False
    immutable_publication: bool = False
    independent_reopen: bool = False
    checkpoint_recovery: bool = False
    scientific_review: bool = False
    forecast_review: bool = False


def review(counts: Counts, checks: Checks) -> dict[str, object]:
    """Explain every reason to withhold expansion. Never authorize execution."""
    if type(counts) is not Counts or type(checks) is not Checks:
        raise ValueError("invalid synthetic evidence")
    if any(type(n) is not int or n < 0 for n in vars(counts).values()):
        raise ValueError("invalid synthetic count")
    reasons = []
    if counts.uncertain:
        reasons.append("RECONCILE_WITHOUT_REDISPATCH")
    if counts.failed:
        reasons.append("DIAGNOSE_FAILURE")
    if counts.pending:
        reasons.append("PRESERVE_PENDING")
    if counts.source_rows != counts.eligible_rows + counts.no_query_rows:
        reasons.append("SOURCE_TOTAL")
    if (
        counts.request_links < max(counts.unique_requests, counts.eligible_rows)
        or bool(counts.request_links) != bool(counts.eligible_rows)
        or bool(counts.request_links) != bool(counts.unique_requests)
    ):
        reasons.append("LINK_TOTAL")
    completed = counts.with_candidates + counts.confirmed_empty
    if (
        counts.unique_requests
        != completed + counts.failed + counts.uncertain + counts.pending
    ):
        reasons.append("REQUEST_TOTAL")
    if not counts.unique_requests:
        reasons.append("NO_RETRIEVAL_EVIDENCE")
    elif counts.confirmed_empty == counts.unique_requests:
        reasons.append("REVIEW_ALL_EMPTY")
    reasons.extend(
        f.name.upper() for f in fields(Checks) if getattr(checks, f.name) is not True
    )
    return {
        "scope": "SYNTHETIC_TEST_ONLY",
        "disposition": "HOLD" if reasons else "OWNER_REVIEW_ONLY",
        "reasons": reasons,
        "execution_authorized": False,
    }


def examples() -> dict[str, dict[str, object]]:
    # Match the published mixed fixture counts, then inject one fault at a time.
    counts = Counts(600, 596, 4, 604, 283, 282, 1, 0, 0, 0)
    checks = Checks(
        original_scope=True,
        lineage_and_ranks=True,
        attempt_ledger=True,
        monitoring_and_limits=True,
        terminal_accounting=True,
        immutable_publication=True,
        independent_reopen=True,
        checkpoint_recovery=True,
        scientific_review=True,
        forecast_review=True,
    )
    return {
        "complete_example": review(counts, checks),
        "uncertain": review(replace(counts, with_candidates=281, uncertain=1), checks),
        "failed": review(replace(counts, with_candidates=281, failed=1), checks),
        "pending": review(replace(counts, with_candidates=281, pending=1), checks),
        "all_empty": review(
            replace(counts, with_candidates=0, confirmed_empty=283), checks
        ),
        "failed_reopen": review(counts, replace(checks, independent_reopen=False)),
        "unexplained_forecast_error": review(
            counts, replace(checks, forecast_review=False)
        ),
    }


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__, allow_abbrev=False).parse_args()
    print(
        json.dumps(
            {
                "scope": "SYNTHETIC_TEST_ONLY",
                "execution_authorized": False,
                "pilot_sizing": sizing(),
                "invented_reviews": examples(),
            },
            indent=2,
        )
    )
