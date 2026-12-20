"""Synthetic pilot planning, failure decisions and recovery evidence."""

from __future__ import annotations

from dataclasses import fields, replace
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

import operator_rehearsal as operator
import stage12_pilot_rehearsal as pilot

MIXED = pilot.Counts(600, 596, 4, 604, 283, 282, 1, 0, 0, 0)
COMPLETE = pilot.Checks(**{f.name: True for f in fields(pilot.Checks)})


def test_separate_proposals_and_one_global_budget() -> None:
    expected = [
        ("6.1", 100_000, 302_300),
        ("6.2", 1_000_000, 3_023_000),
        ("6.3", 5_000_000, 15_115_000),
    ]
    rows = pilot.sizing()
    assert len(rows) == 6
    for i, (step, size, scaled) in enumerate(expected):
        for j, (name, n) in enumerate(
            [("one_per_row", size), ("development_ratio", scaled)]
        ):
            assert rows[2 * i + j] == {
                "step": step,
                "proposed_rows": size,
                "optional": step == "6.3",
                "assumption": name,
                "requests": n,
                "ideal_seconds_by_global_rps": {
                    str(r): (n + r - 1) // r for r in (20, 40, 60)
                },
            }


def test_reopened_totals_alone_cannot_qualify_a_pilot(tmp_path: Path) -> None:
    root = tmp_path / "run"
    first = operator.exercise(root, "mixed", "interrupt", {})
    published = operator.exercise(root, "mixed", "resume", first)
    assert published["events"].get("dispatch", 0) == 0
    verified = operator.exercise(root, "mixed", "verify", published)
    t = verified["counts"]
    assert t["distinct_requests"] == t["executions"]
    assert t["empty_rows"] == 4 and t["empty_requests"] == 1
    counts = pilot.Counts(
        t["rows"],
        t["eligible"],
        t["no_query_rows"],
        t["request_links"],
        t["distinct_requests"],
        t["executions"] - t["empty_requests"],
        t["empty_requests"],
        0,
        0,
        0,
    )
    assert counts == MIXED
    result = pilot.review(counts, pilot.Checks())
    assert result["disposition"] == "HOLD"
    assert result["reasons"] == [f.name.upper() for f in fields(pilot.Checks)]


@pytest.mark.parametrize("item", fields(pilot.Checks), ids=lambda f: f.name)
def test_missing_check_blocks_review(item: Any) -> None:
    result = pilot.review(MIXED, replace(COMPLETE, **{item.name: False}))
    assert result["reasons"] == [item.name.upper()]
    assert result["disposition"] == "HOLD"
    assert result["execution_authorized"] is False


@pytest.mark.parametrize(
    ("counts", "reasons"),
    [
        (replace(MIXED, source_rows=599), ["SOURCE_TOTAL"]),
        (replace(MIXED, request_links=595), ["LINK_TOTAL"]),
        (replace(MIXED, unique_requests=284), ["REQUEST_TOTAL"]),
        (pilot.Counts(1, 1, 0, 1, 2, 2, 0, 0, 0, 0), ["LINK_TOTAL"]),
        (pilot.Counts(2, 0, 2, 0, 0, 0, 0, 0, 0, 0), ["NO_RETRIEVAL_EVIDENCE"]),
        (pilot.Counts(2, 0, 2, 1, 1, 1, 0, 0, 0, 0), ["LINK_TOTAL"]),
        (replace(MIXED, with_candidates=0, confirmed_empty=283), ["REVIEW_ALL_EMPTY"]),
        (
            replace(MIXED, with_candidates=279, failed=1, uncertain=1, pending=1),
            ["RECONCILE_WITHOUT_REDISPATCH", "DIAGNOSE_FAILURE", "PRESERVE_PENDING"],
        ),
    ],
)
def test_incomplete_or_unexplained(counts: pilot.Counts, reasons: list[str]) -> None:
    result = pilot.review(counts, COMPLETE)
    assert result["disposition"] == "HOLD"
    assert result["reasons"] == reasons
    assert result["execution_authorized"] is False


@pytest.mark.parametrize("bad", [-1, True, 2.5, None])
def test_malformed_counter(bad: Any) -> None:
    with pytest.raises(ValueError, match="invalid synthetic count"):
        pilot.review(replace(MIXED, pending=bad), COMPLETE)


def test_no_input_or_execution_path(tmp_path: Path) -> None:
    command = [sys.executable, "-B", str(Path(pilot.__file__).resolve())]
    report = json.loads(subprocess.check_output(command, cwd=tmp_path))
    assert report["scope"] == "SYNTHETIC_TEST_ONLY"
    assert report["execution_authorized"] is False
    assert report["pilot_sizing"] == pilot.sizing()
    reviews = report["invented_reviews"]
    assert reviews.pop("complete_example") == {
        "disposition": "OWNER_REVIEW_ONLY",
        "scope": "SYNTHETIC_TEST_ONLY",
        "reasons": [],
        "execution_authorized": False,
    }
    assert len(reviews) == 6
    for result in reviews.values():
        assert result["disposition"] == "HOLD" and result["reasons"]
        assert result["execution_authorized"] is False
    for arg in ("--input=rows.csv", "--execute"):
        invalid = subprocess.run([*command, arg], capture_output=True, cwd=tmp_path)
        assert invalid.returncode == 2 and not invalid.stdout
    assert not list(tmp_path.iterdir())
