"""B06 uses a separate, prospective observation clock."""

from __future__ import annotations
from typing import Any
import pytest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import stage12_ra_g1_b_window_draft
import stage12_ra_g1_b_return as b


@pytest.mark.parametrize(
    "phase,seconds", [("B", 11220), ("RETURN", 2840), ("POST_B", 2820), ("TRANSFER", 1020), ("REOPEN", 120)]
)
def test_strict_reserves(phase: str, seconds: int) -> None:
    end = stage12_ra_g1_b_window_draft.END_NS - seconds * b.NS
    for cost in (0, 1, 55 * b.NS):
        b.room(end - cost - 1, cost, phase=phase)
        for offset in (0, 1):
            with pytest.raises(RuntimeError):
                b.room(end - cost + offset, cost, phase=phase)


@pytest.mark.parametrize("key", ["continuous", "mono", "utc", "domain"])
def test_discontinuity(key: str) -> None:
    origin = dict(continuous=1, mono=2, utc=stage12_ra_g1_b_window_draft.START_NS, domain="a" * 64)
    sample: dict[str, Any] = dict(continuous=121, mono=122, utc=stage12_ra_g1_b_window_draft.START_NS + 120, domain="a" * 64)
    assert b.tick(origin, sample) == 122
    sample[key] = "b" * 64 if key == "domain" else sample[key] + 1
    with pytest.raises(RuntimeError):
        b.tick(origin, sample)


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"native_query_start_epoch_ns": 29 * b.NS}, "B06_QUERY_ORIGIN"),
        ({"native_query_start_epoch_ns": 31 * b.NS}, "B06_QUERY_ORIGIN"),
        ({"end_epoch_ns": 18 * b.NS}, "B06_STALE_JOB"),
        ({"start_epoch_ns": 4 * b.NS}, "B06_CHANGED_JOB"),
        ({"end_epoch_ns": 31 * b.NS}, "B06_JOB_CLOCK"),
    ],
)
def test_same_job_chronology(change: dict[str, Any], reason: str) -> None:
    # The native frame has microsecond resolution. Job rows have seconds.
    op = dict(entered_epoch_ns=30 * b.NS + 100, completed_epoch_ns=30 * b.NS + 900)
    active = dict(job_id_raw="999999991", state="RUNNING", start_epoch_ns=5 * b.NS, end_epoch_ns=None)
    previous = dict(rows=[active], native_query_start_epoch_ns=20 * b.NS)
    complete = dict(active, state="COMPLETED", end_epoch_ns=28 * b.NS)
    facts = dict(rows=[complete], native_query_start_epoch_ns=30 * b.NS)
    context: dict[str, Any] = dict(origin=b.NS, previous=previous, review=6 * b.NS, published=15 * b.NS)
    b.query_time(op, facts, **context)
    if "native_query_start_epoch_ns" in change:
        facts.update(change)
    else:
        complete.update(change)
    with pytest.raises(RuntimeError, match=reason):
        b.query_time(op, facts, **context)
