"""Only virtual clocks and invented identifiers."""

from __future__ import annotations
from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_windows
from typing import Any, TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    import stage12_ra_g1_b_window_draft as draft
    import stage12_ra_g1_environment_launch as gate
else:
    from scripts import stage12_ra_g1_b_window_draft as draft
    from scripts import stage12_ra_g1_environment_launch as gate

w = s12_ra_g1_windows
NS = draft.NS


@pytest.mark.parametrize(
    "phase,seconds",
    [
        ("B", 11220),
        ("POST_B", 2820),
        ("TRANSFER", 1020),
        ("REOPEN", 120),
    ],
)
def test_exclusive_stops(phase: str, seconds: int) -> None:
    def check(now: Any, overhead: int=0) -> Any:
        return draft.check_clock(
            draft.descriptor(), now, phase=phase, overhead_ns=overhead
        )

    stop = draft.END_NS - seconds * NS
    assert check(draft.START_NS) > 0
    assert check(stop - 1) == 1
    assert check(stop - 2, 1) == 1
    for now in (draft.START_NS - 1, stop, stop + 1, draft.END_NS):
        with pytest.raises(RuntimeError):
            check(now)
    for overhead in (-1, True, 1):
        with pytest.raises(RuntimeError):
            check(stop - 1, overhead)


def test_no_live_window_and_no_r4_shortcut() -> None:
    with pytest.raises(RuntimeError):
        w.validate_window(
            draft.descriptor(),
            scope=w.SCOPES[0],
            now_epoch_ns=draft.START_NS,
            required_remaining_seconds=draft.REQUIRED,
        )
    with pytest.raises(RuntimeError):
        draft.check_clock(w.simple_descriptor(), draft.START_NS, phase="B")
    with pytest.raises(RuntimeError):
        draft.check_clock(draft.descriptor(), draft.END_NS - 10321 * NS, phase="B")
    assert w.SIMPLE_REP_REMAINING == 10320
    assert w.epoch_ns(w.SIMPLE_WINDOW_END) < draft.START_NS
    assert draft.REQUIRED == gate.DIRECT_REMAINING
    assert draft.OFFSETS[-1] + 15 + 5 == draft.WATCH


def test_nonce_domains_and_consumption() -> None:
    values = ("a" * 64, "b" * 32, "c" * 32)
    draft.check_freshness(*values, spent=set())
    for item in values:
        with pytest.raises(RuntimeError):
            draft.check_freshness(*values, spent={item})
    for trial in (
        values[:2] + (values[1],),
        ("0" * 64, *values[1:]),
        (values[0], "0" * 32, values[2]),
        (None, *values[1:]),
    ):
        with pytest.raises(RuntimeError):
            draft.check_freshness(*trial, spent=set())


def test_complete_projection_only() -> None:
    direct = gate.direct_collection_descriptor(
        fair_service_successor=True, coverage_successor=True
    )
    policy = draft.descriptor()
    row = dict(
        draft=draft.DRAFT,
        state="UNISSUED",
        scope=w.SCOPES[0],
        window=policy,
        window_sha256=w.digest(policy),
        direct_sha256=w.digest(direct),
        source_sha="a" * 40,
        tree="b" * 40,
        inventory="c" * 64,
        accounting="d" * 64,
        support="e" * 64,
        compatibility="f" * 64,
        software="a" * 64,
    )
    projected = draft.projected_gate(row, direct)

    def check(candidate: Any, evidence: Any) -> Any:
        return draft.check_projection(
            candidate, evidence, expected=row, direct=direct, now_ns=draft.START_NS
        )

    assert check(row, projected) > 0
    with pytest.raises(RuntimeError):
        gate.validate_gate(projected, row, {}, now_epoch_ns=draft.START_NS)
    for key in row:
        with pytest.raises(RuntimeError):
            check(row | {key: None}, projected)
    for key in projected:
        with pytest.raises(RuntimeError):
            check(row, projected | {key: "REPLAY"})
