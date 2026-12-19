"""Inactive B-only r5 projections. No registration in any live window parser."""
from __future__ import annotations

from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_windows as _windows

from typing import Any
from collections.abc import Callable

windows = _windows

NS = 10**9
VERSION = "REP_COVERAGE_DIRECT_B_ONLY_OPERATING_WINDOW_r5_DRAFT"
DRAFT = "B05-20261221-TjRwGEZS"
START = "2026-12-21T06:00:00.000000Z"
END = "2026-12-22T02:00:00.000000Z"
START_NS, END_NS = map(windows.epoch_ns, (START, END))
WATCH = 8400
FOLLOW_ON = 1800 + 900 + 120
REQUIRED = WATCH + FOLLOW_ON
STOP_NS = END_NS - REQUIRED * NS
OFFSETS = (*range(0, 7801, 600), 8260, 8380)
need = windows.need


def descriptor() -> dict[str, Any]:
    """Only B and its own direct export. Q2 remains historical."""
    return dict(
        windows.simple_descriptor(),
        version=VERSION,
        draft_id=DRAFT,
        state="UNISSUED",
        valid_from=START,
        valid_until=END,
        initial_remaining_seconds=REQUIRED,
        representative_remaining_seconds=REQUIRED,
        complete_admission_reserve_seconds=REQUIRED,
        final_collection_remaining_seconds=FOLLOW_ON,
        post_export_transfer_seconds=900,
        collection_purpose="DEPENDENT_POST_B_DIRECT_ONLY",
        exclusive_submission_stop_epoch_ns=STOP_NS,
        watch_origin="ORIGINAL_B_SUBMISSION_ENTRY_NOT_RESET",
        query_offsets_seconds=list(OFFSETS),
        maximum_query_seconds=15,
        finalization_seconds=5,
        maximum_query_process_units=64,
    )


def check_clock(policy: dict[str, Any], now_ns: int, *, phase: str, overhead_ns: int=0) -> Any:
    """Injected clock for preparation only. A successful check grants nothing."""
    need(windows.canonical(policy) == windows.canonical(descriptor()))
    need(type(now_ns) is int and type(overhead_ns) is int and overhead_ns >= 0)
    reserves: dict[str, Any] = {"B": REQUIRED, "POST_B": FOLLOW_ON, "TRANSFER": 1020, "REOPEN": 120}
    need(phase in reserves)
    stop = END_NS - reserves[phase] * NS - overhead_ns
    need(START_NS <= now_ns < stop, "RA_G1_DEADLINE")
    return stop - now_ns


def check_freshness(window: Any, submission: Any, recovery: Any, *, spent: Any) -> None:
    """Check a proposed tuple against an explicit ledger, never mint a nonce."""
    need(type(spent) is set)
    need(
        windows.is_hash(window)
        and windows.is_hash(submission, 32)
        and windows.is_hash(recovery, 32)
    )
    need(submission != recovery and spent.isdisjoint((window, submission, recovery)))


def projected_gate(selection: dict[str, Any], direct: Any) -> dict[str, Any]:
    """Bind the unissued selection and immutable direct policy by value."""
    need(selection["draft"] == DRAFT and selection["state"] == "UNISSUED")
    need(selection["scope"] == windows.SCOPES[0])
    need(selection["window"] == descriptor())
    need(selection["window_sha256"] == windows.digest(descriptor()))
    need(selection["direct_sha256"] == windows.digest(direct))
    need(
        direct["scope"] == windows.SCOPES[0]
        and direct["required_remaining_seconds"]
        == direct["complete_remaining_seconds"]
        == REQUIRED
        and direct["budget"]["complete_admission_reserve_seconds"] == REQUIRED
        and direct["budget"]["post_export_transfer_seconds"] == 900
        and direct["workload_AP_and_administrative_coverage_separate"] is True
    )
    need(
        windows.is_hash(selection["source_sha"], 40)
        and windows.is_hash(selection["tree"], 40)
    )
    for key in ("inventory", "accounting", "support", "compatibility", "software"):
        need(windows.is_hash(selection[key]))
    return dict(
        version=VERSION,
        draft=DRAFT,
        state="UNISSUED",
        selection_sha256=windows.digest(selection),
        source_sha=selection["source_sha"],
        tree=selection["tree"],
        policy_sha256=windows.digest(direct),
        window_sha256=selection["window_sha256"],
        valid_from=START,
        valid_until=END,
        required_remaining_seconds=REQUIRED,
        qualification_bundle_sha256=windows.Q2_BUNDLE,
        qualification_review_sha256=windows.Q2_REVIEW,
        owner_authority=None,
        grant_nonce=None,
        release=None,
    )


def check_projection(selection: dict[str, Any], gate: dict[str, Any], *, expected: Any, direct: Any, now_ns: int, overhead_ns: int=0) -> Any:
    need(windows.canonical(selection) == windows.canonical(expected))
    need(windows.canonical(gate) == windows.canonical(projected_gate(expected, direct)))
    return check_clock(selection["window"], now_ns, phase="B", overhead_ns=overhead_ns)


def observation_bounds(schedule: Any, slot_bounds: Callable[..., Any], *, previous_ns: int, index: int) -> tuple[Any, Any]:
    """Latest inclusive query entry preserving the complete finalization reserve."""
    need(type(index) is int and 0 <= index < len(OFFSETS))
    origin = schedule["entry_mono_ns"]
    check_clock(descriptor(), schedule["entry_epoch_ns"], phase="B")
    need(schedule["deadline_mono_ns"] == origin + WATCH * NS)
    early, exclusive = slot_bounds(schedule, index)
    need(early == origin + OFFSETS[index] * NS)
    if index:
        need(
            type(previous_ns) is int and previous_ns >= origin + OFFSETS[index - 1] * NS
        )
        early = max(early, previous_ns + 120 * NS)
    else:
        need(previous_ns is None)
    # Reserve the remaining starts too. A delayed penultimate read propagates.
    last = origin + (WATCH - 15 - 5 - 120 * (15 - index)) * NS
    latest = min(exclusive - 1, last)
    need(early <= latest, "B_FINALIZATION_RESERVE")
    return early, latest
