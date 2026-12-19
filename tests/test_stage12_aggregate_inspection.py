"""The offline successor uses whole-role guards instead of incidental microlimits."""

import os
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import stage12_ra_g1_batch_post as post
import stage12_ra_g1_terminal_collect as tc
import stage12_ra_g1_direct_recovery as direct
from stage12_ra_g1_terminal_parent import PRACTICAL
from test_stage12_direct_recovery import case, exported, recover


def test_short_reads_complete_beyond_legacy_call_limit(tmp_path: Path) -> None:
    original = tmp_path / "original"
    original.write_bytes(b"a" * 131_073)
    fd = os.open(original, os.O_RDONLY)
    try:
        # A regular short-returning stream keeps making progress and stays tiny.
        with post.inspection_reads(
            dict(read_bytes=0, read_calls=0), lambda: None, aggregate=True
        ) as counts:
            for _ in range(131_073):
                assert os.read(fd, 1) == b"a"
            assert os.read(fd, 1) == b""
        assert counts == dict(read_calls=131_074, returned_bytes=131_073)
    finally:
        os.close(fd)


def test_aggregate_inspection_keeps_bytes_operations_and_cancellation(
    tmp_path: Path,
) -> None:
    fd = os.open(tmp_path, os.O_RDONLY)
    try:
        with post.inspection_reads(
            dict(read_bytes=4 * 2**30, read_calls=0), lambda: None, aggregate=True
        ):
            with pytest.raises(ValueError, match="READ_BUDGET"):
                os.read(fd, 1)
        with post.inspection_reads(
            dict(read_bytes=0, read_calls=post.INSPECTION_READS),
            lambda: None,
            aggregate=True,
        ):
            with pytest.raises(ValueError, match="READ_BUDGET"):
                os.read(fd, 1)

        def interrupted() -> None:
            raise InterruptedError("TEST_ONLY")

        with post.inspection_reads(
            dict(read_bytes=0, read_calls=0), interrupted, aggregate=True
        ):
            with pytest.raises(InterruptedError):
                os.read(fd, 1)
    finally:
        os.close(fd)


def test_role_allows_slow_progress_until_existing_role_or_absolute_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tick = [1_000_000_000]
    monkeypatch.setattr(time, "monotonic_ns", lambda: tick[0])
    monkeypatch.setattr(time, "time_ns", lambda: tick[0])
    selected = SimpleNamespace(limits=dict(PRACTICAL), end_epoch=2000 * 10**9)
    old = direct.Role(selected, tick[0], selected.end_epoch, review=True)
    current = direct.Role(
        selected, tick[0], selected.end_epoch, review=True, aggregate=True
    )
    tick[0] += 121 * 10**9
    current.check()
    with pytest.raises(tc.Stop, match="DEADLINE"):
        old.check()
    tick[0] = current.end
    with pytest.raises(tc.Stop, match="DEADLINE"):
        current.check()
    tick[0] = 10**9
    current = direct.Role(
        selected, tick[0], tick[0] + 30 * 10**9, review=True, aggregate=True
    )
    tick[0] += 30 * 10**9
    with pytest.raises(tc.Stop, match="DEADLINE"):
        current.check()


def test_role_operation_budget_stops_even_with_no_read_call_limit() -> None:
    selected = SimpleNamespace(
        limits=dict(PRACTICAL), end_epoch=time.time_ns() + 10**12
    )
    role = direct.Role(
        selected, time.monotonic_ns(), selected.end_epoch, review=True, aggregate=True
    )
    role.budget.counts["operations"] = selected.limits["operations"]
    with pytest.raises(tc.Stop, match="OPERATIONS"):
        role.check()


def test_real_archive_reopens_in_aggregate_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, plan = case(tmp_path)
    code, _, err = exported(root, plan)
    assert code == 0, err
    proof = recover(root, plan, monkeypatch)
    reopened = direct.reopen_recovery(
        plan,
        proof,
        root / "local",
        root / "aggregate_review",
        offline=True,
        test_root=root,
        aggregate=True,
    )
    assert reopened["version"] == direct.REOPEN_AGGREGATE_VERSION
    assert reopened["complete_mirror_rehashed"]
    assert reopened["summary"] == proof["archive_open"]["summary"]
    assert (
        reopened["deadline_mono_ns"] - reopened["entry_mono_ns"]
        == plan["selection_template"]["limits"]["seconds"] * 10**9
    )
    review = dict(
        version=direct.REVIEW_VERSION,
        status="PASS",
        independent_review=True,
        reviewer_role="INDEPENDENT_REVIEWER",
        actual_reopened=True,
        reopen=reopened,
        result_sha256=direct.digest(tc.canonical(proof)),
        **{
            key: proof[key]
            for key in (
                "plan_sha256",
                "software_source_sha",
                "software_inventory_sha256",
                "recovery_consumer_inventory_sha256",
            )
        },
    )
    kwargs = dict(
        review=review,
        expected_plan_sha256=proof["plan_sha256"],
        expected_software_source_sha=proof["software_source_sha"],
        expected_software_inventory_sha256=proof["software_inventory_sha256"],
        expected_review_sha256=direct.digest(tc.canonical(review)),
    )
    assert (
        direct.validate_recovery_proof(proof, allow_test_only=True, **kwargs) is proof
    )
    with pytest.raises(RuntimeError):
        direct.validate_recovery_proof(proof, **kwargs)
    reopened["counters"]["operations"] = (
        plan["selection_template"]["limits"]["operations"] + 1
    )
    kwargs["expected_review_sha256"] = direct.digest(tc.canonical(review))
    with pytest.raises(RuntimeError, match="DIRECT_REVIEW"):
        direct.validate_recovery_proof(proof, allow_test_only=True, **kwargs)


def test_aggregate_profile_cannot_open_native_or_protected_inputs(
    tmp_path: Path,
) -> None:
    with pytest.raises(RuntimeError, match="DIRECT_UNISSUED"):
        direct.reopen_recovery(
            {}, {}, tmp_path / "missing", tmp_path / "output", aggregate=True
        )
    assert not (tmp_path / "output").exists()


def test_offline_b_admission_accepts_slow_review_under_governing_phase_limits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stage12_ra_g1_batch as batch_module
    from test_stage12_ra_g1_batch import timetable, point, T, BOOT

    times = timetable()
    shift = False
    for key, stamp in times.items():
        if key == "factual_publish":
            shift = True
        if shift:
            stamp["ns"] += 111 * batch_module.S
            stamp["uptime"] += 11100
            stamp["utc"] = [n + 111 * batch_module.S for n in stamp["utc"]]
    batch = object.__new__(batch_module.Batch)
    batch.root = tmp_path
    batch.p = dict(boot=BOOT)
    batch.window = batch_module.Window(T, T + 20000 * batch_module.S, 73)
    monkeypatch.setattr(
        batch, "active", lambda when, reserve=0: batch.window.check(when, reserve)
    )
    monkeypatch.setattr(batch, "receipt", lambda: (1, T))
    receipt = dict(joined_at=point(50))
    batch_module.record(tmp_path / "receipt", receipt)
    original = dict(job=1, receipt=batch_module.digest(receipt), times=times)
    batch_module.record(tmp_path / "collector", original)
    with pytest.raises(ValueError, match="PUBLICATION"):
        batch_module.native(batch, times, T)
    assert batch.admitted() == original
    # Aggregate admission still enforces the original 480-second review phase.
    times["bind"]["ns"] += 400 * batch_module.S
    with pytest.raises(ValueError):
        batch_module.native(batch, times, T, aggregate=True)
