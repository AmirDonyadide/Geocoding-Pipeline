"""Deterministic timing races on invented requests with the real storage writer."""

from pathlib import Path
from typing import Any

import pytest

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_sampling_contract as ap,
    s12_public_scheduler as scheduler,
    s12_retrieval_contract as contract,
)
from test_stage12_public_operations_v2 import H, offline as offline
from test_stage12_public_scheduler import controller, start_slot


def queued_pair(tmp_path: Path) -> tuple[Any, Any]:
    ctl, rows = controller(tmp_path, rate=60)
    ctl.journal.enable_accounting()
    slot = start_slot(ctl, rows[0])
    ctl.clock.wait_until(ctl.next_start_ns)
    ctl.queue(scheduler.Pending(rows[1], b"/invented", 1, ctl.clock.now_ns()))
    return ctl, slot


@pytest.mark.parametrize("tamper", [False, True])
def test_prediction_expires_and_next_start_requires_fresh_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tamper: bool
) -> None:
    ctl, slot = queued_pair(tmp_path)
    try:
        # Select only the scheduler branch in this fake-clock fixture.
        # The benchmark integration test exercises the complete AP contract.
        monkeypatch.setattr(ctl.contract, "PROFILE", ap.PROFILE)
        ctl.recent.append((1, False, 50))
        ctl._scan_ns = 40_000_000
        calls = []
        verify = ctl.journal.verify_storage

        def scan() -> int:
            calls.append(ctl.clock.now_ns())
            return int(verify())

        monkeypatch.setattr(ctl.journal, "verify_storage", scan)
        pending = list(ctl.pending)
        due = ctl.next_start_ns, ctl.next_emit_ns
        assert ctl.admit(lambda _: pytest.fail("premature start")) is None
        assert ctl.pending == pending and ctl.charged["DATA"] == 1
        assert due == (ctl.next_start_ns, ctl.next_emit_ns)
        assert not calls and not ctl.begin_in_progress
        ctl.clock.wait_until(slot.started_ns + 51_000_000)
        if tamper:
            (ctl.writer.root / "unaccounted").write_bytes(b"unexpected")
            with pytest.raises(
                contract.Stage12Error, match="STORAGE_ACCOUNTING_MISMATCH"
            ):
                ctl.admit(lambda _: pytest.fail("unverified start"))
            assert ctl.writer.failed.is_set()
            assert ctl.pending == pending and ctl.charged["DATA"] == 1
        else:
            assert ctl.admit(lambda _: H) is not None
            assert not ctl.pending and ctl.charged["DATA"] == 2
        assert len(calls) == 1
    finally:
        ctl.writer.abort()


@pytest.mark.parametrize("arrival", ["readiness", "during_scan"])
def test_completion_during_admission_keeps_work_pending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, arrival: str
) -> None:
    ctl, slot = queued_pair(tmp_path)
    try:
        monkeypatch.setattr(ctl.contract, "PROFILE", ap.PROFILE)
        verify = ctl.journal.verify_storage
        scans = []

        def observe() -> int:
            if arrival == "readiness":
                with ctl.safety:
                    slot.ticket = 1
            return 2**42

        def scan() -> int:
            scans.append(1)
            with ctl.safety:
                slot.ticket = 1
            return int(verify())

        ctl.free_bytes = observe
        monkeypatch.setattr(ctl.journal, "verify_storage", scan)
        assert ctl.admit(lambda _: pytest.fail("ticket overtaken")) is None
        assert len(scans) == int(arrival == "during_scan")
        assert len(ctl.pending) == 1 and ctl.charged["DATA"] == 1
        assert not ctl.begin_in_progress
    finally:
        ctl.writer.abort()


def test_prediction_caps_only_the_admission_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctl, slot = queued_pair(tmp_path)
    try:
        monkeypatch.setattr(ctl.contract, "PROFILE", ap.PROFILE)
        ctl.recent.append((1, False, 50))
        ctl._scan_ns = 2_000_000
        ctl.clock.wait_until(50_000_000)
        ctl.last_sample_ns = ctl.clock.now_ns()
        due = slot.started_ns + 51_000_000
        ordinary = ctl.next_wakeup_ns(ctl.next_start_ns)
        assert ordinary > due
        assert ctl.admit(lambda _: pytest.fail("premature start")) is None
        assert ctl.admission_wakeup_ns(ctl.next_start_ns) == due
        assert ctl.admission_wakeup_ns(due - 1) == due - 1
        assert ctl.next_wakeup_ns(ctl.next_start_ns) == ordinary
        # Even if the worker has not signalled, an overdue prediction must
        # neither add another guard interval nor spin after a new admission.
        ctl.clock.wait_until(due + 1)
        assert ctl.admission_wakeup_ns(ctl.next_start_ns) <= ctl.clock.now_ns()
        assert ctl.admit(lambda _: H) is not None
        assert ctl.admission_wakeup_ns(ctl.next_start_ns) > ctl.clock.now_ns()
    finally:
        ctl.writer.abort()


def test_hint_needs_an_active_data_slot_and_usable_timing(tmp_path: Path) -> None:
    ctl, slot = queued_pair(tmp_path)
    try:
        ctl._scan_ns = 10_000_000
        due = ctl._predicted_completion_ns
        assert not due(41_000_000)
        ctl.recent.append((1, True, 50))
        assert not due(41_000_000)
        ctl.recent.append((2, False, 50))
        assert not due(40_999_999)
        assert due(41_000_000) == 51_000_000
        assert not due(51_000_000)
        slot.started_ns = None
        assert not due(41_000_000)
        slot.started_ns = 0
        # The public profile ignores this hint even at the same clock reading.
        ctl.clock.wait_until(41_000_000)
        assert ctl.admit(lambda _: H) is not None
    finally:
        ctl.writer.abort()
