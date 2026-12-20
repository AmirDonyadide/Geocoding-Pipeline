"""Exercise the two real offline paths and the boundaries of the diagnostic."""

from __future__ import annotations

from pathlib import Path
import shutil
import socket
import sys
from typing import Any

import pytest

import stage12b_rate_benchmark as benchmark
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_audit as audit,
    s12_b2_recovery as recovery,
    s12_retrieval_contract as retrieval,
    s12_storage as storage,
    s12_transport as transport,
)
from stage12_b2_synthetic import World, offline  # noqa: F401


@pytest.mark.parametrize(
    "public,rate,slots,features",
    [(True, 60, 4, 0), (False, 40, 2, 0), (False, 60, 4, 5)],
)
def test_measured_paths(public: bool, rate: int, slots: int, features: int) -> None:
    original = audit.reopen
    result = benchmark.measure(rate, slots, 10, 6, features, public=public)
    assert audit.reopen is original
    assert 0 < result["write_rps"] <= rate
    assert result["min_gap_ns"] >= result["required_gap_ns"]
    assert 0 < result["wall_rps"] <= result["durable_rps"]
    timed = result["timings"]
    assert timed["admitted"]["calls"] == 6
    assert timed["public_manifest"]["calls"] == (6 if public else 0)
    assert (
        timed["b2_begin"]["calls"]
        == timed["b2_finish"]["calls"]
        == (0 if public else 6)
    )
    assert (
        timed["public_begin"]["calls"]
        == timed["public_finish"]["calls"]
        == (6 if public else 0)
    )
    if not public:
        assert result["scope"] == "OFFLINE_SYNTHETIC_12B_ONLY"
        assert result["segment_bytes"] > result["segment_files"] > 0
        assert result["through_verified_copy_ms"] >= result["wall_ms"]
        assert 0 < result["through_verified_copy_rps"] <= result["wall_rps"]
        assert result["peak_through_copy_mib"] >= result["process_peak_mib"]
        assert result["verified_copy_ms"] == pytest.approx(
            sum(
                result[metric]
                for metric in (
                    "source_inventory_ms",
                    "local_copy_ms",
                    "destination_inventory_ms",
                )
            ),
            abs=0.021,
        )
        assert result["sampling_complete"]
        assert result["response_bytes"] == len(benchmark.payload(features))
        assert result["writer_max_ms"] >= result["writer_p95_ms"] >= 0
        assert timed["catalog_lookup"]["calls"] >= 6
        assert timed["b2_receipt_reopen"]["calls"] >= 6
        assert timed["sealed_reopen"]["calls"] == 1
        assert timed["response_validation"]["ms"] > 0
        assert timed["writer_release"]["ms"] > 0


@pytest.mark.parametrize(
    "args",
    [
        (61, 2, 0, 30, 0),
        (20, 1, 0, 30, 0),
        (60, 4, 501, 30, 0),
        (60, 2, 0, 1201, 0),
        (60, 2, 0, 3, 0),
        (60, 2, 0, 4, True),
        (60, 2, 0, 4, 6),
    ],
)
def test_invalid_profile(args: tuple[int, int, int, int, int]) -> None:
    with pytest.raises(ValueError):
        benchmark.measure(*args)


@pytest.mark.parametrize(
    "args",
    [
        ["--live"],
        ["--endpoint", "invalid"],
        ["--input", "invalid"],
        ["--public-control", "--count", "121"],
        ["--public-control", "--features", "2"],
        ["--public-control", "--sampled"],
        ["--page-entries", "64"],
        ["--sampled", "--page-entries", "513"],
        ["--segment-window"],
        ["--segment-window", "--sampled", "--page-entries", "512", "--count", "120"],
        ["--segment-window", "--sampled", "--page-entries", "64", "--count", "1200"],
        ["--count", "1201"],
        ["--delay-ms", "-1"],
    ],
)
def test_cli_rejects_external_or_unbounded_work(
    monkeypatch: pytest.MonkeyPatch, args: list[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["benchmark", *args])
    with pytest.raises(SystemExit) as caught:
        benchmark.main()
    assert caught.value.code == 2


def test_full_size_plan_validates_without_dispatch(tmp_path: Path) -> None:
    from safe_geocoding_pipeline.preprocessing.stages import s12_b2_operations as b2

    world = World(tmp_path, count=1200)
    try:
        profile, plan, start, _, admission, rows = world.inputs(benchmark=(60, 4))
        world.catalog.verify()
        b2.verify_authorities(profile, plan, start, world.gate)
        b2.verify_work_manifest(lambda: iter(rows), plan)
        slot = world.gate.validate_workload(
            world.catalog,
            profile,
            plan,
            lambda: iter(rows),
            admission,
            tmp_path / "selection.sqlite",
        )
        assert len({row["query_semantic_id"] for row in rows}) == len(rows) == 1200
        assert slot["max_attempts"] == plan["budgets"]["data_attempts"] == 6000
        assert not (tmp_path / "segment").exists()
    finally:
        world.catalog.close()


def test_segment_window_is_exact_and_preserves_sampling_and_reserve(
    tmp_path: Path,
) -> None:
    from test_stage12_b2_sampling_composition import ap_inputs
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_b2_sampling_contract as ap,
    )

    world = World(tmp_path, count=1200)
    try:
        with pytest.raises(ValueError):
            ap_inputs(world, page_entries=512, segment_window=True)
        profile, plan, start, _, _, rows = ap_inputs(
            world, benchmark=(60, 4), page_entries=512, segment_window=True
        )
        ap.verify_authorities(profile, plan, start, world.gate)
        ap.verify_work_manifest(lambda: iter(rows), plan)
        assert plan["shutdown_reserve_ms"] == 80000
        assert plan["budgets"]["active_duration_ms"] == 1200000
        assert plan["budgets"]["data_attempts"] == 6000
        assert plan["sampling_budget"]["maximum_observations"] == 24002
        assert (
            plan["history_limits"]["maximum_entries"] >= plan["budgets"]["event_count"]
        )
        assert not (tmp_path / "segment").exists()
    finally:
        world.catalog.close()


def test_sampling_profile_keeps_physical_reconciliation() -> None:
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_b2_sampling_contract as ap,
    )

    result = benchmark.measure(60, 4, 50, 4, sampled=True, page_entries=64)
    assert result["page_entries"] == 64
    assert result["active_budget_ms"] == 100000
    assert result["shutdown_reserve_ms"] == 80000
    assert result["timings"]["fresh_history"]["calls"] > 0
    assert result["timings"]["attempt_pages_chain"]["calls"] > 0
    assert result["timings"]["attempt_pages_segment"]["calls"] > 0
    assert result["profile"] == ap.PROFILE
    assert result["sampling_complete"]
    timed = result["timings"]
    assert timed["scan_admitted"]["calls"] == 4
    thirds = [timed[f"admission_scan_third_{i}"] for i in range(1, 4)]
    assert [entry["calls"] for entry in thirds] == [1, 1, 2]
    assert sum(entry["ms"] for entry in thirds) == pytest.approx(
        timed["scan_admitted"]["ms"], abs=0.0021
    )
    assert timed["storage_reconcile"]["calls"] == sum(
        timed[key]["calls"]
        for key in ("scan_admitted", "scan_ticket_waiting", "scan_other_return")
    )
    assert result["timings"]["sealed_reopen"]["calls"] == 1


def test_no_dispatch_or_incomplete_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    def failed(*args: Any, **kwargs: Any) -> Any:
        with pytest.raises(RuntimeError, match="BENCHMARK_TRANSPORT_FORBIDDEN"):
            getattr(transport, "send")()
        with pytest.raises(AssertionError, match="forbidden"):
            socket.getaddrinfo("offline.invalid", 443)
        with pytest.raises(AssertionError, match="forbidden"):
            transport.Secret.runtime()
        return {"disposition": "INCOMPLETE"}, None

    monkeypatch.setattr(World, "run", failed)
    with pytest.raises(RuntimeError, match="Incomplete synthetic segment"):
        benchmark.measure(60, 4, 0, 4)


@pytest.mark.parametrize("broken", [True, False])
def test_stop_preserves_failure_without_claiming_a_rate(
    monkeypatch: pytest.MonkeyPatch, broken: bool
) -> None:
    failure = retrieval.Stage12Error("B2_CAMPAIGN_INCOMPLETE")

    def fail(*args: Any, **kwargs: Any) -> None:
        raise failure

    def records(*args: Any) -> Any:
        if broken:
            raise OSError("no event chain")
        return iter([{"kind": "STOP", "body": {"why": "TIME"}}])

    monkeypatch.setattr(World, "run", fail)
    monkeypatch.setattr(recovery, "events", records)
    with pytest.raises(retrieval.Stage12Error) as caught:
        benchmark.measure(60, 4, 0, 4)
    assert caught.value is failure
    notes = getattr(failure, "__notes__")
    assert "0/4" in notes[0] and "No verified rate" in notes[0]
    assert notes[1] == "Synthetic completion flags unavailable."
    assert ("Could not verify" if broken else "TIME") in notes[2]


def test_incomplete_measurement_reports_only_boolean_flags(tmp_path: Path) -> None:
    error = retrieval.Stage12Error("B2_CAMPAIGN_INCOMPLETE")
    path = tmp_path / "measurement_report.json"
    storage.write(
        path,
        retrieval.canonical(
            dict(
                resource_sampling_complete=False,
                receipts_complete=True,
                report_complete=False,
                other="unexpected fields must stay out of the diagnostic",
            )
        ),
    )
    benchmark._note_incomplete_measurement(error, tmp_path)
    assert getattr(error, "__notes__") == [
        "Synthetic flags: resource_sampling_complete=False, receipts_complete=True, report_complete=False"
    ]
    path.write_bytes(b"damaged")
    benchmark._note_incomplete_measurement(error, tmp_path)
    assert getattr(error, "__notes__")[-1] == "Synthetic completion flags unavailable."


def test_failed_copy_is_not_a_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    segment = tmp_path / "segment"
    segment.mkdir()
    (segment / "file").write_bytes(b"abc")

    def corrupt(src: Path, dst: Path) -> Path:
        dst.mkdir()
        (dst / "file").write_bytes(b"cba")
        return dst

    monkeypatch.setattr(shutil, "copytree", corrupt)
    with pytest.raises(RuntimeError, match="copy mismatch"):
        benchmark.copy_check(segment)


def test_inventory_checks_membership_and_content(tmp_path: Path) -> None:
    directory = tmp_path / "empty"
    directory.mkdir()
    file = tmp_path / "a\nb"
    file.write_bytes(b"xyz")
    reference = benchmark.inventory(tmp_path)
    assert reference[:2] == (1, 3)
    directory.rmdir()
    assert benchmark.inventory(tmp_path) != reference
    directory.mkdir()
    file.rename(tmp_path / "other")
    assert benchmark.inventory(tmp_path) != reference
    (tmp_path / "other").rename(file)
    assert benchmark.inventory(tmp_path) == reference
    (tmp_path / "link").symlink_to(file)
    with pytest.raises(RuntimeError, match="link"):
        benchmark.inventory(tmp_path)


def test_profile_requires_synthetic_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = World(tmp_path, count=4)
    try:
        monkeypatch.setattr(world, "gate", object())
        with pytest.raises(ValueError, match="synthetic benchmark"):
            world.inputs(benchmark=(60, 4))
    finally:
        world.catalog.close()
