"""Bounded invented 12A profiling; no protected inputs, native jobs or timing gate."""

from __future__ import annotations
from typing import Any
import json
from pathlib import Path
import sqlite3
import time
import threading

import pytest

import os
from test_stage09_reference_evaluator import reference_view as reference_view
from test_stage10_context_pipeline import synthetic_inputs as synthetic_inputs
from test_stage12_b2_lineage import project
from test_stage12a_context_repair import build_invented_catalog
from test_stage12a_operating_successor import successor
from safe_geocoding_pipeline.preprocessing.stages import (
    s10_query_contexts as contexts,
    s12_b2_catalog as catalog,
    s12_retrieval_contract as c,
    s12_storage as io,
    s12a_local_preparation as local,
    s12a_profiling as profile,
)


def control(tmp_path: Path) -> dict[str, Any]:
    config = successor(tmp_path)
    parent = Path(config["authorization_record_path"]).parent
    return {
        "schema_version": profile.VERSION,
        "operation": profile.OPERATION,
        "build_configuration": config,
        "limits": dict(profile.LIMITS),
        "decision_record_path": str(parent / "PROFILE_DECISION.record"),
        "decision_record_sha256": "a" * 64,
        "profile_record_path": str(parent / "profile.jsonl"),
    }


def recorder(tmp_path: Path, *, clock: Any=time.monotonic, started: Any=None, **limits: Any) -> Any:
    tmp_path.chmod(0o700)
    # TEST_ONLY smaller bounds; native pure validator accepts only exact LIMITS.
    return profile.Recorder(
        tmp_path / "profile.jsonl",
        started=clock() if started is None else started,
        clock=clock,
        limits={**profile.LIMITS, **limits},
    )


def records(r: Any) -> list[Any]:
    return [json.loads(raw) for raw in r.path.read_bytes().splitlines()]


def test_exact_profile_control_is_pure_and_does_not_change_build_policy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    value = control(tmp_path)
    monkeypatch.setattr(os, "open", lambda *a, **k: pytest.fail("no I/O"))
    assert profile.validate_profile_config(value) is value
    assert value["build_configuration"]["resources"]["max_duration_seconds"] == 43200
    assert (
        local.selected_operating_policy(value["build_configuration"])[
            "scheduler_seconds"
        ]
        == 44100
    )


@pytest.mark.parametrize(
    "change",
    [
        {"operation": "BUILD_VALIDATE_REOPEN"},
        {"operation": "CALIBRATION"},
        {"schema_version": "UNKNOWN"},
        {"extra": True},
        {"limits": {**profile.LIMITS, "max_contexts": 257}},
        {"limits": {**profile.LIMITS, "application_seconds": True}},
        {"profile_record_path": "/tmp/profile.jsonl"},
        {"decision_record_path": "/tmp/PROFILE_DECISION.record"},
    ],
)
def test_mixed_unknown_and_uncontrolled_profile_controls_fail(
    tmp_path: Path,
    change: dict[str, Any],
) -> None:
    value = {**control(tmp_path), **change}
    with pytest.raises(c.Stage12Error):
        profile.validate_profile_config(value)


def test_nested_wall_recursion_first_inflight_and_no_callback_writes(tmp_path: Path) -> None:
    now = [100.0]
    r = recorder(tmp_path, clock=lambda: now[0])
    try:
        with io.cooperative_io(lambda: pytest.fail("diagnostic recursion")):
            with r.span("GUARD"):
                now[0] += 2
                with r.span("GUARD"):
                    with r.span("TREE_SCAN"):
                        first = records(r)[-1]
                        assert first["active"][-1]["category"] == "TREE_SCAN"
                        assert first["metrics"]["TREE_SCAN"]["entered"] == 1
                        assert first["metrics"]["TREE_SCAN"]["returned"] == 0
                        now[0] += 3
                now[0] += 1
        assert r.guard_max_depth == 2
        assert r.metrics["TREE_SCAN"]["inclusive_ns"] == 3_000_000_000
        assert r.metrics["GUARD"]["inclusive_ns"] == 9_000_000_000
        assert r.metrics["GUARD"]["exclusive_ns"] == 3_000_000_000
        assert r.metrics["GUARD"]["failed"] == 0
    finally:
        r.close()
    assert r.path.stat().st_mode & 0o777 == 0o600


def test_original_application_origin_and_context_deadline_are_independent(tmp_path: Path) -> None:
    now = [200.0]
    r = recorder(
        tmp_path,
        started=100.0,
        clock=lambda: now[0],
        application_seconds=120,
        context_seconds=10,
    )
    try:
        r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
        now[0] = 211.0
        with pytest.raises(profile.ProfileStop, match="CONTEXT_DEADLINE"):
            r.check()
        assert r.started == 100.0 and r.context_started == 200.0
    finally:
        r.close()
    assert records(r)[-1]["elapsed_ns"] == 111_000_000_000


def test_operation_and_snapshot_limits_are_finite(tmp_path: Path) -> None:
    r = recorder(tmp_path, max_operations=2, max_snapshot_records=8)
    try:
        r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
        for _ in range(2):
            with r.span("COUNTRY"):
                pass
        with pytest.raises(profile.ProfileStop, match="OPERATION_CAP"):
            with r.span("COUNTRY"):
                pytest.fail("no extra operation")
        for _ in range(20):
            r.snapshot()
        assert r.records == 8 and r.operations == 2
        assert r.bytes <= profile.LIMITS["max_snapshot_bytes"]
    finally:
        r.close()


def test_independent_monitor_persists_inflight_before_termination_request(tmp_path: Path) -> None:
    now = [100.0]
    terminated = threading.Event()
    tmp_path.chmod(0o700)
    r = profile.Recorder(
        tmp_path / "profile.jsonl",
        started=100.0,
        clock=lambda: now[0],
        terminate=terminated.set,
        limits={**profile.LIMITS, "context_seconds": 2, "stop_grace_seconds": 0},
    )
    try:
        r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
        r.start()
        with r.span("TREE_SCAN"):
            now[0] += 3
            assert terminated.wait(3)
            saved = records(r)[-1]
            assert saved["stop_reason"] == "CONTEXT_DEADLINE"
            assert saved["active"][-1]["category"] == "TREE_SCAN"
            assert saved["active"][-1]["elapsed_ns"] == 3_000_000_000
            assert saved["metrics"]["TREE_SCAN"]["returned"] == 0
    finally:
        r.close()


def test_scan_measurement_reports_consecutive_slow_scans_without_rescheduling(tmp_path: Path) -> None:
    now = [100.0]
    r = recorder(tmp_path, clock=lambda: now[0])
    try:
        r.scan_begin()
        now[0] += 12
        r.scan_end()
        now[0] += 0.5
        r.scan_begin()
        assert r.scan_batches == 2 and r.consecutive_scans == 1
        r.scan_end()
        root = tmp_path / "tree"
        root.mkdir(mode=0o700)
        (root / "unit").write_bytes(b"invented")
        (root / "unit").chmod(0o600)
        assert local._tree_bytes(root, profiling=r) == local._tree_bytes(root) == 8
        assert r.tree_entries == 1
    finally:
        r.close()


def test_real_projection_wrappers_preserve_all_invented_contexts_and_channels(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = project(synthetic_inputs, tmp_path)
    r = recorder(tmp_path)
    try:
        expected = [{**row, "channels": list(row["channels"])} for row in p.rows()]
        # TEST_ONLY fresh access reproduces a cold constructor, rather than the
        # baseline comparison's already warmed existing bounded upstream cache.
        p.access = contexts.ReferenceAccess(p.db)
        r.bind_projection(p)
        observed = []
        with pytest.raises(profile.ProfileStop, match="UNEXPECTED_COMPLETION"):
            for row in p.rows():
                assert r.stack[-1][0] == "CONTEXT_CONSUME"
                observed.append({**row, "channels": list(row["channels"])})
                assert r.stack[-1][0] == "CONTEXT_CONSUME"
        assert observed == expected
        assert r.contexts_drained == 4
        assert r.metrics["COUNTRY_SQL"]["entered"] > 0
        assert r.metrics["CAPABILITY_SQL"]["entered"] > 0
        assert r.metrics["EVIDENCE_SQL"]["entered"] > 0
        assert r.metrics["WITNESS_ACCESS"]["entered"] > 0
        assert r.metrics["WITNESS_SQL"]["entered"] > 0
        assert "invented" not in r.path.read_text().lower()
    finally:
        p.close()
        r.close()


def test_real_catalog_prefix_drains_channels_before_context_cap(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = project(synthetic_inputs, tmp_path)
    r = recorder(tmp_path, max_contexts=2)
    try:
        r.bind_projection(p)
        original = getattr(catalog.Catalog.build, "__func__")

        def measured(cls: Any, *args: Any, **kwargs: Any) -> Any:
            return original(cls, *args, profiling=r, **kwargs)

        # The same real helper builds full semantic identities before contexts.
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(catalog.Catalog, "build", classmethod(measured))
            with pytest.raises(profile.ProfileStop, match="CONTEXT_CAP"):
                build_invented_catalog(p, tmp_path / "prefix.sqlite")
        assert r.contexts_drained == 2
        assert r.metrics["CONTEXT_VALIDATE"]["returned"] == 2
        assert r.metrics["CONTEXT_CONSUME"]["returned"] == 2
        assert r.metrics["CONTEXT_CONSUME"]["failed"] == 0
        assert r.metrics["SQLITE_INSERT"]["returned"] > 2
        assert r.metrics["CHANNEL_PROJECT"]["returned"] > 2
        assert r.phase == "SEMANTIC_INSERT_END"
        assert not (tmp_path / "_COMMITTED").exists()
    finally:
        p.close()
        r.close()


def test_sqlite_profile_proxy_preserves_complete_invented_catalog_and_validation(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = project(synthetic_inputs, tmp_path)
    r = recorder(tmp_path)
    try:
        baseline = build_invented_catalog(p, tmp_path / "baseline.sqlite")
        original = getattr(catalog.Catalog.build, "__func__")

        def measured(cls: Any, *args: Any, **kwargs: Any) -> Any:
            return original(cls, *args, profiling=r, **kwargs)

        # TEST_ONLY no prefix wrapper: exercise the full SQLite reader/validator
        # protocol on an invented four-context catalog and compare its digest.
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(catalog.Catalog, "build", classmethod(measured))
            observed = build_invented_catalog(p, tmp_path / "measured.sqlite")
        assert observed == baseline
        assert r.metrics["SQLITE_SELECT"]["execute_calls"] > 0
        assert r.metrics["SQLITE_INSERT"]["execute_calls"] > 0
        assert r.metrics["CONTEXT_VALIDATE"]["returned"] == 4
    finally:
        p.close()
        r.close()
    assert records(r)[-1]["sqlite_connections_closed"] == 1


def test_sqlite_normal_eof_is_returned_and_guard_identity_is_preserved(tmp_path: Path) -> None:
    r = recorder(tmp_path)
    db = catalog.connect(tmp_path / "sqlite.sqlite")
    measured = r.sqlite(db)
    original = profile.ProfileStop("OPERATION_CAP")
    first: list[Any] = []
    try:
        assert list(measured.execute("select 1")) == [(1,)]
        assert r.metrics["SQLITE_SELECT"]["failed"] == 0

        def guard() -> None:
            raise original

        callback = local.remember_guard_failure(r.wrap_call("GUARD", guard), first)
        with pytest.raises(profile.ProfileStop) as caught:
            try:
                with io.cooperative_io(callback):
                    measured.execute(
                        "with recursive n(x) as(values(1) union all select x+1 from n "
                        "where x<100000) select sum(x) from n"
                    ).fetchone()
            except sqlite3.OperationalError as error:
                assert error.sqlite_errorcode == 9 and first == [original]
                local.restore_sqlite_guard(error, first)
        assert caught.value is original and first == []
    finally:
        measured.close()
        r.close()


def test_added_generator_cleanup_cannot_replace_first_exception(tmp_path: Path) -> None:
    r = recorder(tmp_path)
    original = ValueError("INVENTED_SECRET_CANARY")

    class Broken:
        def __iter__(self) -> Any:
            return self

        def __next__(self) -> None:
            raise original

        def close(self) -> None:
            raise RuntimeError("OTHER_SECRET")

    try:
        with pytest.raises(ValueError) as caught:
            list(r.wrap_rows("COUNTRY_SQL", Broken)())
        assert caught.value is original
        r.source_failure = local.safe_failure(original, "CATALOG_BUILD")
    finally:
        r.close()
    assert "SECRET" not in r.path.read_text()


def test_profile_launcher_has_external_timeout_and_no_production_default_change() -> None:
    root = Path(__file__).resolve().parents[1]
    launcher = (
        root / "cluster/goethe_nhr/stage12a_profile_catalog_lineage.sbatch"
    ).read_text()
    assert "#SBATCH --time=04:15:00" in launcher
    assert "/usr/bin/timeout --signal=TERM --kill-after=60s 14400s" in launcher
    assert "STAGE12A_SCHEDULER_SECONDS=15300" in launcher
    assert "STAGE12A_PROFILE_POLICY=stage12a_controlled_build_profile_v1" in launcher
    assert "STAGE12A_OPERATING_POLICY=" not in launcher


def test_native_profile_site_guard_precedes_any_configuration_read(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    monkeypatch.setattr(io, "read", lambda *a, **k: pytest.fail("no read"))
    with pytest.raises(SystemExit) as caught:
        profile.main(["--configuration", "/tmp/never.record"])
    assert caught.value.code == 1
