"""Nonempty, network-denied process rehearsal with invented postflight originals."""

from __future__ import annotations
from typing import Any
import os
from pathlib import Path
import sqlite3
import time

import pytest

from stage12_b2_synthetic import H
from test_stage12a_catalog_handoff import snapshot, world  # noqa: F401
from test_stage12a_handoff_integration import successor
from safe_geocoding_pipeline.execution_policy import ExecutionPolicyError
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_ra_g1_graph as graph,
    s12_b2_ra_g1_resources as ra,
    s12_b2_runtime as runtime,
    s12_ra_g1_monitor as monitor,
    s12_retrieval_contract as c,
    s12_storage as io,
    s12b_verify_catalog as command,
    s12b_verify_contract as contract,
)


@pytest.fixture
def invocation(world: Any, monkeypatch: pytest.MonkeyPatch, request: Any) -> tuple[list[Any], Any, Any, Any, Any, Any, Any]:  # noqa: F811
    path, native, (context, config, output, scratch) = successor(
        world, monkeypatch, case=getattr(request, "param", "valid"), catalog_only=True
    )
    file = world.root / "configuration.json"
    io.write(file, b.canonical(config))
    argv = [
        "verify-catalog",
        "--configuration",
        str(file),
        "--configuration-sha256",
        b.digest(config),
        "--runtime-port",
        str(Path(runtime.__file__).resolve()),
        "--runtime-port-sha256",
        config["runtime_port_sha256"],
        "--authorization-sha256",
        H,
        "--output",
        str(output),
        "--scratch",
        str(scratch),
    ]
    from stage12b_verify_fixture import process_args

    context["process_args"] = lambda role: process_args(
        context["clock"], role, context.get("fault", "none")
    )
    return argv, context, config, path, native, output, scratch


def test_process_chain(invocation: tuple[list[Any], Any, Any, Any, Any, Any, Any]) -> None:
    argv, context, config, path, native, output, usage = invocation
    before = snapshot(path.parent)
    started = time.monotonic_ns()
    result = command.main(argv, _test=context)
    print(result, "elapsed", (time.monotonic_ns() - started) / 1e9)
    assert result["report_sha256"] == b.sha(output.read_bytes()).hex()
    assert result["usage"]["hashes"] == 4 and result["usage"]["opens"] == 2
    assert result["counters"]["root_attempts"] == result["counters"]["segment_attempts"] == 0
    assert usage.is_file() and not list(native.iterdir()) and before == snapshot(path.parent)
    counts = io.metadata(io.read(output))["counts"]
    assert [
        counts[k]
        for k in (
            "sources",
            "semantic_requests",
            "hypothesis_links",
            "mapping_links",
            "zero_query_contexts",
            "sources_without_context",
            "shared_requests_multiple_contexts",
            "population_mapback_rows",
        )
    ] == [3, 1, 2, 2, 1, 1, 1, 4]
    root = Path(config["resource_paths"]["resource_evidence_root"])
    child = io.metadata(io.read(root / "child_return.record"))
    supervisor = io.metadata(io.read(root / "supervisor_return.record"))
    assert len({child["pid"], supervisor["pid"], os.getpid()}) == 3
    assert child["wait_status"] == supervisor["returncode"] == 0
    for phase in (root.with_name(root.name + "_setup"), root):
        data = list(monitor.read_observations(phase / "observations.bin", maximum_rows=250))
        terminal = io.metadata(io.read(phase / "monitor_terminal.record"))
        gap = data[0]["enter_mono_ns"] - terminal["coverage_start_ns"]
        subsequent = max(y["enter_mono_ns"] - x["enter_mono_ns"] for x, y in zip(data, data[1:]))
        assert data[0]["kind"] == "START" and data[-1]["kind"] == "FINAL"
        assert 0 <= max(gap, subsequent) <= terminal["max_gap_ns"] <= 1_000_000_000
        print(
            phase.name,
            "rows",
            len(data),
            "start_ns",
            gap,
            "later_gap_ns",
            subsequent,
            "max_ns",
            terminal["max_gap_ns"],
        )
    prior = completion(config)
    success = prior / "000001.success.json"
    assert b.sha(io.read(success)).hex() == result["success_sha256"]
    original = output.read_bytes(), success.read_bytes()
    with pytest.raises(c.Stage12Error, match="S12B_ALREADY_ATTEMPTED"):
        command.main(argv, _test=context)
    assert original == (output.read_bytes(), success.read_bytes())


def completion(config: dict[str, Any]) -> Any:
    r = config["runtime"]
    return ra.completion_root(r["output_parent"], r["resource_retention"]["model_sha256"])


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("worker_error", "INTERRUPTED_BEFORE_OPEN"),
        ("worker_signal", "worker_signal"),
        ("supervisor_signal", "supervisor_signal"),
        ("gap", "RA_G1_MONITOR_GAP"),
        ("temp_substitution", "S12B_TEMP_IDENTITY"),
        ("late_revoke", "S12_PRIVATE_FILE_INVALID"),
        ("lost_setup_binding", "S12_PRIVATE_FILE_INVALID"),
        ("lost_terminal", "S12_PRIVATE_FILE_INVALID"),
        ("changed_report", "S12B_REPORT_CHANGED"),
    ],
)
def test_partial_is_never_success(
    invocation: tuple[list[Any], Any, Any, Any, Any, Any, Any],
    fault: str,
    reason: str,
    capfd: pytest.CaptureFixture[str],
) -> None:
    argv, context, config, path, native, output, usage = invocation
    context["fault"] = fault
    before = snapshot(path.parent)
    with pytest.raises(c.Stage12Error) as error:
        command.main(argv, _test=context)
    assert reason in (str(error.value) + capfd.readouterr().err)
    assert not (completion(config) / "000001.success.json").exists()
    assert before == snapshot(path.parent)
    if fault == "gap":
        assert not output.exists()
    else:
        assert output.is_file() and (completion(config) / "000001.pending.json").is_file()
        assert (
            output.parent
            / ("ra_g1_original_" + config["handoff"]["budget_sha256"])
            / "000001.record"
        ).is_file()


def test_version_and_zero_roster(invocation: tuple[list[Any], Any, Any, Any, Any, Any, Any]) -> None:
    from copy import deepcopy
    from safe_geocoding_pipeline.preprocessing.stages import s12_b2_ra_g1_contract as old

    argv, context, config, _, native, output, _ = invocation
    for field in ("C", "T", "bootstrap"):
        with pytest.raises(c.Stage12Error, match="S12B_CATALOG_CONFIGURATION"):
            old.validate_runtime_configuration(config | {field: None})
    with pytest.raises(c.Stage12Error, match="S12B_CATALOG_CONFIGURATION"):
        old.validate_runtime_configuration(
            config | {"catalog_source": {"family": "HISTORICAL_B2", "grant_sha256": H}}
        )
    for change in ({"phase": "plan-calibration"}, {"mode": "EXACT_AUTHORIZED_DISPATCH"}):
        with pytest.raises(c.Stage12Error, match="S12B_CATALOG_CONFIGURATION"):
            old.validate_runtime_configuration(config | {"runtime": config["runtime"] | change})
    r = config["runtime"]
    original = io.read(
        Path(r["records_root"]) / (r["resource_retention"]["model_sha256"] + ".json")
    )
    with pytest.raises(c.Stage12Error):
        graph.parse(original, graph.MODEL)
    oversized = io.metadata(original)
    oversized["slots"][0]["max_memory_bytes"] += 1
    with pytest.raises(c.Stage12Error, match="S12B_CATALOG_ROSTER"):
        graph.validate_model(oversized)
    for limit in ("data_attempts", "control_attempts", "commands", "selection_rows"):
        model = deepcopy(io.metadata(original))
        model["limits"][limit] += 1
        with pytest.raises(c.Stage12Error):
            graph.validate_model(model)
    with pytest.raises(ExecutionPolicyError):
        command.main(argv)
    with pytest.raises(ExecutionPolicyError):
        runtime.RuntimePort(config)
    assert not output.exists()


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("phase", "B2_RUNTIME_AUTHORITY_SCOPE"),
        ("current", "LP1_REVOKED_OR_EXPIRED"),
        ("unauthorized_file", "S12B_TEMP_IDENTITY"),
    ],
)
def test_cheap_refusal(
    invocation: tuple[list[Any], Any, Any, Any, Any, Any, Any],
    fault: str,
    reason: str,
    capfd: pytest.CaptureFixture[str],
) -> None:
    argv, context, config, path, native, output, _ = invocation
    if fault == "phase":
        argv[argv.index("--authorization-sha256") + 1] = "2" * 64
    elif fault == "current":
        current = Path(config["runtime"]["local_preparation_current_path"])
        current.write_bytes(
            b.canonical(
                io.metadata(io.read(current)) | {"valid_until": "2025-02-01T00:00:00.000000Z"}
            )
        )
    else:
        io.write(native / "unexpected", b"unassigned")
    with pytest.raises(c.Stage12Error) as error:
        command.main(argv, _test=context)
    detail = capfd.readouterr().err
    assert reason in str(error.value) + detail
    if fault != "unauthorized_file":
        assert "catalogue hashes 0" in detail
    assert not output.exists() and not completion(config).exists()


def test_bounded_file_temp_and_cleanup(
    invocation: tuple[list[Any], Any, Any, Any, Any, Any, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Force an isolated real TEMP spill, separate from the measured command."""
    import tempfile

    _, _, config, _, native, _, _ = invocation
    monkeypatch.setattr(tempfile, "tempdir", str(native))
    db = sqlite3.connect(":memory:")
    previous = db.execute("pragma temp_store_directory").fetchone()

    def route(path: Path | str) -> None:
        db.execute("pragma temp_store_directory='" + str(path).replace("'", "''") + "'")

    def spills() -> dict[tuple[int, int], int]:
        files = {}
        root = Path("/proc/self/fd") if Path("/proc/self/fd").is_dir() else Path("/dev/fd")
        for entry in root.iterdir():
            try:
                info = os.fstat(int(entry.name))
            except (OSError, ValueError):
                continue
            if info.st_nlink == 0 and info.st_size and info.st_dev == native.stat().st_dev:
                files[(info.st_dev, info.st_ino)] = info.st_size
        return files

    try:
        db.execute("pragma temp_store=FILE")
        route(native.parent)
        with pytest.raises(c.Stage12Error, match="S12B_TEMP_ROUTING"):
            contract.check_temp(config, db=db)
        route(native)
        contract.check_temp(config, db=db)
        before = spills()
        initial = native.stat().st_mtime_ns
        db.execute("pragma temp.cache_size=4")
        db.execute("create temp table spill(data blob)")
        db.executemany("insert into spill values(zeroblob(32768))", [()] * 64)
        db.commit()
        observed = spills()
        new = set(observed) - set(before)
        print(
            "separate spill",
            sum(observed[k] for k in new),
            "unlinked bytes, directory changed",
            initial != native.stat().st_mtime_ns,
        )
        assert initial != native.stat().st_mtime_ns
        assert new and all(0 < observed[k] <= 3 * 2**20 for k in new)
        assert db.execute("select sum(length(data)) from temp.spill").fetchone() == (2**21,)
        contract.check_temp(config, db=db)
    finally:
        try:
            route(previous[0] if previous else "")
        finally:
            db.close()
    assert not new.intersection(spills()) and not list(native.iterdir())


@pytest.mark.parametrize(
    "invocation,reason",
    [
        ("tight_setup", "S12B_PHASE_BUDGET"),
        ("tight_worker", "S12B_PHASE_BUDGET"),
        ("tight_reserve", "_DEADLINE"),
        ("namespace_mismatch", "S12B_TEMP_ROLE"),
        ("absent_v2_consumer", "S12_PRIVATE_FILE_INVALID"),
    ],
    indirect=["invocation"],
)
def test_refuse_before_catalogue(
    invocation: tuple[list[Any], Any, Any, Any, Any, Any, Any],
    reason: str,
    capfd: pytest.CaptureFixture[str],
) -> None:
    argv, context, config, _, _, output, _ = invocation
    with pytest.raises(c.Stage12Error):
        command.main(argv, _test=context)
    detail = capfd.readouterr().err
    assert reason in detail and "catalogue hashes 0" in detail
    assert not output.exists() and not completion(config).exists()


def test_timeout_includes_post_frame_exit(
    invocation: tuple[list[Any], Any, Any, Any, Any, Any, Any],
) -> None:
    argv, context, config, _, _, output, _ = invocation
    context["fault"] = "hang_after_frame"
    start = context["clock"].now_ns()
    with pytest.raises(c.Stage12Error, match="S12B_PROCESS_TIMEOUT"):
        command._wait("supervisor", argv, start + 500_000_000, dict(context, invocation_ns=start))
    assert not output.exists() and not completion(config).exists()


@pytest.mark.parametrize("invocation", ["tight_terminal"], indirect=True)
def test_terminal_has_no_fresh_budget(
    invocation: tuple[list[Any], Any, Any, Any, Any, Any, Any],
    capfd: pytest.CaptureFixture[str],
) -> None:
    argv, context, config, _, native, output, _ = invocation
    with pytest.raises(c.Stage12Error, match="S12B_CHILD_INCOMPLETE"):
        command.main(argv, _test=context)
    assert "S12B_TERMINAL_READ_BUDGET" in capfd.readouterr().err
    assert output.exists() and not list(native.iterdir())
    assert (completion(config) / "000001.pending.json").is_file()
    assert not (completion(config) / "000001.success.json").exists()
