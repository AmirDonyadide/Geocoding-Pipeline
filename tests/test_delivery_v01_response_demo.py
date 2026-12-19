from __future__ import annotations

from typing import Any, Never
import json
import socket
from dataclasses import replace
from pathlib import Path

import pytest

from safe_geocoding_pipeline.delivery_v01 import demo_responses as demo
from safe_geocoding_pipeline.delivery_v01 import inputs, model, responses, run
from safe_geocoding_pipeline.delivery_v01.__main__ import example_plan
from safe_geocoding_pipeline.preprocessing import stage12_development_runtime_port
from safe_geocoding_pipeline.preprocessing.stages import s12_transport as transport
from safe_geocoding_pipeline.preprocessing.stages.s12_retrieval_contract import (
    Stage12Error,
)
from test_stage12_b2_runtime import World, configuration

FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture(autouse=True)
def prohibit_external_io(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("fixture touched the real transport, credentials or socket")

    monkeypatch.setattr(transport, "send", forbidden)
    monkeypatch.setattr(transport.Secret, "runtime", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)


def test_documented_example_and_reopen(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Exercise the documented module's CLI parser and entry point, with
    # recording fixtures and an independent poison pill on all live ports.
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    root = tmp_path / "response-example"
    assert demo.main(["--run-dir", str(root)]) == 0
    first = json.loads(capsys.readouterr().out)
    assert first["fixture_dispatches_this_invocation"] == 4
    assert first["service_calls"] == 0
    assert first["source_rows"] == first["request_links"] == 6
    assert first["cross_file_shared_requests"] == 1
    assert first["row_statuses"]["NO_ELIGIBLE_QUERY"] == 1
    assert first["candidate_rows"] == 6
    assert Path(first["capture_manifest"]).is_file()
    assert Path(first["replay_manifest"]).is_file()

    files = [
        json.loads(Path(path).read_bytes()) for path in first["per_file_candidates"]
    ]
    assert [file["source_file"] for file in files] == [
        "synthetic_v01_a.csv",
        "synthetic_v01_b.csv",
    ]
    assert {file["coordinate_origin"] for file in files} == {
        "SYNTHETIC_TRANSPORT_FIXTURE"
    }
    inventoried = [file["rows"][0]["requests"][0] for file in files]
    assert len({link["request_execution_id"] for link in inventoried}) == 1
    assert inventoried[0]["candidates"] == inventoried[1]["candidates"]
    assert [candidate["rank"] for candidate in inventoried[0]["candidates"]] == [1, 2]
    [unqueried] = [
        row
        for file in files
        for row in file["rows"]
        if row["processing_status"] == "NO_ELIGIBLE_QUERY"
    ]
    assert unqueried["id"] == "no-query" and unqueried["requests"] == []
    raw = set((root / "capture" / "attempts").glob("*/raw.zst"))
    assert len(raw) == 4
    artifacts = {
        path: run._sha(path)
        for path in (
            *raw,
            Path(first["capture_manifest"]),
            Path(first["replay_manifest"]),
            *map(Path, first["per_file_candidates"]),
        )
    }

    assert demo.main(["--run-dir", str(root)]) == 0
    reopened = json.loads(capsys.readouterr().out)
    assert reopened == {**first, "fixture_dispatches_this_invocation": 0}
    assert set((root / "capture" / "attempts").glob("*/raw.zst")) == raw
    assert {path: run._sha(path) for path in artifacts} == artifacts


@pytest.mark.parametrize("reason", ["missing", "mismatched"])
def test_fixture_authority_stops_before_transport(tmp_path: Path, reason: str) -> None:
    offline = tmp_path / "offline"
    run.execute(
        replace(example_plan(FIXTURES), response_mode=model.ResponseMode.NONE), offline
    )
    manifest_sha = run._sha(offline / "manifest.json")
    profile = demo._profile()
    approved = responses._plan(
        offline, manifest_sha, profile, 4, inputs.SYNTHETIC_SCOPE
    )
    dispatches: list[Any] = []
    driver = demo._fixture_driver(approved, dispatches)
    budget = 3
    expected_message = "SYNTHETIC_DEMO_WORKLOAD_MISMATCH"
    if reason == "missing":

        def unavailable(_: bytes) -> Never:
            raise inputs.DeliveryError("SYNTHETIC_DEMO_AUTHORIZATION_MISSING")

        driver = replace(
            driver, controls=replace(driver.controls, authorize=unavailable)
        )
        budget = 4
        expected_message = "SYNTHETIC_DEMO_AUTHORIZATION_MISSING"
    output = tmp_path / "capture"
    with pytest.raises(inputs.DeliveryError, match=expected_message):
        responses.execute_fixture(
            offline, manifest_sha, output, profile, budget, driver=driver
        )
    assert not dispatches
    assert not (output / "campaign").exists()
    assert not (output / "attempts").exists()


def test_reviewed_runner_rejects_v01_production_scope(tmp_path: Path) -> None:
    world = World(tmp_path)
    config, _, _ = configuration(
        world, phase="run-campaign", mode="EXACT_AUTHORIZED_DISPATCH"
    )
    config["runtime"]["population_scope"] = inputs.STAGE1_SCOPE
    with pytest.raises(Stage12Error, match="B2_POPULATION_SCOPE"):
        stage12_development_runtime_port.create_port(config)


def test_reopen_after_initialization_interrupt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "response-example"
    marker = root / ".synthetic-response-demo-v1"
    fsync_dir = run._fsync_dir

    def stop_after_reservation(path: Path) -> None:
        if path == root and marker.is_dir() and not (root / "offline").exists():
            raise OSError("invented initialization interruption")
        fsync_dir(path)

    with monkeypatch.context() as patch:
        patch.setattr(run, "_fsync_dir", stop_after_reservation)
        with pytest.raises(OSError, match="invented initialization interruption"):
            demo.example(root)
    assert list(root.iterdir()) == [marker]
    result = demo.example(root)
    assert (
        result["source_rows"] == 6 and result["fixture_dispatches_this_invocation"] == 4
    )
    assert demo.example(root)["fixture_dispatches_this_invocation"] == 0
