"""Original synthetic capture producers feed the shared recovery/publication reader."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_operations as operations,
    s12_b2_phase_io as phase_io,
    s12_b2_publication as publication,
    s12_b2_ra_g1_resources as resources,
    s12_retrieval_contract as contract,
    s12_storage as storage,
)
from stage12_b2_synthetic import H, World, offline as offline
from test_stage12_b2_population import continue_inputs, narrow_slots


def original_bytes(root: Path) -> dict[str, str]:
    return {
        str(path.relative_to(root)): sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*") if path.is_file()
    }


def capture_reader(world: World, segment: Path, values: Any) -> phase_io.CaptureReader:
    profile, plan, start, _, _, _ = values
    return phase_io.CaptureReader(
        segment, start=start, profile=profile, plan=plan,
        rules=world.rules, control_adapters={},
    )


def reopen_operation(world: World, segment: Path, values: Any, report: Any) -> Any:
    """Use the genuine operation opener; only the external authority is invented."""
    profile, plan, start, science, admission, rows = values
    works = rows if callable(rows) else lambda: iter(rows)
    port = SimpleNamespace(
        local_only=False,
        check_deadline=lambda: None,
        _source_check=lambda: None,
        gate=world.gate,
        response_rules=world.rules,
        control_adapters={},
        campaign_inputs=lambda: (profile, plan, start, science, admission, works),
    )
    return resources.actual_phase_opener(
        "run-campaign",
        cli.Session(port, {}, segment, world.root / ("opener_" + world.nonce()), H),
        report,
    )


def test_original_pause_reopen_resume_and_publish(tmp_path: Path) -> None:
    world = World(tmp_path)
    narrow_slots(world, 1)
    dispatches: list[int] = []

    def dispatch(work: Any, target: Any, hooks: Any) -> Any:
        dispatches.append(work["work_id"])
        return world.dispatch(work, target, hooks)

    report, first_values = world.run("first", dispatch=dispatch)
    first = tmp_path / "first"
    before = original_bytes(first)
    assert report["disposition"] == "PAUSED_CLEAN" and dispatches == [1]
    assert reopen_operation(world, first, first_values, report) == report
    replay = capture_reader(world, first, first_values).reopen(
        scratch=tmp_path / "first_readback.sqlite", authority=world.gate,
    )
    assert replay["snapshot"]["disposition"] == "PAUSED_CLEAN"
    assert [row["state"] for row in replay["ledger"]()] == ["DURABLE_SUCCESS", "UNBEGUN"]
    # Reading a clean pause is not campaign completion or permission to resume.
    with pytest.raises(contract.Stage12Error, match="B2_CAMPAIGN_INCOMPLETE"):
        phase_io.CampaignReader(
            first, catalog=world.catalog, rules=world.rules, gate=world.gate,
            closure_hash=H, scratch=tmp_path / "not_complete", control_adapters={},
        )
    assert dispatches == [1] and original_bytes(first) == before
    values = continue_inputs(world, first_values, first)
    resumed_report, _ = world.run(
        "second", inputs=values, predecessor=first, dispatch=dispatch,
    )
    second = tmp_path / "second"
    assert dispatches == [1, 2] and resumed_report["disposition"] == "COMPLETED"
    second_before = original_bytes(second)
    assert reopen_operation(world, second, values, resumed_report) == resumed_report
    reader = capture_reader(world, second, values)

    def verify() -> Any:
        return reader.reopen(
            scratch=tmp_path / ("recovery_" + world.nonce() + ".sqlite"),
            authority=world.gate,
        )

    assert [row["state"] for row in verify()["ledger"]()] == ["DURABLE_SUCCESS"] * 2
    profile, plan, start, science, _, _ = values
    closures = [operations.parse_selected(storage.read(root / "snapshot.json"))[
        "segment_closure_sha256"
    ] for root in (first, second)]
    closure = world.put({
        "schema_version": "stage12_campaign_closure_b2_v1",
        "window_plan_sha256": world.window_hash,
        "campaign_start_sha256": b.digest(science),
        "ordered_segment_closure_hashes": closures,
        "workload_sha256": b.digest(plan), "workload_kind": plan["workload_kind"],
        "operator_campaign_account_sha256": H,
        "account_status": "NO_KNOWN_INTERVENTION", "disposition": "CLOSED_OBSERVATIONAL",
        "reviewed_utc": world.clock.utc(), "review_decision_sha256": H,
    })
    root = tmp_path / "published"
    expected = publication.publish_campaign(
        root, tmp_path / "publish_work", segment=second, start=start,
        scientific_start=science, profile=profile, plan=plan, catalog=world.catalog,
        rules=world.rules, gate=world.gate, campaign_closure_hash=closure,
        verify_campaign=verify, memory_bytes=64 * 1024 * 1024,
    )
    manifest = publication.validate_terminal(
        root, expected, committed=True,
        validate_science=lambda path, value: publication.scientific_reopen(
            path, value, catalog=world.catalog, rules=world.rules,
            scratch=tmp_path / "published_reopen", memory_bytes=64 * 1024 * 1024,
            gate=world.gate, verify_campaign=verify,
        ),
    )
    assert manifest["kind"] == b.SYNTHETIC + "_" + publication.CALIBRATION
    assert len(list(publication.relation_rows(root, "request_execution"))) == 2
    assert dispatches == [1, 2]
    assert original_bytes(first) == before and original_bytes(second) == second_before
    world.catalog.close()


@pytest.mark.parametrize("failure", ["unknown_delivery", "malformed"])
def test_failed_capture_is_not_a_completed_or_resumable_operation(
    tmp_path: Path, failure: str,
) -> None:
    world = World(tmp_path)
    values = world.inputs()
    dispatches: list[int] = []

    def dispatch(work: Any, target: Any, hooks: Any) -> Any:
        dispatches.append(work["work_id"])
        if failure == "unknown_delivery":
            hooks.started(world.clock.now_ns())
            hooks.emit(lambda: None, lambda: None)
            raise RuntimeError("invented unknown delivery")
        return world.dispatch(work, target, hooks, raw=b'{"invalid":true}')

    with pytest.raises(contract.Stage12Error):
        world.run(inputs=values, dispatch=dispatch)
    segment = tmp_path / "segment"
    before = original_bytes(segment)
    measured = b.parse(storage.read(segment / "measurement_report.json"))
    assert not measured["report_complete"]
    with pytest.raises((contract.Stage12Error, FileNotFoundError)):
        reopen_operation(world, segment, values, measured)
    assert dispatches == [1] and original_bytes(segment) == before
    assert not (segment / "_SEGMENT_SEALED").exists()
    world.catalog.close()


@pytest.mark.parametrize("mutation", ["receipt", "caller_report", "work_source"])
def test_capture_readback_rejects_changed_original_or_report(
    tmp_path: Path, mutation: str,
) -> None:
    world = World(tmp_path)
    report, values = world.run()
    segment = tmp_path / "segment"
    if mutation == "receipt":
        receipt = next((segment / "attempts").glob("*/receipt.json"))
        receipt.write_bytes(receipt.read_bytes() + b" ")
    elif mutation == "caller_report":
        report = {**report, "report_complete": False}
    else:
        profile, plan, start, science, admission, rows = values

        def changed_work_source() -> Any:
            raise contract.Stage12Error("CHANGED_INPUT_WORKLOAD")

        values = profile, plan, start, science, admission, changed_work_source
    # Runtime-provided factories must remain authoritative; the new reader must
    # not silently substitute the retained work.json for a changed caller source.
    if mutation != "work_source":
        profile, plan, start, science, admission, rows = values
        values = profile, plan, start, science, admission, lambda: iter(rows)
    with pytest.raises(contract.Stage12Error):
        reopen_operation(world, segment, values, report)
    world.catalog.close()


def test_original_authority_is_required_before_capture_access(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = World(tmp_path)
    values = world.inputs()
    segment = tmp_path / "not_opened"

    def reject(*args: Any, **kwargs: Any) -> Any:
        raise contract.Stage12Error("SYNTHETIC_CURRENT_AUTHORITY_REFUSED")

    monkeypatch.setattr(world.gate, "require", reject)
    scratch = tmp_path / "not_created.sqlite"
    with pytest.raises(contract.Stage12Error, match="SYNTHETIC_CURRENT_AUTHORITY_REFUSED"):
        capture_reader(world, segment, values).reopen(
            scratch=scratch, authority=world.gate,
        )
    assert not segment.exists() and not scratch.exists()
    world.catalog.close()
