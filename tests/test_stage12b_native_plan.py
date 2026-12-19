"""Invented controller metadata, never a site grant or a catalogue open."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from safe_geocoding_pipeline.execution_policy import ExecutionPolicyError
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_catalog as catalog,
    s12_b2_contract as b,
    s12_b2_ra_g1_graph as graph,
    s12_b2_ra_g1_local as local,
    s12_b2_ra_g1_resources as ra,
    s12_b2_runtime as runtime,
    s12_ra_g1_execution as execution,
    s12_retrieval_contract as contract,
    s12_storage as io,
    s12b_integrated_plan as plan,
    s12b_native_plan as native,
    s12a_handoff_v1 as handoff,
    s12b_verify_catalog as command,
)
from stage12_b2_synthetic import H

Record = dict[str, Any]


def metadata() -> tuple[Record, Record]:
    """Shape-only DEVELOPMENT metadata. Nothing points to an actual deployment."""
    paths = {
        "resource_evidence_root": "/invented/evidence",
        "bindings_path": "/invented/bindings",
        "registered_paths_record_sha256": H,
        "setup_counter_prefix_sha256": None,
    }
    context = dict(
        schema_version=execution.SUPERVISOR_CONTEXT,
        scope="DEVELOPMENT_LOCAL_PREPARATION",
        run_nonce=H,
        source_git_sha="a" * 40,
        selection_sha256=H,
        adoption_sha256=H,
        slurm_job_id=1,
        boot_id="1" * 32,
        created_mono_ns=110,
        worker_uid=44,
        cgroup_namespace_inode=1,
        mount_namespace_inode=2,
        visible_cgroup_path="/sys/fs/cgroup/invented",
        supervisor=dict(pid=11, start_ticks=20, uid=44),
        timeout=dict(pid=12, start_ticks=22, uid=44),
        private_paths=dict(
            allocation_root="/invented",
            resource_evidence_root="/invented/evidence",
            scratch_root="/invented/tmp",
        ),
        protected_paths=dict(
            bindings_path="/invented/bindings", registered_paths_record_sha256=H
        ),
    )
    cfg: Record = dict.fromkeys(plan.FIELDS, H)
    cfg.update(
        schema_version=native.VERSION,
        C=6,
        T=12,
        amendment_sha256=plan.AMENDMENT,
        native_identities=[[1, 2, 3, 4], [1, 3, 4, 5]],
        temporary_identity=[1, 4, 5, 6],
        native_entry=dict(
            invocation_ns=100,
            worker_pid=13,
            worker_start_ticks=23,
            owner_acceptance_sha256=native.OWNER,
            completion_sha256=native.COMPLETION,
        ),
        handoff=dict(
            policy_sha256=handoff.POLICY,
            release_sha256=H,
            monitor_role_sha256=H,
            budget_sha256=H,
        ),
        catalog_source=dict(family="STAGE12A", grant_sha256=H),
        catalog_file_sha256=native.CATALOG,
        resource_execution=dict(
            schema_version=execution.EXECUTION_REQUEST,
            supervisor_context_path="/invented/context",
            supervisor_context_sha256=b.digest(context),
        ),
        resource_paths=paths,
        command_paths=dict(
            output_path="/invented/output/report",
            scratch_path="/invented/new/selection.sqlite",
        ),
        runtime=dict(
            dict.fromkeys(local.SERVICE_FIELDS),
            population_scope=b.DEVELOPMENT,
            phase=plan.PHASE,
            mode="OFFLINE_ONLY",
            version=local.RUNTIME_VERSION,
            resource_retention=dict(command_id=1),
            phase_duration_ms=7_200_000,
            phase_monitor_selection_sha256=H,
            phase_capacity_observation_sha256=H,
            phase_logical_write_ceiling_bytes=2**29,
            source_files=[{"path": native.WORKER_PATH, "sha256": H}],
        ),
    )
    return cfg, context


def test_native_worker_is_required_in_the_bound_inventory() -> None:
    cfg, _ = metadata()
    files = cfg["runtime"]["source_files"]
    for changed in ([], files * 2, [{"path": native.WORKER_PATH, "sha256": "0" * 64}]):
        cfg["runtime"]["source_files"] = changed
        with pytest.raises(contract.Stage12Error):
            plan.configuration(cfg)


def test_native_binding_is_in_all_command_scopes(tmp_path: Path) -> None:
    cfg, ctx = metadata()
    tmp_path.chmod(0o700)
    path = tmp_path / "context.json"
    io.write(path, b.canonical(ctx))
    cfg["resource_execution"]["supervisor_context_path"] = str(path)
    plan.configuration(cfg)
    assert plan.process_context(cfg) == native.roster(cfg, ctx)
    for project in (
        local.scope_hash,
        graph.configuration_scope,
        ra.command_scope_record,
    ):
        assert project(cfg) != project(
            cfg | {"native_entry": cfg["native_entry"] | {"invocation_ns": 99}}
        )
    path.write_bytes(b.canonical(ctx | {"slurm_job_id": 2}))
    with pytest.raises(contract.Stage12Error, match="B2_RUNTIME_INPUT_CHANGED"):
        plan.process_context(cfg)


def test_native_acceptance_pins_and_counts() -> None:
    cfg, _ = metadata()
    assert (
        b.digest(
            dict(
                schema_version="stage12a_owner_acceptance_v1",
                scope=b.DEVELOPMENT,
                decision="ACCEPTED",
                completion_sha256=native.COMPLETION,
            )
        )
        == native.OWNER
    )
    grant: Record = {"acceptance_sha256": native.OWNER}
    registration: Record = dict(
        completion_sha256=native.COMPLETION, identity=[1, 2, native.CATALOG_BYTES]
    )
    binding: Record = dict(catalog.ACCEPTED, population_scope=b.DEVELOPMENT)
    native.check_original(cfg, grant, registration, binding)
    for record, key, wrong in (
        (grant, "acceptance_sha256", H),
        (registration, "completion_sha256", H),
        (registration, "identity", [1, 2, native.CATALOG_BYTES - 1]),
        (binding, "population_scope", b.SYNTHETIC),
        (binding, "semantic_count", 1),
        (binding, "map_count", 1),
        (binding, "source_count", 1),
    ):
        original = record[key]
        record[key] = wrong
        with pytest.raises(contract.Stage12Error, match="S12B_NATIVE_ACCEPTANCE"):
            native.check_original(cfg, grant, registration, binding)
        record[key] = original


@pytest.mark.parametrize(
    "change",
    [
        "wrong_family",
        "mixed_scope",
        "injected",
        "wrong_hash",
        "wrong_owner",
        "wrong_phase",
        "extended",
        "dispatch",
        "missing_worker",
    ],
)
def test_no_relabelled_synthetic_or_service_entry(change: str) -> None:
    cfg, _ = metadata()
    if change == "wrong_family":
        cfg["schema_version"] = plan.CONFIG
    elif change == "mixed_scope":
        cfg["runtime"]["population_scope"] = b.SYNTHETIC
    elif change == "injected":
        cfg["native_entry"]["release"] = True
    elif change == "wrong_hash":
        cfg["catalog_file_sha256"] = H
    elif change == "wrong_owner":
        cfg["native_entry"]["owner_acceptance_sha256"] = H
    elif change == "wrong_phase":
        cfg["runtime"]["phase"] = "run-campaign"
    elif change == "extended":
        cfg["runtime"]["phase_duration_ms"] += 1
    elif change == "dispatch":
        cfg["runtime"]["transport"] = H
    else:
        cfg["native_entry"].pop("worker_pid")
    with pytest.raises(contract.Stage12Error):
        plan.configuration(cfg)


@pytest.mark.parametrize(
    "change",
    [
        "timeout",
        "wrong_worker",
        "outer_start",
        "wrong_selection",
        "domain",
        "bindings",
        "scratch",
        "expired",
        "late_entry",
    ],
)
def test_rebound_roster_must_still_correspond(change: str) -> None:
    cfg, ctx = metadata()
    if change == "timeout":
        ctx["timeout"] = None
    elif change == "wrong_worker":
        cfg["native_entry"]["worker_pid"] = 12
    elif change == "outer_start":
        ctx["supervisor"]["start_ticks"] = 24
    elif change == "wrong_selection":
        ctx["selection_sha256"] = "7" * 64
    elif change == "domain":
        ctx["visible_cgroup_path"] = "/sys/other"
    elif change == "bindings":
        ctx["protected_paths"]["bindings_path"] += "2"
    elif change == "scratch":
        ctx["private_paths"]["resource_evidence_root"] += "2"
    elif change == "expired":
        ctx["created_mono_ns"] = (
            cfg["native_entry"]["invocation_ns"] + 7_200_000_000_000
        )
    else:
        cfg["native_entry"]["invocation_ns"] = ctx["created_mono_ns"] + 1
    cfg["resource_execution"]["supervisor_context_sha256"] = b.digest(ctx)
    with pytest.raises(contract.Stage12Error):
        native.roster(cfg, ctx)


def test_three_process_ancestry_preserves_native_observation_order() -> None:
    cfg, ctx = metadata()
    roster = native.roster(cfg, ctx)
    records = [
        {"pid": pid, "source": kind, "text": text}
        for pid in (13, 11, 12)
        for kind, text in (
            ("PID_CGROUP", "0::/invented\n"),
            ("PID_STAT", f"{pid} (invented) S {pid - 1} 0"),
            ("PID_STATUS", "Uid:\t44\t44\t44\t44\n"),
        )
    ]
    observed: Record = dict(
        self_pid=13,
        registered_process_start_ticks=[[13, 23], [11, 20], [12, 22]],
        kernel_records=records,
    )
    plan.verify_processes(roster, observed, 13)
    for i, bad in enumerate(
        ("0::/different", "13 (invented) S 11 0", "Uid: 44 44 45 44")
    ):
        changed = [dict(record) for record in records]
        changed[i]["text"] = bad
        with pytest.raises(contract.Stage12Error):
            plan.verify_processes(roster, observed | {"kernel_records": changed}, 13)
    with pytest.raises(contract.Stage12Error):
        plan.verify_processes(roster, observed, 14)
    with pytest.raises(contract.Stage12Error):
        plan.verify_processes(
            roster,
            observed
            | {"registered_process_start_ticks": [[13, 23], [12, 22], [11, 20]]},
            13,
        )
    with pytest.raises(contract.Stage12Error):
        native.check_worker(roster, 99, cfg)


def test_real_entry_closed_before_any_control_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg, _ = metadata()
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    monkeypatch.setattr(
        runtime, "object_at", lambda *a, **k: pytest.fail("control read")
    )
    monkeypatch.setattr(io, "read", lambda *a, **k: pytest.fail("data read"))
    with pytest.raises(ExecutionPolicyError):
        command.registered_worker([], entry_ns=100)
    with pytest.raises(ExecutionPolicyError):
        runtime.RuntimePort(cfg, resource_role_entry_ns=100)
    with pytest.raises(contract.Stage12Error, match="S12B_PLAN_SCOPE"):
        runtime.RuntimePort(cfg, _test={"clock": runtime.Clock()})
    with pytest.raises(contract.Stage12Error, match="S12B_PLAN_SCOPE"):
        command._worker(None, cfg, {})
    assert "SLURM_JOB_ID" not in os.environ
