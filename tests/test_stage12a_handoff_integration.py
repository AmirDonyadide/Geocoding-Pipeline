"""Fictional 12A successor through the actual RA-G1 worker and monitor."""

from __future__ import annotations
from typing import Any
from contextlib import closing
import os
from types import SimpleNamespace
from pathlib import Path
import sqlite3

import pytest

import sys
from stage12_b2_synthetic import H
from test_stage12a_catalog_handoff import observe_hashes, proposed_limits, snapshot, stage_fixture, world as world
from test_stage12_b2_ra_g1 import ra_lp_runtime
from safe_geocoding_pipeline.execution_policy import ExecutionPolicyError
from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s11_semantic_contract as s11,
    s12_b2_contract as b,
    s12_b2_runtime as runtime,
    s12_b2_ra_g1_contract as contract,
    s12_b2_ra_g1_resources as resources,
    s12_ra_g1_assurance as assurance,
    s12_ra_g1_monitor as monitor,
    s12_retrieval_contract as c,
    s12_storage as io,
    s12a_handoff_v1 as handoff,
)


def successor(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
    case: str="valid",
    *,
    graph_kind: Any=None,
    catalog_only: bool=False,
    integrated: Any=None,
) -> tuple[Any, Any, Any]:
    with closing(sqlite3.connect(world.catalog.path)) as db:
        db.execute("create table padding(value)")
        db.execute("insert into padding values (zeroblob(131072))")
        db.execute("drop table padding")
        db.commit()
    world.catalog.file_sha256 = s11.sha256_file(world.catalog.path)
    native = world.root / "fictional_generated_native"
    io.reserve(native)
    maximum_hashes = 4 if catalog_only else 8 if graph_kind is None else 9
    maxima = proposed_limits(world) | {"generated_roots": [str(native)],
                                       "maximum_hash_passes": maximum_hashes, "maximum_native_opens": 4}
    if integrated is not None:
        roots = (world.root / "plan_db", world.root / "plan_db_opener", native)
        for directory in roots[:2]:
            io.reserve(directory)
        integrated["roots"] = roots
        maxima.update(generated_roots=list(map(str, roots)), maximum_hash_passes=2048,
                      maximum_native_opens=2048, maximum_metadata_calls=65536,
                      maximum_metadata_bytes=128*2**20)
    path, fields, grants = stage_fixture(world, case, maxima)
    old = fields["catalog_source"]["grant_sha256"]
    permission = io.metadata(world.records.raw(old))
    registration_id = permission["registration_sha256"]
    registration = io.metadata(world.records.raw(registration_id))
    if integrated is not None:
        integrated.update(path=path, identity=registration["identity"])
    guarded = {permission[key] for key in ("originals_sha256", "acceptance_sha256", "registration_sha256")}

    def configure(config: dict[str, Any], binding: Any, model: Any) -> tuple[list[Any], Any]:
        root = path.parent
        design = io.metadata((Path(__file__).parents[1] / "docs" / "scientific_assets"
                              / "stage12a_handoff_design_adoption_v1.json").read_bytes())
        design = design | {"scope": b.SYNTHETIC}
        release = {
            "schema_version": "stage12a_handoff_release_v1", "scope": b.SYNTHETIC,
            "policy_sha256": handoff.POLICY, "decision_sha256": handoff.DECISION,
            "adoption_sha256": world.put(design), "reviewed_patch_sha256": handoff.PATCH,
            **{name: binding[name] for name in (
                "source_git_sha", "source_inventory_sha256", "runtime_inventory_sha256",
            )}, "monitor_source_sha256": H, "observation_codec": monitor.ORIGINAL_ROLE_OBSERVATION,
        }
        release_id = world.put(release)
        role = {
            "schema_version": "stage12a_monitor_role_ra_g1_v1", "scope": b.SYNTHETIC,
            "policy_sha256": handoff.POLICY, "release_sha256": release_id,
            "registration_sha256": registration_id, "registration_path": str(path),
            "identity": registration["identity"], "filesystem_root": str(root),
            "filesystem_identity": list(assurance.private_root_identity(root)[0][1:]),
            "generated_roots": [str(native)], "generated_paths": [str(native / "main.sqlite")],
        }
        if catalog_only:
            role["generated_paths"] = []
        if integrated is not None:
            role.update(generated_roots=maxima["generated_roots"],
                        generated_paths=[str(p / "selection.sqlite")+s
                                         for p in roots[:2] for s in ("","-journal","-wal","-shm")])
        if case == "role_registration_mismatch":
            role["registration_sha256"] = H
        role_id = world.put(role)
        limits = {"hashes": 1 if case == "budget_exhausted" else maximum_hashes,
                  "metadata_calls": 128, "metadata_bytes": 1_000_000, "opens": 4}
        if catalog_only:
            limits.update(opens=2)
        plan = {
            "schema_version": "stage12a_invocation_budget_ra_g1_v1", "scope": b.SYNTHETIC,
            "monitor_role_sha256": role_id, "output_parent": str(world.root), "limits": limits,
            "slots": [limits, *[dict.fromkeys(handoff.METERS, 0) for _ in model["slots"][1:]]],
        }
        if integrated is not None:
            plan.update({k: model["original_plan"][k] for k in ("limits", "slots")})
        plan_id = world.put(plan)
        reference = {"release_sha256": release_id, "monitor_role_sha256": role_id,
                     "budget_sha256": plan_id}
        revised = permission | reference | {"schema_version": "stage12a_consumer_permission_v2"}
        grant_id = world.put(revised)
        resource = io.metadata(world.records.raw(config["resource_paths"]["registered_paths_record_sha256"]))
        resource.update(schema_version="stage12_registered_native_and_original_paths_ra_g1_v1",
                        native_roots=role["generated_roots"], native_paths=role["generated_paths"],
                        monitor_role_sha256=role_id, budget_sha256=plan_id)
        if catalog_only and case == "namespace_mismatch":
            resource["native_roots"] = [str(world.root)]
        config["resource_paths"]["registered_paths_record_sha256"] = world.put(resource)
        config.update(fields, schema_version=handoff.CONFIG,
                      catalog_file_sha256=world.catalog.file_sha256,
                      catalog_source={"family": "STAGE12A", "grant_sha256": grant_id},
                      handoff=reference | {"policy_sha256": handoff.POLICY})
        if catalog_only or integrated is not None:
            config.update(schema_version=handoff.CATALOG_CONFIG if catalog_only else handoff.PLAN_CONFIG,
                          temporary_identity=list(assurance.private_root_identity(native)[0][1:]))
            config["runtime"]["temporary_root"] = str(native)
        if graph_kind is not None:
            from test_stage12_b2_sampling_composition import ap_inputs
            from test_stage12_b2_ra_g1 import ra_pipeline_inputs

            profile, workload_plan, _, _, _, rows = (
                ra_pipeline_inputs if graph_kind == "RA" else ap_inputs
            )(world)
            work = world.root / "fictional_graph_work"
            raw = b"".join(b.canonical(row) for row in rows)
            io.write(work, raw)
            config["bootstrap"] = {"plan_sha256": world.put(workload_plan), "profile_sha256": world.put(profile)}
            config["bootstrap_work_file"] = {"path": str(work), "sha256": b.sha(raw).hex()}
        exact = [grant for grant in grants if grant["evidence_sha256"] != old]
        if integrated is not None:
            cap = config["capability_evidence_sha256"]
            if case != "no_cap":
                exact.append(dict(purpose="supported_size", evidence_sha256=cap, context_sha256=cap))
            if case != "no_depth":
                exact.append(dict(purpose="calibration_depths", evidence_sha256=config["depth_decision_sha256"],
                    context_sha256=b.digest(dict(C=config["C"],T=config["T"],supported=40,binding=world.catalog.binding))))
        if catalog_only or integrated is not None:
            digest = config["input_binding_sha256"]
            exact.append({"purpose": "protected_input", "evidence_sha256": digest, "context_sha256": digest})
        for record in (design, release, role, plan, revised):
            digest = b.digest(record)
            guarded.add(digest)
            if case != "absent_v2_consumer" or record is not revised:
                exact.append({"purpose": "protected_input", "evidence_sha256": digest,
                              "context_sha256": digest})
        return exact, guarded

    return path, native, ra_lp_runtime(world, monkeypatch, configure_handoff=configure,
                                      sqlite_main_bytes=65536, catalog_only=catalog_only, catalog_case=case, integrated=integrated)


def test_integrated_planning_attachment_phase_reopen_and_occupation(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path, _, (port, config, out, scratch) = successor(world, monkeypatch)
    before = snapshot(path.parent)
    hashes = observe_hashes(monkeypatch, path)
    connect = sqlite3.connect
    denied = []

    class Probed(sqlite3.Connection):
        def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
            cursor = super().execute(sql, parameters)
            if sql.lower().startswith("attach database") and str(parameters[0]).startswith(path.as_uri() + "?"):
                with pytest.raises(sqlite3.OperationalError, match="readonly"):
                    super().execute("create table input.fictional_attempt(x)")
                denied.append("attachment")
            return cursor

    def checked(database: Any, **kw: Any) -> Any:
        db = connect(database, factory=Probed, **kw)
        if str(database).startswith(path.as_uri() + "?"):
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                db.execute("create table fictional_attempt(x)")
            denied.append("main")
        return db

    monkeypatch.setattr(sqlite3, "connect", checked)
    result = cli.execute("plan-calibration", cli.Session(port, config, out, scratch, H))
    assert result["scientific_N_selected"] is False
    assert path.stat().st_size > 65536
    assert len(hashes) == 8
    assert denied == ["main", "attachment", "attachment"]
    assert snapshot(path.parent) == before
    invocation = port.ra_original_invocation
    assert invocation.usage["hashes"] == 8
    assert invocation.usage["opens"] == 3
    row = port.ra_resource_session.monitor.last
    digest = row["visible_identity_inventory_sha256"]
    original = monitor.read_original_observation(
        port.ra_resource_session.original_root / (digest + ".record"), expected_sha256=digest,
        test_only=True, original_role=invocation.role,
    )
    assert original["original_occupied_bytes"] == path.stat().st_blocks * 512
    assert original["generated_occupied_bytes"] == 0
    assert original["total_occupied_bytes"] == original["original_occupied_bytes"]
    assert port.ra_pending_record["schema_version"] == resources.PENDING_ORIGINAL
    with pytest.raises((c.Stage12Error, FileNotFoundError)):
        resources.require_worker_success(port, 1)


@pytest.mark.parametrize(("case", "reason"), [
    ("role_registration_mismatch", "S12A_ORIGINAL_REGISTRATION"),
    ("absent_v2_consumer", "S12_PRIVATE_FILE_INVALID"),
    ("absent_acceptance", None),
    ("replayed_job", "S12A_POSTFLIGHT"),
    ("budget_exhausted", "S12A_ORIGINAL_BUDGET_EXHAUSTED"),
])
def test_integrated_admission_refuses_bad_chain(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    reason: str | None,
) -> None:
    path, _, (port, config, out, scratch) = successor(world, monkeypatch, case=case)
    hashes = observe_hashes(monkeypatch, path)
    with pytest.raises((c.Stage12Error, FileNotFoundError), match=reason):
        cli.execute("plan-calibration", cli.Session(port, config, out, scratch, H))
    assert len(hashes) == (1 if case == "budget_exhausted" else 0)


def test_unassigned_native_file_rejected_before_catalog_hash(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path, native, (port, config, out, scratch) = successor(world, monkeypatch)
    io.write(native / "unassigned.sqlite", b"Fictional unknown file")
    hashes = observe_hashes(monkeypatch, path)
    with pytest.raises(c.Stage12Error):
        cli.execute("plan-calibration", cli.Session(port, config, out, scratch, H))
    assert not hashes


def test_frozen_configuration_still_rejects_successor_fields(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, (port, config, _, _) = successor(world, monkeypatch)
    with closing(port):
        with pytest.raises(c.Stage12Error, match="B2_RA_CONFIGURATION_FIELDS"):
            contract.validate_runtime_configuration(config | {"schema_version": contract.CONFIG})
        with pytest.raises(c.Stage12Error, match="S12A_SOURCE_FAMILY"):
            contract.validate_runtime_configuration(
                config | {"catalog_source": {"family": "HISTORICAL_B2", "grant_sha256": H}}
            )


def test_stage11_legacy_hash_accepts_path_alone(tmp_path: Path) -> None:
    path = tmp_path / "fictional-content"
    path.write_bytes(b"fictional bytes")
    assert s11.sha256_file(path) == b.sha(b"fictional bytes").hex()
    assert s11.sha256_file(path, expected_bytes=15) == s11.sha256_file(path)


def finish_fictional_phase(port: Any, world: Any) -> dict[str, Any]:
    session = port.ra_resource_session
    root = session.root

    def guard() -> None:
        b.require(world.clock.now_ns() < port.deadline, "RA_G1_DEADLINE")

    def read(name: str) -> Any:
        return io.metadata(io.read(root / (name + ".record"), limit=8192))

    # A no-input local child provides genuine wait status for the fictional phase.
    pid = os.posix_spawn(os.path.realpath(sys.executable), [sys.executable, "-c", "pass"], {"PATH": os.defpath})
    assert os.waitpid(pid, 0) == (pid, 0)
    child = {"pid": pid, "wait_status": 0, "acquired_mono_ns": world.clock.now_ns()}
    child_path = root / "child_return.record"
    io.write(child_path, b.canonical(child))
    terminal_path = root / "phase_terminal.record"

    charged = []

    def charge(size: int, creation: int) -> None:
        charged.append((size, creation))

    resources.verify_registered_tail(
        port.ra_pending_record, child, expected_configuration=port.config,
        check=guard, clock_ns=world.clock.now_ns, charge=charge,
        read_charge=port.charge_ra_original_read, test_only=True,
        current_counter_sha256=b.digest(port.resource_monitor_counters()),
        genuine_wait_status=0, expected_child_pid=pid,
    )
    resources.verify_setup_tail(
        port.ra_pending_record, child, check=guard, clock_ns=world.clock.now_ns,
        charge=charge, read_charge=port.charge_ra_original_read, test_only=True,
        current_counter_sha256=b.digest(port.resource_monitor_counters()),
        genuine_wait_status=0, expected_child_pid=pid,
    )
    returned = {"pid": pid, "returncode": 0, "acquired_mono_ns": world.clock.now_ns(),
                "phase_terminal_sha256": b.digest(read("phase_terminal"))}
    return_path = root / "supervisor_return.record"
    io.write(return_path, b.canonical(returned))
    return dict(
        output_parent=world.root, pending_record=port.ra_pending_record,
        phase_terminal_path=terminal_path, child_result_path=child_path,
        supervisor_return_path=return_path, actual_supervisor_returncode=0,
        expected_supervisor_pid=pid, check=guard, clock_ns=world.clock.now_ns,
        clock_utc=world.clock.utc, charge=charge, read_charge=port.charge_ra_original_read,
        expected_configuration=port.config, test_only=True,
    )


@pytest.mark.parametrize("damage", ["none", "worker_binding", "monitor_inode", "pending_downgrade", "pending_join"])
def test_supervisor_release_and_historical_reopen(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
    damage: str,
) -> None:
    path, _, (port, config, out, scratch) = successor(world, monkeypatch)
    hashes = observe_hashes(monkeypatch, path)
    cli.execute("plan-calibration", cli.Session(port, config, out, scratch, H))
    arguments = finish_fictional_phase(port, world)
    if damage == "worker_binding":
        record_path = port.ra_resource_session.root / "worker_validation.record"
        observed = io.metadata(io.read(record_path))
        record_path.write_bytes(b.canonical(observed | {"binding_sha256": H}))
    elif damage == "monitor_inode":
        stream = port.ra_resource_session.writer.path
        data = stream.read_bytes()
        replacement = stream.with_suffix(".fictional-replacement")
        io.write(replacement, data)
        replacement.replace(stream)
    elif damage in {"pending_downgrade", "pending_join"}:
        record = arguments["pending_record"]
        if damage == "pending_downgrade":
            changed = {key: record[key] for key in resources.PENDING_SCHEMA}
            changed["schema_version"] = resources.PENDING
        else:
            changed = record | {"slot_binding_sha256": H, "supervisor_context_sha256": H}
        root = resources.completion_root(world.root, record["model_sha256"])
        (root / "000001.pending.json").write_bytes(b.canonical(changed))
        arguments["pending_record"] = changed
    if damage != "none":
        with pytest.raises(c.Stage12Error):
            resources.finalize_worker_pending(**arguments)
        root = resources.completion_root(world.root, port.resource_binding["model_sha256"])
        assert not (root / "000001.success.json").exists()
        return
    resources.finalize_worker_pending(**arguments)
    historical: Any = SimpleNamespace(
        settings=port.settings, config=config, resource_binding=port.resource_binding,
        records=port.records, authority=port.authority, test_only=True,
        check_deadline=arguments["check"], charge_ra_original_read=port.charge_ra_original_read,
    )
    assert resources.require_worker_success(historical, 1)["native_maximum"] == "NOT_PROVEN"
    assert len(hashes) == 8
    io.write(Path(str(path) + "-wal"), b"fictional change during reuse")
    with pytest.raises(c.Stage12Error, match="S12A_MONITOR_ORIGINAL_CHANGED"):
        resources.require_worker_success(historical, 1)


def test_real_site_guard_refuses_successor_before_protected_read(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, (port, config, _, _) = successor(world, monkeypatch)
    port.close()
    development = config | {"runtime": config["runtime"] | {"population_scope": b.DEVELOPMENT}}
    with pytest.raises(ExecutionPolicyError):
        runtime.RuntimePort(development, resource_role_entry_ns=1)


@pytest.mark.parametrize("kind", ["RA", "RS1"])
def test_graph_member_under_successor_monitor(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_b2_ra_g1_graph as ra_graph, s12_b2_acceptance_graph as rs_graph,
    )

    path, _, (port, config, out, scratch) = successor(world, monkeypatch, graph_kind=kind)
    graph = ra_graph if kind == "RA" else rs_graph
    spec = config["bootstrap"]
    profile = io.metadata(world.records.raw(spec["profile_sha256"]))
    plan = io.metadata(world.records.raw(spec["plan_sha256"]))
    row = {
        "exact_plan_sha256": spec["plan_sha256"], "member_id": 1,
        "plan_binding_sha256": plan["resource_workload_sha256"],
        "work_file_sha256": config["bootstrap_work_file"]["sha256"],
        "window_plan_sha256": plan["window_plan_sha256"],
        "calibration_selection_sha256": world.selection_hash, "N_decision_sha256": None,
    }
    hashes = observe_hashes(monkeypatch, path)
    phases = []
    actual = resources.actual_phase_opener

    def phase_opener(phase: Any, session: Any, result: Any) -> Any:
        before = len(hashes)
        assert before == 4
        checker = graph.RuntimeOriginals(port, world.root / "fictional_prior_graph")
        assert checker.member(row, profile["resource_retention_model"]) == plan
        phases.append(len(hashes) - before)
        return actual(phase, session, result)

    monkeypatch.setattr(resources, "actual_phase_opener", phase_opener)
    cli.execute("plan-calibration", cli.Session(port, config, out, scratch, H))
    assert phases == [1] and len(hashes) == 9


def test_generated_database_still_hits_old_cap_and_v1_denies_original(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from test_stage12a_catalog_handoff import ra_selection
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_b2_catalog as catalog, s12_b2_ra_g1_allocation as allocation,
    )

    path, native, (port, _, _, _) = successor(world, monkeypatch)
    with closing(port):
        generated = native / "unregistered.sqlite"
        io.write(generated, bytes(65537))
        controls = allocation.Controls(ra_selection(65536))
        with io.allocation_controls(controls):
            for source, read_only in ((path, True), (generated, False), (generated, True)):
                with pytest.raises(c.Stage12Error, match="SQLITE"):
                    catalog.connect(source, read_only=read_only)


def test_same_plan_slot_cannot_reset_a_precharge(world: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    _, _, (port, config, _, _) = successor(world, monkeypatch)
    with closing(port):
        ref = config["handoff"]
        role_id = ref["monitor_role_sha256"]
        budget = ref["budget_sha256"]
        role = handoff.MonitorRole(role_id, io.metadata(world.records.raw(role_id)))
        plan = io.metadata(world.records.raw(budget))
        invocation = handoff.Invocation(port, role, budget, plan)

        def charge(*args: object) -> None:
            # The worker lifecycle test exercises real monitor charging.
            return None

        invocation.claim(charge, charge)
        invocation.debit(hashes=invocation.reserved["hashes"])
        with pytest.raises(c.Stage12Error, match="S12A_ORIGINAL_BUDGET_EXHAUSTED"):
            invocation.debit(hashes=1)
        replay = handoff.Invocation(port, role, budget, plan)
        with pytest.raises(FileExistsError):
            replay.claim(charge, charge)
        assert not replay.claimed
