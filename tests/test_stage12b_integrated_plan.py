"""Fictional 12A evidence only. No live authority or site simulation."""
# ruff: noqa: F811 -- imported pytest fixture

from __future__ import annotations
from pathlib import Path
from typing import Any
from collections.abc import Callable
from safe_geocoding_pipeline.execution_policy import ExecutionPolicyError
import pytest

from stage12_b2_synthetic import H
from stage12b_verify_fixture import process_args
from test_stage12a_catalog_handoff import FixtureWorld, snapshot, world  # noqa: F401
from test_stage12a_handoff_integration import successor
from test_stage12_public_sampling_integration import RealClock
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_calibration as calibration,
    s12_b2_planning as planning,
    s12_retrieval_contract as c,
    s12_b2_ra_g1_graph as graph,
    s12_b2_contract as b,
    s12b_verify_catalog as command,
    s12b_integrated_plan as plan,
    s12_storage as io,
)


def exercise(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    state: dict[str, Any],
    fault: str = "none",
    case: str = "valid",
) -> dict[str, Any]:
    state["case"] = case
    clock = RealClock()

    def bind(facts: Any) -> list[Any]:
        state["processes"] = facts
        # The worker, supervisor and later ledger reader share this origin.
        state["clock"] = clock
        path, native, (_, cfg, report, scratch) = successor(
            world, monkeypatch, case=case, integrated=state
        )
        # The fixture clock can be the fake or real implementation.
        fixture_clock: object = world.clock
        assert fixture_clock is clock
        state.update(
            cfg=cfg, report=report, native=native, before=snapshot(path.parent)
        )
        if case == "revoked":
            current = Path(cfg["runtime"]["local_preparation_current_path"])
            current.write_bytes(
                b.canonical(
                    io.metadata(io.read(current))
                    | {"valid_until": "2025-02-01T00:00:00.000000Z"}
                )
            )
        config = world.root / "plan.json"
        io.write(config, b.canonical(cfg))
        return [
            plan.PHASE,
            "--configuration",
            str(config),
            "--configuration-sha256",
            b.digest(cfg),
            "--runtime-port",
            str(plan.loader()),
            "--runtime-port-sha256",
            cfg["runtime_port_sha256"],
            "--authorization-sha256",
            H,
            "--output",
            str(report),
            "--scratch",
            str(scratch),
        ]

    result: dict[str, Any] = command.rehearse_plan(
        clock=clock,
        process_args=lambda role: process_args(clock, role, fault),
        bind=bind,
    )
    return result


@pytest.mark.parametrize(
    "immutable,offline_slots", [(False, None), (False, 2), (True, 2), (False, 1)]
)
def test_integrated(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    immutable: bool,
    offline_slots: int | None,
) -> None:
    state: dict[str, Any] = {"offline_slots": offline_slots}
    result = exercise(world, monkeypatch, state, "immutable" if immutable else "none")
    cfg = state["cfg"]
    print(result)
    assert state["path"].read_bytes() == world.catalog.path.read_bytes()
    assert cfg is not None
    control = calibration.select(
        world.catalog,
        world.root / "control.sqlite",
        C=6,
        T=12,
        supported=40,
        authority=world.gate,
        decision_hash=cfg["depth_decision_sha256"],
    )
    core = planning.seal_core(
        world.records,
        control,
        world.catalog,
        lineage_hash=world.lineage_digest,
        capability_hash=cfg["capability_evidence_sha256"],
        decision_hash=cfg["depth_decision_sha256"],
        owner=lambda: None,
        secret_guard=lambda raw: None,
    )
    output = io.metadata(io.read(state["report"]))
    assert (
        output["calibration_plan_sha256"] == core
        and output["scientific_N_selected"] is False
    )
    assert output["aggregate"]["counts"] == world.catalog.validate_relations()
    counts = output["aggregate"]["counts"]
    assert [
        counts[key]
        for key in (
            "sources",
            "semantic_requests",
            "sources_without_context",
            "zero_query_contexts",
            "shared_requests_multiple_contexts",
            "population_mapback_rows",
        )
    ] == [3, 1, 1, 1, 1, 4]
    print("map-back", counts)
    check_intervals(cfg)
    if offline_slots != 1:
        continuation(world, cfg, result)
    assert result["usage"]["hashes"] == (2 if immutable else 9)
    assert result["usage"]["opens"] == 4 and result["counters"]["SQLITE"] == 7
    assert state["before"] == snapshot(state["path"].parent)
    assert not list(state["native"].iterdir())
    assert result["report_sha256"] == b.sha(state["report"].read_bytes()).hex()


@pytest.mark.parametrize(
    "case",
    [
        "no_cap",
        "no_depth",
        "wrong_run",
        "absent_v2_consumer",
        "expired",
        "revoked",
        "small_cap",
        "incomplete_cap",
        "tight_setup",
        "role_registration_mismatch",
    ],
)
def test_before_original(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    capfd: pytest.CaptureFixture[str],
) -> None:
    state: dict[str, Any] = {}
    with pytest.raises(c.Stage12Error) as error:
        exercise(world, monkeypatch, state, "none", case)
    detail = capfd.readouterr().err
    print(case, str(error.value), detail)
    expected = {
        "no_depth": "S12_PRIVATE_FILE_INVALID",
        "no_cap": "S12_PRIVATE_FILE_INVALID",
        "wrong_run": "S12A_ARTIFACT_SEAL",
        "absent_v2_consumer": "S12_PRIVATE_FILE_INVALID",
        "revoked": "LP1_REVOKED_OR_EXPIRED",
        "expired": "B2_RUNTIME_AUTHORITY_EXPIRED",
        "small_cap": "S12B_PLAN_DEPTH",
        "incomplete_cap": "B2_CAPABILITY_UNRESOLVED",
        "tight_setup": "S12B_PHASE_BUDGET",
        "role_registration_mismatch": "S12A_ORIGINAL_REGISTRATION",
    }
    assert expected[case] in detail
    if case == "small_cap":
        with pytest.raises(c.Stage12Error, match="B2_CALIBRATION_LIMITS"):
            calibration.select(
                world.catalog,
                world.root / "control.sqlite",
                C=6,
                T=12,
                supported=11,
                authority=world.gate,
                decision_hash=state["cfg"]["depth_decision_sha256"],
            )
        assert not (world.root / "control.sqlite").exists()
    assert "catalogue hashes 0" in detail or (
        "fictional binder B2_RUNTIME_AUTHORITY_EXPIRED" in detail and case == "expired"
    )
    assert all(not list(x.iterdir()) for x in state["roots"])
    assert not state["report"].exists()


@pytest.mark.parametrize(
    "fault",
    [
        "gap",
        "stale_parent",
        "parent_missing",
        "late_revoke",
        "lost_finish",
        "lost_inventory",
        "lost_terminal",
        "changed_report",
        "changed_counter",
        "input_identity",
        "spill",
        "temp_substitution",
    ],
)
def test_no_terminal_success(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    fault: str,
    capfd: pytest.CaptureFixture[str],
) -> None:
    state: dict[str, Any] = {}
    with pytest.raises(c.Stage12Error) as error:
        exercise(world, monkeypatch, state, fault)
    detail = str(error.value) + " " + capfd.readouterr().err
    print(fault, detail[-110:])
    expected = {
        "gap": "RA_G1_MONITOR_GAP",
        "parent_missing": "S12B_PLAN_PROCESS_SCOPE",
        "stale_parent": "S12B_PLAN_PROCESS_SCOPE",
        "input_identity": "S12A_ORIGINAL_IDENTITY",
        "temp_substitution": "S12B_TEMP_IDENTITY",
        "spill": "S12B_TEMP_IDENTITY",
        "changed_report": "S12B_REPORT_CHANGED",
        "lost_terminal": "S12_PRIVATE_FILE_INVALID",
        "lost_finish": "B2_GRAPH_BLOCKED",
        "lost_inventory": "S12B_PLAN_FINISH",
        "changed_counter": "S12_METADATA_INVALID",
        "late_revoke": "S12_PRIVATE_FILE_INVALID",
    }
    assert expected[fault] in detail
    assert not (command.completion_path(state["cfg"]) / "000001.success.json").exists()
    if fault.startswith(("lost", "changed", "late")):
        assert state["report"].is_file()


def test_no_site(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    with pytest.raises(ExecutionPolicyError):
        command.main(
            [
                plan.PHASE,
                *[
                    arg
                    for name in ("configuration", "runtime-port", "authorization")
                    for arg in ("--" + name + "-sha256", H)
                ],
                "--configuration",
                "missing",
                "--runtime-port",
                "missing",
                "--output",
                "none",
                "--scratch",
                "none",
            ]
        )


def continuation(
    world: FixtureWorld,
    cfg: dict[str, Any],
    result: dict[str, Any],
    *,
    insufficient: bool = False,
) -> None:
    """Append a fictional second binding only. No BEGIN or second command execution."""
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_b2_ra_g1_local as local,
        s12_b2_ra_g1_resources as ra,
        s12_b2_runtime as runtime,
        s12a_handoff_v1 as handoff,
    )

    def get(d: Any) -> Any:
        return io.metadata(world.records.raw(d))

    prior = cfg["runtime"]["resource_retention"]
    model_id = prior["model_sha256"]
    root = world.root / ("ra_g1_acceptance_" + model_id)
    finish = root / "000003.json"
    first = io.metadata(io.read(root / "000001.json"))
    trust = get(cfg["runtime"]["authority_sha256"])

    def grant(purpose: str, d: Any, record: Any) -> None:
        trust["grants"].append(
            dict(purpose=purpose, evidence_sha256=d, context_sha256=b.digest(record))
        )

    def protect(record: Any) -> Any:
        d = world.put(record)
        grant("protected_input", d, record)
        return d

    second = graph.configuration_scope_record(cfg)
    second.update(schema_version=handoff.CONFIG)
    second["runtime"]["phase"] = "build-workload"
    alloc = get(prior["allocation_limits_sha256"]) | {"command_id": 2}
    pointer = second["runtime"]["resource_retention"]
    pointer.update(command_id=2, allocation_limits_sha256=world.put(alloc))
    old = cfg["handoff"]
    role = get(old["monitor_role_sha256"])
    registration = get(role["registration_sha256"])
    folder = world.root / "next_fictional_root"
    io.reserve(folder)
    registration["resources"]["generated_roots"] = [str(folder)]
    reg = protect(registration)
    role.update(
        generated_roots=[str(folder)], generated_paths=[], registration_sha256=reg
    )
    role_id = protect(role)
    budget = get(old["budget_sha256"]) | {"monitor_role_sha256": role_id}
    budget_id = protect(budget)
    second["handoff"].update(budget_sha256=budget_id, monitor_role_sha256=role_id)
    permission = get(cfg["catalog_source"]["grant_sha256"]) | dict(
        registration_sha256=reg, budget_sha256=budget_id, monitor_role_sha256=role_id
    )
    second["catalog_source"]["grant_sha256"] = protect(permission)
    proof = dict(
        schema_version=ra.SETUP_COUNTER_PREFIX,
        model_sha256=model_id,
        prior_slot_id=1,
        source_success_sha256=result["success_sha256"],
        root_attempts=0,
        counter_snapshot_sha256=world.put(result["counters"]),
    )
    pending = io.metadata(io.read(command.completion_path(cfg) / "000001.pending.json"))
    grant("resource_phase_terminal", result["success_sha256"], pending)
    prefix = world.put(proof)
    second["resource_paths"]["setup_counter_prefix_sha256"] = prefix
    second["command_paths"].update(
        scratch_path=str(folder / "future.sqlite"),
        output_path=str(world.root / "unissued"),
    )
    second["resource_paths"].update(
        resource_evidence_root=str(world.root / "unissued_evidence"),
        bindings_path=str(world.root / "unissued_binding"),
    )
    second["runtime"]["temporary_root"] = str(folder)
    registered = get(cfg["resource_paths"]["registered_paths_record_sha256"])
    registered.update(
        monitor_role_sha256=role_id,
        budget_sha256=budget_id,
        native_roots=[str(folder)],
        native_paths=[],
    )
    second["resource_paths"]["registered_paths_record_sha256"] = world.put(registered)
    workload = (
        get(cfg["local_workload_sha256"])
        | second["command_paths"]
        | dict(
            phase=local.PHASES["build-workload"],
            parameters_sha256=local.workload_parameters_hash(second),
        )
    )
    second["local_workload_sha256"] = world.put(workload)
    bound = get(alloc["resource_assurance_binding_sha256"]) | dict(
        configuration_scope_sha256=ra.configuration_scope(second)
    )
    alloc.update(resource_assurance_binding_sha256=world.put(bound))
    pointer["allocation_limits_sha256"] = world.put(alloc)
    grant("resource_retention_allocation_limits", b.digest(alloc), alloc)
    grant(
        "resource_retention_native_risk_inventory",
        alloc["native_risk_inventory_sha256"],
        alloc,
    )
    local_scope = get(cfg["runtime"]["local_preparation_authority_sha256"]) | dict(
        phase=local.PHASES["build-workload"],
        configuration_scope_sha256=local.scope_hash(second),
        workload_sha256=b.digest(workload),
        resource_assurance_binding_sha256=b.digest(bound),
        bounds={key: second["runtime"][key] for key in local.BOUNDS},
    )
    second["runtime"]["local_preparation_authority_sha256"] = world.put(local_scope)
    grant(
        "resource_graph_prerequisite_local_authority",
        b.digest(local_scope),
        local_scope,
    )
    row = first | dict(
        slot_id=2,
        configuration_scope_sha256=world.put(second),
        command_scope_sha256=graph.command_scope(second),
        bound_utc=world.clock.utc(),
        prerequisite_inventory_sha256=world.put(
            [dict(record_kind="LOCAL_AUTHORITY", sha256=b.digest(local_scope))]
        ),
        allocation_limits_sha256=pointer["allocation_limits_sha256"],
        previous_ledger_sha256=b.sha(finish.read_bytes()).hex(),
    )
    grant("resource_graph_binding", b.digest(row), row)
    pointer["slot_binding_sha256"] = b.digest(row)
    grant(
        "resource_setup_counter_prefix",
        prefix,
        {"configuration_scope_sha256": b.digest(second)},
    )
    trust.update(phase_names=["build-workload"], scope_sha256=b.digest(second))
    second["runtime"]["authority_sha256"] = world.put(trust)
    auth = runtime.Authority(world.records, b.digest(trust), second, world.clock)
    charges = []
    originals = graph.ScientificOriginals(
        world.records,
        auth,
        member_source=None,
        calibration_source=None,
        campaign_source=None,
        publication_source=None,
        check=lambda: None,
    )
    ledger = graph.AcceptanceLedger(
        root,
        get(model_id),
        records=world.records,
        authority=auth,
        originals=originals,
        check=originals.check,
        now=world.clock.utc,
        history_charge=lambda *a: charges.append(a),
        expected_head=row["previous_ledger_sha256"],
    )
    staged = ledger.model["schema_version"] == plan.STAGED
    before = ledger.accounting()
    if staged:
        assert before["reserved_slots"] == before["terminal_slots"] == 1
        assert (
            before["logical_write_bytes_precharged"]
            == ledger.model["slots"][0]["logical_write_ceiling_bytes"]
        )
    if insufficient:
        with pytest.raises(c.Stage12Error, match="S12B_PLAN_CUMULATIVE_LIMIT"):
            ledger.append_binding(row, second)
        assert ledger.reopen() == before
        assert ledger.next_slot == 2 and 2 not in ledger.bindings
        assert not (root / "000004.json").exists()
        return
    plan.check_history(ledger, row, ledger.bindings, ledger.terminals)
    assert charges and ledger.next_slot == 2
    for change in (
        {"root_attempts": 1},
        {"prior_slot_id": 2},
        {"source_success_sha256": H},
    ):
        bad = graph.configuration_scope_record(second)
        bad["resource_paths"]["setup_counter_prefix_sha256"] = world.put(proof | change)
        bad_bound = bound | dict(configuration_scope_sha256=ra.configuration_scope(bad))
        changed = world.put(
            alloc | dict(resource_assurance_binding_sha256=world.put(bad_bound))
        )
        bad["runtime"]["resource_retention"]["allocation_limits_sha256"] = changed
        with pytest.raises(c.Stage12Error, match="S12B_PLAN_PREFIX"):
            plan.check_history(
                ledger,
                row
                | dict(
                    configuration_scope_sha256=world.put(bad),
                    allocation_limits_sha256=changed,
                ),
                ledger.bindings,
                ledger.terminals,
            )
    assert ledger.append_binding(row, second) == b.digest(row)
    after = ledger.reopen()
    if staged:
        # A binding is permanently charged even without a second BEGIN.
        assert after["reserved_slots"] == 2 and after["terminal_slots"] == 1
        assert (
            after["logical_write_bytes_precharged"]
            == ledger.model["logical_write_ceiling_bytes"]
        )
        assert (
            after["application_creation_attempts_precharged"]
            == ledger.model["creation_attempt_ceiling"]
        )
        with pytest.raises(c.Stage12Error, match="B2_GRAPH_BINDING_ORDER"):
            ledger.append_binding(row, second)
        assert ledger.reopen() == after
    assert ledger.next_slot == 2 and ledger.active is None
    counter = Path(pending["resource_evidence_root"]) / "worker_counters.record"
    counter.write_bytes(b.canonical(result["counters"] | {"root_attempts": 1}))
    with pytest.raises(c.Stage12Error, match="S12B_PLAN_PREFIX"):
        ledger.reopen()
    assert not (command.completion_path(cfg) / "000002.pending.json").exists()


def test_next_operation_needs_remaining_budget(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    state: dict[str, Any] = {"offline_slots": 2, "cap_at_first": True}
    result = exercise(world, monkeypatch, state)
    continuation(world, state["cfg"], result, insufficient=True)


def test_staged_budget_preserves_intents_and_refuses_unpriced_work(world: Any) -> None:
    from copy import deepcopy
    import stage12b_plan_fixture as fixture
    from test_stage12_b2_ra_g1 import model

    def build(count: int | None) -> dict[str, Any]:
        value, allocation = model(world, first_duration_ms=120000, inventory_rows=64)
        fixture.roster(
            value,
            allocation,
            dict(input_binding_sha256=H, catalog_file_sha256=H),
            world,
            dict(
                path=world.catalog.path,
                identity=[1] * 9,
                full=105805,
                offline_slots=count,
            ),
        )
        assert isinstance(value, dict)
        graph.validate_model(value)
        return value

    legacy = build(None)
    staged = build(2)
    assert staged["workload_sha256"] == legacy["workload_sha256"]
    assert staged["member_envelopes"] == legacy["member_envelopes"]
    assert len(staged["slots"]) == 2
    assert len(staged["components"]) < len(legacy["components"])
    assert all(c["count_cap"] > 0 for c in staged["components"])
    assert plan.admitted_cost(staged, 0) == (0, 0)
    assert plan.admitted_cost(staged, 2) == (
        staged["logical_write_ceiling_bytes"],
        staged["creation_attempt_ceiling"],
    )
    with pytest.raises(c.Stage12Error, match="S12B_PLAN_OFFLINE_PREFIX"):
        graph.validate_plan_model(staged, {})
    for key in ("logical_write_ceiling_bytes", "creation_attempt_ceiling"):
        smaller = deepcopy(staged)
        smaller[key] -= 1
        smaller["retained_logical_allowance_bytes"] = smaller[
            "logical_write_ceiling_bytes"
        ]
        graph.validate_model(smaller)
        plan.admitted_cost(smaller, 1)
        with pytest.raises(c.Stage12Error, match="S12B_PLAN_CUMULATIVE_LIMIT"):
            plan.admitted_cost(smaller, 2)
        smaller[key] = staged["slots"][0][key] - 1
        smaller["retained_logical_allowance_bytes"] = smaller[
            "logical_write_ceiling_bytes"
        ]
        with pytest.raises(c.Stage12Error, match="S12B_PLAN_CUMULATIVE_LIMIT"):
            graph.validate_model(smaller)

    changes: tuple[Callable[[dict[str, Any]], object], ...] = (
        lambda s: s["slots"][1].update(phase="run-campaign"),
        lambda s: s["slots"][1].update(predecessor_slot_id=0),
        lambda s: s["slots"][0]["allocations"].update(DATA_RAW=1),
        lambda s: s["slots"][0]["allocations"].update(PARTIAL_WRITES=0),
        lambda s: s["slots"][0]["allocations"].update(CLOSURE_UNCERTAINTY=0),
        lambda s: s["slots"][0]["allocations"].update(MONITOR_EVIDENCE=1),
        lambda s: s["components"].pop(),
    )
    for change in changes:
        damaged = deepcopy(staged)
        change(damaged)
        with pytest.raises(c.Stage12Error):
            graph.validate_model(damaged)


def test_maximum_graph_and_proof_order(world: FixtureWorld) -> None:
    from copy import deepcopy
    from test_stage12_b2_ra_g1 import model
    import stage12b_plan_fixture as fixture

    value, allocation = model(world, first_duration_ms=120000, inventory_rows=64)
    fixture.roster(
        value,
        allocation,
        dict(input_binding_sha256=H, catalog_file_sha256=H),
        world,
        dict(
            path=world.catalog.path, identity=[1] * 9, full=105805, offline_slots=None
        ),
    )
    graph.validate_model(value)
    slots = value["slots"]
    assert len(slots) == 642 and len(value["components"]) == 32
    assert sum(x["data_works"] for x in value["member_envelopes"]) == 218410
    assert len([s for s in slots if s["phase"] == "run-campaign"]) == 110
    assert len([s for s in slots if s["phase"] == "run-direct-n"]) == 90
    assert graph.required_prerequisites(slots[0], None) == {"LOCAL_AUTHORITY"}
    changes: tuple[Callable[[dict[str, Any]], object], ...] = (
        lambda m: m["slots"][0].update(phase="build-catalog"),
        lambda m: m["slots"][1].update(predecessor_slot_id=0),
        lambda m: m["slots"][0]["allocations"].update(MAPBACK=0),
        lambda m: m["original_plan"]["limits"].update(hashes=1),
        lambda m: m["member_envelopes"][-1].update(permitted_result_limits=[1]),
        lambda m: m["member_envelopes"][1].update(data_works=2001),
        lambda m: m["slots"][6].update(condition="REQUIRED"),
        lambda m: m["slots"][3].update(phase="evaluate-calibration"),
        lambda m: m["slots"][-1].update(condition="REQUIRED"),
        lambda m: m["slots"][0]["allocations"].update(MONITOR_EVIDENCE=1),
        lambda m: m["slots"][0]["allocations"].update(SQLITE_INDEX=6),
    )
    for change in changes:
        bad = deepcopy(value)
        change(bad)
        with pytest.raises(c.Stage12Error):
            graph.validate_model(bad)
    # Exercise the actual direct-arm skip and exact proof reader. No scientific
    # member, job, or worker success is issued by this boundary check.
    branch = dict(branch="REUSE_FULL_C", N=6, C=6, N_decision_sha256=H)
    proof = [dict(record_kind="N_DECISION", sha256=H)]
    originals = graph.ScientificOriginals(
        world.records,
        world.gate,
        member_source=None,
        calibration_source=None,
        campaign_source=None,
        publication_source=None,
        check=lambda: None,
    )
    start = next(s["slot_id"] for s in slots if s["condition"] == "DIRECT_N_BRANCH")
    end = next(s["slot_id"] for s in slots if s["phase"] == "close-window")
    previous = {start - 1: dict(slot_id=start - 1, schema_version=graph.FINISH)}
    envelope_id = world.put(value)
    for index in range(start, end):
        row = dict(
            schema_version=graph.SKIP,
            slot_id=index,
            envelope_sha256=envelope_id,
            branch_record_sha256=b.digest(branch),
            reason="N_EQUALS_C",
        )
        slot = slots[index - 1]
        graph.AcceptanceLedger._skip_proof_shape(object.__new__(graph.AcceptanceLedger), row, slot, branch, proof)
        if index in (start, start + 2, start + 5, end - 1):
            originals.skip(row, slot, None, branch, proof)
        previous[index] = row
    assert plan.previous_success(value, previous, end) == start - 1
    with pytest.raises(c.Stage12Error):
        originals.skip(row, slot, None, branch | dict(N=3), proof)
    with pytest.raises(c.Stage12Error):
        originals.skip(row, slot, None, branch, [])
    with pytest.raises(c.Stage12Error):
        plan.previous_success(
            value,
            previous | {start - 1: dict(slot_id=start - 1, schema_version=graph.SKIP)},
            end,
        )
    del previous[end - 2]
    with pytest.raises(c.Stage12Error):
        plan.previous_success(value, previous, end)


def test_invalid_entry(world: FixtureWorld, monkeypatch: pytest.MonkeyPatch) -> None:
    context = dict(
        processes=dict(
            version="FICTIONAL_PLAN_PROCESS_ROSTER_V1",
            parent=1,
            supervisor=2,
            collector=3,
            uid=1,
            domain="0::/selected",
            starts=[11, 12, 13],
        )
    )
    _, _, (_, cfg, _, _) = successor(world, monkeypatch, integrated=context)
    plan.configuration(cfg)
    for bad in (
        cfg | {"C": 5},
        cfg | {"T": 10},
        cfg | {"amendment_sha256": H},
        cfg | {"catalog_source": {"family": "HISTORICAL_B2", "grant_sha256": H}},
        cfg | {"native_identities": []},
        cfg | {"handoff": None},
    ):
        with pytest.raises(c.Stage12Error):
            plan.configuration(bad)
    with pytest.raises(c.Stage12Error):
        plan.namespace(
            cfg
            | {
                "command_paths": cfg["command_paths"]
                | {"output_path": cfg["catalog_path"]}
            }
        )
    with pytest.raises(c.Stage12Error):
        plan.namespace(
            cfg | {"native_identities": list(reversed(cfg["native_identities"]))}
        )
    fail = cfg["runtime"]["resource_retention"]
    with pytest.raises(c.Stage12Error):
        plan.configuration(
            cfg
            | {
                "runtime": cfg["runtime"]
                | {"resource_retention": fail | {"command_id": 2}}
            }
        )


def check_intervals(cfg: dict[str, Any]) -> None:
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_ra_g1_monitor as monitor,
    )

    root = Path(cfg["resource_paths"]["resource_evidence_root"])
    assert monitor.PERIOD_NS == 500_000_000 and monitor.MAX_GAP_NS == 1_000_000_000
    for phase in (root.with_name(root.name + "_setup"), root):
        rows = list(
            monitor.read_observations(phase / "observations.bin", maximum_rows=250)
        )
        terminal = io.metadata(io.read(phase / "monitor_terminal.record"))
        assert rows[0]["kind"] == "START" and rows[-1]["kind"] == "FINAL"
        initial = rows[0]["enter_mono_ns"] - terminal["coverage_start_ns"]
        subsequent = max(
            y["enter_mono_ns"] - x["enter_mono_ns"] for x, y in zip(rows, rows[1:])
        )
        age = terminal["last_ack_ns"] - rows[-1]["enter_mono_ns"]
        assert (
            0
            <= max(initial, subsequent)
            <= terminal["max_gap_ns"]
            <= monitor.MAX_GAP_NS
        )
        assert 0 <= age <= monitor.MAX_GAP_NS
        print(
            phase.name,
            dict(
                rows=len(rows),
                start_ns=initial,
                subsequent_ns=subsequent,
                final_ack_age_ns=age,
            ),
        )
