"""Inactive LP-1 registered-12A planning successor. There is no live launcher."""

from contextlib import ExitStack
from pathlib import Path
from typing import Any, TYPE_CHECKING
import os

if TYPE_CHECKING:
    from . import s12_b2_runtime as runtime
    from . import s12_b2_evidence as evidence
    from ..stage12_development_cli import Session as DevelopmentSession

from . import s12_b2_contract as b
from . import s12_storage as io
from . import s12a_handoff_v1 as handoff
from . import s12b_verify_contract as verify
from . import s12b_native_plan as native

CONFIG = handoff.PLAN_CONFIG
PHASE = "plan-calibration"
MODEL = "stage12b_registered_plan_graph_ra_g1_v1"
STAGED = "stage12b_registered_offline_prefix_v2"
MODELS = (MODEL, STAGED)
# Existing RA-G1 emergency allowance. Charge it once per admitted operation.
CLOSURE_BYTES = 256 * 2**20
CLOSURE_CREATIONS = 4096
AMENDMENT = "62ae2afc6af923bd3465582c833f1c3ce43129e0ea3292ac617ab039b0862d6f"
FIELDS = verify.FIELDS | {
    "C",
    "T",
    "capability_evidence_sha256",
    "depth_decision_sha256",
    "native_identities",
    "amendment_sha256",
}


def selected(config: 'dict[str, Any]') -> 'bool':
    return isinstance(config, dict) and config.get("schema_version") in handoff.PLAN_CONFIGS


def configuration(cfg: 'dict[str, Any]') -> None:
    from . import s12_b2_ra_g1_contract as contract
    from . import s12_b2_ra_g1_local as local

    r = cfg["runtime"]
    b.require(
        selected(cfg)
        and set(cfg) == (FIELDS | {"native_entry"} if native.selected(cfg) else FIELDS)
        and cfg["amendment_sha256"] == AMENDMENT
        and r["phase"] == PHASE
        and r["version"] == local.RUNTIME_VERSION
        and r["mode"] == "OFFLINE_ONLY"
        and all(r[k] is None for k in local.SERVICE_FIELDS)
        and r["resource_retention"]["command_id"] == 1
        and cfg["resource_paths"]["setup_counter_prefix_sha256"] is None
        and cfg["catalog_source"]["family"] == "STAGE12A",
        "S12B_PLAN_SCOPE",
    )
    if native.selected(cfg):
        native.validate_entry(cfg)
    handoff.config_shape(cfg)
    for k in (
        "runtime_port",
        "input_binding",
        "catalog_file",
        "lineage_binding",
        "local_workload",
        "depth_decision",
        "capability_evidence",
    ):
        b.validate_type(cfg[k + "_sha256"], "D")
    for k in ("C", "T"):
        b.uint(cfg[k], True)
    b.require(5 < cfg["C"] < cfg["T"] <= 40 and cfg["T"] > 10, "S12B_PLAN_DEPTH")
    b.validate_type(
        cfg["command_paths"],
        {k: {"primitive": "absolute_path"} for k in ("output_path", "scratch_path")},
    )
    b.require(type(cfg["native_identities"]) is list, "S12B_PLAN_NAMESPACE")
    for identity in cfg["native_identities"]:
        b.validate_type(identity, "U[]")
    b.validate_type(cfg["temporary_identity"], "U[]")
    b.require(
        len(cfg["native_identities"]) == 2
        and all(
            len(x) == 4 for x in [*cfg["native_identities"], cfg["temporary_identity"]]
        ),
        "S12B_PLAN_NAMESPACE",
    )
    base = {
        k: v
        for k, v in cfg.items()
        if k
        not in (
            "handoff",
            "catalog_source",
            "temporary_identity",
            "native_identities",
            "native_entry",
            "amendment_sha256",
        )
    }
    contract.validate_configuration(base | {"schema_version": contract.CONFIG})


def layout(cfg: 'dict[str, Any]') -> 'tuple[Any, ...]':
    scratch = handoff.private_path(cfg["command_paths"]["scratch_path"])
    opener = (
        scratch.parent.with_name(scratch.parent.name + "_opener") / "selection.sqlite"
    )
    usage = scratch.parent.with_name(scratch.parent.name + "_usage.json")
    return scratch, opener, usage


def namespace(cfg: 'dict[str, Any]', *, empty: bool=False) -> 'tuple[Any, ...]':
    from .s12_ra_g1_assurance import private_root_identity

    scratch, opener, usage = layout(cfg)
    roots = (scratch.parent, opener.parent, verify.check_temp(cfg))
    output = handoff.private_path(cfg["command_paths"]["output_path"])
    dirs = (*roots, output, usage, Path(cfg["catalog_path"]).parent)
    b.require(
        all(
            not a.is_relative_to(c)
            for i, a in enumerate(dirs)
            for j, c in enumerate(dirs)
            if i != j
        ),
        "S12B_PLAN_NAMESPACE",
    )
    expected = (*cfg["native_identities"], cfg["temporary_identity"])
    for root, identity in zip(roots, expected, strict=True):
        actual = private_root_identity(root)
        b.require(list(actual[0][1:]) == identity, "S12B_PLAN_NAMESPACE")
        if empty:
            with os.scandir(root) as items:
                b.require(next(items, None) is None, "S12B_PLAN_NAMESPACE")
    if empty:
        b.require(not os.path.lexists(usage), "S12B_PLAN_NAMESPACE")
    paths = tuple(
        Path(str(db) + suffix)
        for db in (scratch, opener)
        for suffix in ("", "-journal", "-wal", "-shm")
    )
    return roots, paths


def depths(port: 'runtime.RuntimePort', cfg: 'dict[str, Any]', binding: 'dict[str, Any]') -> 'int':
    supported = port.authority.supported_size(cfg["capability_evidence_sha256"])
    b.require(cfg["T"] <= supported, "S12B_PLAN_DEPTH")
    port.records.raw(cfg["depth_decision_sha256"])
    port.authority.require(
        "calibration_depths",
        cfg["depth_decision_sha256"],
        dict(C=cfg["C"], T=cfg["T"], supported=supported, binding=binding),
    )
    return supported


def run(session: 'DevelopmentSession', expected: 'Any'=None) -> 'Any':
    """Use a fresh admitted main for each half, and a distinct writable scratch."""
    from ..stage12_development_cli import admitted_catalog_for
    from . import s12_b2_calibration as calibration, s12_b2_planning as planning
    from . import s12b_catalog_readiness as aggregate
    from .s12_b2_ra_g1_resources import _readonly_records

    p, cfg = session.port, session.configuration
    configuration(cfg)
    invocation = aggregate._check_bound_session(session)
    p.gate.check()
    binding = p.records.get(cfg["input_binding_sha256"], "stage11_input_binding")
    supported = depths(p, cfg, binding)
    verify.check_temp(cfg)
    reopening = expected is not None
    if reopening:
        raw = aggregate._read_receipt(session)
        b.require(raw == b.canonical(expected), "S12B_REPORT_CHANGED")
    with ExitStack() as readers:
        catalog = admitted_catalog_for(session, readers)
        verify.check_temp(cfg, db=catalog.db)
        report = aggregate.inspect_open(catalog, invocation)
        verify.check_temp(cfg, db=catalog.db)
        if reopening:
            b.require(report == expected["aggregate"], "S12B_CATALOG_REOPEN_CHANGED")
        selected_rows = calibration.select(
            catalog,
            layout(cfg)[int(reopening)],
            C=cfg["C"],
            T=cfg["T"],
            supported=supported,
            authority=p.authority,
            decision_hash=cfg["depth_decision_sha256"],
        )
        core = planning.seal_core(
            _readonly_records(p) if reopening else p.records,
            selected_rows,
            catalog,
            lineage_hash=cfg["lineage_binding_sha256"],
            capability_hash=cfg["capability_evidence_sha256"],
            decision_hash=cfg["depth_decision_sha256"],
            owner=p.assert_administrative_owner,
            secret_guard=p.secret_guard,
        )
        if reopening:
            catalog.verify()
    verify.check_temp(cfg)
    result = dict(
        aggregate=report, calibration_plan_sha256=core, scientific_N_selected=False
    )
    encoded = b.canonical(result)
    b.require(len(encoded) <= aggregate.REPORT_LIMIT, "S12B_CATALOG_REPORT_BOUND")
    if reopening:
        b.require(
            raw == encoded == aggregate._read_receipt(session),
            "S12B_PLAN_REOPEN_CHANGED",
        )
    else:
        io.write(session.output, encoded)
    return result


def require_release() -> None:
    from ...execution_policy import require_goethe_nhr_slurm

    require_goethe_nhr_slurm("Stage 12B integrated plan")
    b.require(False, "S12B_PLAN_RELEASE_UNISSUED")


def admitted_cost(model: dict[str, Any], through: int) -> tuple[int, int]:
    """Reconstruct irrevocable debits from the ordered, non-skippable bindings.

    A slot price includes monitoring, partial writes and terminal work. Never
    deduct unused capacity, including after an interruption or a failed BEGIN.
    """
    slots = model["slots"]
    b.require(
        model["schema_version"] == STAGED
        and type(through) is int
        and 0 <= through <= len(slots),
        "S12B_PLAN_PREFIX",
    )
    written = sum(s["logical_write_ceiling_bytes"] for s in slots[:through])
    created = sum(s["creation_attempt_ceiling"] for s in slots[:through])
    b.require(
        written <= model["logical_write_ceiling_bytes"]
        and created <= model["creation_attempt_ceiling"],
        "S12B_PLAN_CUMULATIVE_LIMIT",
    )
    return written, created


def check_phase_limits(
    model: dict[str, Any], command: int, limits: dict[str, Any]
) -> None:
    """Keep the entire selected phase and its shutdown reserve inside the debit."""
    admitted_cost(model, command)
    b.require(command > 0, "S12B_PLAN_PREFIX")
    slot = model["slots"][command - 1]
    b.require(
        limits["attempts"] == 0
        and limits["logical_write_bytes"] <= slot["logical_write_ceiling_bytes"]
        and limits["creations"] <= slot["creation_attempt_ceiling"]
        and limits["closure_reserve_bytes"] == CLOSURE_BYTES
        and limits["closure_reserve_creations"] == CLOSURE_CREATIONS
        and limits["processing_ms"] <= slot["max_duration_ms"],
        "S12B_PLAN_CUMULATIVE_LIMIT",
    )


def validate_graph(model: 'dict[str, Any]', schema: 'Any') -> None:
    """External 12A evidence replaces only the builder in this version."""
    from . import s12_b2_ra_g1_graph as graph
    from . import s12_b2_ra_g1_resources as resources

    graph.shape(
        model,
        schema
        | dict(
            schema_version={"enum": list(MODELS)},
            original_plan={
                "amendment_sha256": "=" + AMENDMENT,
                "input_binding_sha256": "D",
                "catalog_file_sha256": "D",
                "catalog_path": "T",
                "identity": "U[]",
                "C": "P",
                "T": "P",
                "slots": [handoff.METER_SCHEMA],
                "limits": handoff.METER_SCHEMA,
            },
        ),
    )
    plan, slots = model["original_plan"], model["slots"]
    phases = [s["phase"] for s in slots]
    b.require(
        1 <= len(slots) <= 642
        and phases.count(PHASE) == 1
        and phases[0] == PHASE
        and "build-catalog" not in phases
        and slots[0]["member_role"] == "NONE"
        and slots[0]["condition"] == "REQUIRED"
        and len(plan["identity"]) == 9
        and len(plan["slots"]) == len(slots)
        and 5 < plan["C"] < plan["T"] <= 40
        and plan["T"] > 10,
        "S12B_PLAN_GRAPH",
    )
    b.require(
        all(
            sum(x[k] for x in plan["slots"]) == plan["limits"][k]
            for k in handoff.METERS
        ),
        "S12B_PLAN_ROOT_BUDGET",
    )
    members = model["member_envelopes"]
    staged = model["schema_version"] == STAGED
    if staged:
        # Only the implemented offline prefix. A future dispatch, branch or
        # publication cannot be appended to it or certified by its receipt.
        b.require(
            phases in ([PHASE], [PHASE, "build-workload"])
            and all(
                s["member_role"] == "NONE"
                and s["member_id"] is None
                and s["condition"] == "REQUIRED"
                and s["predecessor_slot_id"] == i
                for i, s in enumerate(slots)
            )
            and model["limits"]["publication_invocations"] == 0,
            "S12B_PLAN_OFFLINE_PREFIX",
        )
    grid = (1, 3, 5, plan["C"])
    intents = [("FULL_C", plan["C"], 0), ("TAIL", plan["T"], 0), ("TAIL", plan["T"], 1)]
    intents += [
        ("PAIRED", size, rep)
        for size in grid
        for rep in ((1,) if size == plan["C"] else (0, 1))
    ]
    actual = [
        (m["workload_kind"], m["permitted_result_limits"][0], m["repetition"])
        for m in members
        if m["workload_kind"] != "DIRECT_N" and m["permitted_result_limits"]
    ]
    b.require(
        sorted(intents) == sorted(actual) and len(members) == 11, "S12B_PLAN_MEMBERS"
    )
    full = next(m["data_works"] for m in members if m["workload_kind"] == "FULL_C")
    b.require(
        full > 0 and (model["population_scope"] == b.SYNTHETIC or full == 105805),
        "S12B_PLAN_MEMBERS",
    )
    for m in members:
        kind = m["workload_kind"]
        expected = min(full, {"TAIL": 2000, "PAIRED": 400}.get(kind, full))
        b.require(
            m["data_works"] == expected
            and (kind != "DIRECT_N" or {1, 3, 5} <= set(m["permitted_result_limits"])),
            "S12B_PLAN_MEMBERS",
        )
        if staged:
            continue
        service = [
            s
            for s in slots
            if s["member_id"] == m["member_id"]
            and s["phase"] in ("run-campaign", "run-direct-n")
        ]
        for component, source in resources.COUNTS.items():
            if source in graph.COUNTS:
                b.require(
                    all(s["allocations"][component] > 0 for s in service if m[source])
                    and sum(s["allocations"][component] for s in service) == m[source],
                    "S12B_PLAN_PRECHARGE",
                )
    if not staged:
        command_order(model)
    active = {x["component_id"] for x in model["components"]}
    if staged:
        # Preserve the closed allocation vocabulary. Omitted categories must
        # be zero both in the root budget and in every offered slot.
        b.require(
            {"CLOSURE_UNCERTAINTY", "MONITOR_EVIDENCE", "INVENTORIES"} <= active
            and all(
                s["allocations"][name] == 0
                for name in resources.COUNTS.keys() - active
                for s in slots
            ),
            "S12B_PLAN_UNPRICED",
        )
    else:
        b.require(active == set(resources.COUNTS), "S12B_PLAN_PRECHARGE")
    monitor = next(
        x for x in model["components"] if x["component_id"] == "MONITOR_EVIDENCE"
    )
    b.require(
        monitor["logical_prewrite_limit"] >= 16384
        and monitor["application_creation_attempts_cap"]
        >= 2 * monitor["count_cap"] + 28 * len(slots),
        "S12B_PLAN_MONITOR",
    )
    if staged:
        closure = next(
            c for c in model["components"] if c["component_id"] == "CLOSURE_UNCERTAINTY"
        )
        b.require(
            (closure["logical_prewrite_limit"] or 0) >= CLOSURE_BYTES
            and closure["application_creation_attempts_cap"]
            == CLOSURE_CREATIONS * len(slots),
            "S12B_PLAN_CLOSURE_RESERVE",
        )
    for i, (s, reserve) in enumerate(zip(slots, plan["slots"], strict=True)):
        a = s["allocations"]
        if staged:
            # Include the stop path in every command's debit, including a
            # command that never reaches successful publication.
            b.require(
                a["CLOSURE_UNCERTAINTY"] == a["PARTIAL_WRITES"] == 1
                and a["ACCOUNTING_LEDGER"] == 3
                and s["creation_attempt_ceiling"]
                == CLOSURE_CREATIONS
                + sum(
                    2 * a[c["component_id"]] + 28
                    if c["component_id"] == "MONITOR_EVIDENCE"
                    else a[c["component_id"]]
                    for c in model["components"]
                    if c["bound_kind"] == "CHECKED_LOGICAL_BYTES"
                    and c["component_id"] != "CLOSURE_UNCERTAINTY"
                ),
                "S12B_PLAN_CLOSURE_RESERVE",
            )
        b.require(
            a["MONITOR_EVIDENCE"] >= (s["max_duration_ms"] + 499) // 500 + 10
            and a["ACCOUNTING_LEDGER"] >= 3
            and a["REPORTS_SEALS"] >= 1
            and a["ADMINISTRATION"] >= 28
            and a["SQLITE_INDEX"] == a["SQLITE_JOURNAL"] >= reserve["opens"]
            and a["NATIVE_AUXILIARY"] >= a["SQLITE_INDEX"]
            and s["max_memory_bytes"] <= 5 * 2**30,
            "S12B_PLAN_PRECHARGE",
        )
        if i == 0:
            b.require(
                reserve["hashes"] == 9
                and reserve["opens"] == 4
                and a["SQLITE_INDEX"] == a["NATIVE_AUXILIARY"] == 7
                and a["CATALOG"] >= full
                and a["MAPBACK"]
                >= (1 if model["population_scope"] == b.SYNTHETIC else 142677)
                and a["SELECTION"] >= min(full, 2000) + min(full, 400),
                "S12B_PLAN_PRECHARGE",
            )
        if (
            s["phase"] in (PHASE, "offline-preflight", "build-workload")
            or s["member_role"] != "NONE"
        ):
            b.require(
                all(reserve[k] > 0 for k in handoff.METERS), "S12B_PLAN_PRECHARGE"
            )


def check_slot(model: 'dict[str, Any]', slot: 'int', budget: 'dict[str, Any]', role: 'handoff.MonitorRole', projection: 'dict[str, Any]') -> None:
    """Authenticate the next operation against the same immutable root."""
    plan = model["original_plan"]
    ref = projection["handoff"]
    b.require(
        model["schema_version"] in MODELS
        and 1 <= slot <= len(plan["slots"])
        and projection["catalog_source"]["family"] == "STAGE12A"
        and projection["runtime"]["phase"] == model["slots"][slot - 1]["phase"]
        and budget["output_parent"] == projection["runtime"]["output_parent"]
        and b.digest(model)
        == projection["runtime"]["resource_retention"]["model_sha256"]
        and slot == projection["runtime"]["resource_retention"]["command_id"]
        and all(
            projection[k] == plan[k]
            for k in ("input_binding_sha256", "catalog_file_sha256", "catalog_path")
        )
        and all(budget[k] == plan[k] for k in ("limits", "slots"))
        and b.digest(budget) == ref["budget_sha256"]
        and role.digest == ref["monitor_role_sha256"] == budget["monitor_role_sha256"]
        and role.record["release_sha256"] == ref["release_sha256"]
        and role.identity == plan["identity"]
        and str(role.path) == plan["catalog_path"]
        and (
            slot != 1
            or (
                selected(projection)
                and (projection["C"], projection["T"]) == (plan["C"], plan["T"])
            )
        ),
        "S12B_PLAN_SLOT_BINDING",
    )
    if model["schema_version"] == STAGED:
        admitted_cost(model, slot)


def previous_success(model: 'dict[str, Any]', terminals: 'Any', command: 'int') -> 'int':
    """The full ledger separately checks all skip proofs and original contents."""
    from . import s12_b2_ra_g1_graph as graph

    b.require(1 < command <= len(model["slots"]), "S12B_PLAN_PREFIX")
    for i in range(command - 1, 0, -1):
        row = terminals.get(i)
        b.require(row is not None and row["slot_id"] == i, "S12B_PLAN_PREFIX")
        assert row is not None
        if row["schema_version"] == graph.FINISH:
            return i
        b.require(
            row["schema_version"] == graph.SKIP
            and model["slots"][i - 1]["condition"] != "REQUIRED",
            "S12B_PLAN_PREFIX",
        )
    b.require(False, "S12B_PLAN_PREFIX")
    raise AssertionError("unreachable")


def process_context(cfg: 'dict[str, Any]') -> 'dict[str, Any]':
    """Read the pinned roster for this exact planning family."""
    from .s12_b2_runtime import object_at

    pointer = cfg["resource_execution"]
    ctx = object_at(
        pointer["supervisor_context_path"], pointer["supervisor_context_sha256"]
    )
    if native.selected(cfg):
        return native.roster(cfg, ctx)
    b.validate_type(
        ctx,
        dict(
            version="=FICTIONAL_PLAN_PROCESS_ROSTER_V1",
            parent="P",
            supervisor="P",
            collector="P",
            uid="U",
            domain="T",
            starts="U[]",
        ),
    )
    b.require(
        cfg["runtime"]["population_scope"] == b.SYNTHETIC
        and len({ctx["parent"], ctx["supervisor"], ctx["collector"]}) == 3
        and ctx["uid"] == os.getuid()
        and ctx["domain"] == "0::/selected"
        and len(ctx["starts"]) == 3
        and all(ctx["starts"]),
        "S12B_PLAN_PROCESS_SCOPE",
    )
    validated_result: 'dict[str, Any]' = (ctx)
    return validated_result


def verify_processes(ctx: 'dict[str, Any]', original: 'dict[str, Any]', worker: 'int') -> None:
    """Match the exact worker, supervisor and waiting verifier in both streams."""
    pids = (worker, ctx["supervisor"], ctx["parent"])
    pairs = [[pid, start] for pid, start in zip(pids, ctx["starts"], strict=True)]
    if ctx["version"] == native.ROSTER:
        b.require(ctx["worker"] == worker, "S12B_NATIVE_WORKER")
        pairs[1], pairs[2] = pairs[2], pairs[1]
    b.require(
        len(set(pids)) == 3
        and original["self_pid"] == worker
        and original["registered_process_start_ticks"] == pairs,
        "S12B_PLAN_PROCESS_SCOPE",
    )
    for record in original["kernel_records"]:
        pid, text = record["pid"], record["text"]
        if record["source"] == "PID_STAT" and pid in pids[:2]:
            b.require(
                text.rpartition(") ")[2].split()[1] == str(pids[pids.index(pid) + 1]),
                "S12B_PLAN_PARENT",
            )
        if record["source"] == "PID_CGROUP":
            b.require(text.strip() == ctx["domain"], "S12B_PLAN_DOMAIN")
        if record["source"] == "PID_STATUS":
            uid = [
                line.split()[1:]
                for line in text.splitlines()
                if line.startswith("Uid:")
            ]
            b.require(uid == [[str(ctx["uid"])] * 4], "S12B_PLAN_UID")


def loader() -> 'Path':
    return Path(__file__).resolve().parents[1] / "stage12_development_runtime_port.py"


def recheck_finish(tail: 'Any', report: 'dict[str, Any]') -> None:
    """Repeat the real ledger and all five registry content checks before success."""
    from . import s12_b2_ra_g1_graph as graph

    cfg = tail.config
    roots, paths = namespace(cfg)
    role_id = cfg["handoff"]["monitor_role_sha256"]
    role = handoff.MonitorRole(role_id, io.metadata(tail.records.raw(role_id)))
    b.require(role.roots == roots and role.paths == paths, "S12B_PLAN_NAMESPACE")
    role.observe_identity()
    role.observe_namespace(tail.check_deadline)
    b.require(
        not any(os.path.lexists(p) for p in paths[1:4] + paths[5:]),
        "S12B_PLAN_NAMESPACE",
    )
    core = tail.records.get(report["calibration_plan_sha256"], "calibration_plan")
    for field in (
        "tail_inventory",
        "paired_inventory",
        "coverage",
        "workload_inventory",
    ):
        tail.records.raw(core[field + "_sha256"])
    model_id = tail.resource_binding["model_sha256"]
    model = io.metadata(tail.records.raw(model_id))
    root = Path(tail.settings["output_parent"]) / ("ra_g1_acceptance_" + model_id)
    io.private_directory(root)
    b.require(
        model.get("schema_version") in MODELS and b.digest(model) == model_id,
        "S12B_PLAN_GRAPH",
    )
    # Two directory passes over the fixed first-slot model, OWNER, binding
    # and BEGIN. The streaming FINISH parser and registry charge separately.
    tail.charge_ra_original_read(8, 2 * (len(b.canonical(model)) + 3 * 65536 + 4))
    for path in (*layout(cfg), Path(cfg["command_paths"]["output_path"])):
        size = path.lstat().st_size
        tail.charge_ra_original_read((size + 65535) // 65536 + 1, size + 1)
    ledger = graph.AcceptanceLedger(
        root,
        model,
        records=tail.records,
        authority=tail.authority,
        originals=graph.RuntimeOriginals(tail, root),
        check=tail.check_deadline,
        now=tail.clock.utc,
        expected_head=tail.worker["finish"],
    )
    b.require(
        ledger.next_slot == 2
        and ledger.active is None
        and ledger.terminals[1]["schema_version"] == graph.FINISH
        and b.digest(ledger.bindings[1])
        == tail.resource_binding["slot_binding_sha256"],
        "S12B_PLAN_FINISH",
    )


def command_order(model: 'dict[str, Any]') -> None:
    """One bounded sequence of full calibration, conditional direct and closure slots."""
    slots, members = model["slots"], model["member_envelopes"]
    at = 0

    def take(phase: 'str', member: 'int | None'=None, condition: str="REQUIRED", role: 'str | None'=None) -> None:
        nonlocal at
        b.require(at < len(slots), "S12B_PLAN_ORDER")
        s = slots[at]
        expected = role or ("NONE" if member is None else "FIXED_MEMBER")
        b.require(
            (s["phase"], s["member_id"], s["condition"], s["member_role"])
            == (phase, member, condition, expected),
            "S12B_PLAN_ORDER",
        )
        at += 1

    take(PHASE)
    take("build-workload")
    take("offline-preflight")
    for direct in (False, True):
        group = [m for m in members if (m["workload_kind"] == "DIRECT_N") == direct]
        condition = "DIRECT_N_BRANCH" if direct else "REQUIRED"
        if direct:
            take("evaluate-calibration")
            take("build-workload", condition=condition)
            take("offline-preflight", condition=condition)
        for m in group:
            number = m["member_id"]
            run = "run-direct-n" if direct else "run-campaign"
            segments = (m["data_works"] + 1199) // 1200
            actual = 0
            while at < len(slots) and slots[at]["phase"] == "prepare-bootstrap":
                mode = slots[at]["condition"]
                b.require(
                    mode == (condition if actual == 0 else "CONTINUATION_CAPACITY"),
                    "S12B_PLAN_ORDER",
                )
                for phase in ("prepare-bootstrap", "preflight", run):
                    take(phase, number, mode)
                actual += 1
            b.require(segments <= actual <= segments + 1, "S12B_PLAN_SERVICE_ROSTER")
            take("close-campaign", number, condition)
            if not direct:
                take("publish", number)
                take("reopen", number)
    take("close-window")
    take("publish", role="SELECTED_FINAL")
    take("reopen", role="SELECTED_FINAL")
    take("reopen", role="SELECTED_FINAL")
    if at < len(slots):
        take("reopen", condition="OPTIONAL_INDEPENDENT_REOPEN", role="SELECTED_FINAL")
    b.require(at == len(slots), "S12B_PLAN_ORDER")


def slot_evidence(model: 'dict[str, Any]', slot: 'int', projection: 'dict[str, Any]', records: 'evidence.Records') -> 'tuple[Any, ...]':
    """Match a historical slot to its own release, role, binding and reservation."""
    from . import s12_b2_ra_g1_allocation as allocation
    from . import s12_b2_ra_g1_resources as ra

    ref = projection["handoff"]
    b.validate_type(ref, handoff.REFERENCE_SCHEMA)

    def read(key: 'Any') -> 'Any':
        raw = records.raw(ref[key])
        row = io.metadata(raw)
        b.require(
            b.canonical(row) == raw and b.digest(row) == ref[key],
            "S12B_PLAN_SLOT_BINDING",
        )
        return row

    budget = read("budget_sha256")
    handoff.plan_shape(budget)
    role = handoff.MonitorRole(ref["monitor_role_sha256"], read("monitor_role_sha256"))
    check_slot(model, slot, budget, role, projection)
    release = read("release_sha256")
    b.validate_type(release, handoff.RELEASE_SCHEMA)
    pointer = projection["runtime"]["resource_retention"]
    selected = allocation.parse(records.raw(pointer["allocation_limits_sha256"]))
    binding = io.metadata(records.raw(selected["resource_assurance_binding_sha256"]))
    if projection["runtime"]["campaign"] is None:
        b.require(
            binding["configuration_scope_sha256"] == ra.configuration_scope(projection),
            "S12B_PLAN_SLOT_BINDING",
        )
    b.require(
        budget["scope"]
        == role.record["scope"]
        == release["scope"]
        == model["population_scope"]
        and selected["command_id"] == slot
        and selected["model_sha256"] == b.digest(model)
        and binding["selection_sha256"]
        == projection["runtime"]["phase_monitor_selection_sha256"]
        and all(
            release[k] == binding[k]
            for k in (
                "source_inventory_sha256",
                "runtime_inventory_sha256",
                "source_git_sha",
            )
        ),
        "S12B_PLAN_SLOT_BINDING",
    )
    return role, budget


def check_history(ledger: 'Any', row: 'Any', bindings: 'Any', terminals: 'Any') -> None:
    """For both append and replay, join the last executed slot through certified skips.

    Only called after the ledger has verified every intervening skip and its proof.
    No issuance or subsequent command execution occurs here.
    """
    from types import SimpleNamespace
    from . import s12_b2_ra_g1_resources as ra
    from . import s12_b2_ra_g1_graph as graph
    from . import s12_ra_g1_assurance as assurance
    from . import s12_ra_g1_monitor as monitor

    if ledger.model["schema_version"] not in MODELS:
        return
    command = row["slot_id"]
    cfg = io.metadata(ledger.records.raw(row["configuration_scope_sha256"]))
    new_role, _ = slot_evidence(ledger.model, command, cfg, ledger.records)
    prefix = cfg["resource_paths"]["setup_counter_prefix_sha256"]
    if command == 1:
        b.require(prefix is None, "S12B_PLAN_PREFIX")
        return
    if ledger.model["population_scope"] != b.SYNTHETIC:
        require_release()
    previous = previous_success(ledger.model, terminals, command)
    b.validate_type(prefix, "D")
    proof = io.metadata(ledger.records.raw(prefix))
    assurance.shape(proof, ra.SETUP_COUNTER_PREFIX_SCHEMA)
    b.require(
        proof["prior_slot_id"] == previous
        and proof["model_sha256"] == ledger.model_hash,
        "S12B_PLAN_PREFIX",
    )
    charge = ledger.history_charge
    b.require(callable(charge), "S12B_PLAN_HISTORY_CHARGE")
    assert callable(charge)
    for prior in bindings.values():
        charge(1, 65537)
        projection = io.metadata(
            ledger.records.raw(prior["configuration_scope_sha256"])
        )
        digest = projection["handoff"]["monitor_role_sha256"]
        prior_role = handoff.MonitorRole(
            digest, io.metadata(ledger.records.raw(digest))
        )
        b.require(
            prior_role.digest != new_role.digest
            and all(
                not a.is_relative_to(z) and not z.is_relative_to(a)
                for a in prior_role.roots
                for z in new_role.roots
            ),
            "S12B_PLAN_PREFIX",
        )
    before = io.metadata(
        ledger.records.raw(bindings[previous]["configuration_scope_sha256"])
    )
    old_role, _ = slot_evidence(ledger.model, previous, before, ledger.records)
    b.require(
        before["runtime"]["output_parent"] == cfg["runtime"]["output_parent"],
        "S12B_PLAN_PREFIX",
    )
    b.require(
        registered_input(before, old_role, ledger)
        == registered_input(cfg, new_role, ledger),
        "S12B_PLAN_PREFIX",
    )
    # Refuse continuation without a bounded historical read account.
    charge(14, 14 * 8193 + 65537)
    begin = io.metadata(
        io.read(
            ledger.root / f"{terminals.positions[previous] - 1:06d}.json", limit=65536
        )
    )
    graph.shape(begin, graph.BEGIN_SCHEMA)
    b.require(
        b.digest(begin) == terminals[previous]["previous_ledger_sha256"]
        and begin["slot_id"] == previous,
        "S12B_PLAN_PREFIX",
    )
    before["runtime"]["authority_sha256"] = begin["authority_sha256"]
    before["runtime"]["resource_retention"]["slot_binding_sha256"] = begin[
        "slot_binding_sha256"
    ]
    b.require(b.digest(before) == begin["configuration_sha256"], "S12B_PLAN_PREFIX")
    reader = SimpleNamespace(
        settings=before["runtime"],
        resource_binding=before["runtime"]["resource_retention"],
        records=ledger.records,
        authority=ledger.authority,
        check_deadline=ledger.check,
        charge_ra_original_read=charge,
        config=before,
        test_only=ledger.model["population_scope"] == b.SYNTHETIC,
    )
    success = ra.require_worker_success(
        reader, previous, bindings[previous], historical_model=ledger.model
    )
    terminal = io.metadata(io.read(Path(success["phase_terminal_path"]), limit=8192))
    counters = io.metadata(ledger.records.raw(proof["counter_snapshot_sha256"]))
    assurance.shape(counters, dict.fromkeys(monitor.COUNTERS, "U"))
    retained = io.metadata(
        io.read(
            Path(success["phase_terminal_path"]).parent / "worker_counters.record",
            limit=8192,
        )
    )
    b.require(
        retained == counters
        and b.digest(success) == proof["source_success_sha256"]
        and b.digest(terminal) == success["phase_terminal_sha256"]
        and b.digest(counters) == terminal["root_counter_watermarks_sha256"]
        and counters["root_attempts"] == proof["root_attempts"],
        "S12B_PLAN_PREFIX",
    )
    cfg["runtime"]["resource_retention"]["slot_binding_sha256"] = b.digest(row)
    ledger.authority.require(
        "resource_setup_counter_prefix",
        prefix,
        {"configuration_scope_sha256": b.digest(cfg)},
    )


def registered_input(cfg: 'dict[str, Any]', role: 'handoff.MonitorRole', ledger: 'Any') -> 'tuple[Any, ...]':
    """Check metadata and permission, without charging another catalogue hash."""
    from types import SimpleNamespace
    from . import s12a_catalog_admission as admission

    ref = cfg["handoff"]
    records = ledger.records
    for name in ("release_sha256", "monitor_role_sha256", "budget_sha256"):
        ledger.authority.require(
            "protected_input", ref[name], io.metadata(records.raw(ref[name]))
        )
    grant, _, _, _, _, registration, _ = admission.authorized_stage12a(
        role.path,
        cfg,
        records.get(cfg["input_binding_sha256"], "stage11_input_binding"),
        records,
        ledger.authority,
        cfg["catalog_source"]["grant_sha256"],
        invocation=SimpleNamespace(role=role, digest=ref["budget_sha256"]),
    )
    b.require(
        all(
            ledger.model["original_plan"]["limits"][meter]
            <= registration["resources"][field]
            for meter, field in zip(
                handoff.METERS,
                (
                    "maximum_hash_passes",
                    "maximum_metadata_calls",
                    "maximum_metadata_bytes",
                    "maximum_native_opens",
                ),
                strict=True,
            )
        ),
        "S12A_ORIGINAL_REGISTRATION",
    )
    return (
        grant["originals_sha256"],
        grant["acceptance_sha256"],
        registration["completion_sha256"],
        registration["catalog_path"],
        registration["identity"],
    )
