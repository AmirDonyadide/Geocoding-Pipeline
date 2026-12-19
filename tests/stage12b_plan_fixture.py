"""Fictional, zero-service LP-1 graph with unissued successor slots."""

from __future__ import annotations
from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING, Any

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_ra_g1_resources
from safe_geocoding_pipeline.preprocessing import (
    stage12_development_runtime_port as loader,
)
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_ra_g1_graph as g,
    s12_storage as io,
    s12a_handoff_v1 as handoff,
    s12b_integrated_plan as plan,
    s12_ra_g1_assurance as assurance,
)

if TYPE_CHECKING:
    from stage12_b2_synthetic import World
    from safe_geocoding_pipeline.preprocessing.stages.s12a_handoff_v1 import MonitorRole


def roster(
    value: dict[str, Any],
    allocation: dict[str, Any],
    cfg: dict[str, Any],
    world: World,
    data: dict[str, Any],
) -> None:
    cfg.update(
        C=6,
        T=12,
        runtime_port_sha256=b.sha(Path(loader.__file__).read_bytes()).hex(),
        depth_decision_sha256=world.put({"fictional_depths": [6, 12]}),
    )
    if data.get("case") in ("small_cap", "incomplete_cap"):
        cap = io.metadata(world.records.raw(cfg["capability_evidence_sha256"]))
        cap.update(
            supported_size=11, complete_required_matrix=data["case"] == "small_cap"
        )
        cfg["capability_evidence_sha256"] = world.put(cap)
    members = []
    first, _ = value["member_envelopes"]
    full = data.get("full", 1)
    intents = [("FULL_C", 6, 0), ("TAIL", 12, 0), ("TAIL", 12, 1)]
    intents += [
        ("PAIRED", size, rep)
        for size in (1, 3, 5, 6)
        for rep in ((1,) if size == 6 else (0, 1))
    ]
    intents.append(("DIRECT_N", 40, 0))
    for i, (kind, size, rep) in enumerate(intents, 1):
        works = min(full, {"TAIL": 2000, "PAIRED": 400}.get(kind, full))
        members.append(
            first
            | dict(
                member_id=i,
                workload_kind=kind,
                repetition=rep,
                permitted_result_limits=[1, 3, 5, 6, 12, 40]
                if kind == "DIRECT_N"
                else [size],
                data_works=works,
                data_attempts=5 * works,
                candidate_rows=size * works,
                events=max(first["events"], works * first["events"]),
                control_works=max(first["control_works"], works),
                control_attempts=5 * max(first["control_works"], works),
                ledger_rows=works + max(first["control_works"], works),
            )
        )
    slots: list[dict[str, Any]] = []

    def add(phase: str, member: Any=None, condition: str="REQUIRED") -> None:
        role = (
            "SELECTED_FINAL"
            if member is None and phase in ("reopen", "publish")
            else ("FIXED_MEMBER" if member else "NONE")
        )
        slot = deepcopy(value["slots"][0])
        slot.update(
            slot_id=len(slots) + 1,
            predecessor_slot_id=len(slots),
            phase=phase,
            condition=condition,
            member_role=role,
            member_id=member,
            max_memory_bytes=5 * 2**30,
            allocations=dict.fromkeys(s12_b2_ra_g1_resources.COUNTS, 0),
        )
        slots.append(slot)

    # Build the registered offline prefix directly. Never allocate a full
    # service roster just to shave off its unissued suffix.
    prefix = data.get("offline_slots", 2)
    if prefix is not None:
        assert prefix in (1, 2)
    for phase in ("plan-calibration", "build-workload", "offline-preflight")[:prefix]:
        add(phase)
    for i in () if prefix else range(1, 12):
        direct = i == 11
        if direct:
            add("evaluate-calibration")
            for phase in ("build-workload", "offline-preflight"):
                add(phase, condition="DIRECT_N_BRANCH")
        initial = "DIRECT_N_BRANCH" if direct else "REQUIRED"
        for segment in range(
            (members[i - 1]["data_works"] + 1199) // 1200 + int(full > 1)
        ):
            for phase in (
                "prepare-bootstrap",
                "preflight",
                "run-direct-n" if direct else "run-campaign",
            ):
                add(phase, i, initial if segment == 0 else "CONTINUATION_CAPACITY")
        add("close-campaign", i, initial)
        if not direct:
            add("publish", i)
            add("reopen", i)
    if not prefix:
        for phase in ("close-window", "publish", "reopen", "reopen"):
            add(phase)
        add("reopen", condition="OPTIONAL_INDEPENDENT_REOPEN")
    n = len(slots)
    value["ledger_record_limits"].update(
        max_member_bindings=0 if prefix else 11,
        max_branch_records=0 if prefix else 1,
        max_slot_bindings=n,
        max_begins=n,
        max_terminals=n,
        max_entries=18 + 3 * n,
    )
    limits = value["limits"]
    limits.update({k: 0 if prefix else sum(m[k] for m in members) for k in g.COUNTS})
    limits.update(
        commands=n,
        max_candidates_per_work=40,
        publication_invocations=0 if prefix else 11,
        sqlite_invocations=7 + 20 * (n - 1),
        duckdb_invocations=0,
        native_invocations=7 + 20 * (n - 1),
        monitor_rows=n * 250,
        administrative_records=2000 * n,
        selection_rows=min(full, 2000) + min(full, 400),
        catalog_rows=full,
        lineage_rows=2 * full,
        directory_count=16 * n,
        inventory_rows=64 * n,
    )
    for i, slot in enumerate(slots):
        a = slot["allocations"]
        a.update(
            ACCOUNTING_LEDGER=3 + (12 if i == 0 and not prefix else 0),
            MONITOR_EVIDENCE=250,
            ADMINISTRATION=2000,
            DIRECTORIES=16,
            INVENTORIES=64,
        )
        for key in ("SQLITE_INDEX", "SQLITE_JOURNAL", "NATIVE_AUXILIARY"):
            a[key] = 7 if i == 0 else 20
        for key, source in s12_b2_ra_g1_resources.COUNTS.items():
            if key == "ACCOUNTING_LEDGER":
                continue
            if source == "commands":
                a[key] = 1
            if source in g.COUNTS and slot["phase"] in ("run-campaign", "run-direct-n"):
                runs = [
                    s["slot_id"]
                    for s in slots
                    if (s["member_id"], s["phase"])
                    == (slot["member_id"], slot["phase"])
                ]
                total = members[slot["member_id"] - 1][source]
                a[key] = total // len(runs) + int(
                    runs.index(slot["slot_id"]) < total % len(runs)
                )
        if i == 0:
            a.update(CATALOG=full, MAPBACK=2 * full, SELECTION=limits["selection_rows"])
        if slot["phase"] == "publish":
            a["FAILED_PUBLICATION"] = 1
    for component in value["components"]:
        name = component["component_id"]
        count = sum(s["allocations"][name] for s in slots)
        component.update(count_cap=count, max_concurrent_invocations=count)
        if component["bound_kind"] == "CHECKED_LOGICAL_BYTES":
            component["application_creation_attempts_cap"] = count
            if prefix and name == "CLOSURE_UNCERTAINTY":
                component.update(
                    logical_prewrite_limit=plan.CLOSURE_BYTES,
                    application_creation_attempts_cap=plan.CLOSURE_CREATIONS * count,
                )
            if name == "MONITOR_EVIDENCE":
                component.update(
                    logical_prewrite_limit=16384,
                    application_creation_attempts_cap=2 * count + 28 * n,
                )
    if prefix:
        value["components"] = [c for c in value["components"] if c["count_cap"]]
    previous = 0
    for slot in slots:
        amount = 0
        creations = 0
        for component in value["components"]:
            if component["bound_kind"] != "CHECKED_LOGICAL_BYTES":
                continue
            name, unit = component["component_id"], component["logical_prewrite_limit"]
            count = slot["allocations"][name]
            if prefix and name == "CLOSURE_UNCERTAINTY":
                creations += plan.CLOSURE_CREATIONS * count
            else:
                creations += 2 * count + 28 if name == "MONITOR_EVIDENCE" else count
            if name == "ACCOUNTING_LEDGER":
                amount += (
                    unit * (previous + count) // component["count_cap"]
                    - unit * previous // component["count_cap"]
                )
                previous += count
            else:
                amount += unit * count
        slot.update(
            logical_write_ceiling_bytes=amount, creation_attempt_ceiling=creations
        )
    charges = [
        dict(
            hashes=9 if i == 0 else 20,
            opens=4 if i == 0 else 16,
            metadata_calls=256,
            metadata_bytes=2**20,
        )
        for i in range(n)
    ]
    root = dict(
        amendment_sha256=plan.AMENDMENT,
        input_binding_sha256=cfg["input_binding_sha256"],
        catalog_file_sha256=cfg["catalog_file_sha256"],
        catalog_path=str(data["path"]),
        identity=data["identity"],
        C=6,
        T=12,
        slots=charges,
        limits={k: sum(x[k] for x in charges) for k in handoff.METERS},
    )
    value.update(
        schema_version=plan.STAGED if prefix else plan.MODEL,
        original_plan=root,
        member_envelopes=members,
        slots=slots,
        logical_write_ceiling_bytes=sum(
            x["logical_write_ceiling_bytes"] for x in slots
        ),
        creation_attempt_ceiling=sum(x["creation_attempt_ceiling"] for x in slots),
    )
    if prefix and data.get("cap_at_first"):
        for key in ("logical_write_ceiling_bytes", "creation_attempt_ceiling"):
            value[key] = slots[0][key]
    value["retained_logical_allowance_bytes"] = value["logical_write_ceiling_bytes"]
    value["workload_sha256"] = g.envelope_workload_hash(value)
    allocation["invocations"]["SQLITE"] = 7


def setup(world: World, cfg: dict[str, Any], scratch: Any, info: Any) -> Any:
    scratch = info["roots"][0] / "selection.sqlite"
    work = io.metadata(world.records.raw(cfg["local_workload_sha256"]))
    cfg["local_workload_sha256"] = world.put(work | {"scratch_path": str(scratch)})
    cfg.update(
        amendment_sha256=plan.AMENDMENT,
        native_identities=[
            list(assurance.private_root_identity(p)[0][1:]) for p in info["roots"][:2]
        ],
    )
    return scratch


def observe(port: Any, role: MonitorRole | None, row: dict[str, Any], original: Any) -> tuple[Any, Any, Any]:
    import os

    ctx = port.authority.registered_plan_processes
    pids = (os.getpid(), os.getppid(), ctx["parent"])
    kernel = []
    for i, pid in enumerate(pids):
        for record in original["kernel_records"]:
            uid = str(ctx["uid"])
            text = (
                record["text"]
                .replace("123", str(pid))
                .replace("42 42 42 42", " ".join([uid] * 4))
            )
            if record["source"] == "PID_STAT":
                text = (
                    f"{pid} (fiction) S {pids[i + 1] if i < 2 else 1} "
                    + "0 " * 17
                    + str(ctx["starts"][i])
                    + "\n"
                )
            kernel.append(dict(record, pid=pid, text=text))
    original.update(
        kernel_records=kernel,
        self_pid=pids[0],
        proc_records=9,
        read_calls=18,
        read_bytes=sum(len(r["text"]) for r in kernel),
        registered_process_start_ticks=[
            list(x) for x in zip(pids, ctx["starts"], strict=True)
        ],
    )
    for key in (
        "visible_processes",
        "registered_visible_rss_bytes",
        "visible_native_threads",
    ):
        row["readings"][key]["value"] *= 3
    if role:
        for i, path in enumerate(role.paths, 1):
            try:
                info = path.lstat()
            except FileNotFoundError:
                item = dict(role_id=i, status="ABSENT")
            else:
                item = dict(
                    role_id=i,
                    status="VISIBLE_LINKED",
                    device=info.st_dev,
                    inode=info.st_ino,
                    blocks_512_bytes=info.st_blocks,
                    logical_bytes=info.st_size,
                )
            original["native"].append(item)
        visible = [x for x in original["native"] if x["status"] == "VISIBLE_LINKED"]
        count = sum(x["blocks_512_bytes"] * 512 for x in visible)
        row["readings"]["visible_native_file_bytes"]["value"] = count
        row["native_visibility"].update(
            registered_paths_checked=len(role.paths),
            visible_linked_files=len(visible),
            discovered_names=len(visible),
        )
    return pids


def preauthorize(
    world: World, cfg: dict[str, Any], trust: Any, binding: Any, model: Any, slot: Any, authority: Any, current: Any, allocation: dict[str, Any]
) -> None:
    """Compile the finite fictional grants before launch. The worker cannot mint grants."""
    from types import SimpleNamespace
    from safe_geocoding_pipeline.preprocessing.stages import s12_b2_runtime as runtime

    r = cfg["runtime"]
    scope = runtime.scope_hash(cfg)

    def grant(purpose: str, digest: Any, context: Any) -> None:
        item = dict(
            purpose=purpose, evidence_sha256=digest, context_sha256=b.digest(context)
        )
        if item not in trust["grants"]:
            trust["grants"].append(item)

    g.authority_check(
        model,
        world.records,
        SimpleNamespace(require=grant),
        now=world.clock.utc(),
        source_hash=model["source_inventory_sha256"],
        runtime_hash=model["runtime_inventory_sha256"],
    )
    for name in (
        "resource_policy",
        "resource_adoption",
        "resource_selection",
        "resource_technical_review",
        "resource_invocation_graph",
        "resource_risk_inventory",
        "owner_reported_project_approval",
    ):
        grant(
            name,
            binding[name.removeprefix("resource_") + "_sha256"],
            {"configuration_scope_sha256": scope},
        )
    grant(
        "resources",
        r["resource_evidence_sha256"],
        {
            key: r[key]
            for key in (
                "phase_duration_ms",
                "phase_monitor_selection_sha256",
                "phase_capacity_observation_sha256",
                "phase_logical_write_ceiling_bytes",
                "phase_generation_max_files",
                "phase_generation_check_ms",
                "temporary_root",
                "output_parent",
                "scratch_parent",
            )
        },
    )
    grant(
        "administrative_writer",
        r["administration_owner_sha256"],
        dict(phase=r["phase"], configuration_scope_sha256=scope),
    )
    grant("resource_graph_binding", b.digest(slot), slot)
    grant(
        "resource_graph_begin",
        b.digest(slot),
        dict(configuration_sha256=scope, slot_binding_sha256=b.digest(slot)),
    )
    grant("resource_retention_allocation_limits", b.digest(allocation), allocation)
    grant(
        "resource_retention_native_risk_inventory",
        allocation["native_risk_inventory_sha256"],
        allocation,
    )
    paths = cfg["resource_paths"]["registered_paths_record_sha256"]
    grant("resource_registered_paths", paths, io.metadata(world.records.raw(paths)))
    grant("resource_graph_prerequisite_local_authority", b.digest(authority), authority)
    grant("local_preparation", b.digest(authority), authority)
    grant("local_preparation_current", b.digest(current), current)
    sci = r["scientific_decision_sha256"]
    grant("scientific_decision", sci, world.records.get(sci, "scientific_decision"))
    trust["grant_directory"] = str(world.root / "empty_no_runtime_grants")
    io.reserve(Path(trust["grant_directory"]))
