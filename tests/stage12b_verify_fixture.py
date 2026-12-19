"""Small fictional controls. No grants from any calibration or historical slot."""

from __future__ import annotations
from typing import Any
from pathlib import Path

from safe_geocoding_pipeline.preprocessing.stages import s11_semantic_contract
from stage12_b2_synthetic import H
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_ra_g1_graph as graph,
    s12_b2_ra_g1_local as local,
    s12_b2_runtime as runtime,
    s12_storage as io,
    s12b_verify_contract as verify,
)


def configuration(world: Any) -> tuple[dict[Any, Any], Any, Any, dict[str, Any]]:
    from test_stage12_b2_runtime import configuration as base

    cfg, gate, _ = base(world, phase=verify.PHASE)
    cfg = {k: v for k, v in cfg.items() if k in verify.FIELDS}
    r = cfg["runtime"]
    cfg.pop("catalog_source")
    r.update(
        version=local.RUNTIME_VERSION,
        local_preparation_authority_sha256=H,
        local_preparation_current_path=str(world.root / "current.json"),
    )
    r.update(dict.fromkeys(local.SERVICE_FIELDS))
    roots = {}
    for key in ("stage06", "stage08", "stage09", "stage11"):
        cfg[key + "_root"] = str(world.root / key)
        roots[key] = {
            "path": cfg[key + "_root"],
            "manifest_sha256": world.catalog.binding["manifest_sha256"] if key == "stage11" else H,
        }
    output, scratch = world.root / "report.json", world.root / "usage.json"
    cfg.update(
        runtime_port_sha256=b.sha(Path(runtime.__file__).read_bytes()).hex(),
        local_accepted_roots=roots,
        local_workload_sha256=world.put(
            {
                "schema_version": verify.WORKLOAD,
                "phase": verify.PHASES[verify.PHASE],
                "input_binding_sha256": cfg["input_binding_sha256"],
                "parameters_sha256": H,
                "output_path": str(output),
                "scratch_path": str(scratch),
                "service_transfer_authority": "NOT_GRANTED",
                "scientific_publication": "NOT_GRANTED",
            }
        ),
    )
    authority = {
        **dict.fromkeys(local.REFERENCES, H),
        "scope": "DEVELOPMENT_LOCAL_PREPARATION",
        "population_scope": b.SYNTHETIC,
        "source_inventory_sha256": b.digest(r["source_files"]),
        "stage11_input_binding_sha256": cfg["input_binding_sha256"],
        "accepted_roots": roots,
        "phase": verify.PHASES[verify.PHASE],
        "output_parent": r["output_parent"],
        "scratch_parent": r["scratch_parent"],
        "network": "DENIED",
        "dns": "DENIED",
        "subprocess": "DENIED",
        "credential_provider": "DENIED",
        "service_transfer_authority": "NOT_GRANTED",
        "scientific_publication": "NOT_GRANTED",
        "scientific_decision_sha256": gate.scientific_hash,
        "denial_policy_sha256": world.put(local.ASSET["denial_policy"]),
        "valid_from": "2025-01-01T00:00:00.000000Z",
        "valid_until": "2027-01-01T00:00:00.000000Z",
    }
    io.write(
        Path(r["local_preparation_current_path"]),
        b.canonical(
            {
                "state": "CURRENT",
                "valid_from": authority["valid_from"],
                "valid_until": authority["valid_until"],
                "evidence_sha256": H,
            }
        ),
    )
    return cfg, output, scratch, authority


def roster(value: dict[str, Any], allocation: dict[str, Any]) -> None:
    # Reuse the reviewed fixture's accounting categories only.
    slot = value["slots"][0]
    slot.update(phase=verify.PHASE, predicate_version=verify.PREDICATE, max_memory_bytes=5 * 2**30)
    value.update(schema_version=verify.MODEL, member_envelopes=[], slots=[slot])
    value["workload_sha256"] = graph.envelope_workload_hash(value)
    value["ledger_record_limits"].update(
        max_member_bindings=0,
        max_slot_bindings=1,
        max_begins=1,
        max_terminals=1,
        max_branch_records=0,
    )
    limits = value["limits"]
    limits.update(dict.fromkeys(graph.COUNTS, 0))
    limits.update(
        commands=1,
        max_candidates_per_work=0,
        max_response_bytes=0,
        publication_invocations=0,
        selection_rows=0,
        sqlite_invocations=3,
        duckdb_invocations=0,
        native_invocations=3,
        monitor_rows=250,
        directory_count=16,
        administrative_records=512,
    )
    amount = creations = 0
    for component in value["components"]:
        key = component["component_id"]
        count = 3 if key == "ACCOUNTING_LEDGER" else limits[component["count_source"]]
        slot["allocations"][key] = count
        component.update(count_cap=count, max_concurrent_invocations=count)
        if component["bound_kind"] == "CHECKED_LOGICAL_BYTES":
            component["application_creation_attempts_cap"] = count
            creations += count
            amount += component["logical_prewrite_limit"] * (
                1 if key == "ACCOUNTING_LEDGER" else count
            )
    slot.update(logical_write_ceiling_bytes=amount, creation_attempt_ceiling=creations)
    value.update(
        logical_write_ceiling_bytes=amount,
        creation_attempt_ceiling=creations,
        retained_logical_allowance_bytes=amount,
    )
    allocation["invocations"]["SQLITE"] = 3


def process_args(clock: Any, role: str, fault: str="none") -> list[str]:
    return [
        str(Path(__file__).with_name("stage12b_verify_process.py").resolve()),
        role,
        str(clock.zero),
        fault,
    ]


def observe_worker(patch: Any, config: dict[str, Any], fault: str) -> Any:
    """Count original calls without changing their results or the phase clocks."""
    if fault == "immutable":
        from safe_geocoding_pipeline.preprocessing.stages import s12a_registered_original

        patch.setattr(s12a_registered_original, "kernel_immutable", lambda path, identity: True)
    import pytest
    import sqlite3
    import time
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_ra_g1_monitor as monitor,
    )

    from test_stage12a_catalog_handoff import observe_hashes

    runtime_inventory = runtime.RuntimePort._actual_runtime_inventory
    connect = sqlite3.connect
    acquire = monitor.Coverage.add
    write = io.write
    report = Path(config["command_paths"]["output_path"])
    catalog_path = Path(config["catalog_path"])
    hashes = observe_hashes(patch, catalog_path)
    temporary = Path(config["runtime"]["temporary_root"])
    records = Path(config["runtime"]["records_root"])
    approvals = Path(
        io.metadata(io.read(records / (config["runtime"]["authority_sha256"] + ".json")))[
            "grant_directory"
        ]
    )
    metrics: dict[str, Any] = dict(
        inventory=0,
        before_command_start=0,
        native_temp_tables=0,
        ro=0,
        report_writes=0,
        inventory_ns=0,
        opens_ns=[],
    )
    start = time.monotonic_ns()
    frozen: list[Any] = []
    opened = []

    def inventory(self: Any, *, successor: Any=None) -> Any:
        begin = time.monotonic_ns()
        value = runtime_inventory(self, successor=successor)
        if successor:
            metrics["inventory"] += 1
            metrics["inventory_ns"] += time.monotonic_ns() - begin
        return value

    def coverage(self: Any, row: dict[str, Any]) -> Any:
        if row["phase_id"] == 2 and row["kind"] == "START" and not metrics["before_command_start"]:
            metrics["before_command_start"] = metrics["inventory"]
        return acquire(self, row)

    def trace(sql: str) -> None:
        if sql.lower().strip().startswith("create temp table expected_"):
            metrics["native_temp_tables"] += 1

    integrated = bool(config.get("amendment_sha256"))
    if integrated:
        from safe_geocoding_pipeline.preprocessing.stages import (
            s12_b2_ra_g1_allocation as allocation, s12_b2_catalog as catalog,
            s12_b2_calibration as calibration)
        import stage12b_plan_fixture as roster
        observe = roster.observe
        def changed(*args: Any) -> None:
            observe(*args)
            if fault == "parent_missing":
                args[-1]["registered_process_start_ticks"].pop()
            if fault == "stale_parent":
                args[-1]["registered_process_start_ticks"][-1][1] += 1
        patch.setattr(roster, "observe", changed)
        def timed(obj: Any, name: str) -> None:
            fn = getattr(obj, name)
            def capture(*args: Any, **kwargs: Any) -> Any:
                t = time.monotonic_ns()
                result = fn(*args, **kwargs)
                metrics.setdefault(name, []).append(time.monotonic_ns()-t)
                return result
            patch.setattr(obj, name, capture)
        timed(catalog.Catalog, "validate_relations")
        timed(calibration, "select")
        timed(s11_semantic_contract, "sha256_file")
        reserve = allocation.Controls.reserve_remaining
        def before_reserve(self: Any, **kwargs: Any) -> Any:
            metrics["sqlite_claims"] = self.counts["SQLITE"]
            return reserve(self, **kwargs)
        patch.setattr(allocation.Controls, "reserve_remaining", before_reserve)

    class Probe(sqlite3.Connection):
        def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
            result = super().execute(sql, *args, **kwargs)
            if sql.startswith("attach database"):
                assert args[0] == (catalog_path.as_uri()+"?mode=ro",)
                with pytest.raises(sqlite3.OperationalError,match="readonly"):
                    super().execute("create table input.prohibited(x)")
                metrics["attach_ro"] = metrics.get("attach_ro",0)+1
            return result

    def open_db(name: str, **kwargs: Any) -> Any:
        if integrated:
            kwargs["factory"] = Probe
        db = connect(name, **kwargs)
        if str(name).startswith(catalog_path.as_uri()):
            assert name == catalog_path.as_uri() + "?mode=ro" and kwargs["uri"]
            assert db not in opened
            if integrated:
                with pytest.raises(sqlite3.OperationalError,match="readonly"):
                    db.execute("create table main.prohibited(x)")
            opened.append(db)
            db.set_trace_callback(trace)
            metrics["opens_ns"].append(time.monotonic_ns() - start)
            metrics["ro"] += 1
        return db

    def inventory_names() -> tuple[set[Any], set[Any]]:
        return (set(records.iterdir()), set(approvals.iterdir()))

    def exclusive(path: Path, raw: bytes) -> Any:
        if path == report:
            metrics["report_writes"] += 1
        return write(path, raw)

    def validate() -> Any:
        metrics["full_hashes"] = len(hashes)
        if integrated:
            metrics["fixture_bytes"] = catalog_path.stat().st_size
            assert metrics["attach_ro"] == 2 and metrics["sqlite_claims"] == 7, metrics
            assert len(metrics["validate_relations"]) == len(metrics["select"]) == 2
        assert len(hashes) == (2 if fault == "immutable" else (9 if config.get("amendment_sha256") else 4))
        assert metrics["native_temp_tables"] == 6 and metrics["ro"] == 2
        assert metrics["report_writes"] == 1 and not list(temporary.iterdir())
        assert len(frozen) == 1 and frozen[0] == inventory_names()
        for db in opened:
            with pytest.raises(sqlite3.ProgrammingError):
                db.execute("select 1")
        return metrics

    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_execution as execution

    freeze = execution.PhaseSession.freeze_and_open

    original_counter = runtime.RuntimePort.resource_monitor_counters

    def counter(self: Any) -> Any:
        if not getattr(self, "ra_setup_running", True) and not hasattr(self, "ra_command_entry_ns"):
            metrics["setup_inventory"] = metrics["inventory"]
        return original_counter(self)

    patch.setattr(runtime.RuntimePort, "resource_monitor_counters", counter)

    def observed_freeze(self: Any, **kwargs: Any) -> Any:
        if self.phase == 2:
            if integrated:
                metrics["first_half_hashes"] = len(hashes)
                assert len(hashes) == (1 if fault == "immutable" else 4)
            if fault == "worker_error":
                raise RuntimeError("INTERRUPTED_BEFORE_OPEN")
            if fault == "temp_substitution":
                temporary.rename(temporary.with_name("preserved_temp"))
                temporary.mkdir(mode=0o700)
            if fault == "input_identity":
                import os
                os.utime(catalog_path, None)
            if fault == "spill":
                io.write(temporary/"unregistered",b"x")
            frozen.append(inventory_names())
        return freeze(self, **kwargs)

    original_start = execution.PhaseSession.start

    def phase_start(self: Any) -> Any:
        if self.phase == 2 and fault == "gap":
            time.sleep(1.05)
        if self.phase == 2:
            metrics["before_command_start"] = metrics["inventory"] - metrics["setup_inventory"]
        return original_start(self)

    patch.setattr(execution.PhaseSession, "start", phase_start)
    patch.setattr(runtime.RuntimePort, "_actual_runtime_inventory", inventory)
    patch.setattr(monitor.Coverage, "add", coverage)
    patch.setattr(sqlite3, "connect", open_db)
    patch.setattr(io, "write", exclusive)
    patch.setattr(execution.PhaseSession, "freeze_and_open", observed_freeze)
    setattr(validate, "hashes", hashes)
    return validate
