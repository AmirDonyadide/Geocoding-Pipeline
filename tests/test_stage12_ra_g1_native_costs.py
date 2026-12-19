"""Counter boundaries only. No job, issuer, workload, or release."""

from __future__ import annotations
from typing import Any
import ast
from copy import deepcopy
import inspect
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_stage12_ra_g1_native import M, ROOT, source_rows, paths
import stage12_ra_g1_allocation as allocation
from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_accounting as accounting
from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_public as app
import stage12_ra_g1_diagnostic as diagnostic
import stage12_ra_g1_native as n
from test_stage12_ra_g1_native import matched, production, private_source, offline  # noqa:F401
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as storage
from safe_geocoding_pipeline.preprocessing.stages import s12_public_journal as journal


def test_precharge_paths(matched: Any) -> None:  # noqa:F811
    """Evaluate only the two actual debit expressions, never worker entry."""
    data = allocation.parse(matched.originals["input"])
    selected = allocation.parse(matched.originals["resource_selection"])
    limits = data["limits"]
    tree = ast.parse(inspect.getsource(diagnostic.execute))
    charges = sorted(
        (
            x
            for x in ast.walk(tree)
            if isinstance(x, ast.Call)
            and ast.unparse(x.func) == "original.allocation_controls.reserve_components"
        ),
        key=lambda x: x.lineno,
    )
    assert len(charges) == 2 and ast.unparse(charges[0]) == ast.unparse(charges[1])
    guards = [
        g
        for g in ast.walk(tree)
        if isinstance(g, ast.If)
        and charges[1] in ast.walk(g)
        and ast.unparse(g.test) == "original.allocation_controls is None"
    ]
    assert len(guards) == 1
    for use_main in (True, False):
        original = SimpleNamespace(allocation_controls=None)
        for enabled, expr in zip((use_main, True), charges, strict=True):
            if expr is charges[1]:
                enabled = eval(compile(ast.Expression(guards[0].test), "guard", "eval"))
            if enabled:
                original.allocation_controls = app.ApplicationControls(selected, check=lambda: None)
                eval(
                    compile(ast.Expression(expr), "debit", "eval"),
                    {"limits": limits, "original": original},
                )
        used = original.allocation_controls.snapshot()
        assert (used["bytes"], used["creations"]) == (98304000 + 128 * M, 1501 + 64)
    phases = data["configuration"]["campaigns"]
    cuts = []
    for phase in phases:
        plan = phase["plan"]
        b = plan["budgets"]
        a = plan["sampling_budget"]["maximum_observations"]
        q = b["data_attempts"] + b["control_http_attempts"]
        cuts.append((a + q + 16 + 55) // 56 + (b["active_duration_ms"] + 4999) // 5000 + 3)
        assert plan["sampling_budget"]["additional_file_entries"] == 4 * a + 16
        assert b["event_count"] == 19 * q + 40 + 2 * a + 4
    assert cuts == [295, 174, 105, 104]
    assert sum(cuts) + 1 == 679
    assert n.liabilities()["planned"] == 204196 + 1501 - 679
    print(
        "B_STAGES",
        [(p["id"], p["creations"], p["logical_write_bytes"]) for p in selected["limits"]["stages"]],
    )


def test_actual_exclusive_and_failed_attempt(tmp_path: Path, matched: Any) -> None:  # noqa:F811
    controls = app.ApplicationControls(
        allocation.parse(matched.originals["resource_selection"]), check=lambda: None
    )
    events = tmp_path.resolve() / "events"
    events.mkdir(mode=0o700)
    # The same bytes and even the same path can incur independent debits.
    with storage.allocation_controls(controls):
        storage.write(events / "1.json", b"x")
        storage.write(events / "2.json", b"x")
        with pytest.raises(FileExistsError):
            storage.write(events / "2.json", b"x")
        storage.write(tmp_path.resolve() / "index", b"x")
    cost = controls.snapshot()
    assert cost["creations"] == 4 and cost["bytes"] == 4
    assert cost["invocations"]["EVENT_FILE"] == 3 and cost["invocations"]["EXCLUSIVE_FILE"] == 1
    assert (events / "2.json").read_bytes() == b"x"


def test_inventory_and_partial_are_distinct(tmp_path: Path, matched: Any, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa:F811
    import threading

    # The stream inventory takes its own version, even if its first write fails.
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_ra_g1_rep_coverage_contract as contract,
    )

    node: Any = SimpleNamespace(
        writer=SimpleNamespace(sampling=object()),
        ap_budget_lock=threading.Lock(),
        ap_inventory_calls=0,
        ap_inventory_limit=8,
        contract=contract,
    )
    for _ in range(8):
        journal.Journal.claim_inventory(node, "event_inventory.json")
    with pytest.raises(Exception):
        journal.Journal.claim_inventory(node, "event_inventory.json")
    assert node.ap_inventory_calls == 9
    controls = app.ApplicationControls(
        allocation.parse(matched.originals["resource_selection"]), check=lambda: None
    )
    with storage.allocation_controls(controls):

        def fail(fd: int) -> None:
            raise OSError("invented sync failure")

        monkeypatch.setattr(os, "fsync", fail)
        with pytest.raises(OSError, match="invented sync"):
            storage.write(tmp_path.resolve() / "partial", b"retained")
    assert (tmp_path / "partial").read_bytes() == b"retained"
    assert controls.snapshot()["creations"] == 1 and controls.snapshot()["bytes"] == 8


def test_role_exhausts_before_aggregate(matched: Any) -> None:  # noqa:F811
    selection = allocation.parse(matched.originals["resource_selection"])
    ctrl = app.ApplicationControls(selection, check=lambda: None)
    for _ in range(selection["limits"]["application_counters"]["COMPARISON_FILE"]):
        ctrl.claim("COMPARISON_FILE")
    assert ctrl.snapshot()["creations"] == 8
    with pytest.raises(Exception, match="RA_G1_INVOCATION_BUDGET"):
        ctrl.claim("COMPARISON_FILE")


def test_stage_verification_quote(matched: Any) -> None:  # noqa:F811
    rows = source_rows(ROOT, paths(ROOT))
    flags = dict(
        bootstrap_successor=True,
        shared_lease_successor=True,
        rep_admin_successor=True,
        first64_512_successor=True,
        foreground_successor=True,
        fair_service_successor=True,
        coverage_successor=True,
    )
    inv, tot = accounting.compile_inventory(
        rows, matched.allocation["accounting_inventory"]["backends"], allocation.SCOPE, **flags
    )
    accounting.validate_inventory(inv)
    assert inv["source_inventory_sha256"] == n.digest(rows)
    print("INVENTORY", len(rows), sum(x["bytes"] for x in rows), n.digest(rows), tot)
    print("STAGES", inv["stage_accounting"])
    print("MONITOR", inv["proof_count"])
    assert sum(
        r["invocations"]
        for r in inv["cost_rows"]
        if r["component"] == "PREWRITE_ORIGINAL_RESOURCE_BINDINGS"
    ) == 7 * (204860 + 535)
    for kind in ("missing", "changed", "stage"):
        bad = deepcopy(inv)
        if kind == "missing":
            bad["cost_rows"].pop()
        elif kind == "changed":
            bad["sources"][0]["bytes"] += 1
        else:
            bad["stage_accounting"][0]["original_read_calls"] -= 1
        with pytest.raises(accounting.AccountingError):
            accounting.validate_inventory(bad)


def test_seven_grants_are_fresh_reads(matched: Any) -> None:  # noqa:F811
    data = allocation.parse(matched.originals["input"])
    obj = matched.objects
    bundle = Path(matched.allocation["paths"]["binding"])
    ready = {
        **obj["role_records"],
        "diagnostic_selection": obj["diagnostic_selection"],
        "diagnostic_resources": obj["diagnostic_resources"],
    }
    for key, value in ready.items():
        p = bundle / (key + ".record")
        if not p.exists():
            p.write_bytes(n.can(value))
            p.chmod(0o600)
    for outer in obj["resource_evidence"].values():
        for key, value in outer.items():
            p = bundle / "resource_evidence" / (key + ".record")
            if not p.exists():
                p.write_bytes(n.can(value))
                p.chmod(0o600)
    report = matched.kwargs["implementation_report"]
    p = bundle / "integration_review.md"
    if not p.exists():
        p.write_bytes(report)
        p.chmod(0o600)
    reads = []
    usage = [0, 0, 0]

    def check() -> None:
        usage[2] += 1

    def charge(calls: Any, size: int) -> None:
        check()
        usage[0] += calls
        usage[1] += size

    run: Any = SimpleNamespace(s=matched.allocation, check=check, read_charge=charge)

    def original(path: Path, limit: int) -> Any:
        reads.append((path, limit))
        return allocation.Run.original(run, path, limit)

    run.original = original
    n.reopen_materialization(run, data, obj, report)
    unique = reads[:-7]
    assert {p for p, limit in reads[-7:] if limit == 32768} == {
        bundle / (k + ".record") for k in ready
    }
    assert all(p.stat().st_size == limit for p, limit in unique)
    assert len(unique) == len(set(p for p, _ in unique))
    assert usage[1] == sum(p.stat().st_size for p, _ in reads)
    assert usage[0] >= 2 * len(reads)
    assert usage[2] == usage[0] * 3 + 2 * len(reads) + len(unique) + 3
    print("FRESH_DAG", len(unique), sum(k for p, k in unique), "WITH_GRANTS", len(reads), usage)
    # One-byte-too-large input fails at stat, with zero data/EOF reads.
    target = Path(run.s["paths"]["input"])
    with target.open("ab") as f:
        f.write(b"x")
    before = usage[:2]
    with pytest.raises(RuntimeError, match="ORIGINAL_CHANGED"):
        n.reopen_materialization(run, data, obj, report)
    assert usage[:2] == before


def test_worker_has_no_private_record_permission(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    for path in (
        "records/B_SUBMISSION.record",
        "allocation/bootstrap/bootstrap.record",
        "records/exact.record",
    ):
        assert not diagnostic.open_allowed(
            root / path,
            write=False,
            source=root / "src",
            output=root / "allocation/diagnostic",
            input_path=root / "allocation/input",
            evidence=root / "allocation/binding",
        )
    with pytest.raises(RuntimeError, match="CREATION_PLAN_UNPROVEN"):
        n.require_native_release()


def test_no_release_even_after_arithmetic(monkeypatch: pytest.MonkeyPatch) -> None:
    # Isolate the second refusal. No real selector or execution site is supplied.
    monkeypatch.setattr(n, "liabilities", lambda: dict(margin=0))
    with pytest.raises(RuntimeError, match="NATIVE_RELEASE_UNISSUED"):
        n.require_native_release()


def test_original_reader_bounds() -> None:
    """Positive one-byte original reads plus EOF or first failure byte.

    Quote one invocation. No caller count or new stage assignment is implied.
    """

    def quote(files: Any, size: int, extra_checks: int=0) -> tuple[int, int, int]:
        quantity = size + files
        return (quantity, quantity, 3 * quantity + 2 * files + extra_checks)

    # Receipt, bootstrap, manifest, context, admin binding, first wait,
    # resource review, then handoff AND independent second wait.
    collector = [M, 4 * M, 65536, 65536, 65536, 16384, 4 * M, 65536, 65536]
    total = sum(accounting.stream_bound(v)["read_calls"] for v in collector)
    prefix = quote(len(collector), sum(collector), 1)
    assert total == prefix[0] == 9 * M + 5 * 65536 + 16384 + 9
    # Resource bytes are supplied separately and must also be acquired.
    resource = quote(1, M)
    # Two directories, at most N expected entries plus first unexpected and final guard.
    material = quote(128 + 7, 16 * M + 7 * 32768, 128 + 4)
    previous = quote(128, 16 * M + 4 * M, 128 + 4)
    assert previous[0] - material[0] == 4 * M - 7 * 32769
    print(
        "READ_CEILINGS",
        dict(collector=prefix, resource=resource, material=material, old_first_mismatch=previous),
    )


def test_poisoned_coverage_writer_retains_charge(matched: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa:F811
    controller = matched.controller
    monkeypatch.setattr(controller, "now", lambda: matched.allocation["valid_from"])
    run = controller.Run(matched.allocation, stage="bind", stage_seconds=120)
    try:
        assert run.s["version"] == controller.REP_COVERAGE_VERSION
        root = tmp_path.resolve()
        run.write_raw(root / "good", b"x")
        before = (run.read_calls, run.read_bytes)
        original_read = controller.read

        def append_before_reopen(path: Path, *args: Any, **kwargs: Any) -> Any:
            with path.open("ab") as f:
                f.write(b"x")
            return original_read(path, *args, **kwargs)

        monkeypatch.setattr(controller, "read", append_before_reopen)
        with pytest.raises(RuntimeError, match="ORIGINAL_CHANGED"):
            run.write_raw(root / "changed", b"x")
        assert run.poisoned and (run.creations, run.write_bytes, run.file_attempts) == (2, 2, 2)
        assert before == (run.read_calls, run.read_bytes)
        assert (root / "changed").read_bytes() == b"xx"
    finally:
        run.close()


def test_collector_suffix_has_its_own_partition(matched: Any) -> None:  # noqa:F811
    limits = allocation.parse(matched.originals["resource_selection"])["limits"]
    carried = dict.fromkeys(allocation.HANDOFF_KEYS)
    carried.update(
        schema_version=allocation.HANDOFF,
        scope=allocation.SCOPE,
        stage="collect",
        post_prefix_contract=allocation.HANDOFF_CONTRACT,
        counter_prefix=dict(
            source_read_calls=40,
            source_read_bytes=500,
            checks=170,
            monitor_usage=dict(rows=2, directories=1, creations=3, bytes=32768),
            metadata=dict(collect=dict(creations=255, file_attempts=253, write_bytes=100000)),
        ),
    )

    def check(value: Any) -> None:
        totals = allocation.handoff_counters(value, len(n.can(value)))
        n.check_collector_costs(value, totals, limits)

    check(carried)
    for target, key, value in [
        (None, "source_read_calls", -1),
        ("collect", "file_attempts", True),
        ("collect", "creations", 256),
        ("collect", "write_bytes", 32 * M),
        ("monitor", "rows", 3),
        ("monitor", "bytes", 20000),
    ]:
        other = deepcopy(carried)
        row = other["counter_prefix"]
        if target == "collect":
            assert row is not None
            row = row["metadata"]["collect"]
        elif target == "monitor":
            assert row is not None
            row = row["monitor_usage"]
        assert row is not None
        row[key] = value
        with pytest.raises(RuntimeError, match="NATIVE_PREFIX|NATIVE_PARTITION"):
            check(other)
