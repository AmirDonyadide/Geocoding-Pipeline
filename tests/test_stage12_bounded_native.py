"""Fictional v2 originals. No live authority, scheduler or site identity."""

from __future__ import annotations
import stage12_ra_g1_nonwaiting_submit
from types import SimpleNamespace
from typing import Any
from pathlib import Path
import time
import subprocess
import pytest
import stage12_ra_g1_bounded as b
from stage12_ra_g1_bounded import S as S, digest as digest
import stage12_ra_g1_native as n
import stage12_ra_g1_allocation as a
from stage12_ra_g1_native import can
from stage12_ra_g1_terminal_parent import Control as Control
from test_stage12_ra_g1_native import selected, delivery as delivery, JOB, VALID
from test_stage12_ra_g1_production_binding import (
    production,  # noqa: F401
    private_source,  # noqa: F401
    materialize,
)  # noqa:F401
from test_stage12_rep_coverage_producer import coverage_upgrade


def successor(s: Any) -> dict[str, Any]:
    v = n.bounded_terms()
    return dict(
        s, rep_admin_budget_adoption=v, rep_admin_budget_adoption_sha256=digest(v)
    )


def client(tmp_path: Path) -> tuple[Any, Path, dict[str, Any], Any]:
    owner = Control(time.monotonic_ns(), time.time_ns() + 60 * S, 60)
    root = tmp_path.resolve() / "private"
    root.mkdir(mode=0o700)
    s = successor(selected(tmp_path.resolve() / "records"))
    original = delivery(s)
    owner.record(root / "intent", dict(intent=original["intent"], units=4))
    return owner, root, s, original


@pytest.mark.parametrize(
    "damage",
    [
        "receipt",
        "response",
        "intent",
        "missing",
        "late",
        "job",
        "early",
        "uncertain",
        "replay",
        "clean",
    ],
)
def test_controller(tmp_path: Path, damage: str) -> None:
    c, p, s, orig = client(tmp_path)
    if damage == "uncertain":
        orig["stream"]["joined"] = False
        with pytest.raises(RuntimeError):
            b.retain(c, p, s, **orig)
        assert not (p / "receipt").exists()
        with pytest.raises(FileExistsError):
            b.retain(c, p, s, **orig)
        return
    ack = b.retain(c, p, s, **orig)
    if damage == "replay":
        with pytest.raises(FileExistsError):
            b.retain(c, p, s, **orig)
        return
    if damage in ("receipt", "response", "intent", "missing"):
        if damage == "missing":
            (p / "receipt").unlink()
        else:
            (p / damage).write_bytes(can(dict(changed=True)))
        with pytest.raises((RuntimeError, FileNotFoundError, KeyError)):
            b.controller_ack(c, p, s, ack["receipt"])
        return

    def check() -> None:
        t = {"early": 4 * S, "late": 8402 * S}.get(damage, 5 * S)
        b.check_ack(
            s,
            ack,
            job=JOB + (damage == "job"),
            gate="3" * 64,
            now=[t, t + 1],
            valid=VALID,
        )

    if damage == "clean":
        check()
    else:
        with pytest.raises(RuntimeError):
            check()


class Originals:
    context: dict[str, Any]
    v2_ack: dict[str, Any]
    v2_factual_start: Any
    """Exclusive fictional staging only. No Run or live gate override."""

    def __init__(self, s: Any) -> None:
        self.s = s

    record = a.Run.record

    @staticmethod
    def mkdir(path: Path) -> None:
        Path(path).mkdir(mode=0o700)

    @staticmethod
    def original(path: Path, limit: int=4 * n.M) -> Any:
        return a.read(path, limit=limit)

    @staticmethod
    def write_raw(path: Path, raw: bytes) -> None:
        with Path(path).open("xb") as f:
            f.write(raw)
        Path(path).chmod(0o600)

    def write(self, path: Path, value: Any) -> None:
        self.write_raw(path, can(value))

    def check(self) -> None:
        assert self.s["rep_admin_budget_adoption"]["state"] == "UNISSUED"


def prepare(case: Any) -> tuple[Originals, Any, Any, Any, int, Any]:
    s = successor(coverage_upgrade(case.allocation))
    case.allocation = s
    bt = case.bootstrap
    bt.update(job_id=str(JOB), created_utc=s["valid_from"])
    bt.pop("manifest_sha256")
    raw = can(bt)
    manifest = dict(
        schema_version="stage12_ra_g1_bootstrap_manifest_v1",
        source_sha=s["source_sha"],
        scope=a.SCOPE,
        bootstrap_sha256=b.sha(raw),
        originals_status="ACTUAL_SCOPED_OBSERVATIONS_NOT_CONTAINMENT_PROOF",
    )
    bt["manifest_sha256"] = digest(manifest)

    def build() -> tuple[Any, ...]:
        ack = dict(job=JOB, selection=digest(s), fixture="FICTIONAL")
        review = b.factual(s, bt, ack)
        args = dict(case.kwargs, independent_bootstrap_review=review)
        return ack, review, *case.preparer.build(s, bt, **args)

    s["resource_selection_sha256"] = digest(build()[-1]["resource_selection"])
    context = dict(
        slurm_job_id=JOB,
        selection_sha256=s["resource_selection_sha256"],
        run_nonce=s["intent_id"],
    )
    bt["resource_execution"]["supervisor_context_sha256"] = digest(context)
    raw = can({k: v for k, v in bt.items() if k != "manifest_sha256"})
    manifest["bootstrap_sha256"] = b.sha(raw)
    bt["manifest_sha256"] = digest(manifest)
    a._validate_selection(s, batch_template=False)
    ack, review, data, objects = build()
    run = Originals(s)
    bundle = materialize(run, case, data, objects)
    boot = Path(s["paths"]["bootstrap"])
    run.mkdir(boot)
    run.write_raw(boot / "bootstrap.record", raw)
    run.write(boot / "manifest.record", manifest)
    run.write(case.records / b.ACK, ack)
    run.context = context
    run.v2_ack = ack
    end = time.monotonic_ns() + 300 * S
    run.v2_factual_start = b.publish(run, "review", review, end)
    return run, data, objects, review, end, bundle


def test_exact_and_replay(production: SimpleNamespace) -> None:  # noqa: F811
    run, data, objects, review, end, bundle = prepare(production)
    s = run.s
    order = b.exact(
        run, data, production.kwargs["implementation_report"], end, issued=False
    )
    params = dict(
        pin=digest(order),
        job=JOB,
        source=s["source_sha"],
        selection=digest(s),
        review=digest(objects["integration_review"]),
        factual_sha=digest(review),
        issued=False,
    )
    assert b.worker_input(order, can(data), **params) == data
    assert b.reopen_chain(s, run.original, data, run.context, run.v2_ack) == digest(
        order
    )
    with pytest.raises(RuntimeError, match="V2_CHAIN"):
        b.reopen_chain(
            s, run.original, data, dict(run.context, slurm_job_id=JOB + 1), run.v2_ack
        )
    for field in (
        "job",
        "source",
        "selection",
        "pin",
        "review",
        "factual_sha",
        "issued",
    ):
        with pytest.raises((RuntimeError, ValueError)):
            b.worker_input(
                order,
                can(data),
                **dict(params, **{field: True if field == "issued" else "0" * 64}),
            )
    with pytest.raises(RuntimeError, match="UNISSUED"):
        a.validate_selection(s)
    with pytest.raises(RuntimeError):
        b.worker_input(order, can(dict(data, phases=[])), **params)
    (bundle / "integration_review.md").write_bytes(b"changed")
    with pytest.raises(RuntimeError, match="SUBSTITUTION"):
        b.exact(
            run, data, production.kwargs["implementation_report"], end, issued=False
        )


def projected(case: Any) -> dict[str, Any]:
    from test_stage12_ra_g1_native import post_inputs, source_rows, ROOT

    s = successor(coverage_upgrade(case.allocation))
    p = post_inputs()[1]["paths"]
    for key in s["paths"].keys() - p.keys():
        p[key] = str(Path(p["allocation_root"]) / Path(s["paths"][key]).name)
    s["paths"] = p
    # Compile inventory including the actual checked launcher, even in a fixture.
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_accounting as ac

    s["source_files"] = source_rows(
        ROOT, {r["path"] for r in s["source_files"]} | {n.V2_SHELL}
    )
    case.allocation["source_files"] = s["source_files"]
    upgraded = coverage_upgrade(case.allocation)
    s.update(
        accounting=upgraded["accounting"],
        accounting_inventory=upgraded["accounting_inventory"],
    )
    assert ac.validate_sources(s["source_files"])
    return s


def test_fictional_launch_through_delivery(production: SimpleNamespace) -> None:  # noqa: F811
    import json

    s = projected(production)
    root = production.private / "controller"
    root.mkdir(mode=0o700)
    owner = Control(time.monotonic_ns(), time.time_ns() + 60 * S, 60)
    start, end = b.terms(s)
    clock: dict[str, Any] = dict(
        valid=[start, end, 1000],
        uncertainty_ns=20,
        grant_nonce="a" * 64,
        gate_sha256="3" * 64,
    )
    t = start + S
    orig = delivery(s)
    i = orig["intent"]
    i.update(
        source_sha=s["source_sha"],
        entered=[t, t + 40],
        submitted=[t + S, t + S + 40],
        submit_stop_ns=t + 14 * S,
    )
    cmd = b.submit_command(s, i, clock)
    assert cmd["raw_sbatch_argv"][-1].endswith(n.V2_SHELL)
    assert (
        "--wait" not in cmd["raw_sbatch_argv"]
        and "--no-requeue" in cmd["raw_sbatch_argv"]
    )
    assert str(root) not in str(cmd)
    i["argv_sha256"] = b.sha(json.dumps(cmd["submit_argv"]).encode())
    orig["stream"]["stdout"] = (
        f"S12SUB3|BEGIN|{i['nonce']}|{i['submit_stop_ns']}|8400|5.2.1\n{JOB}\n"
    )
    orig["operation"].update(
        argv_sha256=i["argv_sha256"], returned_bytes=len(orig["stream"]["stdout"])
    )
    orig.update(valid=clock["valid"], finished=[t + 2 * S, t + 2 * S + 40])
    # Old projection remains renderable but cannot spend or publish.
    with pytest.raises(RuntimeError, match="UNISSUED"):
        b.precharge(owner, root, s, i, clock)
    assert not list(root.iterdir())
    b.verify_intent_fields(i, clock, cmd, s)
    owner.record(root / "intent", dict(intent=i, units=4))
    with pytest.raises(FileExistsError):
        owner.record(root / "intent", dict(intent=i, units=4))
    ack = b.retain(owner, root, s, **orig)
    with pytest.raises(RuntimeError, match="UNISSUED"):
        b.deliver(owner, root, s, ack["receipt"], clock, [t + 3 * S] * 2)
    record = b.delivery_record(
        owner, root, s, ack["receipt"], clock, [t + 3 * S, t + 3 * S + 40]
    )
    owner.record(root / b.ACK, record)
    expected = can(record)
    assert (
        expected == can(ack) and b"stdout" not in expected and b"stderr" not in expected
    )
    with pytest.raises(RuntimeError, match="V2_READBACK"):
        b.readback(owner, root, s, ack["receipt"], expected + b"x")
    with pytest.raises(RuntimeError, match="UNISSUED"):
        b.confirm(owner, root, s, ack["receipt"], expected)
    readback = b.readback(owner, root, s, ack["receipt"], expected)
    pin, raw = b.pin_path(s, readback["gate"]), can(readback)
    owner.record(root / "confirmed", readback)
    with pytest.raises(FileExistsError):
        owner.record(root / "confirmed", readback)
    # Rendering uses the prescribed layout. Map only these two exact file names
    # onto a private local fixture for replay. Never open the rendered paths.
    original = Originals(s)
    target = Path(s["paths"]["records"]) / b.ACK
    paths = {target: root / "received", pin: root / "separate-pin"}
    setattr(original, "original", lambda path, limit: a.read(paths[path], limit=limit))
    original.write_raw(paths[target], expected)
    with pytest.raises((RuntimeError, FileNotFoundError)):
        b.pinned_ack(original, ack["gate"])
    original.write_raw(paths[pin], raw)
    assert b.pinned_ack(original, ack["gate"]) == ack
    paths[target].write_bytes(can(dict(ack, job=JOB + 1)))
    with pytest.raises(RuntimeError, match="V2_PIN"):
        b.pinned_ack(original, ack["gate"])
    assert b.handoff_stop(i["entered"], clock) == t + 8400 * S - 20
    with pytest.raises(RuntimeError):
        b.check_ack(
            s,
            dict(ack, source="1" * 40),
            job=JOB,
            gate=i["gate_sha256"],
            now=[t + 3 * S] * 2,
            valid=clock["valid"],
        )
    with pytest.raises(FileExistsError):
        owner.record(root / b.ACK, record)


def test_native_shell_worker_boundary(production: SimpleNamespace) -> None:  # noqa: F811
    from test_stage12_ra_g1_native import ROOT
    from test_stage12_ra_g1_shell_records import function

    run, data, objects, review, end, _ = prepare(production)
    order = b.exact(
        run, data, production.kwargs["implementation_report"], end, issued=False
    )
    text = (ROOT / n.V2_SHELL).read_text()
    subprocess.run(["/bin/bash", "-n", str(ROOT / n.V2_SHELL)], check=True, env={})
    # Execute only the order join, never an allocation script or a site guard.
    body = (
        """set -eu
ra_capture() { local result; result=$(/usr/bin/shasum -a 256 "$3"); printf -v "$1" '%s' "$result"; }
"""
        + function(text, "ra_order")
        + """
ra_order || exit 74
printf '%s\n%s\n' "$STAGE12_RA_ORDER_SHA" "$STAGE12_RA_ORDER"
"""
    )
    env = dict(
        STAGE12_RA_ROOT=str(production.root),
        STAGE12_RA_INPUT_SHA=digest(data),
        STAGE12_RA_SHA=run.s["source_sha"],
        STAGE12_RA_SELECTION_SHA=digest(run.s),
        STAGE12_RA_REVIEW_SHA=digest(objects["integration_review"]),
        SLURM_JOB_ID=str(JOB),
    )

    def read(values: Any) -> Any:
        return subprocess.run(
            ["/bin/bash", "-c", body],
            env=values,
            capture_output=True,
            cwd=production.private,
        )

    result = read(env)
    assert result.returncode == 0, result.stderr
    assert result.stdout == digest(order).encode() + b"\n" + can(order)
    for k in env.keys() - {"STAGE12_RA_ROOT"}:
        assert read(dict(env, **{k: "123"})).returncode
    (production.root / "bootstrap_review.record").write_bytes(
        can(dict(review, job=JOB + 1))
    )
    assert read(env).returncode


@pytest.mark.parametrize("cut", [-1, 0, 1])
def test_cutoffs(monkeypatch: pytest.MonkeyPatch, cut: int) -> None:
    monkeypatch.setenv("STAGE12_RA_HANDOFF_STOP_NS", str(8400 * S))
    if cut < 0:
        b.worker_time(8400 * S + cut)
    else:
        with pytest.raises(RuntimeError):
            b.worker_time(8400 * S + cut)
    clock: dict[str, Any] = dict(uncertainty_ns=10, valid=VALID)
    at = VALID[1] - VALID[2] - 2820 * S - 10 + cut
    if cut < 0:
        b.bracket(at, clock, 2820)
    else:
        with pytest.raises(RuntimeError):
            b.bracket(at, clock, 2820)


def test_spool_v2(tmp_path: Path) -> None:
    import sys
    from test_stage12_native_spool import ROOT, package, PARSE

    base = tmp_path.resolve() / "immutable"
    rows = package(ROOT, base)
    n.check_layout(base, rows)
    shell = (base / n.V2_SHELL).read_text()
    assert "git pull" not in shell and "dirname" not in shell
    assert (
        "--no-requeue" in shell and "--mem=6G" in shell and "--time=02:20:00" in shell
    )
    roles = [line.split() for line in shell.splitlines() if line.startswith("ra_run ")]
    assert [int(r[1]) for r in roles] == [120, 720, 7200, 120]
    for r in roles:
        args = ["1" if "$" in x else x for x in r[3:] if "GATE_ARGS" not in x]
        subprocess.run(
            [sys.executable, "-IBS", "-c", PARSE, *args], cwd=base, env={}, check=True
        )


def test_post_join_and_no_activation(tmp_path: Path) -> None:
    from test_stage12_ra_g1_native import post_inputs

    plan, s, _ = post_inputs()
    s = successor(s)
    plan["originals"][0]["identity_sha256"] = plan["original_workload"][
        "selection_sha256"
    ] = digest(s)
    entry = (S, 10 * S)
    clock: dict[str, Any] = dict(uncertainty_ns=20, valid=VALID)
    cmd = b.export_command(s, plan, entry, clock)
    assert cmd["export_end"] == entry[1] + 1800 * S - 40
    assert "--mem=4G" in cmd["argv"][-1] and "--time=00:30:00" in cmd["argv"][-1]
    assert "--no-requeue" in cmd["argv"][-1] and "--wait" not in cmd["argv"][-1]
    with pytest.raises(RuntimeError, match="UNISSUED"):
        b.begin_export(None, s, plan, dict(root=tmp_path, clock=clock))
    assert not list(tmp_path.iterdir())
    plan["originals"][0]["identity_sha256"] = "1" * 64
    with pytest.raises(RuntimeError):
        b.export_command(s, plan, entry, clock)


def test_early_export_clocks_remain_independent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import stage12_ra_g1_direct_recovery as direct
    from test_stage12_direct_recovery import case, exported, recover

    root, plan = case(tmp_path)
    assert exported(root, plan)[0] == 0
    # A shorter role stop cannot become the shared transaction expiry.
    original = direct.Role.__init__

    def tighter(self: Any, *args: Any, **kw: Any) -> None:
        original(self, *args, **kw)
        self.budget.epoch_end = min(self.epoch_end, time.time_ns() + 25 * S)

    monkeypatch.setattr(direct.Role, "__init__", tighter)
    proof = recover(root, plan, monkeypatch)
    assert proof["window_end_epoch_ns"] == plan["window_end_epoch_ns"]
    assert proof["export"]["export_end_epoch_ns"] > proof["entry_epoch_ns"] + 25 * S
    reopened = direct.reopen_recovery(
        plan, proof, root / "local", root / "readback", offline=True, test_root=root
    )
    assert (
        reopened["complete_mirror_rehashed"]
        and not proof["workload_verification"]["complete"]
    )
    assert reopened["window_end_epoch_ns"] < proof["export"]["export_end_epoch_ns"]


@pytest.mark.parametrize("detached", [False, True])
def test_fictional_connected_observations(tmp_path: Path, detached: bool) -> None:
    import sys
    from datetime import datetime, timezone
    from test_stage12_ra_g1_nonwaiting_submit import JOB as child_id, UID, NONCE, wire
    from test_stage12_ra_g1_native import post_inputs, stream
    import json

    # The only executable is a small local pipe writer. No scheduler commands.
    plan, s, _ = post_inputs()
    root = tmp_path.resolve()
    root.chmod(0o700)
    now = (time.monotonic_ns(), time.time_ns())

    def stamp(offset: int, suffix: str="") -> Any:
        return datetime.fromtimestamp(now[1] // S + offset, timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S" + suffix
        )

    s = successor(
        dict(
            s,
            valid_from=stamp(-11000 if detached else -100, ".000000Z"),
            valid_until=stamp(20000, ".000000Z"),
        )
    )
    clock: dict[str, Any] = dict(
        uncertainty_ns=20,
        valid=[*b.terms(s), 10],
        grant_nonce=NONCE * 2,
        gate_sha256="3" * 64,
    )
    if detached:
        s.update(
            rep_admin_budget_adoption=n.queue_terms(),
            rep_admin_budget_adoption_sha256=digest(n.queue_terms()),
        )
        clock["queue_policy_sha256"] = digest(n.QUEUE)
    plan["window_end_epoch_ns"] = plan["selection_template"]["valid_until_epoch_ns"] = (
        clock["valid"][1]
    )
    plan["originals"][0]["identity_sha256"] = plan["original_workload"][
        "selection_sha256"
    ] = digest(s)
    delay = 10000 if detached else 0
    at = now[1] - (30 + delay) * S
    origin = (now[0] + (50 if detached else -30) * S, at)
    client = Control(now[0], now[1] + 20 * S, 20)
    payload = (
        wire()
        .replace(b"2026-11-12T07:52:19", stamp(-20).encode())
        .replace(b"2026-11-12T07:55:18", stamp(-5).encode())
    )
    child = (
        "import os,time;t=time.time_ns()//1000;ts=('%d.%06d'%divmod(t,1000000)).encode();os.write(1,"
        + repr(payload)
        + ".replace(b'1794470000.123456',ts))"
    )
    charges = []
    with b.query_window(client, now, "B"):
        facts = stage12_ra_g1_nonwaiting_submit.run_query(
            [sys.executable, "-IB", "-c", child],
            stage12_ra_g1_nonwaiting_submit.QueryParser(child_id, NONCE, UID),
            client,
            lambda key, value: client.record(root / key, value),
            "TERMINAL_QUERY_01",
            lambda key, units: charges.append((key, units)),
            bank=stage12_ra_g1_nonwaiting_submit.new_query_bank(normal_slots=16, cancellation_slots=0),
        )
    op = b.view(client, root / "TERMINAL_QUERY_01.record")
    row = [op, facts["query_persistence_return_mono_ns"], time.time_ns()]
    obs = dict(
        operations=[row],
        charges=charges,
        role="B",
        entry=now,
        closed=[time.monotonic_ns(), time.time_ns()],
        job=child_id,
        nonce=NONCE,
        uid=UID,
        earliest=at + S,
        joined_by=at + 2 * S,
        first=[at + (delay + 14) * S] * 2,
        last=[at + (delay + 23) * S] * 2,
    )
    ack = dict(
        schema=n.BOUNDED,
        scope=b.TERMS,
        job=child_id,
        selection=digest(s),
        source=s["source_sha"],
        nonce=NONCE,
        gate="3" * 64,
        intent="7" * 64,
        entered=[at] * 2,
        submitted=[at + S] * 2,
        finished=[at + 2 * S] * 2,
        valid=clock["valid"],
        receipt="1" * 64,
    )
    assert b.capture(s, ack, obs, clock)
    with pytest.raises(RuntimeError):
        b.capture(s, ack, dict(obs, job=JOB), clock)
    plan["nonce"] = NONCE
    for log in plan["export_logs"]:
        log["path"] = log["path"].replace("4" * 32, NONCE)
    command = b.export_command(s, plan, origin, clock)
    operation = delivery(s)["operation"]
    raw = f"S12SUB3|BEGIN|{NONCE}|{command['deadline']}|1800|5.2.1\\n{child_id}\\n".replace(
        "\\n", "\n"
    )
    operation.update(
        entry_mono_ns=origin[0] + S,
        complete_mono_ns=origin[0] + 2 * S,
        deadline_mono_ns=origin[0] + 15 * S,
        returned_bytes=len(raw),
        argv_sha256=b.sha(json.dumps(command["argv"]).encode()),
    )
    response = dict(
        operation=operation,
        stream=stream(raw),
        job=child_id,
        earliest=obs["earliest"],
        joined_by=obs["joined_by"],
    )
    export = dict(
        obs,
        entry=now if detached else origin,
        role="POST_RETURN" if detached else "POST_B",
    )
    ack = dict(ack, job=JOB)
    assert (
        b.export_terminal(ack, plan, export, response, clock, command, origin)["job_id"]
        == child_id
    )
    partial = dict(export, first=None, last=None)
    b.export_terminal(ack, plan, partial, response, clock, command, origin)
    exported = dict(
        export_job_id=child_id,
        entry_epoch_ns=at + (delay + 10) * S,
        completed_epoch_ns=at + (delay + 25) * S,
        export_end_epoch_ns=command["export_end"],
        workload_interval_ns=[at + (delay + 14) * S, at + (delay + 23) * S],
    )
    b.export_clocks(ack, partial, exported, clock)
    with pytest.raises(RuntimeError):
        b.export_clocks(
            ack, partial, dict(exported, workload_interval_ns=[at, at + 24 * S]), clock
        )
    if detached:
        changed = dict(partial, operations=[row, row], charges=charges * 2)
        with pytest.raises(RuntimeError):
            b.export_terminal(ack, plan, changed, response, clock, command, origin)
        with pytest.raises(RuntimeError):
            b.export_terminal(
                ack,
                plan,
                dict(partial, role="POST_B"),
                response,
                clock,
                command,
                origin,
            )
        with pytest.raises(RuntimeError):
            b.export_clocks(ack, partial, dict(exported, entry_epoch_ns=at + S), clock)
        return
    label = "TERMINAL_QUERY_01"
    client.record(root / ("POST_B." + label + ".record"), op)
    with pytest.raises((RuntimeError, FileNotFoundError)):
        b.check_queries(client, root, partial)
    client.record(
        root / ("POST_B." + label + ".spent"),
        dict(job=child_id, nonce=NONCE, entry=list(origin), label=label, units=4),
    )
    b.check_queries(client, root, partial)
    with pytest.raises(RuntimeError):
        b.check_queries(client, root, dict(partial, job=JOB))
    for changed in (
        dict(export, closed=[origin[0] + 1800 * S, now[1]]),
        dict(export, job=JOB),
        dict(export, operations=[]),
    ):
        with pytest.raises(RuntimeError):
            b.export_terminal(ack, plan, changed, response, clock, command, origin)
    with pytest.raises(RuntimeError):
        b.export_terminal(
            ack,
            plan,
            export,
            dict(response, stream=dict(response["stream"], joined=False)),
            clock,
            command,
            origin,
        )


@pytest.mark.parametrize("phase", ["transfer", "inspection"])
def test_failed_phase_spent_across_output_changes(tmp_path: Path, phase: str) -> None:
    from test_stage12_native_post_costs import role
    import stage12_ra_g1_direct_recovery as d

    r = role()
    root = tmp_path.resolve() / "controller"
    root.mkdir(mode=0o700)
    out = root.parent / "a"
    plan = dict(synthetic=True)
    digest1 = "a" * 64
    pin = d.phase_debit(r, root, phase, plan, digest1, out)
    assert r.budget.counts["creations"] == 2
    assert r.budget.counts["write_bytes"] == d.ledger_bytes()
    with pytest.raises(FileExistsError):
        d.phase_debit(role(), root, phase, plan, digest1, root.parent / "b")
    with pytest.raises((RuntimeError, FileNotFoundError)):
        d.verify_phase(r, root, phase, plan, digest1, out, b"fiction")
    d.seal_phase(r, root, phase, pin, b"fiction")
    d.verify_phase(r, root, phase, plan, digest1, out, b"fiction")
    with pytest.raises(RuntimeError, match="DIRECT_PROOF"):
        d.verify_phase(r, root, phase, plan, digest1, out, b"changed")


@pytest.mark.parametrize("damage", ["state", "admin", "late", "step", "clean"])
def test_return_requires_this_native_closure(tmp_path: Path, damage: str) -> None:
    c, p, s, orig = client(tmp_path)
    ack = b.retain(c, p, s, **orig)
    link: dict[str, Any] = dict(
        job=JOB,
        uid=1001,
        order="a" * 64,
        ack=digest(ack),
        first=[6 * S, 6 * S + 1],
        last=[10 * S, 10 * S + 1],
        origin_ns=S,
    )
    common = dict(
        source_sha=s["source_sha"],
        selection_sha256=digest(s),
        status="COMPLETE_REPRESENTATIVE_NO_SERVICE",
    )
    tail = dict(
        **common,
        handoff=link,
        input_sha256="b" * 64,
        completed_mono_ns=8 * S,
        deadline_mono_ns=9 * S,
        workload_complete=True,
        ap_coverage_complete=False,
        administrative_monitor_coverage_complete=True,
        administrative_terminal_records=[1, 2, 3],
        resource_terminal_records=[1, 2, 3, 4, 5],
    )
    state = dict(
        **common,
        deadline_mono_ns=8161 * S,
        exit_code=0,
        python_invocations=4,
        utility_invocations=25,
        B_service_authority=False,
        observed_mono_ns_lower=11 * S,
        version="stage12_ra_g1_supervisor_terminal_intent_v1",
    )
    if damage == "state":
        state["exit_code"] = 74
    if damage == "admin":
        tail["administrative_monitor_coverage_complete"] = False
    if damage == "late":
        link["last"][1] = ack["entered"][0] + 8400 * S
    ctl = dict(
        tail=c.record(p / "tail.record", tail),
        state=c.record(p / "supervisor_state.record", state),
        uid=1001,
        input="b" * 64,
    )
    account = dict(link, job=JOB + int(damage == "step"))
    if damage == "clean":
        closure = b.verify_closure(c, p, s, ack, ctl, account)
        trigger = b.return_scope(s, ack, closure)
        assert trigger["job"] == JOB and trigger["closure"] == closure
    else:
        with pytest.raises(RuntimeError, match="V2_CLOSURE"):
            b.verify_closure(c, p, s, ack, ctl, account)


@pytest.mark.parametrize("cut", [-1, 0, 1])
def test_query_cannot_spend_closure_time(cut: int) -> None:
    # Fictional nanoseconds let both clocks reach the spending edge separately.
    class Timer:
        end = 20 * S
        epoch_end = 19 * S
        wall = monotonic = 15 * S + cut

        def check(self) -> None:
            if self.monotonic >= self.end or self.wall >= self.epoch_end:
                raise RuntimeError("DEADLINE")

    for field in ("monotonic", "wall"):
        c = Timer()
        setattr(c, field, S)
        calls = []
        with pytest.raises(RuntimeError, match="DEADLINE"):
            with b.query_window(c, (0, 0), "B"):
                calls.append("debit")
                c.monotonic = 16 * S
                c.check()
                calls.append("dispatch")
        assert calls == (["debit"] if cut < 0 else [])
        assert (c.end, c.epoch_end) == (20 * S, 19 * S)
        c.check()
        with b.query_window(c, (0, 0), "POST_B"):
            assert c.epoch_end == 19 * S
