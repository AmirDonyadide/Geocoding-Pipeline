"""Inactive verify-catalog v1 executable. No issuer, transport or site override."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import signal
import select
import sys
import time
from types import SimpleNamespace

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable
    from . import s12_public_scheduler as scheduler

from .. import stage12_development_cli as cli
from . import s12_b2_contract as b
from . import s12_b2_ra_g1_local as local
from . import s12_b2_ra_g1_resources as ra
from . import s12_b2_runtime as runtime
from . import s12_ra_g1_assurance as assurance
from . import s12_ra_g1_execution as execution
from . import s12_ra_g1_monitor as monitor
from . import s12_storage as io
from . import s12b_verify_contract as contract
from . import s12b_native_plan as native_plan
from . import s12b_integrated_plan as integrated


def _wait(role: 'str', argv: 'list[str] | None', deadline: 'int', context: 'dict[str, Any]') -> 'tuple[Any, ...]':
    """Use one parent deadline through EOF and reap, including post-frame hangs."""
    executable = sys.executable
    assert argv is not None
    command = [
        executable,
        "-I",
        "-B",
        *context["process_args"](role),
        str(context["invocation_ns"]),
        *argv,
    ]
    supervisor = role == "supervisor"
    clock = context["clock"]

    def remaining() -> 'float':
        left = deadline - clock.now_ns()
        b.require(left > 0, "S12B_PROCESS_TIMEOUT")
        validated_result: 'float' = (left / 1e9)
        return validated_result

    remaining()
    release: int | None = None
    parked = context.get("parked") if supervisor else None
    if parked is not None:
        control, release = os.pipe()
    reader, writer = os.pipe()
    spawn_options: dict[str, Any] = {"setpgroup": 0} if supervisor else {}
    pid = None
    finished = reaped = False
    try:
        try:
            # One private process group for the supervisor and its worker.
            pid = os.posix_spawn(
                executable,
                command,
                {"PATH": os.defpath},
                file_actions=[(os.POSIX_SPAWN_DUP2, writer, 1)] + (
                    [(os.POSIX_SPAWN_DUP2, control, 0)] if parked is not None else []),
                **spawn_options,
            )
        finally:
            os.close(writer)
            if parked is not None:
                os.close(control)
        if parked is not None:
            assert release is not None
            payload = b.canonical(parked(pid, deadline))
            remaining()
            b.require(len(payload) <= 4096 and os.write(release, payload) == len(payload),
                      "S12B_PLAN_HANDOFF")
            os.close(release)
            release = None
        raw = bytearray()
        while True:
            b.require(bool(select.select([reader], [], [], remaining())[0]), "S12B_PROCESS_TIMEOUT")
            chunk = os.read(reader, 4097 - len(raw))
            if not chunk:
                break
            raw.extend(chunk)
            b.require(len(raw) <= 4096, "S12B_CHILD_INCOMPLETE")
        while True:
            actual, status = os.waitpid(pid, os.WNOHANG)
            if actual:
                reaped = True
                break
            time.sleep(min(0.005, remaining()))
        remaining()
        b.require(
            actual == pid and os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0 and bool(raw),
            "S12B_CHILD_INCOMPLETE",
        )
        result = io.metadata(bytes(raw))
        finished = True
        return actual, status, result
    finally:
        os.close(reader)
        if parked is not None and release is not None:
            os.close(release)
        if pid is not None and not finished:
            try:
                if supervisor:
                    os.killpg(pid, signal.SIGKILL)
                elif not reaped:
                    os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            if not reaped:
                os.waitpid(pid, 0)


def completion_path(config: 'dict[str, Any]') -> 'Path':
    r = config["runtime"]
    return ra.completion_root(r["output_parent"], r["resource_retention"]["model_sha256"])


def _worker(args: 'Any', config: 'dict[str, Any]', context: 'dict[str, Any]') -> 'dict[str, Any]':
    b.require(not native_plan.selected(config), "S12B_PLAN_SCOPE")
    return _run_worker(args, config, context["entry_ns"], context)


def registered_worker(argv: list[str], *, entry_ns: int) -> dict[str, Any]:
    """Parked child handoff. No synthetic injections or release selection by argv."""
    integrated.require_release()
    args = arguments(argv)
    cfg = _configuration(args, native=True)
    b.require(cfg["native_entry"]["invocation_ns"] <= entry_ns <= time.monotonic_ns(),
              "S12B_PROCESS_DEADLINE")
    integrated.namespace(cfg, empty=True)
    return _run_worker(args, cfg, entry_ns, None)


def _run_worker(args: Any, config: dict[str, Any], start: int, context: dict[str, Any] | None) -> dict[str, Any]:
    if native_plan.selected(config):
        integrated.require_release()
        b.require(context is None, "S12B_NATIVE_SCOPE")
    if integrated.selected(config):
        # Pin the same installed loader and execute exactly its checked bytes.
        raw = args.runtime_port.read_bytes()
        b.require(b.sha(raw).hex() == args.runtime_port_sha256, "S12B_PRELAUNCH_CHANGED")
        namespace: dict[str, Any] = {}
        exec(compile(raw, str(args.runtime_port), "exec"), namespace)
        b.require(namespace["create_port"] is runtime.create_port, "S12B_PLAN_LOADER")
    port = runtime.RuntimePort(config, _test=context, resource_role_entry_ns=start)
    setup = port.resource_monitor_counters()
    contract.phase_usage({}, setup, port.ra_selection["limits"]["stages"][0])
    result = cli.execute(
        args.phase,
        cli.Session(
            port,
            config,
            args.output,
            args.scratch,
            args.authorization_sha256,
        ),
    )
    port.ra_original_invocation.role.observe_identity()
    contract.check_temp(config)
    counters = port.resource_monitor_counters()
    b.require(
        port.ra_resource_finalized
        and port._closed
        and counters["root_attempts"] == counters["segment_attempts"] == 0
        and counters["monitor_observations_charged"]
        <= min(
            port.ra_selection["limits"]["monitor_rows"],
            port.resource_model["limits"]["monitor_rows"],
        )
        and counters["SQLITE"] == (7 if integrated.selected(config) else 3)
        and not counters["DUCKDB"],
        "S12B_WORKER_INCOMPLETE",
    )
    contract.phase_usage(setup, counters, port.ra_selection["limits"]["stages"][1])
    return dict(
        **({"finish":port.resource_ledger.head} if integrated.selected(config) else {}),
        counters=counters,
        monitor_creations=port.ra_monitor_creations,
        result=b.digest(result),
        pending=b.digest(port.ra_pending_record),
        original=port.ra_original_invocation.usage,
    )


class Tail:
    """One cumulative guarded suffix shared across both genuine waits."""

    ra_enabled = True

    def __init__(self, config: 'dict[str, Any]', clock: 'scheduler.Clock', worker: 'dict[str, Any]', acquired: 'int', *, spent: 'dict[str, int] | None'=None) -> None:
        self.config, self.clock = config, clock
        self.settings = r = config["runtime"]
        self.fixture = not native_plan.selected(config)
        if not self.fixture:
            integrated.require_release()
            integrated.configuration(config)
        self.scope = b.SYNTHETIC if self.fixture else b.DEVELOPMENT
        b.require(r["population_scope"] == self.scope, "B2_POPULATION_SCOPE")
        self.worker = worker
        assurance.shape(worker["counters"], dict.fromkeys(monitor.COUNTERS, "U"))
        b.require(
            worker["counters"]["root_attempts"] == worker["counters"]["segment_attempts"] == 0,
            "S12B_WORKER_INCOMPLETE",
        )
        self.root = Path(config["resource_paths"]["resource_evidence_root"])
        self.resource_binding = r["resource_retention"]
        self.completion = completion_path(config)
        self.spent: dict[str, int] = spent or dict(calls=0, size=0, writes=0, files=0, checks=0)
        self.records = runtime.RuntimeRecords(Path(r["records_root"]), self)
        self.selection = assurance.validate_selection(
            io.metadata(self.records.raw(r["phase_monitor_selection_sha256"]))
        )
        self.limits = self.selection["limits"]
        self.stage = self.limits["stages"][2]
        self.pending = self.read(self.completion / "000001.pending.json")
        ra.validate_pending(self.pending)
        b.require(b.digest(self.pending) == worker["pending"], "S12B_PENDING")
        ra.require_pending_configuration(self.pending, config, test_only=self.fixture)
        self.binding = io.metadata(self.records.raw(self.pending["binding_sha256"]))
        self.deadline = min(
            self.pending["phase_deadline_ns"], contract.deadline(acquired, self.stage)
        )
        self.check_deadline()
        self.charge_ra_original_read(0, 0)
        self.ra_binding = self.binding
        self.ra_initial_capacity = io.metadata(
            self.records.raw(r["phase_capacity_observation_sha256"])
        )
        self.authority = runtime.Authority(self.records, r["authority_sha256"], config, clock)

    def check_deadline(self) -> None:
        self.spent["checks"] += 1
        now = self.clock.utc()
        b.require(
            self.clock.now_ns() < self.deadline
            and now < self.settings["phase_until"]
            and self.binding["valid_from"] <= now < self.binding["valid_until"]
            and self.selection["valid_from"] <= now < self.selection["valid_until"]
            and self.spent["checks"] <= self.stage["check_calls"],
            "S12B_TERMINAL_DEADLINE",
        )

    check_resource_deadline = check_deadline

    def charge_ra_original_read(self, calls: 'int', size: 'int') -> None:
        self.spent["calls"] += b.uint(calls)
        self.spent["size"] += b.uint(size)
        if hasattr(self, "binding"):
            self.require_room(0, 0, 0)

    def require_room(self, calls: 'int', size: 'int', checks: 'int') -> None:
        for name, field, extra in (
            ("calls", "source_read_calls", calls),
            ("size", "source_read_bytes", size),
        ):
            key = "maximum_original_read_" + ("calls" if name == "calls" else "bytes")
            total = self.spent[name] + extra
            b.require(
                total <= self.stage[field]
                and self.worker["counters"][field] + total <= self.binding[key],
                "S12B_TERMINAL_READ_BUDGET",
            )
        b.require(
            self.spent["checks"] + checks <= self.stage["check_calls"], "S12B_TERMINAL_DEADLINE"
        )

    def charge(self, size: 'int', files: 'int') -> None:
        self.spent["writes"] += b.uint(size)
        self.spent["files"] += b.uint(files)
        counters = self.worker["counters"]
        b.require(
            self.spent["writes"] <= self.stage["logical_write_bytes"]
            and self.spent["files"] <= self.stage["creations"]
            and counters["monitor_write_bytes_charged"] + self.spent["writes"]
            <= self.limits["monitor_bytes"]
            and self.worker["monitor_creations"] + self.spent["files"]
            <= self.limits["monitor_creations"]
            and counters["application_write_reserved_bytes"] + self.spent["writes"]
            <= self.limits["logical_write_bytes"]
            and counters["application_creations_charged"] + self.spent["files"]
            <= self.limits["creations"],
            "S12B_TERMINAL_WRITE_BUDGET",
        )
        ra.current_capacity(self, next_write_bytes=size, next_creations=files)

    def read(self, path: 'Path') -> 'Any':
        self.charge_ra_original_read(1, 8193)
        return io.metadata(io.read(path, limit=8192))

    def retain(self, name: 'str', value: 'Any') -> 'Any':
        self.charge(8192, 1)
        path = self.root / (name + ".record")
        raw = b.canonical(value)
        b.require(len(raw) <= 8192, "S12B_RETURN_BOUND")
        io.write(path, raw)
        b.require(self.read(path) == value, "S12B_RETURN_CHANGED")
        return path

    def recheck(self, args: 'Any') -> None:
        self.check_deadline()
        self.charge_ra_original_read(
            2,
            sum(
                path.stat(follow_symlinks=False).st_size + 1
                for path in (args.configuration, args.runtime_port)
            ),
        )
        b.require(_configuration(args, native=not self.fixture) == self.config, "S12B_PRELAUNCH_CHANGED")
        contract.check_temp(self.config)
        self.authority.require(
            "phase_" + args.phase,
            args.authorization_sha256,
            {
                "configuration_sha256": b.digest(self.config),
                "population_scope": self.scope,
            },
        )
        digest = self.settings["local_preparation_authority_sha256"]
        authority = io.metadata(self.records.raw(digest))
        current = self.read(Path(self.settings["local_preparation_current_path"]))
        asset = local.ASSET if integrated.selected(self.config) else contract.asset()
        b.validate_type(current, asset["current_schema"])
        b.require(
            current["state"] == "CURRENT"
            and current["authority_sha256"] == digest
            and current["valid_from"]
            <= self.clock.utc()
            <= self.settings["phase_until"]
            < current["valid_until"]
            and authority["valid_from"]
            <= self.clock.utc()
            <= self.settings["phase_until"]
            < authority["valid_until"]
            and authority["configuration_scope_sha256"] == local.scope_hash(self.config),
            "S12B_CURRENT_CHANGED",
        )
        self.records.raw(current["evidence_sha256"])
        self.authority.require("local_preparation", digest, authority)
        self.authority.require("local_preparation_current", b.digest(current), current)
        self.charge_ra_original_read(1, 8193)
        raw = io.read(args.output, limit=8192)
        report = io.metadata(raw)
        b.require(
            b.sha(raw).hex() == self.worker["result"]
            and raw == b.canonical(report)
            and (report["aggregate"] if integrated.selected(self.config) else report)["scope"] == self.scope,
            "S12B_REPORT_CHANGED",
        )
        if integrated.selected(self.config):
            try:
                integrated.recheck_finish(self, report)
            except OSError:
                b.require(False, "S12B_PLAN_FINISH")
        opener = self.read(self.root / "opener_return.record")
        session = SimpleNamespace(port=self, output=args.output, configuration=self.config)
        b.require(not os.path.lexists(str(args.output) + ".identity.json"), "S12B_REPORT_CHANGED")
        self.charge_ra_original_read(2, 131072)
        b.require(
            ra.phase_source_inventory(args.phase, session, report)
            == opener["frozen_data_inventory_sha256"],
            "S12B_REPORT_CHANGED",
        )
        self.check_deadline()


def _supervise(args: 'Any', config: 'dict[str, Any]', context: 'dict[str, Any]', argv: 'list[str]') -> 'dict[str, Any]':
    clock = context["clock"]
    pid, status, worker = _wait(
        "worker",
        argv,
        context["invocation_ns"] + config["runtime"]["phase_duration_ms"] * 1_000_000,
        context,
    )
    return _close_worker(args, config, clock, pid, status, worker, clock.now_ns())


def _close_worker(
    args: Any, config: dict[str, Any], clock: scheduler.Clock, pid: int, status: int,
    worker: dict[str, Any], acquired: int,
) -> dict[str, Any]:
    """Common tail entered after a genuine, successful wait for the worker."""
    b.require(os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, "S12B_CHILD_INCOMPLETE")
    if native_plan.selected(config):
        integrated.require_release()
        b.require(pid == config["native_entry"]["worker_pid"], "S12B_NATIVE_WORKER")
    tail = Tail(config, clock, worker, acquired)
    tail.recheck(args)
    child = dict(pid=pid, wait_status=status, acquired_mono_ns=acquired)
    tail.retain("child_return", child)
    kwargs = dict(
        check=tail.check_deadline,
        clock_ns=clock.now_ns,
        charge=tail.charge,
        read_charge=tail.charge_ra_original_read,
        test_only=tail.fixture,
        current_counter_sha256=b.digest(worker["counters"]),
        genuine_wait_status=status,
        expected_child_pid=pid,
    )
    ra.verify_registered_tail(tail.pending, child, expected_configuration=config, **kwargs)
    ra.verify_setup_tail(tail.pending, child, **kwargs)
    tail.retain("worker_counters", worker["counters"])
    return dict(worker=worker, child=child, spent=tail.spent)


def _configuration(args: Any, *, native: bool = False) -> dict[str, Any]:
    if native:
        integrated.require_release()
        b.require(args.phase == integrated.PHASE, "S12B_NATIVE_SCOPE")
    for digest in (args.configuration_sha256, args.runtime_port_sha256, args.authorization_sha256):
        b.validate_type(digest, "D")
    config = runtime.object_at(args.configuration, args.configuration_sha256)
    b.require(native_plan.selected(config) == native, "S12B_PLAN_SCOPE")
    if args.phase == integrated.PHASE:
        integrated.configuration(config)
        loader = integrated.loader()
    else:
        contract.configuration(config)
        loader = Path(runtime.__file__).resolve()
    b.require(
        config["runtime"]["population_scope"] == (b.DEVELOPMENT if native else b.SYNTHETIC)
        and config["command_paths"]
        == {"output_path": str(args.output), "scratch_path": str(args.scratch)}
        and config["runtime_port_sha256"] == args.runtime_port_sha256
        and loader == args.runtime_port
        and args.runtime_port.stat(follow_symlinks=False).st_size <= b.MAX_METADATA
        and b.sha(args.runtime_port.read_bytes()).hex() == args.runtime_port_sha256,
        "S12B_PRELAUNCH_CHANGED",
    )
    validated_result: 'dict[str, Any]' = (config)
    return validated_result


def arguments(argv: 'list[str] | None') -> 'Any':
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("phase", choices=(contract.PHASE, integrated.PHASE))
    for name in ("configuration", "runtime-port", "output", "scratch"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("configuration", "runtime-port", "authorization"):
        parser.add_argument("--" + name + "-sha256", required=True)
    return parser.parse_args(argv)


def main(argv: 'list[str] | None'=None, *, _test: 'Any'=None) -> 'Any':
    """Installed entry refuses before input. Only the isolated synthetic harness supplies _test."""
    entry = _test["clock"].now_ns() if _test is not None else None
    args = arguments(argv)
    if _test is None:
        if args.phase == integrated.PHASE:
            integrated.require_release()
        contract.require_release()
    b.require(args.phase == contract.PHASE, "S12B_PLAN_PARK_REQUIRED")
    config = _configuration(args)
    contract.check_temp(config)
    root = Path(config["resource_paths"]["resource_evidence_root"])
    b.require(
        not any(
            os.path.lexists(path)
            for path in (root, root.with_name(root.name + "_setup"), completion_path(config))
        ),
        "S12B_ALREADY_ATTEMPTED",
    )
    clock = _test["clock"]
    deadline = entry + config["runtime"]["phase_duration_ms"] * 1_000_000
    pid, status, result = _wait("supervisor", argv, deadline, dict(_test, invocation_ns=entry))
    return _finish(args, config, clock, deadline, pid, status, result)


def rehearse_plan(*, clock: 'Any', process_args: 'Callable[..., Any]', bind: 'Callable[..., Any]') -> 'Any':
    """Inactive process exercise. Only synthetic controls can enter _configuration."""
    entry = clock.now_ns()
    seen = set()
    def fixture(role: 'str') -> 'Any':
        args = process_args(role)
        child = Path(__file__).resolve().parents[4] / "tests/stage12b_verify_process.py"
        b.require(role in ("collector", "binder", "supervisor") and role not in seen
                  and len(args) == 4 and args[:3] == [str(child), role, str(clock.zero)],
                  "S12B_PLAN_PROCESS_SCOPE")
        seen.add(role)
        return args
    context: 'Any' = dict(clock=clock, invocation_ns=entry, process_args=fixture)
    pinned: list[Any] = []

    def authorize(pid: 'int', deadline: 'int') -> 'dict[str, Any]':
        collector, _, facts = _wait("collector", [str(pid)], deadline, context)
        b.require(facts["collector"] == collector and facts["supervisor"] == pid
                  and facts["parent"] == os.getpid(), "S12B_PLAN_PARENT")
        argv = bind(facts)
        args = arguments(argv)
        cfg = _configuration(args)
        b.require(integrated.selected(cfg) and integrated.process_context(cfg) == facts,
                  "S12B_PLAN_HANDOFF")
        integrated.namespace(cfg, empty=True)
        for directory in (Path(cfg["resource_paths"]["resource_evidence_root"]), completion_path(cfg)):
            b.require(not os.path.lexists(directory), "S12B_ALREADY_ATTEMPTED")
        issuer, _, checked = _wait("binder", argv, deadline, context)
        b.require(issuer == checked["binder"] and issuer not in (pid, collector, os.getpid())
                  and checked["config"] == b.digest(cfg) and checked["facts"] == b.digest(facts),
                  "S12B_PLAN_HANDOFF")
        pinned.extend((args, cfg))
        return {"argv": argv, "binding": checked}

    # Synthetic prologue is bounded before any work by the fixed 120 s fixture.
    deadline = entry + 120_000_000_000
    pid, status, result = _wait("supervisor", [], deadline, dict(context, parked=authorize))
    args, config = pinned
    return _finish(args, config, clock, deadline, pid, status, result)


def _finish(args: 'Any', config: 'dict[str, Any]', clock: 'scheduler.Clock', deadline: 'int', pid: 'int', status: 'int', result: 'dict[str, Any]') -> 'dict[str, Any]':
    returned = clock.now_ns()
    if native_plan.selected(config):
        integrated.require_release()
        b.require(
            deadline == config["native_entry"]["invocation_ns"]
            + config["runtime"]["phase_duration_ms"] * 1_000_000,
            "S12B_PROCESS_DEADLINE",
        )
    child = result["child"]
    tail = Tail(config, clock, result["worker"], child["acquired_mono_ns"], spent=result["spent"])
    b.require(tail.pending["phase_deadline_ns"] == deadline, "S12B_PROCESS_DEADLINE")
    tail.recheck(args)
    child_path = tail.root / "child_return.record"
    phase = tail.root / "phase_terminal.record"
    terminal = tail.read(phase)
    b.require(
        child == tail.read(child_path)
        and pid != child["pid"]
        and b.digest(tail.read(tail.root / "worker_counters.record"))
        == terminal["root_counter_watermarks_sha256"]
        == b.digest(tail.worker["counters"]),
        "S12B_WORKER_CHANGED",
    )
    code = os.waitstatus_to_exitcode(status)
    receipt = tail.retain(
        "supervisor_return",
        dict(
            pid=pid,
            returncode=code,
            acquired_mono_ns=returned,
            phase_terminal_sha256=b.digest(terminal),
        ),
    )
    setup = Path(tail.pending["setup_evidence_root"])
    if integrated.selected(config):
        tail.charge_ra_original_read(1,b.MAX_METADATA+1)
    roster = integrated.process_context(config) if integrated.selected(config) else None
    setup_terminal = tail.read(setup / "phase_terminal.record")
    monitor.validate(setup_terminal, monitor.PHASE_TERMINAL)
    with ra.HistoryLease(4 * 2**20):
        ra.replay_resource_stream(
            setup,
            dict(tail.pending, binding_sha256=tail.pending["setup_binding_sha256"], phase_id=1),
            setup_terminal,
            child,
            tail.read(receipt),
            tail.selection,
            original_role=None,
            process_roster=roster,
            check=tail.check_deadline,
            charge_read=tail.charge_ra_original_read,
            test_only=tail.fixture,
        )

    def before_success(size: 'int', files: 'int') -> None:
        tail.recheck(args)
        administrative = tail.read(setup / "binding.record")
        assurance.shape(administrative, execution.ADMIN_BINDING_SCHEMA)
        b.require(
            b.digest(administrative) == tail.pending["setup_binding_sha256"]
            and administrative["role"] == "PROTECTED_SETUP"
            and administrative["phase_id"] == 1
            and administrative["process_pid"] == child["pid"]
            and (roster is None or (administrative["process_uid"] == roster["uid"]
                 and administrative["process_start_ticks"] == roster["starts"][0]))
            and administrative["scope"] == tail.selection["scope"]
            and administrative["selection_sha256"] == tail.pending["selection_sha256"]
            and administrative["supervisor_context_sha256"]
            == config["resource_execution"]["supervisor_context_sha256"]
            and tail.read(tail.root / "worker_counters.record") == tail.worker["counters"]
            and tail.read(child_path) == child
            and tail.read(setup / "phase_terminal.record") == setup_terminal
            and tail.read(phase) == terminal,
            "S12B_TERMINAL_CHANGED",
        )
        tail.charge(size, files)
        # No intervening operations before the exclusive success write. Allow
        # for the finalizer and independent parent to read back and check time.
        tail.require_room(2, 2 * 8193, 4)

    digest = ra.finalize_worker_pending(
        output_parent=Path(tail.settings["output_parent"]),
        pending_record=tail.pending,
        phase_terminal_path=phase,
        child_result_path=child_path,
        supervisor_return_path=receipt,
        actual_supervisor_returncode=code,
        expected_supervisor_pid=pid,
        check=tail.check_deadline,
        clock_ns=clock.now_ns,
        clock_utc=clock.utc,
        charge=before_success,
        read_charge=tail.charge_ra_original_read,
        test_only=tail.fixture,
        expected_configuration=config,
    )
    b.require(
        b.digest(tail.read(tail.completion / "000001.success.json")) == digest,
        "S12B_SUCCESS_CHANGED",
    )
    tail.check_deadline()
    return dict(
        success_sha256=digest,
        report_sha256=tail.worker["result"],
        usage=tail.worker["original"],
        counters=tail.worker["counters"],
        terminal=tail.spent,
    )


if __name__ == "__main__":
    try:
        main()
    except Exception:
        raise SystemExit("STAGE12B_VERIFY_CATALOG_REFUSED") from None
