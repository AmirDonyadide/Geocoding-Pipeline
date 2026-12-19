"""Fresh test-only process bootstrap. No DEVELOPMENT port or live issuer."""

# ruff: noqa: E402 -- start the role clock and deny network before importing native modules.
from __future__ import annotations
from typing import Any
import time

entry = time.monotonic_ns()
import os
from pathlib import Path
import signal
import sys

role, zero, fault, invocation_ns, *argv = sys.argv[1:]
signal.alarm(120)
if fault == "hang_after_frame":
    os.write(1, b"{}")
    os.close(1)
    time.sleep(120)
root = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(root / name) for name in ("src", "tests")]


def audit(event: str, args: Any) -> None:
    if event == "os.posix_spawn" and role == "supervisor":
        assert args[0] == sys.executable and args[1][1:5] == ["-I", "-B", __file__, "worker"]
        return
    if event.startswith("socket.") or event in {
        "subprocess.Popen",
        "os.exec",
        "os.posix_spawn",
        "os.system",
    }:
        raise AssertionError(event)


def safe_failure(kind: type[BaseException], value: Any, trace: Any) -> None:
    # Only the synthetic diagnostic code crosses the child boundary.
    label = str(value)
    safe = (
        label
        if label.isupper() and label.replace("_", "").isalnum() and len(label) < 100
        else kind.__name__
    )
    print("fictional", role, safe, file=sys.stderr)


sys.excepthook = safe_failure
sys.addaudithook(audit)
import pytest
from safe_geocoding_pipeline.preprocessing.stages import s12b_integrated_plan
from test_stage12_public_sampling_integration import RealClock
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_evidence as evidence,
    s12_storage as io,
    s12b_verify_catalog as command,
)

clock = RealClock()
clock.zero = int(zero)
if role == "collector":
    facts = dict(version="FICTIONAL_PLAN_PROCESS_ROSTER_V1", parent=os.getppid(),
                 supervisor=int(argv[0]), collector=os.getpid(), uid=os.getuid(),
                 domain="0::/selected", starts=[11, 12, 13])
    os.write(1, b.canonical(facts))
    raise SystemExit(0)
if role == "supervisor" and not argv:
    frame = io.metadata(sys.stdin.buffer.read(4097))
    argv = frame["argv"]
args = command.arguments(argv)
cfg = command._configuration(args)
r = cfg["runtime"]
assert r["population_scope"] == b.SYNTHETIC
if s12b_integrated_plan.selected(cfg):
    facts = s12b_integrated_plan.process_context(cfg)
    if role == "binder":
        assert facts["parent"] == os.getppid() and facts["collector"] != os.getpid()
        from safe_geocoding_pipeline.preprocessing.stages import s12_b2_ra_g1_graph as graph, s12_b2_runtime
        records = evidence.Records(Path(r["records_root"]))
        trust = s12_b2_runtime.Authority(records, r["authority_sha256"], cfg, clock)
        trust.require("phase_"+args.phase, args.authorization_sha256,
                      dict(configuration_sha256=b.digest(cfg),population_scope=b.SYNTHETIC))
        pointer = r["resource_retention"]
        model = io.metadata(records.raw(pointer["model_sha256"]))
        graph.validate_model(model)
        s12b_integrated_plan.slot_evidence(model,1,cfg,records)
        root_dir = Path(r["output_parent"])/("ra_g1_acceptance_"+pointer["model_sha256"])
        head = io.metadata(io.read(root_dir/"000001.json",limit=65536))
        assert b.digest(head) == pointer["slot_binding_sha256"]
        assert head["configuration_scope_sha256"] == graph.configuration_scope(cfg)
        s12b_integrated_plan.namespace(cfg,empty=True)
        os.write(1,b.canonical(dict(binder=os.getpid(), config=b.digest(cfg), facts=b.digest(facts))))
        raise SystemExit(0)
    if role == "supervisor":
        assert (os.getpid(),os.getppid()) == (facts["supervisor"], facts["parent"])
        assert frame["binding"]["config"] == b.digest(cfg) and frame["binding"]["facts"] == b.digest(facts)
    else:
        assert os.getppid() == facts["supervisor"]
import stage12b_verify_fixture as fixture

ctx = {
    "clock": clock,
    "invocation_ns": int(invocation_ns),
    "process_args": lambda who: fixture.process_args(clock, who, fault),
}
if role == "supervisor":
    result = command._supervise(args, cfg, ctx, argv)
    if fault == "late_revoke":
        Path(r["local_preparation_current_path"]).unlink()
    if fault == "supervisor_signal":
        print("supervisor_signal", file=sys.stderr, flush=True)
        os.kill(os.getpid(), signal.SIGTERM)
    if fault == "lost_setup_binding":
        output = Path(cfg["resource_paths"]["resource_evidence_root"])
        (output.with_name(output.name + "_setup") / "binding.record").unlink()
    if fault == "lost_terminal":
        (Path(cfg["resource_paths"]["resource_evidence_root"]) / "phase_terminal.record").unlink()
    if fault == "changed_counter":
        (Path(cfg["resource_paths"]["resource_evidence_root"]) / "worker_counters.record").write_bytes(b"{}")
    if fault == "lost_finish":
        ledger = Path(r["output_parent"]) / ("ra_g1_acceptance_"+r["resource_retention"]["model_sha256"])
        max(ledger.glob("[0-9]*.json")).unlink()
    if fault == "lost_inventory":
        digest = io.metadata(args.output.read_bytes())["calibration_plan_sha256"]
        records = evidence.Records(Path(r["records_root"]))
        inv = records.get(digest,"calibration_plan")["tail_inventory_sha256"]
        (records.root / (inv+".json")).unlink()
    if fault == "changed_report":
        args.output.write_bytes(b.canonical({"different": True}))
else:
    assert role == "worker"
    from test_stage12_b2_ra_g1 import fictional_context

    records = evidence.Records(Path(r["records_root"]))
    authority_data = io.metadata(records.raw(r["authority_sha256"]))
    guarded = {item["evidence_sha256"] for item in authority_data["grants"]}
    selected = io.metadata(records.raw(r["phase_monitor_selection_sha256"]))
    authority = io.metadata(records.raw(r["local_preparation_authority_sha256"]))
    binding = io.metadata(records.raw(authority["resource_assurance_binding_sha256"]))
    facts = io.metadata(records.raw(binding["initial_environment_observation_sha256"]))
    ctx.update(fictional_context(pytest.MonkeyPatch(), clock, cfg, selected, facts, guarded))
    ctx.update(entry_ns=entry - clock.zero)
    validate = fixture.observe_worker(pytest.MonkeyPatch(), cfg, fault)
    try:
        result = command._worker(args, cfg, ctx)
    except Exception:
        print("catalogue hashes", len(validate.hashes), file=sys.stderr)
        raise
    if fault == "worker_signal":
        print("worker_signal", file=sys.stderr, flush=True)
        os.kill(os.getpid(), signal.SIGTERM)
    print("synthetic worker", validate(), file=sys.stderr)
raw = b.canonical(result)
assert len(raw) <= 4096 and os.write(1, raw) == len(raw)
