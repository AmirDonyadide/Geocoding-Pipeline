"""Fresh test-only process bootstrap. No DEVELOPMENT port or live issuer."""

# ruff: noqa: E402 -- start the role clock and deny network before importing native modules.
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


def audit(event, args):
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


def safe_failure(kind, value, trace):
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
from test_stage12_public_sampling_integration import RealClock
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_evidence as evidence,
    s12_storage as io,
    s12b_verify_catalog as command,
)

clock = RealClock()
clock.zero = int(zero)
args = command.arguments(argv)
cfg = command._configuration(args)
r = cfg["runtime"]
assert r["population_scope"] == b.SYNTHETIC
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
    if fault == "changed_report":
        args.output.write_bytes(b.canonical({"different": True}))
else:
    assert role == "worker"
    from test_stage12_b2_ra_g1 import fictional_context

    records = evidence.Records(Path(r["records_root"]))
    trust = io.metadata(records.raw(r["authority_sha256"]))
    guarded = {item["evidence_sha256"] for item in trust["grants"]}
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
