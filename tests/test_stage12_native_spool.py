"""Source resolution only. No submitted script is executed."""

from __future__ import annotations
import stage12_ra_g1_allocation
import stage12_ra_g1_nonwaiting_submit
from pathlib import Path
from typing import Any
import subprocess
import sys
import pytest

from test_stage12_ra_g1_native import ROOT as ROOT, paths, package as package
import stage12_ra_g1_native as n


@pytest.mark.parametrize("role", ["B", "POST_B"])
def test_spool_command_resolution(tmp_path: Path, role: str) -> None:
    # Execute only extracted cd and command expansion in Bash. No site exports,
    # runtime, clocks, Git or scheduler clients. Parse only the argparse block.
    root = tmp_path.resolve()
    base = root / "immutable"
    rows = package(ROOT, base)
    n.check_layout(base, rows)
    cwd = root / "unrelated"
    spool = root / "spool"
    cwd.mkdir()
    spool.mkdir()
    path = spool / "slurm_script"
    path.write_bytes((base / (n.B_SHELL if role == "B" else n.POST_SHELL)).read_bytes())
    subprocess.run(["/bin/bash", "-n", str(path)], check=True, cwd=cwd, env={})
    text = path.read_text()
    assert "dirname" not in text and "$0" not in text and "git pull" not in text
    assert "--no-requeue" in text and "--cpus-per-task=2" in text
    assert "--partition=general1" in text and "--account=footprint" in text
    assert "--nodes=1" in text and "--ntasks=1" in text
    lines = text.splitlines()
    (cd,) = [line for line in lines if line.startswith("cd -- ")]
    if role == "B":
        assert "--time=02:20:00" in text and "--mem=6G" in text
        commands = [line for line in lines if line.startswith("ra_run ")]
        assert [line.split()[1:3] for line in commands] == [
            ["120", "COLLECTOR"],
            ["720", "BINDER"],
            ["7200", "PHASE_RUNNER"],
            ["120", "TERMINAL_VERIFIER"],
        ]
        stub = 'ra_run() { shift 2; dump "$@"; }'
        prefix = "STAGE12_RA_"
    else:
        assert "--time=00:30:00" in text and "--mem=4G" in text
        commands = [text[text.index('exec "$STAGE12_DR_PYTHON"') :].replace("exec ", "dump ", 1)]
        stub = ""
        prefix = "STAGE12_DR_"
    import re

    env = {name: "1" for name in re.findall("STAGE12_[A-Z_]+", text)}
    env[prefix + "SOURCE"] = str(base)
    stub += '\ndump() { printf "%s|" "$PWD" "$@"; printf "\\n"; }\n'
    program = (
        "set -eu\nSTAGE12_RA_GATE_ARGS=(--environment-gate-sha256 1)\n"
        + cd
        + "\n"
        + stub
        + "\n".join(commands)
    )
    proc = subprocess.run(
        ["/bin/bash", "-c", program], cwd=cwd, env=env, capture_output=True, check=True
    )
    output = proc.stdout.decode().splitlines()
    assert len(output) == len(commands)
    for line in output:
        wd, *args = line.rstrip("|").split("|")
        assert wd == str(base)
        if role == "POST_B":
            assert args[:2] == ["1", "-B"]
            args = args[2:]
        script = args[0]
        assert script in paths(base) and script.startswith("scripts/stage12_ra_g1_")
        result = subprocess.run(
            [sys.executable, "-IBS", "-c", PARSE, *args], cwd=wd, env={}, capture_output=True
        )
        assert result.returncode == 0, result.stderr.decode()
        print("SPOOL", role, script, " ".join(args[1:]))
    assert list(spool.iterdir()) == [path] and not list(cwd.iterdir())


# No entry function executed. The startup wrappers convert even --help's
# SystemExit into a failure, so use only the parser declarations.
PARSE = """
import argparse, ast, importlib, sys, sysconfig
from pathlib import Path
# Only installed distributions. No editable checkouts, .pth or site startup.
sys.path.append(sysconfig.get_path("purelib"))
src=Path.cwd()
sys.path[:0]=[str(src/"scripts"),str(src/"src")]
argv=sys.argv[2:]
script=Path(sys.argv[1])
mod=importlib.import_module(script.stem)
for name in ("stage12_ra_g1_native_post","stage12_ra_g1_native","stage12_prepare_ra_g1",
             "stage12_ra_g1_environment_launch","stage12_scale120_diagnostic"):
    importlib.import_module(name)
for name,m in list(sys.modules.items()):
    if name.startswith(("stage12_", "safe_geocoding_pipeline")) and getattr(m,"__file__",None):
        assert Path(m.__file__).resolve().is_relative_to(src),name
sys.argv=sys.argv[1:]
body=next(x for x in ast.parse(script.read_text()).body if isinstance(x,ast.FunctionDef) and x.name=="main").body
lines=[x for x in body if ast.unparse(x).startswith(("parser = argparse.ArgumentParser(","parser.add_argument(","args = parser.parse_args("))]
assert ast.unparse(lines[-1]).startswith("args = parser.parse_args(")
exec(compile(ast.Module(lines,type_ignores=[]),str(script),"exec"))
assert not getattr(args,"offline_invented",False)
"""


def test_native_record_parser_and_no_restart(tmp_path: Path) -> None:
    """Use a tiny local pipe child and production record codec only."""
    from copy import deepcopy
    import time
    from test_stage12_ra_g1_nonwaiting_submit import JOB, UID, NONCE, wire
    import stage12_ra_g1_native_post as post
    import stage12_ra_g1_terminal_parent as parent

    root = tmp_path.resolve()
    root.chmod(0o700)
    original = (time.monotonic_ns(), time.time_ns())
    owner = parent.Control(original[0], original[1] + 20 * n.S, 20)
    bank = stage12_ra_g1_nonwaiting_submit.new_query_bank(normal_slots=16, cancellation_slots=0)
    charges = []

    def record(label: str, value: Any) -> Any:
        return owner.record(root / label, value)

    def charge(label: str, units: Any) -> None:
        charges.append((label, units))

    # The local child stamps its own frame. Keep the fixture's old rows
    # separately to exercise rejection of a correctly parsed stale original.
    from datetime import datetime, timezone

    def stamp(offset: int) -> bytes:
        return (
            datetime.fromtimestamp(original[1] // n.S - offset, timezone.utc)
            .strftime("%Y-%m-%dT%H:%M:%S")
            .encode()
        )

    payload = (
        wire().replace(b"2026-11-12T07:52:19", stamp(20)).replace(b"2026-11-12T07:55:18", stamp(5))
    )
    child = (
        "import os,time;t=time.time_ns()//1000;ts=('%d.%06d'%divmod(t,1000000)).encode();"
        "os.write(1," + repr(payload) + ".replace(b'1794470000.123456',ts))"
    )
    facts = stage12_ra_g1_nonwaiting_submit.run_query(
        [sys.executable, "-IB", "-c", child],
        stage12_ra_g1_nonwaiting_submit.QueryParser(JOB, NONCE, UID),
        owner,
        record,
        "TERMINAL_QUERY_01",
        charge,
        bank=bank,
    )
    wall = time.time_ns()
    path = root / "TERMINAL_QUERY_01.record"
    row = stage12_ra_g1_allocation.parse(stage12_ra_g1_allocation.read(path))
    closed = (time.monotonic_ns(), time.time_ns())
    assert charges == [("TERMINAL_QUERY_01", 4)] and bank["used"] == 1 and owner.creations == 2
    inputs = dict(job=JOB, nonce=NONCE, uid=UID, entry=original, closed=closed, charges=charges)
    item = (row, facts["query_persistence_return_mono_ns"], wall)
    # No association with an actual selection, receipt, trigger or job.
    inputs.update(
        earliest=original[1] - 25 * n.S,
        joined_by=original[1] - 24 * n.S,
        first=[original[1] - 15 * n.S] * 2,
        last=[original[1] - 10 * n.S] * 2,
    )
    for b in (JOB, JOB + 1):
        inputs["role"] = "B" if b == JOB else "POST_B"
        if b != JOB:
            inputs["entry"] = (original[0] - 30 * n.S, original[1] - 30 * n.S)
        post.check_observations([item], b_job=b, **inputs)
        for key, val in (
            ("joined", False),
            ("actual_client_exit", 1),
            ("stderr_eof", False),
            ("cleanup_uncertain", True),
            ("stdout_truncated", True),
            ("stdout_b64", "QkFE"),
            ("local_pid", None),
            ("read_calls", 0),
            ("cleanup_deadline_mono_ns", row["deadline_mono_ns"]),
        ):
            with pytest.raises(RuntimeError):
                post.check_observations([(dict(row, **{key: val}), *item[1:])], b_job=b, **inputs)
        for key, val in (("job", JOB + 5), ("entry", closed), ("closed", (0, 0)), ("charges", [])):
            with pytest.raises(RuntimeError):
                post.check_observations([item], b_job=b, **dict(inputs, **{key: val}))
    import base64

    parser = stage12_ra_g1_nonwaiting_submit.QueryParser(JOB, NONCE, UID)
    parser.feed(wire())
    changed = deepcopy(row)
    changed["stdout_b64"] = base64.b64encode(wire()).decode()
    changed["stdout_bytes"] = len(wire())
    old = parser.finish(0)
    old["observed_epoch_ns"] = row["facts"]["observed_epoch_ns"]
    changed["facts"].update(old)
    with pytest.raises(RuntimeError, match="QUERY_CLOCK"):
        post.check_observations([(changed, *item[1:])], b_job=JOB + 1, **inputs)
    early = deepcopy(row)
    early["facts"]["query_completed_mono_ns"] = early["entered_mono_ns"]
    with pytest.raises(RuntimeError, match="QUERY_CLOCK"):
        post.check_observations([(early, *item[1:])], b_job=JOB + 1, **inputs)
    with pytest.raises(RuntimeError, match="NATIVE_JOB"):
        post.check_observations([item], b_job=JOB, **inputs)
    with pytest.raises(RuntimeError, match="PERSISTENCE"):
        post.check_observations(
            [item], b_job=JOB + 1, **dict(inputs, joined_by=row["entered_epoch_ns"] + 1)
        )
    later = deepcopy(item)
    with pytest.raises(RuntimeError, match="FIRST_TERMINAL"):
        post.check_observations([item, later], b_job=JOB + 1, **dict(inputs, charges=charges * 2))
    # Prefix replay on copies only. No second process or scheduled wait.
    pending = deepcopy(row)
    prefix = base64.b64decode(row["stdout_b64"]).splitlines(keepends=True)[0]
    parser = stage12_ra_g1_nonwaiting_submit.QueryParser(JOB, NONCE, UID)
    parser.feed(prefix)
    partial = parser.finish(0)
    partial["observed_epoch_ns"] = row["facts"]["observed_epoch_ns"]
    pending["facts"].update(partial)
    pending.update(stdout_b64=base64.b64encode(prefix).decode(), stdout_bytes=len(prefix))
    with pytest.raises(RuntimeError):
        post.check_observations([(pending, *item[1:])], b_job=JOB + 1, **inputs)
    compressed = deepcopy(row)
    for obj in (compressed, compressed["reservation"], compressed["facts"]):
        for key in obj:
            if key.endswith("_mono_ns"):
                obj[key] += 120 * n.S
    compressed["reservation"]["ordinal"] = 2
    compressed["operation"] = "TERMINAL_QUERY_02"
    # Same UTC cell despite 120 seconds of apparent monotonic spacing.
    shifted = dict(
        inputs,
        closed=(closed[0] + 120 * n.S, closed[1]),
        charges=[*charges, ("TERMINAL_QUERY_02", 4)],
    )
    with pytest.raises(RuntimeError):
        post.check_observations(
            [(pending, *item[1:]), (compressed, item[1] + 120 * n.S, wall)],
            b_job=JOB + 1,
            **shifted,
        )
    before = path.read_bytes()
    with pytest.raises(Exception):
        record(path.name, row)
    assert path.read_bytes() == before


# The old pre-environment test pins the earlier supervisor. Preserve it and
# independently check the later version, including the original sync assertions.
from test_stage12_ra_g1_shell_records import produced  # noqa: F401,E402


def test_environment_gate_shell_and_receipts(produced: Any) -> None:  # noqa: F811
    import hashlib
    from pathlib import Path

    root, _ = produced
    raw = (ROOT / n.B_SHELL).read_bytes()
    assert (
        hashlib.sha256(raw).hexdigest()
        == "6a6d8c139e23abcc890d0e56c05bf00a3b00d3b0360991b9ae083363767736a9"
    )
    receipts = (root / "sync.receipts").read_text().splitlines()
    assert len(set(receipts)) == len(receipts) == 9
    assert all(Path(path).is_file() for path in receipts)
