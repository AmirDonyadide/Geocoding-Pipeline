"""Local plan and recovery checks only. No site or scheduler emulation."""

from __future__ import annotations

import json
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from cluster.goethe_nhr import per_file_trial as trial
from safe_geocoding_pipeline.delivery_v01 import files
from safe_geocoding_pipeline.matching_v01.model import Invalid

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ROOT / "cluster/goethe_nhr"


def test_inactive_template_and_fixed_plan(tmp_path: Path) -> None:
    script = ASSETS / "per_file_trial.sbatch.in"
    subprocess.run(["bash", "-n", script], check=True)
    refused = subprocess.run(
        ["bash", str(script)], cwd=tmp_path, env={}, capture_output=True
    )
    assert refused.returncode == 78 and refused.stderr == b"INACTIVE_SYNTHETIC_TRIAL\n"
    command = [sys.executable, "-I", "-S", str(ASSETS / "per_file_trial.py")]
    plan = json.loads(subprocess.check_output([*command, "--check-plan"]))
    assert plan == {"active": False, "cases": trial.CASES}
    assert [plan["cases"][k]["rows"] for k in ("mixed", "diverse")] == [600, 10000]
    for args in ([], ["produce"], ["--check-plan", "--inputs", "invented"]):
        denied = subprocess.run(command + args, cwd=tmp_path, capture_output=True)
        assert denied.returncode != 0 and b"INACTIVE_SYNTHETIC_TRIAL" in denied.stderr
    assert not list(tmp_path.iterdir())


def test_mac_wrapper_refuses_missing_runtime(tmp_path: Path) -> None:
    result = subprocess.run(
        [
            "bash",
            str(ROOT / "scripts/per_file_offline.sh"),
            "demo",
            "--run-dir",
            str(tmp_path / "run"),
        ],
        env={"V01_ENV": str(tmp_path), "V01_GEO_ENV": str(tmp_path)},
        capture_output=True,
    )
    assert result.returncode == 78
    assert not (tmp_path / "run").exists()


def test_trial_recovery_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "mixed example"
    issued = trial.mixed_recovery(root, 16)
    counts = dict(
        rows=64,
        eligible=60,
        request_links=68,
        distinct_requests=15,
        shared_across_files=15,
        partitions=1,
        features=28,
        associations=120,
    )
    assert issued["events"]["reused"] == 3 and not issued["events"].get("dispatch")
    pin = trial.check_result(issued, counts)
    monkeypatch.setenv("PROJ_NETWORK", "OFF")
    monkeypatch.setattr(sys, "argv", ["files", "status", "--run-dir", str(root)])
    files.main()
    status = json.loads(capsys.readouterr().out)
    if sys.platform == "darwin":
        assert shlex.split(status["next"]) == [
            "bash",
            "scripts/per_file_offline.sh",
            "verify",
            "--sha256",
            "$pin",
            "--run-dir",
            str(root),
        ]
    else:
        assert "isolated launcher" in status["next"]
    verified = files.verify(root, pin)
    assert trial.check_result(verified, counts) == pin
    assert verified["totals"]["statuses"] == dict(ABSTAINED=56, NO_QUERY=4, EMPTY=4)
    assert verified["totals"]["suggestions"] == dict(
        NUMBERED_ADDRESS=12, STREET=24, WITHHELD=28
    )
    with pytest.raises(Invalid):
        files.verify(root, "0" * 64)
    with pytest.raises(RuntimeError, match="TRIAL_COUNTS"):
        trial.check_result(verified, trial.CASES["mixed"])
    with pytest.raises(RuntimeError, match="RECEIPT"):
        trial.check_result(dict(verified, verified=False), counts)
    verified["totals"]["counts"]["decision"] -= 1
    with pytest.raises(RuntimeError, match="TRIAL_RECONCILIATION"):
        trial.check_result(verified, counts)
