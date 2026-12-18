"""Fresh-process checks of the checkout-only command with invented originals."""

from __future__ import annotations

import hashlib
import runpy
from types import SimpleNamespace
import pytest
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_retrieval_contract as contract,
)

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/stage12_offline.py"


def command(
    root: Path, action: str, *args: str, failure: str = ""
) -> list[dict[str, Any]]:
    result = subprocess.run(
        [sys.executable, "-IB", str(SCRIPT), action, str(root), *args],
        cwd=root.parent,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    lines = [json.loads(line) for line in result.stdout.splitlines()]
    assert all(
        row["scope"] == "SYNTHETIC_TEST_ONLY" and "verified" not in row for row in lines
    )
    if failure:
        assert result.returncode and failure in result.stderr, result.stderr
        assert lines[-1]["stage"] == "INCOMPLETE"
    else:
        assert result.returncode == 0, result.stderr
    return lines


def test_cross_file_checkpoint_restart_and_refusals(tmp_path: Path) -> None:
    root = tmp_path.resolve() / "invented"
    initial = command(root, "run", "--rows", "6", "--stop-after", "1")
    pin = initial[-2]["checkpoint"]
    assert command(root, "status")[0]["unverified_checkpoint"] == pin
    checkpoint = json.loads((root / "points" / (pin + ".json")).read_bytes())
    assert checkpoint["binding"]["source_count"] == 6
    assert checkpoint["binding"]["semantic_count"] == 8
    assert checkpoint["binding"]["map_count"] == 28
    original = root / "data/b2/segment_0/work_ledger.json"
    before = original.read_bytes()
    assert len(json.loads(before)) == 8
    command(root, "verify", "--pin", pin, failure="OFFLINE_NOT_COMPLETE")
    command(
        root,
        "resume",
        "--pin",
        pin,
        "--stop-after",
        "1",
        failure="OFFLINE_STOP_ALREADY_REACHED",
    )
    assert not (root / "data/b2/segment_1").exists()
    # A closed-phase stop also refuses before it can create a publication.
    closed = contract.canonical(dict(checkpoint, stage="OBSERVATIONS_CLOSED"))
    digest = hashlib.sha256(closed).hexdigest()
    item = root / "points" / (digest + ".json")
    item.write_bytes(closed)
    item.chmod(0o600)
    command(
        root,
        "resume",
        "--pin",
        digest,
        "--stop-after",
        "0",
        failure="OFFLINE_STOP_ALREADY_REACHED",
    )
    assert not list(root.glob("publication-*"))
    # Even a correctly hashed checkpoint under a different runtime must fail.
    bad = contract.canonical(dict(checkpoint, code="a" * 64))
    changed = hashlib.sha256(bad).hexdigest()
    forged = root / "points" / (changed + ".json")
    forged.write_bytes(bad)
    forged.chmod(0o600)
    command(root, "resume", "--pin", changed, failure="OFFLINE_RUNTIME_CHANGED")
    resumed = command(root, "resume", "--pin", pin, "--stop-after", "2")
    assert original.read_bytes() == before
    assert resumed[-2]["calibration_completed"] == 2
    new_pin = resumed[-2]["checkpoint"]
    command(root, "resume", "--pin", pin, failure="OFFLINE_EVIDENCE_CHANGED")
    original.write_bytes(before[:-1])
    command(root, "resume", "--pin", new_pin, failure="OFFLINE_EVIDENCE_CHANGED")
    assert not (root / "data/b2/segment_2").exists()
    assert not list(root.glob("complete-*"))


def test_row_ceiling_precedes_run_creation(tmp_path: Path) -> None:
    root = tmp_path.resolve() / "oversized"
    command(root, "run", "--rows", "501", failure="OFFLINE_ROWS_3_TO_500")
    assert not root.exists()


@pytest.mark.parametrize("after_marker", [False, True])
def test_loss_at_completion_marker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    after_marker: bool,
) -> None:
    runner = runpy.run_path(str(SCRIPT))
    root = tmp_path.resolve()
    io = runner["io"]
    io.reserve(root / "data")
    io.reserve(root / "points")
    actual = io.write

    def interrupted(path: Path, raw: bytes) -> None:
        if path.name.startswith("complete-"):
            if after_marker:
                actual(path, raw)
            raise InterruptedError("marker boundary")
        actual(path, raw)

    monkeypatch.setattr(io, "write", interrupted)
    state = {
        "stage": "COMPLETE",
        "contents": runner["inventory"](root / "data"),
        "closures": [],
    }
    with pytest.raises(InterruptedError, match="marker boundary"):
        runner["checkpoint"](
            root, state, SimpleNamespace(counter=1, clock=SimpleNamespace(value=0))
        )
    line = json.loads(capsys.readouterr().out)
    assert line["stage"] == "PENDING_MARKER" and "verified" not in line
    pin = line["provisional_pin"]
    assert (
        hashlib.sha256((root / "points" / (pin + ".json")).read_bytes()).hexdigest()
        == pin
    )
    assert (root / ("complete-" + pin)).exists() == after_marker
