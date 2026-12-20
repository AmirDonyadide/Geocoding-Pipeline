"""Bounded regression checks for the fixed operator rehearsal."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import pytest

import operator_rehearsal as rehearsal
import stage12b_operate
from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.matching_v01.model import Invalid


def test_inactive_plans_only(monkeypatch: pytest.MonkeyPatch) -> None:
    assert rehearsal.layouts("a" * 40) == dict(
        UNSELECTED=334, REUSE_C=338, DIRECT_N=608
    )
    prepare = stage12b_operate.prepare

    def unexpected_command(plan: dict[str, Any]) -> dict[str, Any]:
        result = prepare(plan)
        result["steps"][0]["argv"] = ["unexpected"]
        return result

    monkeypatch.setattr(stage12b_operate, "prepare", unexpected_command)
    with pytest.raises(Invalid, match="ACTIVE_COMMAND"):
        rehearsal.layouts("a" * 40)


def test_code_drift_rejected_before_publication(tmp_path: Path) -> None:
    programs = rehearsal.program_hashes()
    assert len(programs) == 5
    programs["scripts/operational_reconciliation.py"] = "0" * 64
    with pytest.raises(Invalid, match="REHEARSAL_CODE_CHANGED"):
        rehearsal.worker(tmp_path, "mixed", "interrupt", {}, programs)
    assert not list(tmp_path.iterdir())


def test_interrupted_publication_and_reopen(tmp_path: Path) -> None:
    root = tmp_path / "run"
    first = rehearsal.exercise(root, "mixed", "interrupt", {})
    assert first["events"]["file"] == 3
    assert not (root / "_COMMITTED").exists()
    with pytest.raises(DeliveryError, match="HASH_MISMATCH"):
        rehearsal.exercise(root, "mixed", "resume", dict(first, ledger_sha256="a" * 64))
    published = rehearsal.exercise(root, "mixed", "resume", first)
    assert published["events"].get("dispatch", 0) == 0
    verified = rehearsal.exercise(root, "mixed", "verify", published)
    assert verified["manifest_sha256"] == published["manifest_sha256"]
    assert verified["counts"]["associations"] == 1192
    assert verified["counts"]["repeated_file_copies"] == 1


def test_fresh_process_refuses_uncertain_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "temporary").mkdir(mode=0o700)
    monkeypatch.setenv("TMPDIR", str(tmp_path / "temporary"))
    programs = rehearsal.program_hashes()
    first = rehearsal.measure(tmp_path, "uncertain", "interrupt", {}, programs)
    last = rehearsal.measure(tmp_path, "uncertain", "refuse", first, programs)
    assert first["events"]["dispatch"] == 129
    assert last["status"] == "INCOMPLETE" and last["redispatches"] == 0
    assert last["ledger_sha256"] == first["ledger_sha256"]
    assert not (tmp_path / "run/_COMMITTED").exists()
    assert last["wall_ms"] > 0 and last["peak_rss_bytes"] > 0
    assert last["sampled_peak_bytes"] >= last["retained_bytes"] > 0
    assert (
        last["receipt_sha256"]
        == hashlib.sha256((tmp_path / "refuse.json").read_bytes()).hexdigest()
    )
