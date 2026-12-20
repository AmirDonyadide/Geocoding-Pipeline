"""Check the offline delivery rehearsal independently of its summary generator."""

from __future__ import annotations

from dataclasses import replace
from contextlib import closing
import json
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys
from typing import Any

import pytest

import production_delivery_rehearsal as demo


def test_recover_before_and_after_equal_copies_empty_and_last_file() -> None:
    pins = set()
    for boundary in (0, 1, 2, 3, 4, 705, 1410):
        run = demo.restart_drill(stop_after=boundary)
        assert run["verified_prefix_files"] == boundary
        assert run["resumed_files"] == 1411 - boundary
        assert run["reopened_files"] == 1411
        pins.add(run["summary_sha256"])
    assert len(pins) == 1


def test_resume_rejects_missing_extra_and_swapped_receipts() -> None:
    files = demo.receipts()
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute(
            "create table files(ordinal integer primary key,payload blob not null)"
        )
        db.execute("insert into files values(1,?)", (demo._encoded(files[0]),))
        with pytest.raises(ValueError, match="TRUNCATED"):
            demo._check_prefix(db, files, 2)
        with pytest.raises(ValueError, match="MISMATCH"):
            demo._check_prefix(db, files, 0)
        # A copy with identical file contents still has a different identity.
        db.execute("insert into files values(2,?)", (demo._encoded(files[0]),))
        with pytest.raises(ValueError, match="MISMATCH"):
            demo._check_prefix(db, files, 2)


def test_stage02_launcher_matches_actual_parser_without_running_shell() -> None:
    from safe_geocoding_pipeline.preprocessing.stage02_cli import build_parser

    script = Path("cluster/goethe_nhr/stage02_harmonization.sbatch")
    subprocess.run(["/bin/bash", "-n", str(script)], check=True, env={})
    text = script.read_text()
    invocation = "python -m safe_geocoding_pipeline.preprocessing.stage02_cli "
    assert text.count(invocation) == 1
    before, _, after = text.partition(invocation)
    for required in (
        "set -euo pipefail",
        "umask 077",
        "SLURM_JOB_ID:?",
        "STAGE02_GIT_COMMIT:?",
        "STAGE02_INTEGRATION_ROOT:?",
        "STAGE02_INPUT_ROOT:?",
        "STAGE02_INPUT_BINDING:?",
        "STAGE02_INPUT_BINDING_SHA256:?",
        "STAGE02_OUTPUT_DIRECTORY:?",
        "SAFE_EXECUTION_SITE=goethe-nhr",
        "STAGE02_GIT_COMMIT_MISMATCH",
        "STAGE02_WORKTREE_NOT_CLEAN",
        "STAGE02_WORKTREE_NOT_DETACHED",
    ):
        assert required in before
    # Parse the literal variable names without sourcing a launcher or populating
    # the cluster guard. Changes to required flags or swapped wiring must fail.
    command = after.replace("\\\n", "").splitlines()[0]
    parsed = build_parser().parse_args(shlex.split(command))
    assert parsed.input_root == Path("${INPUT_ROOT}")
    assert parsed.input_binding == Path("${INPUT_BINDING}")
    assert parsed.expected_input_binding_sha256 == "${STAGE02_INPUT_BINDING_SHA256}"
    assert parsed.output_directory == Path("${OUTPUT_DIRECTORY}")
    assert parsed.adopting_git_commit == "${STAGE02_GIT_COMMIT}"
    assert parsed.batch_rows == 4096


def test_repartitioning_preserves_both_copies_and_empty_file() -> None:
    inventory = demo.inventory()
    assert len(inventory) == 1_411
    assert sum(size for _, size in inventory) == 141_048_582
    assert inventory[0] == inventory[1] and inventory[3][1] == 0
    # Deliberately use one part per nonempty file, independent of demo widths.
    result = demo.coverage(
        demo.Receipt(i, tag, (demo.Part(1, n, n),) if n else ())
        for i, (tag, n) in enumerate(inventory, 1)
    )
    assert result == "COVERAGE_ONLY"


def test_file_identity_and_order_are_required_even_for_equal_content() -> None:
    a, b, single, empty, *tail = demo.receipts()
    for prefix in ((a, a), (b, a), (a, replace(b, content_tag=42))):
        assert demo.coverage((*prefix, single, empty, *tail)) == "FILE_BINDING"
    assert demo.coverage((a, b, single, *tail)) == "FILE_BINDING"
    assert demo.coverage((a, b, single, empty, *tail, a)) == "EXTRA_FILE"
    assert demo.coverage((a, b, single, empty, *tail[:-1])) == "MISSING_FILE"


@pytest.mark.parametrize(
    ("parts", "reason"),
    [
        (
            (demo.Part(1, 49_999, 49_999), demo.Part(50_001, 100_000, 50_000)),
            "RANGE_GAP_OR_OVERLAP",
        ),
        (
            (demo.Part(1, 50_000, 50_000), demo.Part(50_000, 99_999, 50_000)),
            "RANGE_GAP_OR_OVERLAP",
        ),
        ((demo.Part(1, 100_001, 100_001),), "RANGE_GAP_OR_OVERLAP"),
        ((demo.Part(1, 0, 0),), "RANGE_GAP_OR_OVERLAP"),
        ((demo.Part(1, 99_999, 99_999),), "INCOMPLETE_FILE"),
        (
            (demo.Part(1, 50_000, 49_999), demo.Part(50_001, 100_000, 50_001)),
            "DECISION_COUNT",
        ),
        ((demo.Part(True, 100_000, 100_000),), "INVALID_COUNT"),
    ],
)
def test_broken_ranges(parts: tuple[demo.Part, ...], reason: str) -> None:
    assert demo.coverage([demo.Receipt(1, 1, parts)]) == reason


# Six of nine requests sent, one retry and two controls in the attempt ledger.
WINDOW = demo.Checkpoint(
    planned=9,
    with_candidates=5,
    empty=1,
    failed=0,
    uncertain=0,
    pending=3,
    retries=1,
    controls=2,
    spent=9,
    cap=14,
    reserved_extras=2,
)


def test_one_global_attempt_budget_and_remaining_reserve() -> None:
    assert demo.monitor(WINDOW) == {
        "disposition": "PENDING",
        "reasons": [],
        "attempt_margin": 0,
    }
    assert demo.monitor(replace(WINDOW, cap=13)) == {
        "disposition": "HOLD",
        "reasons": ["INSUFFICIENT_ATTEMPT_BUDGET"],
        "attempt_margin": -1,
    }
    complete = replace(WINDOW, with_candidates=8, pending=0, spent=12)
    assert demo.monitor(complete)["disposition"] == "COUNTS_ONLY"


@pytest.mark.parametrize(
    ("checkpoint", "reasons"),
    [
        (replace(WINDOW, planned=10), ["REQUEST_TOTAL"]),
        (replace(WINDOW, retries=0), ["ATTEMPT_TOTAL"]),
        (replace(WINDOW, controls=0), ["ATTEMPT_TOTAL"]),
        (replace(WINDOW, spent=8), ["ATTEMPT_TOTAL"]),
        (
            replace(WINDOW, with_candidates=0, empty=0, pending=9, spent=3),
            ["ATTEMPT_TOTAL"],
        ),
        (
            replace(WINDOW, with_candidates=3, failed=1, uncertain=1),
            ["RECONCILE_WITHOUT_REDISPATCH", "DIAGNOSE_FAILURE"],
        ),
    ],
)
def test_unresolved_checkpoint_never_reports_spare_capacity(
    checkpoint: demo.Checkpoint, reasons: list[str]
) -> None:
    assert demo.monitor(checkpoint) == {
        "disposition": "HOLD",
        "reasons": reasons,
        "attempt_margin": None,
    }


@pytest.mark.parametrize("bad", [True, -1, 0.5, None])
def test_bad_counters(bad: Any) -> None:
    with pytest.raises(ValueError, match="invalid synthetic counter"):
        demo.monitor(replace(WINDOW, controls=bad))


def test_fixed_cli_cannot_read_or_launch(tmp_path: Path) -> None:
    command = [sys.executable, "-B", str(Path(demo.__file__).resolve())]
    report = json.loads(subprocess.check_output(command, cwd=tmp_path))
    assert report["scope"] == "SYNTHETIC_SUMMARIES_ONLY"
    assert report["execution_authorized"] is False
    assert report["release_authorized"] is False
    assert report["invented_files"] == 1_411
    assert report["invented_parts"] == 2_833
    assert report["represented_rows"] == 141_048_582
    assert report["coverage"] == {
        "intact": "COVERAGE_ONLY",
        "copy_substitution": "FILE_BINDING",
        "overlap_with_same_total": "RANGE_GAP_OR_OVERLAP",
        "missing_tail": "MISSING_FILE",
    }
    checkpoints = report["checkpoints"]
    assert checkpoints["in_progress"]["attempt_margin"] == 5
    assert checkpoints["insufficient_cap"]["attempt_margin"] == -1
    for case in ("insufficient_cap", "uncertain", "missing_retry"):
        assert checkpoints[case]["disposition"] == "HOLD"
    for arg in ("--input=manifest.json", "--execute", "--release"):
        result = subprocess.run([*command, arg], cwd=tmp_path, capture_output=True)
        assert result.returncode == 2 and not result.stdout
    assert not list(tmp_path.iterdir())
