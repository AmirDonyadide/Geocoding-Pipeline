"""Publication faults use invented no-query records and no external reader."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
import os

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.execution_policy import ExecutionPolicyError
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b
from safe_geocoding_pipeline.preprocessing.stages.s01_identity import (
    stable_source_row_id_v1,
)
from safe_geocoding_pipeline.scoring_v01 import development, policy, registered
from safe_geocoding_pipeline.matching_v01 import (
    final_input,
    publication as matches,
    model,
)


def fault_input(original: Path, interrupt: int) -> registered.FinalProjection:
    """Isolate score writer transaction boundaries from upstream computation."""
    passes = 0

    def stream(
        scratch: Path,
    ) -> Iterator[tuple[development.DevelopmentRow, dict[str, Any]]]:
        nonlocal passes
        passes += 1
        for name in ("copy1.csv", "copy2.csv"):
            source = dict(
                source_file=name,
                source_logical_record_number=1,
                stable_source_row_id_v1=stable_source_row_id_v1(b"z" * 32, 1),
                source_file_sha256=b"z" * 32,
            )
            yield (
                development.DevelopmentRow(
                    source, (), {}, (), policy.ScoredRow([], [], {}), {}
                ),
                dict(original_lines=source, representations=[]),
            )
            if interrupt == passes:
                raise InterruptedError("synthetic phase interruption")

    return cast(
        registered.FinalProjection,
        SimpleNamespace(
            reader=SimpleNamespace(
                catalog=SimpleNamespace(
                    binding={"source_count": 2, "semantic_count": 0}
                )
            ),
            stage10=SimpleNamespace(population={"decisions": 0}),
            admit=lambda: None,
            originals=lambda: (original,),
            stream=stream,
        ),
    )


@pytest.mark.parametrize("interrupted_pass", [1, 2])
def test_partial_is_never_complete_or_resumed(
    tmp_path: Path, interrupted_pass: int
) -> None:
    p = fault_input(tmp_path / "original", interrupted_pass)
    root = tmp_path / "scores"
    with pytest.raises(InterruptedError):
        registered.publish(root, p, tmp_path / "work")
    assert not (root / "_COMMITTED").exists()
    data = root / "scores.jsonl"
    before = data.read_bytes()
    assert before
    assert (root / "manifest.json").exists() == (interrupted_pass == 2)
    with pytest.raises((ValueError, FileNotFoundError)):
        registered.reopen(root, p, "0" * 64, tmp_path / "read")
    with pytest.raises(FileExistsError):
        registered.publish(root, p, tmp_path / "new-work")
    assert data.read_bytes() == before
    assert not (root / "_COMMITTED").exists()


def test_stage13_ledger_keeps_distinct_files_with_same_content(tmp_path: Path) -> None:
    p = fault_input(tmp_path / "original", 0)
    root = tmp_path / "scores"
    saved = os.umask(0o022)
    try:
        pin = registered.publish(root, p, tmp_path / "work")
    finally:
        os.umask(saved)
    index = tmp_path / "work" / "writer" / "index.sqlite"
    assert index.stat().st_mode & 0o777 == 0o600
    scores = registered.reopen(root, p, pin, tmp_path / "read")
    assert scores.manifest["sources"] == 2
    assert [r.source["source_file"] for r in scores.rows(tmp_path / "replay")] == [
        "copy1.csv",
        "copy2.csv",
    ]
    with (root / "scores.jsonl").open("ab") as stream:
        stream.write(b"\n")
    with pytest.raises(DeliveryError, match="DATA_CHANGED"):
        registered.reopen(root, p, pin, tmp_path / "corrupt")


def test_protected_entry_refuses_before_filesystem(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    p = registered.FinalProjection(
        reader=cast(Any, SimpleNamespace(manifest={"population_scope": b.DEVELOPMENT})),
        lineage=cast(Any, None),
        stage10=cast(Any, None),
        stage10_root=tmp_path / "missing10",
        stage11_root=tmp_path / "missing11",
        records=cast(Any, None),
        expected_n_decision_sha256="",
        expected_manifest_sha256="",
        expected_profile_sha256="",
        expected_limit=0,
    )
    with pytest.raises(ExecutionPolicyError):
        registered.publish(tmp_path / "blocked", p, tmp_path / "work")
    assert not list(tmp_path.iterdir())


def test_no_mutation_inside_originals_across_publications(tmp_path: Path) -> None:
    original = tmp_path / "original"
    original.mkdir(mode=0o700)
    p = fault_input(original, 0)
    for output, scratch in (
        (original / "scores", tmp_path / "scratch"),
        (tmp_path / "scores", original / "scratch"),
    ):
        with pytest.raises(DeliveryError, match="INPUT_OVERLAP"):
            registered.publish(output, p, scratch)
        assert not output.exists() and not scratch.exists()
    scores = registered.VerifiedScores(
        original, p, "a" * 64, dict(population_scope=b.SYNTHETIC)
    )
    with pytest.raises(ValueError, match="INPUT_OVERLAP"):
        final_input.registered_feed(scores, original / "oops")
    feed = model.Feed(cast(Any, None), lambda: iter(()), (original,))
    with pytest.raises(ValueError, match="INPUT_OVERLAP"):
        matches.publish(original / "match", feed)
    assert not list(original.iterdir())


def stub_projection(
    tmp_path: Path, pinned: tuple[Path, ...], binding: dict[str, Any]
) -> registered.FinalProjection:
    """Only the attributes FinalProjection.originals reads."""
    elsewhere = tmp_path / "elsewhere"
    return registered.FinalProjection(
        reader=cast(
            Any,
            SimpleNamespace(
                root=elsewhere / "b2",
                catalog=SimpleNamespace(path=elsewhere / "catalog"),
            ),
        ),
        lineage=cast(
            Any,
            SimpleNamespace(
                accepted=SimpleNamespace(
                    stage08=SimpleNamespace(root=elsewhere / "stage08"),
                    paths={"stage06_row_map": pinned},
                    binding=binding,
                )
            ),
        ),
        stage10=cast(Any, SimpleNamespace(hypotheses=(), decisions=())),
        stage10_root=elsewhere / "stage10",
        stage11_root=elsewhere / "stage11",
        records=cast(Any, SimpleNamespace(root=elsewhere / "records")),
        expected_n_decision_sha256="",
        expected_manifest_sha256="",
        expected_profile_sha256="",
        expected_limit=0,
    )


def test_sibling_inside_anchored_run_is_refused(tmp_path: Path) -> None:
    # Accepted bindings record each publication root as an approved anchor.
    run = (tmp_path / "stage06_run").resolve()
    shard = run / "data" / "row_map.parquet"
    shard.parent.mkdir(parents=True, mode=0o700)
    shard.write_bytes(b"accepted")
    p = stub_projection(
        tmp_path, (shard,), {"stage06_row_map": {"approved_anchor": str(run)}}
    )
    assert run in p.originals()
    scratch = tmp_path.resolve() / "scratch"
    with pytest.raises(DeliveryError, match="INPUT_OVERLAP"):
        registered._paths(run / "stage13_scores", scratch, p)
    with pytest.raises(DeliveryError, match="INPUT_OVERLAP"):
        registered._paths(tmp_path.resolve() / "scores", run / "scratch", p)
    registered._paths(tmp_path.resolve() / "scores", scratch, p)
    assert [x.name for x in run.iterdir()] == ["data"]


def test_unanchored_synthetic_file_protects_only_itself(tmp_path: Path) -> None:
    shard = (tmp_path / "synthetic-stage06.parquet").resolve()
    shard.write_bytes(b"invented")
    p = stub_projection(tmp_path, (shard,), {"SYNTHETIC_ONLY": True})
    scratch = tmp_path.resolve() / "scratch"
    with pytest.raises(DeliveryError, match="INPUT_OVERLAP"):
        registered._paths(shard / "scores", scratch, p)
    registered._paths(tmp_path.resolve() / "stage13", scratch, p)


def test_feed_refuses_holdout_scratch_before_creating_it(tmp_path: Path) -> None:
    target = tmp_path / "HoldOut" / "scratch"
    with pytest.raises(DeliveryError, match="HOLDOUT"):
        final_input.registered_feed(cast(Any, object()), target)
    assert not (tmp_path / "HoldOut").exists()
