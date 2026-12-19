from __future__ import annotations

from typing import Any
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import inputs, model, run
from safe_geocoding_pipeline.delivery_v01.demo_parquet import (
    DEMO_RECORD_BYTES,
    fixture_plan,
)
from safe_geocoding_pipeline.preprocessing.stages.s01_constants import STAGING_COLUMNS

REPO = Path(__file__).resolve().parents[1]


def _snapshot(path: Path) -> tuple[Any, list[Any]]:
    manifest = json.loads((path / "manifest.json").read_bytes())
    files = []
    for relative in manifest["source_manifests"]:
        source = json.loads((path / relative).read_bytes())
        rows: list[dict[str, Any]]
        links: list[Any]
        rows, links = [], []
        for receipt in source["chunks"]:
            run._verify_receipt(path, receipt)
            for key, target in (("rows", rows), ("request_map", links)):
                part = pq.ParquetFile(
                    path / receipt[key]["path"], page_checksum_verification=True
                ).read()
                assert part.num_rows == receipt[key]["records"]
                target.extend(part.to_pylist())
        files.append((source, rows, links))
    return manifest, files


def _logical(files: Any) -> list[tuple[Any, Any]]:
    return [(rows, links) for _, rows, links in files]


def _production_shape(monkeypatch: pytest.MonkeyPatch, fixture_dir: Path, size: int) -> Any:
    fixture_dir.mkdir()
    plan = fixture_plan(record_bytes=size)
    sources = []
    for source in plan.sources:
        assert isinstance(source, inputs.GeneratedParquetSource)
        path = fixture_dir / source.path.name
        path.write_bytes(source.artifact)
        path.chmod(0o600)
        sources.append(
            inputs.Source(
                source.source_file,
                source.source_sha256,
                source.rows,
                path,
                source.artifact_sha256,
            )
        )
    # Scope the test doubles to the runtime/SLURM checks. Input decoding,
    # normalization, registry, exact map-back and publication use real code.
    monkeypatch.setattr(run, "require_goethe_nhr_slurm", lambda _: None)
    monkeypatch.setattr(inputs, "require_goethe_nhr_slurm", lambda _: None)
    monkeypatch.setattr(run, "validate_stage03_runtime", lambda: None)
    return replace(plan, scope=inputs.STAGE1_SCOPE, sources=tuple(sources))


def test_stage1_reproduced_boundary_and_verified_singleton(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plan = _production_shape(monkeypatch, tmp_path / "fixtures", DEMO_RECORD_BYTES)
    failed = tmp_path / "old-bound"
    with pytest.raises(
        inputs.DeliveryError, match="SINGLE_RECORD_EXCEEDS_CHUNK_BYTE_BUDGET"
    ):
        run.stage1_offline(replace(plan, singleton_bytes=None), failed)
    with closing(sqlite3.connect(failed / "registry.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM chunks").fetchone() == (0,)
        assert db.execute("SELECT COUNT(*) FROM semantic_requests").fetchone() == (0,)
    with pytest.raises(inputs.DeliveryError, match="RUN_BINDING_MISMATCH"):
        run.stage1_offline(plan, failed)

    output = tmp_path / "fixed"
    result = run.stage1_offline(plan, output)
    assert result["checkpointed_rows"] == 5
    assert result["unique_semantic_requests"] == 3
    assert result["row_statuses"] == {"NOT_YET_PROCESSED": 3, "NO_ELIGIBLE_QUERY": 2}
    assert result["unique_request_executions"] == 0
    manifest, files = _snapshot(output)
    assert manifest["binding"]["oversized_record_policy"] == {
        "version": model.SINGLETON_POLICY,
        "ceiling_bytes": model.SINGLETON_MAX_BYTES,
    }
    source_a, rows, links = files[0]
    assert [receipt["chunk_kind"] for receipt in source_a["chunks"]] == [
        "ORDINARY",
        "OVERSIZED_SINGLETON",
        "ORDINARY",
    ]
    assert [
        (item["first_record"], item["last_record"]) for item in source_a["chunks"]
    ] == [(1, 1), (2, 2), (3, 3)]
    assert source_a["chunks"][1]["input_bytes"] == DEMO_RECORD_BYTES
    shared = links[0]["query_semantic_id"]
    assert (
        sum(
            link["query_semantic_id"] == shared
            for _, _, links in files
            for link in links
        )
        == 3
    )
    assert [
        link["representation"]
        for link in links
        if link["source_logical_record_number"] == 2
    ] == [
        "STANDARD",
        "NATIVE",
    ]
    assert rows[1]["postcode"] == "00123"
    assert rows[1]["location_information"] == "Synthetic note,\nsecond line"
    assert {
        row["reason"] for _, rows, _ in files for row in rows if not row["query_count"]
    } == {
        "COUNTRY_MISSING",
        "COUNTRY_INVALID",
    }
    for source, (_, rows, links) in zip(plan.sources, files, strict=True):
        expected = list(inputs.verified_rows(source, plan.scope))
        assert [
            {name: row[name] for name in STAGING_COLUMNS} for row in rows
        ] == expected
        indexed = {row["source_logical_record_number"]: row for row in expected}
        assert all(
            link["source_file"] == source.source_file
            and link["stable_source_row_id_v1"]
            == indexed[link["source_logical_record_number"]]["stable_source_row_id_v1"]
            and link["processing_status"] == "NOT_YET_PROCESSED"
            and link["response_origin"] == "NONE"
            for link in links
        )

    # The preexisting wider ordinary-batch configuration serves as the
    # uninterrupted logical reference, with a different physical layout.
    reference = tmp_path / "reference"
    run.stage1_offline(
        replace(plan, chunk_bytes=DEMO_RECORD_BYTES + 4096, singleton_bytes=None),
        reference,
    )
    assert _logical(files) == _logical(_snapshot(reference)[1])


@pytest.mark.parametrize("delta", [0, 1])
def test_stage1_finite_singleton_ceiling(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    delta: int,
) -> None:
    ceiling = model.SINGLETON_MAX_BYTES
    plan = _production_shape(monkeypatch, tmp_path / "fixtures", ceiling + delta)
    output = tmp_path / "output"
    if delta == 0:
        assert run.stage1_offline(plan, output)["checkpointed_rows"] == 5
        _, files = _snapshot(output)
        assert files[0][0]["chunks"][1]["input_bytes"] == ceiling
        assert (
            run._row_bytes({name: files[0][1][1][name] for name in STAGING_COLUMNS})
            == ceiling
        )
        return

    with pytest.raises(
        inputs.DeliveryError, match="SINGLE_RECORD_EXCEEDS_SINGLETON_BYTE_CEILING"
    ):
        run.stage1_offline(plan, output)
    with closing(sqlite3.connect(output / "registry.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM chunks").fetchone() == (0,)
        assert db.execute("SELECT COUNT(*) FROM semantic_requests").fetchone() == (0,)
    assert not list((output / "files").glob("*/chunk-*"))
    assert not (output / "manifest.json").exists()


def _example(path: Path, *args: Any) -> Any:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "safe_geocoding_pipeline.delivery_v01",
            "example-parquet",
            "--run-dir",
            str(path),
            *args,
        ],
        env={
            **os.environ,
            "PYTHONPATH": str(REPO / "src"),
            "SAFE_EXECUTION_SITE": "",
            "SLURM_JOB_ID": "",
        },
        cwd=REPO,
        check=False,
        capture_output=True,
        text=True,
    )


@pytest.mark.parametrize(
    "boundary,checkpointed", [("before-commit", 1), ("after-commit", 2)]
)
def test_real_process_exit_around_singleton_resume_matches_reference(
    tmp_path: Path, boundary: str, checkpointed: int
) -> None:
    root, reference = tmp_path / "interrupted", tmp_path / "reference"
    interrupted = _example(root, "--interrupt", boundary)
    assert interrupted.returncode == 75, interrupted.stderr
    status = _example(root, "--status")
    assert status.returncode == 0, status.stderr
    assert json.loads(status.stdout)["checkpointed_rows"] == checkpointed
    assert not (root / "manifest.json").exists()
    with closing(sqlite3.connect(root / "registry.sqlite")) as db:
        receipts = [
            json.loads(row[0]) for row in db.execute("SELECT receipt FROM chunks")
        ]
        assert sum(
            item["chunk_kind"] == "OVERSIZED_SINGLETON" for item in receipts
        ) == (checkpointed == 2)

    for path in (root, reference):
        result = _example(path)
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout)["published_source_files"] == 2
    manifest, repaired = _snapshot(root)
    _, uninterrupted = _snapshot(reference)
    assert manifest["binding"]["scope"] == inputs.SYNTHETIC_STAGE1_SCOPE
    assert _logical(repaired) == _logical(uninterrupted)
    for receipt in receipts:
        assert any(receipt in source["chunks"] for source, _, _ in repaired)
    saved = run._sha(root / "manifest.json")
    attempts = sorted((root / "files").glob("*/chunk-*"))
    replay = _example(root)
    assert replay.returncode == 0, replay.stderr
    assert run._sha(root / "manifest.json") == saved
    assert sorted((root / "files").glob("*/chunk-*")) == attempts


def test_synthetic_parquet_scope_cannot_open_an_input_path(tmp_path: Path) -> None:
    source = inputs.Source(
        "example.csv", "0" * 64, 1, tmp_path / "input.parquet", "1" * 64
    )
    with pytest.raises(
        inputs.DeliveryError, match="SYNTHETIC_PARQUET_REQUIRES_GENERATED_BYTES"
    ):
        model.Plan(
            (source,), inputs.SYNTHETIC_STAGE1_SCOPE, model.ResponseMode.NONE, ("DE",)
        )
    with pytest.raises(
        inputs.DeliveryError, match="SYNTHETIC_PARQUET_REQUIRES_GENERATED_BYTES"
    ):
        next(inputs.verified_rows(source, inputs.SYNTHETIC_STAGE1_SCOPE))
