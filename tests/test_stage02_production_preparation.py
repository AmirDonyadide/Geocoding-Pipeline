"""Synthetic Stage 2 publication recovery; never run the production launcher."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import test_stage02_harmonization as fixtures
from safe_geocoding_pipeline.preprocessing.stages import s02_harmonization as stage2
from safe_geocoding_pipeline.preprocessing.stages.s01_schema import base_staging_schema


def _fixture(root: Path) -> stage2.Stage02RunConfig:
    """Two invented source files, including one split across two Parquet shards."""
    input_root = root / "input"
    input_root.mkdir(mode=0o700)
    rows = fixtures._scenario_rows()
    paths = [input_root / f"part-{i}.parquet" for i in range(3)]
    for path, chunk, ordinals in (
        (paths[0], rows[:3], [1, 2, 3]),
        (paths[1], rows[3:], [4, 5, 6]),
    ):
        fixtures._write_stage1_parquet(
            path,
            source_file="fictional_a.csv",
            source_sha256="55" * 32,
            rows=chunk,
            logical_ordinals=ordinals,
        )
    # Provider IDs can recur within/across sources without removing occurrences.
    fixtures._write_stage1_parquet(
        paths[2],
        source_file="fictional_b.csv",
        source_sha256="66" * 32,
        rows=[rows[0], rows[0]],
    )
    binding = fixtures._binding_for_files(paths, row_count=8)
    return fixtures._run_config(root, input_root, binding, "attempt")


def _snapshot(root: Path) -> dict[str, str]:
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _read_rows(root: Path) -> pa.Table:
    return pa.concat_tables([pq.read_table(p) for p in sorted(root.glob("*.parquet"))])


def _assert_delivery(config: stage2.Stage02RunConfig, manifest_sha256: str) -> pa.Table:
    reopened = stage2.validate_stage02_bundle(
        config.output_directory, expected_manifest_sha256=manifest_sha256
    )
    assert (
        reopened.row_count,
        reopened.source_file_count,
        reopened.output_shard_count,
    ) == (8, 2, 3)
    original = _read_rows(config.input_root)
    actual = _read_rows(config.output_directory / "data")
    assert actual.select(base_staging_schema().names).equals(original)
    assert actual.schema.remove_metadata().equals(stage2.stage02_schema())
    assert all(column.null_count == 0 for column in actual.columns)
    rows = actual.to_pylist()
    keys = [(row["source_file"], row["source_logical_record_number"]) for row in rows]
    assert keys == [("fictional_a.csv", n) for n in range(1, 7)] + [
        ("fictional_b.csv", 1),
        ("fictional_b.csv", 2),
    ]
    assert len({row["stable_source_row_id_v1"] for row in rows}) == 8
    assert sum(row["id"] == "standard-only" for row in rows) == 3
    # Independent Python derivation, including whitespace, Unicode and multiline text.
    for row in rows:
        for representation, suffix in (("standard", ""), ("native", "_native")):
            count = sum(
                row[f"street_address_line_{n}{suffix}"] != "" for n in range(1, 5)
            )
            assert row[f"{representation}_nonempty_source_line_count"] == count
            assert row[f"{representation}_has_nonempty_source_line"] is (count > 0)
    assert rows[1]["postcode"] == "00007"
    assert rows[3]["standard_nonempty_source_line_count"] == 0
    assert rows[5]["standard_nonempty_source_line_count"] == 1
    return actual


@pytest.mark.parametrize("boundary", ["after_shard", "before_publish", "after_publish"])
def test_partial_attempt_is_preserved_and_fresh_rebuild_is_equivalent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    config = _fixture(tmp_path)
    original_input = _snapshot(config.input_root)
    original_binding = config.input_binding_file.read_bytes()
    reference = fixtures._run_config(
        tmp_path,
        config.input_root,
        stage2.load_stage02_input_binding(
            config.input_binding_file,
            expected_sha256=config.expected_input_binding_sha256,
        ),
        "reference",
    )
    reference_outcome = stage2.materialize_stage02(reference)
    reference_rows = _assert_delivery(reference, reference_outcome.manifest_sha256)

    with monkeypatch.context() as patch:
        if boundary == "after_shard":

            def stop_after_shard(*args: Any, **kwargs: Any) -> None:
                raise OSError("synthetic interruption after shard write")

            patch.setattr(stage2, "_assert_input_output_equal", stop_after_shard)
        else:
            original_replace = os.replace

            def interrupt_publish(source: Path, destination: Path) -> None:
                assert destination == config.output_directory
                if boundary == "after_publish":
                    original_replace(source, destination)
                raise OSError("synthetic interruption at publication")

            patch.setattr(os, "replace", interrupt_publish)
        with pytest.raises(OSError, match="synthetic interruption"):
            stage2.materialize_stage02(config)

    retained = _snapshot(config.output_directory.parent)
    assert retained
    if boundary == "after_publish":
        # A lost acknowledgement after rename does not justify another materialization.
        completed = stage2.validate_stage02_bundle(config.output_directory)
        assert _assert_delivery(config, completed.manifest_sha256).equals(
            reference_rows
        )
        with pytest.raises(stage2.Stage02ValidationError, match="OUTPUT_COLLISION"):
            stage2.materialize_stage02(config)
    else:
        assert not config.output_directory.exists()
        [temporary] = config.output_directory.parent.glob(".*.in_progress")
        assert len(list((temporary / "data").glob("*.parquet"))) == (
            1 if boundary == "after_shard" else 3
        )
        if boundary == "after_shard":
            assert not (temporary / stage2.STAGE02_SUCCESS_MARKER).exists()
            with pytest.raises(
                stage2.Stage02ValidationError, match="STAGE02_INCOMPLETE"
            ):
                stage2.validate_stage02_bundle(temporary)
        # In-process replay refuses the retained temporary directory; there is no resume API.
        with pytest.raises(stage2.Stage02ValidationError, match="OUTPUT_COLLISION"):
            stage2.materialize_stage02(config)
        replacement = fixtures._run_config(
            tmp_path,
            config.input_root,
            stage2.load_stage02_input_binding(
                config.input_binding_file,
                expected_sha256=config.expected_input_binding_sha256,
            ),
            "replacement",
        )
        outcome = stage2.materialize_stage02(replacement)
        assert (
            outcome.logical_dataset_sha256_v1
            == reference_outcome.logical_dataset_sha256_v1
        )
        assert _assert_delivery(replacement, outcome.manifest_sha256).equals(
            reference_rows
        )
    assert _snapshot(config.output_directory.parent) == retained
    assert _snapshot(config.input_root) == original_input
    assert config.input_binding_file.read_bytes() == original_binding


def test_reopen_requires_original_manifest_pin(tmp_path: Path) -> None:
    config = _fixture(tmp_path)
    outcome = stage2.materialize_stage02(config)
    _assert_delivery(config, outcome.manifest_sha256)
    with pytest.raises(
        stage2.Stage02ValidationError, match="STAGE02_MANIFEST_SHA256_MISMATCH"
    ):
        stage2.validate_stage02_bundle(
            config.output_directory, expected_manifest_sha256="00" * 32
        )


def test_actual_cli_has_no_local_execution_path(tmp_path: Path) -> None:
    config = _fixture(tmp_path)
    before = _snapshot(tmp_path)
    env = dict(os.environ)
    env.pop("SAFE_EXECUTION_SITE", None)
    env.pop("SLURM_JOB_ID", None)
    env["PYTHONPATH"] = str(Path("src").resolve())
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            "-m",
            "safe_geocoding_pipeline.preprocessing.stage02_cli",
            "--input-root",
            str(config.input_root),
            "--input-binding",
            str(config.input_binding_file),
            "--expected-input-binding-sha256",
            config.expected_input_binding_sha256,
            "--output-directory",
            str(config.output_directory),
            "--adopting-git-commit",
            config.adopting_git_commit,
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert "HEAVY_PROCESS_CLUSTER_REQUIRED" in result.stderr
    assert result.stdout == ""
    assert _snapshot(tmp_path) == before
