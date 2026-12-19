from __future__ import annotations

from typing import Any
import csv
import hashlib
import json
import os
import sqlite3
import struct
import subprocess
import sys
from collections import Counter
from dataclasses import replace
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import inputs, model, run
from safe_geocoding_pipeline.delivery_v01.__main__ import FIXTURES, example_plan
from safe_geocoding_pipeline.preprocessing.stages import s11_semantic_contract as s11
from safe_geocoding_pipeline.preprocessing.stages.s01_schema import (
    base_staging_schema,
    schema_fingerprint,
)
from safe_geocoding_pipeline.preprocessing.stages.s02_harmonization import (
    NATIVE_ADDRESS_COLUMNS,
    STANDARD_ADDRESS_COLUMNS,
)
from safe_geocoding_pipeline.preprocessing.stages.s03_cleaning import (
    CLEAN_SOURCE_COLUMNS,
    clean_stage03_text,
)
from safe_geocoding_pipeline.preprocessing.stages.s04_lowercase import (
    lower_stage04_text,
)
from safe_geocoding_pipeline.preprocessing.stages.s05_reconstruction import (
    reconstruct_candidate,
)
from safe_geocoding_pipeline.raw_csv import SOURCE_COLUMNS

REPO = Path(__file__).resolve().parents[1]
FIXTURE_DIR = REPO / "tests" / "fixtures"


def _start(root: Path, *arguments: Any) -> Any:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "safe_geocoding_pipeline.delivery_v01",
            "example",
            "--run-dir",
            str(root),
            *arguments,
        ],
        env={**os.environ, "PYTHONPATH": str(REPO / "src")},
        cwd=REPO,
        check=False,
        capture_output=True,
        text=True,
    )


def _output(root: Path) -> tuple[Any, Any]:
    manifest = json.loads((root / "manifest.json").read_bytes())
    rows, links = [], []
    for path in manifest["source_manifests"]:
        for chunk in json.loads((root / path).read_bytes())["chunks"]:
            rows.extend(pq.read_table(root / chunk["rows"]["path"]).to_pylist())
            links.extend(pq.read_table(root / chunk["request_map"]["path"]).to_pylist())
    return rows, links


def _reference(plan: Any) -> tuple[Any, Any]:
    """Complete in-memory oracle without the incremental run or registry."""
    indexes = {
        ("synthetic_v01_a.csv", 1): {
            "STANDARD": "example street 12",
            "NATIVE": "example street 12",
        },
        ("synthetic_v01_a.csv", 2): {},
        ("synthetic_v01_a.csv", 3): {"STANDARD": "fixture no result"},
        ("synthetic_v01_b.csv", 1): {"STANDARD": "example street 12"},
        ("synthetic_v01_b.csv", 2): {"NATIVE": "架空通り １丁目"},
        ("synthetic_v01_b.csv", 3): {"STANDARD": "fixture failure"},
    }
    states: dict[str, Any] = {
        "fixture no result": ("NO_RETURNED_RESULT", "SYNTHETIC_FIXTURE_EMPTY", []),
        "fixture failure": ("PROCESSING_FAILURE", "SYNTHETIC_FIXTURE_FAILURE", []),
    }
    success = (
        "CANDIDATES_RETURNED",
        "SYNTHETIC_FIXTURE_POINT",
        [
            {
                "rank": 1,
                "longitude": 0.25,
                "latitude": -0.5,
                "layer": "address",
                "label": "Synthetic demonstration point",
            }
        ],
    )
    rows, links = [], []
    for name, digest_text in FIXTURES:
        digest = bytes.fromhex(digest_text)
        with (FIXTURE_DIR / name).open(newline="", encoding="utf-8-sig") as file:
            for number, raw in enumerate(csv.DictReader(file), 1):
                key = {
                    "source_file": name,
                    "source_logical_record_number": number,
                    "stable_source_row_id_v1": hashlib.sha256(
                        b"safe_geocoding_pipeline:stable_source_row_id_v1\0"
                        + digest
                        + struct.pack(">Q", number)
                    ).digest(),
                }
                outputs = (
                    dict(raw)
                    | key
                    | inputs.ROW_VERSIONS
                    | {"source_file_sha256": digest}
                )
                changes = {}
                for col in CLEAN_SOURCE_COLUMNS:
                    cleaned = clean_stage03_text(raw[col])
                    outputs[f"stage03_clean_{col}"] = cleaned.value
                    outputs[f"stage04_lower_{col}"] = lower_stage04_text(cleaned.value)
                    if cleaned.reason_codes:
                        changes[col] = cleaned.reason_codes
                outputs["stage03_cleaning_reasons"] = model.json_text(changes)
                for role, columns in (
                    ("standard", STANDARD_ADDRESS_COLUMNS),
                    ("native", NATIVE_ADDRESS_COLUMNS),
                ):
                    clean = reconstruct_candidate(
                        [outputs[f"stage03_clean_{c}"] for c in columns]
                    )
                    lower = reconstruct_candidate(
                        [outputs[f"stage04_lower_{c}"] for c in columns]
                    )
                    prefix = f"stage05_{role}"
                    outputs[f"{prefix}_candidate_clean"] = clean.candidate
                    outputs[f"{prefix}_candidate_lower"] = lower.candidate
                    outputs[f"{prefix}_candidate_available"] = clean.available
                    outputs[f"{prefix}_contributing_line_count"] = (
                        clean.contributing_line_count
                    )
                    outputs[f"{prefix}_contributing_line_mask"] = (
                        clean.contributing_line_mask
                    )
                status, reason = "NO_ELIGIBLE_QUERY", "EMPTY_ADDRESS"
                expected = indexes[name, number]
                for role, text in expected.items():
                    core = {
                        **s11.CONSTANTS,
                        **dict.fromkeys(s11.NULLABLE),
                        "endpoint": "/v1/search",
                        "search_mode": "FULL_TEXT",
                        "text": text,
                        "boundary_country": raw["country_iso_code"],
                    }
                    payload = s11.core_bytes(core)
                    sid = hashlib.sha256(payload).digest()
                    eid, _ = model.synthetic_execution_binding(
                        plan, model.Request(role, core, payload, sid)
                    )
                    status, reason, candidates = states.get(text, success)
                    links.append(
                        key
                        | {
                            "representation": role,
                            "query_semantic_id": sid,
                            "request_execution_id": eid,
                            "geographic_candidates": candidates,
                            "response_origin": "SYNTHETIC",
                            "processing_status": status,
                            "reason": reason,
                        }
                    )
                rows.append(
                    outputs
                    | {
                        "query_count": len(expected),
                        "processing_status": status,
                        "reason": reason,
                        "response_mode": "SYNTHETIC",
                    }
                )
    return rows, links


@pytest.mark.parametrize("point,committed", [("before-commit", 0), ("after-commit", 2)])
def test_process_death_resume_replay_and_reference(tmp_path: Path, point: str, committed: int) -> None:
    root = tmp_path / "run"
    process = _start(root, "--interrupt", point)
    assert process.returncode == 75, process.stderr
    status = _start(root, "--status")
    assert status.returncode == 0, status.stderr
    result = json.loads(status.stdout)
    assert result["checkpointed_rows"] == committed
    assert result["uncheckpointed_source_rows"] == 6 - committed
    assert result["published_source_files"] == 0
    assert result["unique_semantic_requests"] == (1 if committed else 0)
    assert not (root / "manifest.json").exists()
    (interrupted,) = list((root / "files").glob("*/chunk-*"))
    assert (interrupted / "rows.parquet").is_file()
    resumed = _start(root)
    assert resumed.returncode == 0, resumed.stderr
    summary = json.loads(resumed.stdout)
    assert summary["checkpointed_rows"] == 6
    assert summary["unique_request_executions"] == 4
    assert summary["published_source_files"] == 2
    assert _output(root) == _reference(example_plan(FIXTURE_DIR))
    actual_rows, actual_links = _output(root)
    assert actual_rows[0]["postcode"] == "00123"
    assert (
        actual_rows[0]["location_information"]
        == "Synthetic note,\nwith a quoted newline"
    )
    assert actual_rows[1]["processing_status"] == "NO_ELIGIBLE_QUERY"
    assert actual_rows[1]["postcode"] == "00007"
    assert len({row["stable_source_row_id_v1"] for row in actual_rows}) == 6
    shared = [
        link
        for link in actual_links
        if link["query_semantic_id"] == actual_links[0]["query_semantic_id"]
    ]
    assert len(shared) == 3
    assert len({link["source_file"] for link in shared}) == 2
    assert len({link["request_execution_id"] for link in shared}) == 1
    assert (
        len(
            {
                (
                    link["source_file"],
                    link["source_logical_record_number"],
                    link["representation"],
                )
                for link in actual_links
            }
        )
        == 6
    )
    receipts = {
        json.loads(receipt)[key]["path"]
        for (receipt,) in sqlite3.connect(root / "registry.sqlite").execute(
            "SELECT receipt FROM chunks"
        )
        for key in ("rows", "request_map")
    }
    assert (str((interrupted / "rows.parquet").relative_to(root)) in receipts) == bool(
        committed
    )
    files = {
        path.relative_to(root): path.read_bytes()
        for path in (root / "files").rglob("*")
        if path.is_file()
    }
    assert _start(root).stdout == resumed.stdout
    assert files == {
        path.relative_to(root): path.read_bytes()
        for path in (root / "files").rglob("*")
        if path.is_file()
    }


def _csv_source(directory: Path, name: str, records: Any) -> Any:
    path = directory / name
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, SOURCE_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return inputs.Source(name, digest, len(records), path, digest)


def test_file_order_and_reordered_csv_records(tmp_path: Path) -> None:
    plan = example_plan(FIXTURE_DIR)
    root = tmp_path / "ordered"
    run.execute(plan, root)
    reversed_plan = replace(plan, sources=tuple(reversed(plan.sources)))
    assert run.execute(reversed_plan, root) == run.execute(
        reversed_plan, tmp_path / "reversed"
    )
    assert _output(root) == _output(tmp_path / "reversed")

    expected = [
        {
            "id": "one",
            "street_address_line_1": "Example Street 12",
            "country_iso_code": "DE",
        },
        {
            "id": "two",
            "street_address_line_1": "Fixture No Result",
            "country_iso_code": "DE",
        },
    ]
    outputs = []
    for directory, records in (("original", expected), ("swapped", expected[::-1])):
        folder = tmp_path / directory
        folder.mkdir()
        source = _csv_source(folder, "source.csv", records)
        output = folder / "output"
        run.execute(replace(plan, sources=(source,)), output)
        rows, links = _output(output)
        assert [row["id"] for row in rows] == [record["id"] for record in records]
        assert [row["source_logical_record_number"] for row in rows] == [1, 2]
        outputs.append(
            {
                row["id"]: (
                    link["query_semantic_id"],
                    row["stable_source_row_id_v1"],
                )
                for row, link in zip(rows, links, strict=True)
            }
        )
    assert all(outputs[0][key][0] == outputs[1][key][0] for key in outputs[0])
    assert all(outputs[0][key][1] != outputs[1][key][1] for key in outputs[0])


def test_large_value_bounded_chunks_and_high_fanout(tmp_path: Path) -> None:
    repeated = {
        "id": "repeated",
        "country_iso_code": "DE",
        "postcode": "00003",
        "street_address_line_1": "Example Street 12",
    }
    long_value = "値" * 60_000
    large = repeated | {"id": "large", "street_address_line_1": long_value}
    source_a = _csv_source(
        tmp_path, "fanout-a.csv", [repeated] * 511 + [large, repeated]
    )
    source_b = _csv_source(tmp_path, "fanout-b.csv", [repeated] * 513)
    large_row = (
        dict.fromkeys(SOURCE_COLUMNS, "") | large | inputs.provenance(source_a, 512)
    )
    byte_budget = run._row_bytes(large_row) + 10
    plan = model.Plan(
        (source_a, source_b),
        inputs.SYNTHETIC_SCOPE,
        model.ResponseMode.SYNTHETIC,
        ("DE",),
        53,
        byte_budget,
    )
    root = tmp_path / "fanout"
    result = run.execute(plan, root)
    assert result["checkpointed_rows"] == 1026
    assert result["unique_semantic_requests"] == 2
    assert result["unique_request_executions"] == 2
    rows, links = _output(root)
    target = rows[511]
    assert target["street_address_line_1"] == long_value
    assert target["stage05_standard_candidate_lower"] == long_value
    assert target["postcode"] == "00003"
    assert links[511]["reason"] == "REQUEST_TARGET_TOO_LARGE"
    assert links[511]["response_origin"] == "NONE"
    assert (
        Counter(link["request_execution_id"] for link in links).most_common()[0][1]
        == 1025
    )
    with sqlite3.connect(root / "registry.sqlite") as db:
        assert (
            db.execute(
                "SELECT max(input_bytes),max(last_record-first_record+1) FROM chunks"
            ).fetchone()[0]
            <= byte_budget
        )
        assert (
            db.execute("SELECT max(last_record-first_record+1) FROM chunks").fetchone()[
                0
            ]
            <= 53
        )
        assert db.execute(
            "SELECT last_record FROM chunks WHERE first_record=512"
        ).fetchone() == (512,)
    rejected = tmp_path / "bounded"
    with pytest.raises(inputs.DeliveryError, match="SINGLE_RECORD_EXCEEDS"):
        run.execute(replace(plan, chunk_bytes=64_000), rejected)
    assert not (rejected / "manifest.json").exists()


def test_execution_binding_and_committed_tamper(tmp_path: Path) -> None:
    plan = example_plan(FIXTURE_DIR)
    source = next(inputs.verified_rows(plan.sources[0], plan.scope))
    _, requests = model.project(source, plan.countries)
    baseline = model.synthetic_execution_binding(plan, requests[0])[0]
    with pytest.raises(inputs.DeliveryError, match="COUNTRY_ALLOWLIST_INVALID"):
        replace(plan, countries=("ZZ",))
    for changed in (
        replace(plan, synthetic_limit=3),
        replace(plan, synthetic_service="different-synthetic-binding"),
        replace(plan, target_bytes=16384),
    ):
        assert model.synthetic_execution_binding(changed, requests[0])[0] != baseline
    for mode in (
        model.ResponseMode.FRESH_SERVICE_CALL,
        model.ResponseMode.REPLAYED_REAL,
    ):
        with pytest.raises(
            inputs.DeliveryError, match="REAL_RESPONSE_MODES_UNAVAILABLE"
        ):
            replace(plan, response_mode=mode)
    root = tmp_path / "run"
    run.execute(plan, root)
    with pytest.raises(inputs.DeliveryError, match="RUN_BINDING_MISMATCH"):
        run.execute(replace(plan, chunk_rows=3), root)
    with sqlite3.connect(root / "registry.sqlite") as db:
        (receipt,) = db.execute("SELECT receipt FROM chunks LIMIT 1").fetchone()
    with (root / json.loads(receipt)["rows"]["path"]).open("ab") as file:
        file.write(b"corruption")
    with pytest.raises(inputs.DeliveryError, match="COMMITTED_CHUNK_HASH_MISMATCH"):
        run.execute(plan, root)


def test_stage1_adapter_and_offline_state_with_synthetic_parquet(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Exercise accepted format with synthetic bytes and substituted test bindings.
    monkeypatch.setattr(inputs, "require_goethe_nhr_slurm", lambda _: None)
    monkeypatch.setattr(run, "require_goethe_nhr_slurm", lambda _: None)
    monkeypatch.setattr(run, "validate_stage03_runtime", lambda: None)
    csv_plan = example_plan(FIXTURE_DIR)
    source = csv_plan.sources[0]
    original = list(inputs.verified_rows(source, csv_plan.scope))
    (tmp_path / "data").mkdir()
    shard = tmp_path / "data" / "fixture.parquet"
    pq.write_table(pa.Table.from_pylist(original, schema=base_staging_schema()), shard)
    shard.chmod(0o600)
    manifest = {
        "run_id": "synthetic-pilot-validation",
        "run_scope": "FULL_CONVERSION",
        "phase02_completion_gate": "PASS",
        "schema_fingerprint": schema_fingerprint(),
        "files": [
            {
                "source_file": source.source_file,
                "source_sha256": source.source_sha256,
                "staging_rows": 3,
                "source_rows": 3,
                "output_file": "data/fixture.parquet",
                "output_sha256": hashlib.sha256(shard.read_bytes()).hexdigest(),
                "status": "PASS",
            }
        ],
    }
    manifest_path = tmp_path / "dataset_manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    manifest_path.chmod(0o600)
    digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    monkeypatch.setattr(inputs, "PRODUCTION_MANIFEST", digest)
    success = tmp_path / "_SUCCESS.json"
    success.write_text(
        json.dumps(
            {
                "run_id": manifest["run_id"],
                "phase02_completion_gate": "PASS",
                "dataset_manifest_sha256": digest,
            }
        ),
        encoding="utf-8",
    )
    success.chmod(0o600)
    with pytest.raises(inputs.DeliveryError, match="EXCEEDS_ROW_BUDGET"):
        inputs.load_stage1_sources(tmp_path, [source.source_file], 2)
    selected = inputs.load_stage1_sources(tmp_path, [source.source_file], 3)
    plan = model.Plan(selected, inputs.STAGE1_SCOPE, model.ResponseMode.NONE, ("DE",))
    output = tmp_path / "output"
    assert run.execute(plan, output)["unique_request_executions"] == 0
    rows, links = _output(output)
    assert [
        {name: row[name] for name in base_staging_schema().names} for row in rows
    ] == original
    assert len(links) == 3
    assert {row["processing_status"] for row in rows} == {
        "NO_ELIGIBLE_QUERY",
        "NOT_YET_PROCESSED",
    }
    assert all(
        link["response_origin"] == "NONE" and link["request_execution_id"] is None
        for link in links
    )


def test_stage1_cli_denied_before_opening_inputs(tmp_path: Path) -> None:
    env = {
        **os.environ,
        "PYTHONPATH": str(REPO / "src"),
        "SAFE_EXECUTION_SITE": "",
        "SLURM_JOB_ID": "",
    }
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "safe_geocoding_pipeline.delivery_v01",
            "stage1-offline",
            "--stage1-root",
            str(tmp_path / "absent"),
            "--run-dir",
            str(tmp_path / "uncreated"),
            "--source",
            "a.csv",
            "--row-budget",
            "3",
            "--country",
            "DE",
        ],
        env=env,
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert result.stderr.startswith("HEAVY_PROCESS_CLUSTER_REQUIRED")
    assert not (tmp_path / "uncreated").exists()


def test_input_mutation_after_hash_aborts_before_publication(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = {
        "id": "test",
        "country_iso_code": "DE",
        "postcode": "00123",
        "street_address_line_1": "Example Street 12",
    }
    source = _csv_source(tmp_path, "changing.csv", [record])
    plan = replace(example_plan(FIXTURE_DIR), sources=(source,))
    original_digest = hashlib.file_digest

    def change_after_hash(stream: Any, digest: Any) -> Any:
        result = original_digest(stream, digest)
        if Path(stream.name) == source.path:
            source.path.write_bytes(
                source.path.read_bytes().replace(b"00123", b"00999")
            )
        return result

    monkeypatch.setattr(hashlib, "file_digest", change_after_hash)
    root = tmp_path / "run"
    with pytest.raises(
        inputs.DeliveryError, match="INPUT_ARTIFACT_CHANGED_DURING_READ"
    ):
        run.execute(plan, root)
    assert not (root / "manifest.json").exists()
    assert run.execute(plan, root, status_only=True)["checkpointed_rows"] == 0


def test_resume_binding_covers_reused_helper_code(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    plan = example_plan(FIXTURE_DIR)
    root = tmp_path / "run"
    run.execute(plan, root)
    original_hash = run._sha
    monkeypatch.setattr(
        run,
        "_sha",
        lambda path: (
            "0" * 64 if path.name == "s03_cleaning.py" else original_hash(path)
        ),
    )
    with pytest.raises(inputs.DeliveryError, match="RUN_BINDING_MISMATCH"):
        run.execute(plan, root)


def test_excel_optional_export_preserves_strings(tmp_path: Path) -> None:
    openpyxl = pytest.importorskip("openpyxl")
    from safe_geocoding_pipeline.delivery_v01.excel import export_example

    root = tmp_path / "example"
    run.execute(example_plan(FIXTURE_DIR), root)
    workbook = tmp_path / "example.xlsx"
    export_example(root, workbook)
    value_book = openpyxl.load_workbook(workbook, read_only=True, data_only=True)
    try:
        labels, *rows = list(value_book["Source rows"].values)
        codes = [row[labels.index("postcode")] for row in rows]
        assert codes == ["00123", "00007", "01234", "00123", "00042", "00001"]
        assert (
            rows[0][labels.index("location_information")]
            == "Synthetic note,\nwith a quoted newline"
        )
        assert len(list(value_book["Request map"].values)) == 7
    finally:
        value_book.close()
    sealed = tmp_path / "HOLDOUT-example"
    sealed.mkdir()
    with pytest.raises(inputs.DeliveryError, match="HOLDOUT_PATH_PROHIBITED"):
        export_example(root, sealed / "output.xlsx")
    assert not (sealed / "output.xlsx").exists()
