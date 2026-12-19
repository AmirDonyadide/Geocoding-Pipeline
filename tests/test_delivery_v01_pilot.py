from __future__ import annotations

from typing import Any, Iterator
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import inputs, model, pilot, run
from safe_geocoding_pipeline.preprocessing.stages import (
    s11_semantic_contract as semantic,
)
from safe_geocoding_pipeline.preprocessing.stages.s01_constants import STAGING_COLUMNS
from safe_geocoding_pipeline.preprocessing.stages.s01_schema import (
    base_staging_schema,
    schema_fingerprint,
)
from safe_geocoding_pipeline.raw_csv import SOURCE_COLUMNS


def _entry(name: str, rows: int) -> inputs.Row:
    return {
        "source_file": name,
        "output_file": f"data/{name}.parquet",
        "source_rows": rows,
        "staging_rows": rows,
        "status": "PASS",
    }


def test_pair_selection_skips_ineligible_and_breaks_ties() -> None:
    entries = [
        _entry("beta", 3),
        _entry("gamma", 2),
        _entry("alpha", 3),
        _entry("empty", 0),
        _entry("holdout/masked", 1),
        _entry("failed", 1) | {"status": "FAIL"},
        _entry("incomplete", 1) | {"staging_rows": 0},
        _entry("escaped", 1) | {"output_file": "../escaped.parquet"},
    ]
    assert [entry["source_file"] for entry in pilot._eligible_pair(entries)] == [
        "gamma",
        "alpha",
    ]
    with pytest.raises(inputs.DeliveryError, match="MINIMUM_ROWS=20001"):
        pilot._eligible_pair([_entry("a", 10000), _entry("b", 10001)])


def _stage1_fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, files: Any) -> tuple[Path, Path, Any]:
    for module in (inputs, run, pilot):
        monkeypatch.setattr(module, "require_goethe_nhr_slurm", lambda _: None)
    for module in (run, pilot):
        monkeypatch.setattr(module, "validate_stage03_runtime", lambda: None)
    monkeypatch.setenv("SLURM_JOB_ID", "synthetic-pilot-test")
    stage1 = tmp_path / "accepted"
    stage1.mkdir(mode=0o700)
    (stage1 / "data").mkdir(mode=0o700)
    entries, originals = [], {}
    for name, records in files.items():
        entry = _entry(name, len(records))
        path = stage1 / entry["output_file"]
        source_hash = hashlib.sha256(name.encode()).hexdigest()
        source = inputs.Source(name, source_hash, len(records), path, "0" * 64)
        rows = [
            dict.fromkeys(SOURCE_COLUMNS, "") | record | inputs.provenance(source, i)
            for i, record in enumerate(records, 1)
        ]
        pq.write_table(
            pa.Table.from_pylist(rows, schema=base_staging_schema()),
            path,
            row_group_size=1,
            write_page_checksum=True,
        )
        path.chmod(0o600)
        originals[name] = rows
        entries.append(
            entry
            | {
                "source_sha256": source_hash,
                "output_sha256": run._sha(path),
            }
        )
    manifest = {
        "run_id": "test-stage1-seed",
        "run_scope": "FULL_CONVERSION",
        "phase02_completion_gate": "PASS",
        "schema_fingerprint": schema_fingerprint(),
        "files": entries,
    }
    manifest_path = stage1 / "dataset_manifest.json"
    manifest_path.write_text(model.json_text(manifest))
    manifest_path.chmod(0o600)
    monkeypatch.setattr(inputs, "PRODUCTION_MANIFEST", run._sha(manifest_path))
    success = stage1 / "_SUCCESS.json"
    success.write_text(
        model.json_text(
            {
                "run_id": manifest["run_id"],
                "phase02_completion_gate": "PASS",
                "dataset_manifest_sha256": inputs.PRODUCTION_MANIFEST,
            }
        )
    )
    success.chmod(0o600)
    campaign = tmp_path / "controlled"
    campaign.mkdir(mode=0o700)
    return stage1, campaign, originals


def test_pilot_reopens_originals_and_shared_requests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    records = {
        name: [
            {
                "postcode": "00123",
                "country_iso_code": country,
                "street_address_line_1": "A test road",
                "street_address_line_1_native": "A test road",
            }
            for country in countries
        ]
        for name, countries in (("a.csv", ["  us ", ""]), ("b.csv", ["US", "ZZ"]))
    }
    stage1, campaign, _ = _stage1_fixture(tmp_path, monkeypatch, records)
    evidence = pilot.execute_pilot(stage1, campaign, commit="1" * 40)
    assert evidence["checkpointed_rows"] == 4
    assert evidence["representation_links"] == 4
    assert evidence["cross_file_shared_requests"] == 1
    assert evidence["cross_file_shared_request_links"] == 4
    assert evidence["row_statuses"] == {"NO_ELIGIBLE_QUERY": 2, "NOT_YET_PROCESSED": 2}
    assert evidence["row_reasons"] == {
        "COUNTRY_MISSING": 1,
        "COUNTRY_INVALID": 1,
        "OFFLINE_NO_RESPONSE_SOURCE": 2,
    }
    selection = json.loads((campaign / "selection.json").read_bytes())
    assert selection["country_allowlist"] == ["US"]
    plan = model.Plan(
        inputs.load_stage1_sources(stage1, ["a.csv", "b.csv"], 4),
        inputs.STAGE1_SCOPE,
        model.ResponseMode.NONE,
        (),
    )
    assert all(
        not model.project(row, plan.countries)[1]
        for row in inputs.verified_rows(plan.sources[0], inputs.STAGE1_SCOPE)
    )


def test_blocked_pair_preserves_metadata_only_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pilot, "require_goethe_nhr_slurm", lambda _: None)
    monkeypatch.setattr(pilot, "validate_stage03_runtime", lambda: None)
    monkeypatch.setenv("SLURM_JOB_ID", "synthetic-pilot-preflight")

    def read_metadata_only(_: Any, *, approved_pair: bool=False) -> None:
        raise pilot.NoPairWithinBudget((10_001, 10_002))

    monkeypatch.setattr(pilot, "_load_pair", read_metadata_only)
    campaign = tmp_path / "campaign"
    campaign.mkdir(mode=0o700)
    assert (
        pilot.execute_pilot(tmp_path / "unavailable-shards", campaign, commit="1" * 40)[
            "minimum_combined_source_rows"
        ]
        == 20_003
    )
    assert not (campaign / "selection.json").exists()
    evidence = json.loads(
        (campaign / "verification-synthetic-pilot-preflight.json").read_bytes()
    )
    assert evidence["pilot_outcome"] == "BLOCKED_BY_ROW_CEILING"
    assert evidence["protected_shards_opened"] == 0


def test_approved_pair_does_not_change_default_or_allow_other_populations() -> None:
    entries = [_entry("c", 100_000), _entry("b", 100_000), _entry("a", 48_582)]
    pair = pilot._eligible_pair(entries, approved_pair=True)
    assert [entry["source_file"] for entry in pair] == ["a", "b"]
    with pytest.raises(pilot.NoPairWithinBudget, match="MINIMUM_ROWS=148582"):
        pilot._eligible_pair(entries)
    with pytest.raises(
        pilot.WrongApprovedPair, match="APPROVED_PAIR_ROW_COUNTS_MISMATCH"
    ):
        pilot._eligible_pair(
            [_entry("a", 48_583), _entry("b", 99_999)], approved_pair=True
        )
    with pytest.raises(pilot.NoPairWithinBudget, match="MINIMUM_ROWS=148583"):
        pilot._eligible_pair(
            [_entry("a", 48_583), _entry("b", 100_000)], approved_pair=True
        )


def test_wrong_approved_pair_is_recorded_before_shard_preflight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pilot, "require_goethe_nhr_slurm", lambda _: None)
    monkeypatch.setattr(pilot, "validate_stage03_runtime", lambda: None)
    monkeypatch.setenv("SLURM_JOB_ID", "synthetic-wrong-pair")

    def read_metadata_only(_: Any, *, approved_pair: bool=False) -> None:
        assert approved_pair
        raise pilot.WrongApprovedPair((48_583, 99_999))

    def shard_preflight(*_: Any) -> None:
        pytest.fail("wrong-pair campaign attempted shard preflight")

    monkeypatch.setattr(pilot, "_load_pair", read_metadata_only)
    monkeypatch.setattr(pilot, "_footers", shard_preflight)
    campaign = tmp_path / "campaign"
    campaign.mkdir(mode=0o700)
    evidence = pilot.execute_pilot(
        tmp_path / "unavailable-shards",
        campaign,
        commit="1" * 40,
        approved_pair=True,
    )
    assert evidence["pilot_outcome"] == "BLOCKED_BY_APPROVED_PAIR_MISMATCH"
    assert evidence["protected_shards_opened"] == 0
    assert (campaign / "verification-synthetic-wrong-pair.json").is_file()


def _approved_fixture(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    late_record: str="",
) -> tuple[Path, Path, Any]:
    # Keep real selection, exact manifest/shard hashing and provenance checks.
    # Only the approved sizes are replaced with a small two-file fixture pair.
    monkeypatch.setattr(pilot, "APPROVED_PAIR", (2, 3))
    monkeypatch.setenv("SLURM_MEM_PER_NODE", "8192")
    records = {
        "a.csv": [
            {
                "id": "a1",
                "postcode": "00123",
                "country_iso_code": " us ",
                "street_address_line_1": "  Sample Road 12  ",
                "street_address_line_1_native": "SAMPLE ROAD 12",
            },
            {"id": "a2", "street_address_line_1_native": "Missing country"},
        ],
        "b.csv": [
            {
                "id": "b1",
                "country_iso_code": "US",
                "street_address_line_1": "Sample Road 12",
            },
            {
                "id": "b2",
                "country_iso_code": "US",
                "street_address_line_1": " Café Alley 9 ",
                "street_address_line_1_native": "架空通り",
                "location_information": "界" * (3 * 1024**2),
            },
            {
                "id": "b3",
                "country_iso_code": "ZZ",
                "street_address_line_1": "Ineligible country",
                "location_information": late_record,
            },
        ],
    }
    return _stage1_fixture(tmp_path, monkeypatch, records)


def _semantic_id(text: Any) -> Any:
    core = {
        **semantic.CONSTANTS,
        **dict.fromkeys(semantic.NULLABLE),
        "endpoint": "/v1/search",
        "search_mode": "FULL_TEXT",
        "text": text,
        "boundary_country": "US",
    }
    return semantic.semantic_id(semantic.core_bytes(core))


def _assert_approved_publication(output: Any, originals: Any) -> None:
    manifest = json.loads((output / "manifest.json").read_bytes())
    expected = {
        "a.csv": [
            (("STANDARD", "sample road 12"), ("NATIVE", "sample road 12")),
            (),
        ],
        "b.csv": [
            (("STANDARD", "sample road 12"),),
            (("STANDARD", "café alley 9"), ("NATIVE", "架空通り")),
            (),
        ],
    }
    seen = set()
    singleton_chunks = []
    for path in manifest["source_manifests"]:
        published = json.loads((output / path).read_bytes())
        name = published["source_file"]
        assert name not in seen
        seen.add(name)
        rows, links = [], []
        for chunk in published["chunks"]:
            run._verify_receipt(output, chunk)
            rows.extend(pq.read_table(output / chunk["rows"]["path"]).to_pylist())
            links.extend(
                pq.read_table(output / chunk["request_map"]["path"]).to_pylist()
            )
            if chunk["chunk_kind"] == "OVERSIZED_SINGLETON":
                singleton_chunks.append(
                    (name, chunk["first_record"], chunk["last_record"])
                )
                assert 8388608 < chunk["input_bytes"] <= 16777216
        assert published["expected_source_rows"] == len(rows) == len(originals[name])
        assert [
            {key: row[key] for key in STAGING_COLUMNS} for row in rows
        ] == originals[name]
        assert [row["query_count"] for row in rows] == [
            len(items) for items in expected[name]
        ]
        assert [row["processing_status"] for row in rows] == [
            "NOT_YET_PROCESSED" if items else "NO_ELIGIBLE_QUERY"
            for items in expected[name]
        ]
        assert links == [
            {
                "source_file": name,
                "source_logical_record_number": number,
                "stable_source_row_id_v1": originals[name][number - 1][
                    "stable_source_row_id_v1"
                ],
                "representation": role,
                "query_semantic_id": _semantic_id(text),
                "request_execution_id": None,
                "processing_status": "NOT_YET_PROCESSED",
                "reason": "OFFLINE_NO_RESPONSE_SOURCE",
                "response_origin": "NONE",
                "geographic_candidates": [],
            }
            for number, items in enumerate(expected[name], 1)
            for role, text in items
        ]
    assert seen == set(originals)
    assert singleton_chunks == [("b.csv", 2, 2)]


def test_approved_pilot_publishes_and_reopens_with_singleton(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stage1, campaign, originals = _approved_fixture(tmp_path, monkeypatch)
    first = pilot.execute_pilot(stage1, campaign, commit="1" * 40, approved_pair=True)
    assert first["pilot_outcome"] == "PILOT_VERIFIED"
    assert first["verified_file_row_counts"] == [2, 3]
    assert first["checkpointed_rows"] == first["representation_links"] == 5
    assert first["published_source_files"] == 2
    assert first["unique_semantic_requests"] == 3
    assert first["unique_request_executions"] == 0
    assert first["cross_file_shared_requests"] == 1
    assert first["verified_originals_links_and_resume"] is True
    resource = json.loads(
        (campaign / "resource-check-synthetic-pilot-test.json").read_bytes()
    )
    assert resource["requested_memory_bytes"] == 8 * 1024**3
    assert (
        0
        < resource["estimated_working_memory_bytes"]
        < resource["requested_memory_bytes"]
    )
    assert len(resource["largest_declared_row_group_bytes"]) == 2
    selection = json.loads((campaign / "selection.json").read_bytes())
    output = campaign / "cleaned-with-planned-requests"
    binding = json.loads((output / "manifest.json").read_bytes())["binding"]
    for record in (selection, binding):
        assert record["chunk_bytes"] == 8388608
        assert record["oversized_record_policy"] == {
            "version": "decoded_utf8_singleton_v1",
            "ceiling_bytes": 16777216,
        }
    _assert_approved_publication(output, originals)
    # A subsequent allocation may reopen the completed binding. The fixture
    # changes only the job identifier for its job-specific receipts.
    before = {path: run._sha(path) for path in output.rglob("*") if path.is_file()}
    monkeypatch.setenv("SLURM_JOB_ID", "synthetic-pilot-resume")
    reopened = pilot.execute_pilot(
        stage1, campaign, commit="1" * 40, approved_pair=True
    )
    assert reopened["commit_manifest_sha256"] == first["commit_manifest_sha256"]
    assert reopened["checkpointed_rows"] == first["checkpointed_rows"]
    _assert_approved_publication(output, originals)
    assert {
        path: run._sha(path) for path in output.rglob("*") if path.is_file()
    } == before


def test_approved_pilot_memory_failure_precedes_row_scan(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stage1, campaign, _ = _approved_fixture(tmp_path, monkeypatch)
    monkeypatch.setenv("SLURM_MEM_PER_NODE", "256")

    def unexpected_decode(*_: Any) -> None:
        pytest.fail("row decoder called before memory admission")

    monkeypatch.setattr(inputs, "verified_rows", unexpected_decode)
    with pytest.raises(
        inputs.DeliveryError, match="INSUFFICIENT_MEMORY_FOR_PILOT_ESTIMATE"
    ):
        pilot.execute_pilot(stage1, campaign, commit="1" * 40, approved_pair=True)
    resource = json.loads(
        (campaign / "resource-check-synthetic-pilot-test.json").read_bytes()
    )
    assert (
        resource["estimated_working_memory_bytes"] > resource["requested_memory_bytes"]
    )
    assert not (campaign / "cleaned-with-planned-requests").exists()


def test_approved_pilot_rejects_late_record_before_delivery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The last row has fewer than 16 MiB code points but exceeds 16 MiB
    # after UTF-8 accounting. Country eligibility must not skip the check.
    stage1, campaign, _ = _approved_fixture(
        tmp_path,
        monkeypatch,
        late_record="界" * (6 * 1024**2),
    )
    verified_rows = inputs.verified_rows
    seen = []

    def record_decoded(source: Any, scope: str) -> Iterator[Any]:
        for row in verified_rows(source, scope):
            seen.append(row["id"])
            yield row

    def unexpected_delivery(*_: Any) -> None:
        pytest.fail("delivery called with an inadmissible record")

    monkeypatch.setattr(inputs, "verified_rows", record_decoded)
    monkeypatch.setattr(run, "stage1_offline", unexpected_delivery)
    with pytest.raises(inputs.DeliveryError) as error:
        pilot.execute_pilot(stage1, campaign, commit="1" * 40, approved_pair=True)
    assert str(error.value) == "SINGLE_RECORD_EXCEEDS_SINGLETON_BYTE_CEILING"
    assert seen == ["a1", "a2", "b1", "b2", "b3"]
    assert (campaign / "resource-check-synthetic-pilot-test.json").is_file()
    assert not (campaign / "selection.json").exists()
    assert not (campaign / "cleaned-with-planned-requests").exists()
