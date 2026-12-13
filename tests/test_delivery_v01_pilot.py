from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import inputs, model, pilot, run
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


def test_pilot_reopens_originals_and_shared_requests(
    tmp_path: Path, monkeypatch
) -> None:
    for module in (inputs, run, pilot):
        monkeypatch.setattr(module, "require_goethe_nhr_slurm", lambda _: None)
    for module in (run, pilot):
        monkeypatch.setattr(module, "validate_stage03_runtime", lambda: None)
    monkeypatch.setenv("SLURM_JOB_ID", "synthetic-pilot-test")
    stage1 = tmp_path / "accepted"
    stage1.mkdir(mode=0o700)
    (stage1 / "data").mkdir(mode=0o700)
    entries = []
    for name, countries in (("a.csv", ["  us ", ""]), ("b.csv", ["US", "ZZ"])):
        entry = _entry(name, len(countries))
        path = stage1 / entry["output_file"]
        source_hash = hashlib.sha256(name.encode()).hexdigest()
        source = inputs.Source(name, source_hash, len(countries), path, "0" * 64)
        rows = [
            dict.fromkeys(SOURCE_COLUMNS, "")
            | {
                "postcode": "00123",
                "country_iso_code": country,
                "street_address_line_1": "A test road",
                "street_address_line_1_native": "A test road",
            }
            | inputs.provenance(source, i)
            for i, country in enumerate(countries, 1)
        ]
        pq.write_table(pa.Table.from_pylist(rows, schema=base_staging_schema()), path)
        path.chmod(0o600)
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
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(pilot, "require_goethe_nhr_slurm", lambda _: None)
    monkeypatch.setattr(pilot, "validate_stage03_runtime", lambda: None)
    monkeypatch.setenv("SLURM_JOB_ID", "synthetic-pilot-preflight")

    def read_metadata_only(_, *, approved_pair=False):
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
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(pilot, "require_goethe_nhr_slurm", lambda _: None)
    monkeypatch.setattr(pilot, "validate_stage03_runtime", lambda: None)
    monkeypatch.setenv("SLURM_JOB_ID", "synthetic-wrong-pair")

    def read_metadata_only(_, *, approved_pair=False):
        assert approved_pair
        raise pilot.WrongApprovedPair((48_583, 99_999))

    def shard_preflight(*_):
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
