"""Exercise the fixed synthetic reviewer API and its restricted CLI boundary."""

import json
from pathlib import Path
import tempfile
from typing import Any

import pytest

import reviewer_rehearsal as rehearsal
from safe_geocoding_pipeline.matching_v01 import model


@pytest.fixture
def result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> rehearsal.RehearsalResult:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setenv("PROJ_NETWORK", "OFF")
    return rehearsal.rehearse()


@pytest.mark.parametrize("stage", ["stage13", "stage14"])
def test_reviewer_packet_privacy_and_blank_answers(
    stage: str, result: rehearsal.RehearsalResult
) -> None:
    root = result.output_directory / stage
    report = json.loads((root / "checks/report.json").read_text())
    private = json.loads((root / "custodian/private-map.json").read_text())
    assert private
    for who in ("reviewer-a", "reviewer-b"):
        directory = root / who
        for path in directory.iterdir():
            document: Any = json.loads(path.read_text())
            if path.name.startswith("blank-"):
                key = "relevance" if stage == "stage13" else "value"
                assert document
                assert all(row[key] is None for row in document)
                assert all(row["reference_independence"] is None for row in document)
            text = json.dumps(document)
            for field in (
                "source_file", "stable_source_row_id_v1", "pelias_rank", "seed",
                "score_position", "decision_status", "selected_entity",
                "confidence", "raw_feature_sha256",
            ):
                assert f'"{field}"' not in text
    assert result.output_directory.stat().st_mode & 0o777 == 0o700
    for path in root.rglob("*"):
        assert path.stat().st_mode & 0o777 == (0o700 if path.is_dir() else 0o600)
    if stage == "stage13":
        assert report["disagreements"] == 1
        assert report["outcome_counts"]["UNJUDGED"] == 1
    else:
        restored = model.unpack(private)
        pinned = json.loads((root / "custodian/pinned-digests.json").read_text())
        assert model.digest(restored).hex() == pinned["private_map"]
        for case in restored["cases"].values():
            assert isinstance(case["occurrence"], tuple)
            assert isinstance(case["occurrence"][2], bytes)
        identity = (root / "reviewer-a/identity-phase.json").read_text()
        assert '"longitude"' not in identity and '"latitude"' not in identity
        assert not list((root / "reviewer-a").glob("*geometry*"))
        assert (root / "custodian/reviewer-a-geometry-phase.json").is_file()
        assert report["counts"]["NO_QUERY"] == 1
        assert report["positional_errors"] == []


def test_rehearsal_results_and_fresh_runs(
    result: rehearsal.RehearsalResult,
) -> None:
    original = {
        path.relative_to(result.output_directory): path.read_bytes()
        for path in result.output_directory.rglob("*.json")
    }
    second = rehearsal.rehearse()
    assert second.output_directory != result.output_directory
    assert result.stage13_outcomes == second.stage13_outcomes == {
        "RELEVANT": 1, "UNKNOWN": 1, "AMBIGUOUS": 1, "UNJUDGED": 1
    }
    assert result.stage13_disagreements == 1
    assert result.stage14_population == 2
    assert result.stage14_accepted == result.stage14_no_query == 1
    assert result.stage14_precision == result.stage14_label_coverage == 1
    assert result.stage14_positional_errors == 0
    assert result.scientific_acceptance == "OPEN"
    assert all(
        (result.output_directory / relative).read_bytes() == contents
        for relative, contents in original.items()
    )


@pytest.mark.parametrize("args", [
    ["--input", "invented-protected-path"],
    ["--output", "invented-existing-run"],
    ["--population-scope", "DEVELOPMENT"],
    ["--service-url", "https://invalid.example"],
    ["invented-packet.json"],
])
def test_cli_rejects_operational_inputs_before_output_creation(
    args: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    with pytest.raises(SystemExit) as error:
        rehearsal.main(args)
    assert error.value.code == 2
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("symlink", [False, True])
def test_synthetic_writer_refuses_existing_file_or_link(
    symlink: bool, tmp_path: Path
) -> None:
    original = tmp_path / "existing.json"
    original.write_text("invented immutable evidence\n")
    name = "existing.json"
    if symlink:
        name = "linked.json"
        (tmp_path / name).symlink_to(original)
    with pytest.raises(FileExistsError):
        rehearsal._save(tmp_path, name, {"replacement": "forbidden"})
    assert original.read_text() == "invented immutable evidence\n"


def test_cli_summary_and_environment_is_not_serialized(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    sentinel = "invented-sentinel-that-must-not-be-serialized"
    monkeypatch.setenv("REVIEWER_GUIDE_OUT", str(tmp_path / "ignored-output"))
    monkeypatch.setenv("SYNTHETIC_REHEARSAL_SENTINEL_TOKEN", sentinel)
    monkeypatch.setenv("PROJ_NETWORK", "OFF")
    assert rehearsal.main([]) == 0
    output = capsys.readouterr().out
    assert "Synthetic reviewer rehearsal completed." in output
    assert "Stage 14 population 2, accepted 1, no query 1" in output
    assert "Scientific acceptance OPEN" in output
    assert not (tmp_path / "ignored-output").exists()
    assert sentinel not in output
    assert all(sentinel not in path.read_text() for path in tmp_path.rglob("*.json"))
