"""Bounded invented metadata through the real per-file offline delivery path.

These tests replace only the existing synthetic source generator. Admission,
record/chunk ceilings, capture, scoring, S14 publication and reopening stay live.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
import csv
import io
import json
from pathlib import Path
import sqlite3
import tempfile
from typing import Any

import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import file_fixture, files, run
from safe_geocoding_pipeline.delivery_v01 import file_publication as publication
from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.delivery_v01.model import Plan
from safe_geocoding_pipeline.raw_csv import SOURCE_COLUMNS


@pytest.fixture
def invented_metadata(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> Callable[[str], None]:
    """Inject invented CSV bytes through the fixture's existing generate argument."""
    temporary = tmp_path / "private-tmp"
    temporary.mkdir(mode=0o700)
    monkeypatch.setenv("TMPDIR", str(temporary))
    monkeypatch.setattr(tempfile, "tempdir", str(temporary))
    original_plan = file_fixture.plan
    original_lines = file_fixture.lines
    metadata = ""

    def generate(file: int, count: int) -> Iterator[bytes]:
        # Read only the existing in-memory invented fixture, before substitution.
        source = io.StringIO(b"".join(original_lines(file, count)).decode(), newline="")
        output = io.StringIO(newline="")
        writer = csv.DictWriter(output, fieldnames=SOURCE_COLUMNS)
        writer.writeheader()
        for number, row in enumerate(csv.DictReader(source)):
            if number == 0:
                row["location_information"] = metadata
            writer.writerow(row)
        yield output.getvalue().encode("utf-8")

    def plan(root: Path, count: int, writing: bool, hit: Callable[[str], None]) -> Plan:
        return original_plan(root, count, writing, hit, generate=generate)

    monkeypatch.setattr(file_fixture, "plan", plan)

    def install(value: str) -> None:
        nonlocal metadata
        metadata = value

    return install


def _rows(root: Path, part: dict[str, Any]) -> list[dict[str, Any]]:
    return list(pq.ParquetFile(root / part["path"]).read().to_pylist())


def test_large_metadata_reaches_scores_decisions_and_reopening(
    tmp_path: Path,
    invented_metadata: Callable[[str], None],
) -> None:
    # About 384 KiB of UTF-8: larger than the existing ~96 kB example, tiny row count.
    large = 'Δ,"\n' + "界" * (128 * 1024) + "\nEND"
    assert len(large.encode("utf-8")) > 4 * 96000
    invented_metadata("invented-control-metadata")
    control_root = tmp_path / "control"
    control_report = files.execute(control_root, 8)
    control_manifest = publication.sealed(
        control_root, control_report["manifest_sha256"]
    )
    invented_metadata(large)
    root = tmp_path / "delivery"
    report = files.execute(root, 8)
    pin = report["manifest_sha256"]
    assert report["totals"]["rows"] == 32
    manifest = publication.sealed(root, pin)
    assert report["totals"]["counts"]["decision"] == 32
    assert report["totals"]["counts"]["score_row"] == 32
    assert report["totals"]["counts"]["score_candidate"] > 0

    # The original metadata remains exact in every original file's bound snapshot.
    snapshots = list((root / "offline" / "files").glob("*/manifest.json"))
    assert len(snapshots) == len(file_fixture.FILES)
    for receipt in snapshots:
        source = json.loads(receipt.read_bytes())
        records = [
            row
            for chunk in source["chunks"]
            for row in _rows(root / "offline", chunk["rows"])
        ]
        assert len(records) == 8
        assert records[0]["location_information"] == large
        assert records[0]["location_information"].encode() == large.encode()
        assert records[0]["postcode"] == "01234"
        assert records[3]["street_address_line_1_native"] == "東京通り 八"

    # Same supplied address on adjacent source occurrences; only ID and metadata differ.
    # Compare actual published scoring and S14 scientific fields, retaining source IDs.
    for name in file_fixture.FILES:
        (chunk,) = manifest["files"][name]["chunks"]
        scores = _rows(root, chunk["parts"]["score_candidate"])
        decisions = _rows(root, chunk["parts"]["decision"])
        keys = (
            "pelias_rank",
            "score_position",
            "exact_points",
            "strong_contradictions",
            "evidence_tie_group",
        )
        scored = [
            [
                tuple(c[k] for k in keys)
                for c in scores
                if c["source_logical_record_number"] == n
            ]
            for n in (1, 2)
        ]
        assert scored[0] and scored[0] == scored[1]
        fields = (
            "decision_status",
            "granularity",
            "selected_entity",
            "reasons",
            "geometry_class",
            "point_usable",
            "longitude",
            "latitude",
            "uncertainty",
        )
        assert {k: decisions[0][k] for k in fields} == {
            k: decisions[1][k] for k in fields
        }
        assert [d["source_logical_record_number"] for d in decisions] == list(
            range(1, 9)
        )

        # A second full run changes metadata alone, with provider IDs unchanged.
        (control_chunk,) = control_manifest["files"][name]["chunks"]
        baseline_scores = _rows(control_root, control_chunk["parts"]["score_candidate"])
        baseline_decisions = _rows(control_root, control_chunk["parts"]["decision"])
        assert [tuple(c[k] for k in keys) for c in scores] == [
            tuple(c[k] for k in keys) for c in baseline_scores
        ]
        assert [{k: d[k] for k in fields} for d in decisions] == [
            {k: d[k] for k in fields} for d in baseline_decisions
        ]

    committed = {p: run._sha(p) for p in root.glob("files/*/*/part-*/*.parquet")}
    assert committed
    reopened = files.verify(root, pin)
    assert reopened["verified"] and reopened["totals"] == report["totals"]
    assert {p: run._sha(p) for p in committed} == committed
    assert tmp_path.joinpath("private-tmp").stat().st_mode & 0o777 == 0o700


def test_unchanged_decoded_record_guard_refuses_oversized_metadata(
    tmp_path: Path,
    invented_metadata: Callable[[str], None],
) -> None:
    # This route has an 8 MiB *decoded record* ceiling, including all fields and
    # framing, with no singleton allowance. This is not a universal field limit.
    ceiling = Plan.__dataclass_fields__["chunk_bytes"].default
    assert ceiling == 8 * 1024**2
    assert Plan.__dataclass_fields__["singleton_bytes"].default is None
    invented_metadata("x" * (ceiling + 1))
    root = tmp_path / "refused"
    with pytest.raises(DeliveryError, match="SINGLE_RECORD_EXCEEDS_CHUNK_BYTE_BUDGET"):
        files.execute(root, 8)
    assert not (root / "_COMMITTED").exists()
    assert not (root / "capture").exists()
    assert not (root / "files").exists()
    with sqlite3.connect(root / "offline" / "registry.sqlite") as db:
        assert db.execute("select count(*) from chunks").fetchone() == (0,)
    (failure,) = root.glob("failure-*.json")
    assert (
        json.loads(failure.read_bytes())["reason"]
        == "SINGLE_RECORD_EXCEEDS_CHUNK_BYTE_BUDGET"
    )
