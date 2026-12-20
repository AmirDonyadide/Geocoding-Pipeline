"""Small born-synthetic reconciliation and tamper checks; no external inputs."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from operational_reconciliation import reconcile
from safe_geocoding_pipeline.delivery_v01 import file_publication, files
from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.matching_v01.model import Invalid


def tree_digest(root: Path) -> dict[str, str]:
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*")
        if path.is_file()
    }


@pytest.mark.parametrize("workload", ["mixed", "diverse", "equivalence"])
def test_reconcile_complete_synthetic_relations(tmp_path: Path, workload: str) -> None:
    root = tmp_path / workload
    result = files.execute(root, 16, workload=workload)
    before = tree_digest(root)
    counts = reconcile(root, result["manifest_sha256"])
    assert tree_digest(root) == before
    for key in (
        "rows",
        "eligible",
        "request_links",
        "distinct_requests",
        "shared_across_files",
        "associations",
        "features",
        "partitions",
        "executions",
    ):
        assert counts[key] == result["totals"][key]
    assert counts["rows"] == 64
    assert counts["repeated_file_copies"] == (0 if workload == "diverse" else 1)
    assert counts["repeated_coordinates"] > 0
    assert counts["empty_requests"] > 0
    assert counts["no_query_rows"] == result["totals"]["statuses"]["NO_QUERY"]
    assert counts["empty_rows"] == result["totals"]["statuses"]["EMPTY"]
    with pytest.raises((Invalid, DeliveryError)):
        reconcile(root, "0" * 64)


@pytest.mark.parametrize("isolate_relation_check", [False, True])
def test_changed_occurrence_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, isolate_relation_check: bool
) -> None:
    root = tmp_path / "mixed"
    result = files.execute(root, 8, workload="mixed")
    pin = result["manifest_sha256"]
    if isolate_relation_check:
        # Isolate our membership check from the existing artifact hash verifier.
        verified = files.verify(root, pin)
        monkeypatch.setattr(files, "verify", lambda *_: verified)
    manifest = file_publication.sealed(root, pin)
    part = manifest["files"]["east_copy.csv"]["chunks"][0]["parts"]["decision"]
    path = root / part["path"]
    table = pq.ParquetFile(path).read()
    rows = table.to_pylist()
    rows[0]["source_file"] = "east.csv"
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
    with pytest.raises((Invalid, DeliveryError)):
        reconcile(root, pin)


def test_changed_original_is_rejected(tmp_path: Path) -> None:
    root = tmp_path / "mixed"
    result = files.execute(root, 8, workload="mixed")
    path = root / "inputs" / "east.csv"
    path.write_bytes(path.read_bytes().replace(b"000,", b"999,", 1))
    with pytest.raises((Invalid, DeliveryError)):
        reconcile(root, result["manifest_sha256"])
