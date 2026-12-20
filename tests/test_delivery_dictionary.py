"""Reproduce the colleague's joins on the sealed, invented mixed example."""

from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from safe_geocoding_pipeline.delivery_v01 import file_publication, files
from safe_geocoding_pipeline.matching_v01.model import identity

Row = dict[str, Any]


def test_documented_joins_preserve_all_occurrences(tmp_path: Path) -> None:
    root = tmp_path / "mixed"
    issued = files.execute(root, 16, workload="mixed", suggestions=True)
    pin = issued["manifest_sha256"]
    assert files.verify(root, pin)["totals"] == issued["totals"]
    manifest = file_publication.sealed(root, pin)
    schemas = file_publication.schemas(manifest["binding"])
    parts: dict[str, list[Row]] = defaultdict(list)
    for file in manifest["files"].values():
        for chunk in file["chunks"]:
            assert chunk["parts"].keys() == schemas.keys()
            for name, part in chunk["parts"].items():
                table = pq.ParquetFile(root / part["path"]).read()
                assert table.schema.equals(schemas[name], check_metadata=False)
                parts[name].extend(table.to_pylist())

    # Join across all files and chunks, never by file digest or provider ID.
    decisions = {identity(r): r for r in parts["decision"]}
    assert len(decisions) == len(parts["decision"]) == 64
    for name in ("score_row", "suggestion"):
        assert Counter(identity(r) for r in parts[name]) == Counter(decisions.keys())
    assert len({r[2] for r in decisions}) < len(decisions)
    links = {(identity(r), r["link_id"]): r for r in parts["score_request_link"]}
    assert len(links) == len(parts["score_request_link"])

    def key(row: Row) -> tuple[Any, bytes, int]:
        return identity(row), row["request_execution_id"], row["pelias_rank"]

    candidates = {key(r): r for r in parts["score_candidate"]}
    assert len(candidates) == len(parts["score_candidate"]) == 120
    assert Counter(key(r) for r in parts["assessment"]) == Counter(candidates.keys())
    assert {key(r) for r in parts["score_candidate_link"]} == candidates.keys()
    for row in parts["score_candidate_link"]:
        c = candidates[key(row)]
        link = links[identity(row), row["link_id"]]
        assert link["query_semantic_id"] == c["query_semantic_id"]
        assert link["request_execution_id"] == c["request_execution_id"]
        assert link["response_sha256"] == c["candidate"]["response_sha256"]
    counts = Counter(k[0] for k in candidates)
    assert counts.keys() <= decisions.keys()
    for occurrence, decision in decisions.items():
        assert counts[occurrence] == decision["candidate_count"]
        assert not decision["point_usable"]
        assert decision["longitude"] is decision["latitude"] is None
    assert sum(counts[r] == 0 for r in decisions) == 8
