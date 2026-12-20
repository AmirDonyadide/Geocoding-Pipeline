"""Read-only relation reconciliation for completed, born-synthetic file rehearsals.

``reconcile(root, pin)`` first runs the existing pinned full reopen verifier.
It then counts independent source occurrences and joins, without scoring again.
Repeated coordinates count excess *distinct execution/rank candidates* at equal
exact (longitude, latitude) pairs, not repeated map-back copies. They confer no
point usability. Repeated file copies count excess files with identical bytes.
Scratch created by the existing verifier stays outside the sealed run tree.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from safe_geocoding_pipeline.delivery_v01 import (
    diversity,
    file_fixture,
    file_publication,
    files,
    inputs,
    partitions,
    response_snapshot,
)
from safe_geocoding_pipeline.matching_v01.model import check, identity
from safe_geocoding_pipeline.raw_csv import SOURCE_COLUMNS


def _read(root: Path, receipt: dict[str, Any]) -> list[dict[str, Any]]:
    path = response_snapshot.inside(root, receipt["path"])
    rows: list[dict[str, Any]] = (
        pq.ParquetFile(path, page_checksum_verification=True).read().to_pylist()
    )
    return rows


def reconcile(root: Path, pin: str) -> dict[str, int]:
    """Verify a mixed/diverse/equivalence run and independently reconcile counts.

    Requires the original runtime/code binding and an externally retained pin.
    Rejects changed inputs, identities, outputs, or an incomplete publication.
    All returned values are independent relation counts checked against reopened
    totals where those totals exist. ``no_query_rows`` and ``empty_rows`` count
    source occurrences; ``empty_requests`` counts distinct empty executions.
    """
    inputs.reject_holdout(root)
    root = root.resolve(strict=True)
    inputs.reject_holdout(root)
    config = files.existing(root)
    check(
        config["version"] == partitions.VERSION
        and config["workload"] in {"mixed", "diverse", "equivalence"},
        "RECONCILIATION_SYNTHETIC_PARTITIONED_ONLY",
    )
    verified = files.verify(root, pin)
    manifest = file_publication.sealed(root, pin)
    check(verified["verified"] is True, "RECONCILIATION_NOT_VERIFIED")
    plan = diversity.plan(
        root, config["rows_per_file"], False, files.quiet, config["workload"]
    )
    check(plan.scope == inputs.SYNTHETIC_SCOPE, "RECONCILIATION_SCOPE")
    offline = root / "offline"
    snapshot_pin = manifest["binding"]["upstream"]["offline/manifest.json"]
    snapshot = response_snapshot.open_snapshot(offline, snapshot_pin, plan.scope)

    # One global capture per semantic query and execution, including empties.
    captures: dict[bytes, dict[str, Any]] = {}
    executions: set[bytes] = set()
    features: dict[tuple[bytes, int], dict[str, Any]] = {}
    coordinates: Counter[tuple[float, float]] = Counter()
    closure = json.loads(response_snapshot.read_checked(root, "capture/closure.json"))
    for ordinal in range(len(closure["partitions"])):
        path = response_snapshot.inside(root, f"capture/{ordinal:06d}.parquet")
        for capture in pq.ParquetFile(path).read().to_pylist():
            q, execution = capture["query_semantic_id"], capture["request_execution_id"]
            check(
                q not in captures and execution not in executions,
                "RECONCILIATION_DUPLICATE_EXECUTION",
            )
            captures[q] = capture
            executions.add(execution)
            for rank, feature in enumerate(json.loads(capture["raw"])["features"], 1):
                features[execution, rank] = feature
                coordinates[tuple(feature["geometry"]["coordinates"])] += 1
    check(set(captures) == set(snapshot.requests), "RECONCILIATION_REQUEST_MEMBERSHIP")

    stats: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    request_files: dict[bytes, set[str]] = defaultdict(set)
    represented_features: set[tuple[bytes, int]] = set()
    occurrences: set[tuple[Any, ...]] = set()
    copy_members: dict[str, list[list[tuple[Any, ...]]]] = defaultdict(list)
    for source, original_manifest in zip(plan.sources, snapshot.manifests, strict=True):
        name = source.source_file
        check(name == original_manifest["source_file"], "RECONCILIATION_FILE_ORDER")
        originals = iter(inputs.verified_rows(source, plan.scope))
        local_members: list[tuple[Any, ...]] = []
        for original_chunk, chunk in zip(
            original_manifest["chunks"], manifest["files"][name]["chunks"], strict=True
        ):
            original_rows, planned_links = response_snapshot.read_chunk(
                offline, original_chunk
            )
            relation = {
                key: _read(root, chunk["parts"][key])
                for key in (
                    "score_row",
                    "decision",
                    "score_request_link",
                    "score_candidate",
                    "assessment",
                    "score_candidate_link",
                )
            }
            keys = []
            for row in original_rows:
                original = next(originals)
                key = identity(original)
                check(
                    key == identity(row) and key not in occurrences,
                    "RECONCILIATION_ORIGINAL_IDENTITY",
                )
                check(
                    all(original[k] == row[k] for k in SOURCE_COLUMNS),
                    "RECONCILIATION_ORIGINAL_VALUES",
                )
                occurrences.add(key)
                keys.append(key)
                local_members.append(key[1:])
            for kind in ("score_row", "decision"):
                check(
                    [identity(r) for r in relation[kind]] == keys,
                    "RECONCILIATION_ROW_MEMBERSHIP",
                )
                check(
                    [r["id"] for r in relation[kind]]
                    == [r["id"] for r in original_rows],
                    "RECONCILIATION_PROVIDER_ID",
                )

            def link_key(row: dict[str, Any]) -> tuple[Any, ...]:
                return identity(row), row["representation"], row["query_semantic_id"]

            links = relation["score_request_link"]
            check(
                Counter(map(link_key, links)) == Counter(map(link_key, planned_links)),
                "RECONCILIATION_LINK_MULTIPLICITY",
            )
            by_row: dict[tuple[Any, ...], set[bytes]] = defaultdict(set)
            by_execution: dict[tuple[Any, ...], list[bytes]] = defaultdict(list)
            for link in links:
                q = link["query_semantic_id"]
                capture = captures[q]
                check(
                    link["request_execution_id"] == capture["request_execution_id"]
                    and link["response_sha256"] == capture["response_sha256"],
                    "RECONCILIATION_EXECUTION_MAP",
                )
                request_files[q].add(name)
                by_row[identity(link)].add(q)
                by_execution[identity(link), link["request_execution_id"]].append(
                    link["link_id"]
                )
            check(
                len({(identity(r), r["link_id"]) for r in links}) == len(links),
                "RECONCILIATION_DUPLICATE_LINK",
            )
            candidates = relation["score_candidate"]
            expected_candidate_links: Counter[tuple[Any, ...]] = Counter()
            candidate_keys = []
            candidate_counts: Counter[tuple[Any, ...]] = Counter()
            for candidate in candidates:
                row_key = identity(candidate)
                execution, rank = (
                    candidate["request_execution_id"],
                    candidate["pelias_rank"],
                )
                q = candidate["query_semantic_id"]
                check(
                    q in by_row[row_key]
                    and execution == captures[q]["request_execution_id"],
                    "RECONCILIATION_CANDIDATE_REQUEST",
                )
                feature = features[execution, rank]
                nested = candidate["candidate"]
                check(
                    nested["rank"] == rank
                    and nested["request_execution_id"] == execution
                    and nested["response_sha256"] == captures[q]["response_sha256"],
                    "RECONCILIATION_CANDIDATE_IDENTITY",
                )
                check(
                    [nested["longitude"], nested["latitude"]]
                    == feature["geometry"]["coordinates"],
                    "RECONCILIATION_COORDINATES",
                )
                candidate_counts[row_key] += 1
                check(
                    candidate["score_position"] == candidate_counts[row_key],
                    "RECONCILIATION_SCORE_POSITION",
                )
                candidate_keys.append(
                    (row_key, execution, rank, candidate["score_position"])
                )
                represented_features.add((execution, rank))
                expected_candidate_links.update(
                    (row_key, execution, rank, link)
                    for link in by_execution[row_key, execution]
                )
            check(
                len({key[:3] for key in candidate_keys}) == len(candidate_keys),
                "RECONCILIATION_DUPLICATE_CANDIDATE",
            )
            expected_members = {
                (key, captures[q]["request_execution_id"], rank)
                for key in keys
                for q in by_row[key]
                for rank in range(
                    1, len(json.loads(captures[q]["raw"])["features"]) + 1
                )
            }
            check(
                {key[:3] for key in candidate_keys} == expected_members,
                "RECONCILIATION_CANDIDATE_MEMBERSHIP",
            )
            check(
                candidate_keys
                == [
                    (
                        identity(r),
                        r["request_execution_id"],
                        r["pelias_rank"],
                        r["score_position"],
                    )
                    for r in relation["assessment"]
                ],
                "RECONCILIATION_RANK_ALIGNMENT",
            )
            check(
                expected_candidate_links
                == Counter(
                    (
                        identity(r),
                        r["request_execution_id"],
                        r["pelias_rank"],
                        r["link_id"],
                    )
                    for r in relation["score_candidate_link"]
                ),
                "RECONCILIATION_CANDIDATE_LINKS",
            )
            for scored, decision in zip(
                relation["score_row"], relation["decision"], strict=True
            ):
                key = identity(scored)
                check(
                    scored["candidate_count"] == candidate_counts[key],
                    "RECONCILIATION_CANDIDATE_COUNT",
                )
                status = decision["decision_status"]
                check(
                    (status == "NO_QUERY") == (not by_row[key]),
                    "RECONCILIATION_NO_QUERY",
                )
                check(
                    (status == "EMPTY")
                    == (bool(by_row[key]) and not candidate_counts[key]),
                    "RECONCILIATION_EMPTY",
                )
                statuses[status] += 1
                stats["eligible"] += bool(by_row[key])
            stats.update(
                rows=len(keys), request_links=len(links), associations=len(candidates)
            )
        check(next(originals, None) is None, "RECONCILIATION_MISSING_ORIGINAL")
        copy_members[source.source_sha256].append(local_members)
    check(tuple(manifest["files"]) == file_fixture.FILES, "RECONCILIATION_FILES")
    check(
        set(request_files) == set(captures) and represented_features == set(features),
        "RECONCILIATION_GLOBAL_MAP_BACK",
    )
    for copies in copy_members.values():
        check(
            all(members == copies[0] for members in copies),
            "RECONCILIATION_COPY_OCCURRENCES",
        )
    stats.update(
        distinct_requests=len(captures),
        executions=len(executions),
        shared_across_files=sum(len(names) > 1 for names in request_files.values()),
        partitions=len(closure["partitions"]),
        features=len(features),
        repeated_file_copies=sum(len(copies) - 1 for copies in copy_members.values()),
        repeated_coordinates=sum(coordinates.values()) - len(coordinates),
        empty_requests=sum(
            not json.loads(c["raw"])["features"] for c in captures.values()
        ),
        no_query_rows=statuses["NO_QUERY"],
        empty_rows=statuses["EMPTY"],
    )
    totals = verified["totals"]
    check(
        all(
            stats[k] == totals[k]
            for k in (
                "rows",
                "eligible",
                "request_links",
                "associations",
                "distinct_requests",
                "executions",
                "shared_across_files",
                "partitions",
                "features",
            )
        ),
        "RECONCILIATION_TOTALS",
    )
    check(dict(statuses) == totals["statuses"], "RECONCILIATION_STATUSES")
    return dict(stats)
