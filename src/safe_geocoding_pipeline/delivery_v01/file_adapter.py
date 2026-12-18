"""Closed v0.1 projection to S14.2. No B2, label or geographic fixture input."""

from __future__ import annotations

import json
from functools import lru_cache
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

from ..matching_v01 import authority, boundary, engine, publication, stream
from ..matching_v01 import model as geo
from ..matching_v01.model import Row, check, identity
from ..scoring_v01 import artifact, delivery, development, policy
from . import file_fixture as fixture
from . import inputs, model, response_capture, response_snapshot, responses, run

SCHEMAS = {**delivery.SCHEMAS, **publication.SCHEMAS}
VERSION = "SYNTHETIC_WHOLE_FILES_V1"
Hit = Callable[[str], None]


def pins(root: Path) -> Row:
    return {
        path: geo.sha(response_snapshot.read_checked(root, path)).hex()
        for path in (
            "offline/manifest.json",
            "capture/manifest.json",
            "capture/candidate-index.json",
            "capture/replay-index.json",
            "capture/campaign/closure.json",
        )
    }


def admit(root: Path, plan: model.Plan, saved: Row) -> artifact.Admitted:
    check(saved == pins(root), "CAPTURE_CHANGED")
    offline = root / "offline"
    manifest = json.loads(response_snapshot.read_checked(offline, "manifest.json"))
    check(
        model.json_text(manifest["binding"]) == model.json_text(run._binding(plan)),
        "PLAN_CHANGED",
    )
    check(
        0 < manifest["summary"]["unique_semantic_requests"] <= fixture.MAX_KEYS,
        "FIXTURE_WORKLOAD",
    )
    a = artifact.admit(
        offline,
        saved["offline/manifest.json"],
        root / "capture",
        saved["capture/manifest.json"],
        saved["capture/campaign/closure.json"],
    )
    check(
        a.profile == fixture.PROFILE.binding()
        and a.executions.keys() == a.snapshot.requests.keys()
        and len(a.executions) == manifest["summary"]["unique_semantic_requests"],
        "PROFILE_OR_MEMBERSHIP",
    )
    for q, work in a.work.items():
        outcome = a.outcomes[q]
        check(
            work.target
            and outcome.attempts == 1
            and outcome.status
            in (model.Status.CANDIDATES_RETURNED, model.Status.NO_RETURNED_RESULT)
            and outcome.response_sha == geo.sha(fixture.body(work.target)),
            "INCOMPLETE_OR_CHANGED_RESPONSE",
        )
    return a


def _originals(plan: model.Plan) -> Iterator[Row]:
    for src in plan.sources:
        for original in inputs.verified_rows(src, plan.scope):
            row, requests = model.project(original, plan.countries)
            row["query_count"] = len(requests)
            yield row


def index(
    a: artifact.Admitted,
    plan: model.Plan,
    spatial: stream.GeographicIndex,
    hit: Hit,
    verify: bool,
) -> Row:
    """Check all overlays including their epilogue before deciding even the first file."""
    originals = _originals(plan) if verify else None

    # The index reads feature/normalized provider values only. Resolve these once
    # per original K, without source anchors. No row score or decision uses this cache.
    @lru_cache(maxsize=128)
    def features(q: bytes) -> list[policy.CandidateScore]:
        return [
            policy._evaluate(feature, q, policy.Evidence(), defaultdict(list))
            for feature in a.candidates[a.work[q].execution_id]
        ]

    db = spatial.db
    db.execute(
        "create table links_by_file(q blob,name text,primary key(q,name)) without rowid"
    )
    totals: Counter[str] = Counter()
    for name, original, rows, links, _ in artifact.chunks(a):
        check(
            0 < len(rows) <= plan.chunk_rows and len(links) <= 2 * len(rows),
            "CHUNK_BOUND",
        )
        by_row: dict[geo.Occurrence, set[bytes]] = defaultdict(set)
        for link in links:
            q = link["query_semantic_id"]
            by_row[identity(link)].add(q)
            check(q in a.executions, "UNREGISTERED_QUERY")
            db.execute("insert or ignore into links_by_file values(?,?)", (q, name))
        for row in rows:
            if originals is not None:
                source = next(originals, None)
                check(
                    source is not None
                    and all(
                        row[k] == v
                        for k, v in source.items()
                        if k != "reason" or not source["query_count"]
                    ),
                    "SOURCE_PROJECTION_CHANGED",
                )
            r = identity(row)
            queries = by_row.pop(r, set())
            members = [c for q in sorted(queries) for c in features(q)]
            spatial.index_candidates(r, members, geo.Authority())
            totals.update(
                rows=1,
                eligible=int(bool(queries)),
                occurrence_requests=len(queries),
                associations=len(members),
            )
        check(not by_row, "ORPHAN_REQUEST")
        hit("mapping")
    check(originals is None or next(originals, None) is None, "MISSING_SOURCE")
    features.cache_clear()
    distinct, shared = db.execute(
        "select count(*),coalesce(sum(n>1),0) from (select count(*) n from links_by_file group by q)"
    ).fetchone()
    check(
        distinct == len(a.executions)
        and totals["rows"] == sum(s.rows for s in plan.sources),
        "OCCURRENCE_OR_EXECUTION_COVERAGE",
    )
    spatial.finish()
    groups, blocked, count = spatial.db.execute(
        "select count(*),sum(blocked),sum(size) from groups"
    ).fetchone()
    check(count == totals["associations"], "SPATIAL_MEMBERSHIP")
    return {
        **totals,
        "distinct_requests": distinct,
        "shared_across_files": shared,
        "executions": len(a.executions),
        "request_links": a.summary["request_links"],
        "features": a.summary["candidate_rows"],
        "physical_groups": groups,
        "blocked_groups": blocked,
        "requests_by_status": dict(Counter(o.status for o in a.outcomes.values())),
    }


def project(
    a: artifact.Admitted,
    spatial: stream.GeographicIndex,
    binding: Row,
    original: Row,
    published: Row,
    rows: list[Row],
    planned: list[Row],
    hit: Hit,
) -> dict[str, list[Row]]:
    """One bounded batch, one actual scorer invocation per R. Raw bodies stay in capture."""
    results = []
    asset = geo.digest(binding)
    score_asset = geo.digest((asset, geo.SCORER))
    # Bind the full closed projection once per batch. Packet.proof still
    # covers each R, all original K and their response and feature hashes.
    row_binding = {"domain": VERSION, "projection_binding_sha256": asset.hex()}
    links = responses._overlay(
        rows, planned, a.work, a.outcomes, response_capture.FIXTURE_ORIGIN
    )

    def consume(row: Row, group: list[Row], scored: policy.ScoredRow) -> None:
        executions = {
            link["query_semantic_id"]: a.executions[link["query_semantic_id"]]
            for link in group
        }
        evidence = development.DevelopmentRow(
            row, tuple(group), executions, (), scored, row_binding
        )
        packet = boundary.bind(evidence, {}, policy.Evidence(), geo.Authority())
        authority.validate(packet)
        result = engine.decide(
            packet, "SYNTHETIC", spatial.reuse, asset, score_asset, spatial.quarantined
        )
        publication.checks(result, "SYNTHETIC")
        check(
            identity(result.decision) == identity(row)
            and not result.decision["point_usable"],
            "UNSUPPORTED_RELEASE",
        )
        results.append(result)

    chunk = delivery._projection(
        a, original, published, rows, links, {}, observe=consume
    )
    hit("scoring")
    for name in publication.SCHEMAS:
        chunk[name] = list(publication.records(results, name))
    check(
        [identity(r) for r in chunk["decision"]] == [identity(r) for r in rows],
        "SOURCE_ORDER",
    )

    def key(r: Row) -> tuple[Any, ...]:
        return (
            identity(r),
            r["request_execution_id"],
            r["pelias_rank"],
            r["query_semantic_id"],
            r["score_position"],
            r["evidence_tie_group"],
        )

    check(
        [key(r) for r in chunk["score_candidate"]]
        == [key(r) for r in chunk["assessment"]],
        "CANDIDATE_JOIN",
    )
    return chunk
