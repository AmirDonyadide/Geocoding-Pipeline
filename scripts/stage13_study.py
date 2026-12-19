"""Fixture-only address truth, paired evaluation and pool diagnostics."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Sequence
from fractions import Fraction
from pathlib import Path
from typing import Any

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_storage as io,
)
from safe_geocoding_pipeline.scoring_v01 import (
    blinded_labels as blind,
    development,
    development_evaluation as paired,
    evaluation as ev,
    experiments,
    grouped,
    policy,
)
from stage13_handoff import Row, encode, require

# Fictional independent geography card keyed by the fixture generator's file and
# record pattern. Never infer a judgment from a hit's score, position or postcode.
TARGETS = ("US/A", "DE/A", "US/A")
GAZETTEER = {
    "synthetic:address:invented-site": "DE/A",
    "synthetic:address:invented-other": "DE/B",
}
SEED = 1320


def target(key: ev.SourceKey) -> str:
    file, number, _ = key
    index = 2 * (number - 1) + ("invented_0.csv", "invented_1.csv").index(file)
    return TARGETS[index % 3]


def _judge(case: Row, reviewer: str) -> Row:
    entity = GAZETTEER.get(case["candidate_address"])
    return dict(
        case_id=case["case_id"],
        relevance=ev.UNKNOWN
        if entity is None
        else ev.RELEVANT
        if entity == case["source_address"]
        else ev.NOT_RELEVANT,
        reason="Fictional geographic entity lookup",
        reference_id="fictional card " + reviewer,
        reference_date="2025-01-01",
        reference_independence="INDEPENDENT",
    )


def _resolve(cases: list[Row], binding: Row) -> tuple[Row, Row]:
    presentation, mapping = blind.prepare(
        cases, binding=binding, population_scope=b.SYNTHETIC, seed=SEED
    )
    a = [_judge(case, "A") for case in presentation["cases"]]
    other = [_judge(case, "B") for case in presentation["cases"]]
    # One deliberately withheld finding exercises third-sheet resolution.
    other[0]["relevance"] = ev.UNKNOWN
    reviews = [
        blind.review(presentation, "fixture A", a),
        blind.review(presentation, "fixture B", other),
    ]
    pins = [b.digest(doc) for doc in reviews]
    adjudication = blind.review(
        presentation,
        "fixture C",
        [_judge(presentation["cases"][0], "C")],
        prior_reviews=pins,
    )
    labels, outcome = blind.resolve(
        presentation,
        mapping,
        reviews,
        binding=binding,
        expected_presentation_sha256=b.digest(presentation),
        expected_map_sha256=b.digest(mapping),
        expected_review_sha256=pins,
        adjudication=adjudication,
        expected_adjudication_sha256=b.digest(adjudication),
    )
    return labels, dict(
        presentation=presentation,
        mapping=mapping,
        reviews=reviews,
        adjudication=adjudication,
        outcome=outcome,
        fictional=True,
        targets=TARGETS,
        gazetteer=GAZETTEER,
    )


def primary(links: Sequence[Row], native_first: bool = False) -> bytes | None:
    families = [("STANDARD", "Q1"), ("NATIVE", "Q2")]
    for role, family in families[::-1] if native_first else families:
        ids = {
            link["query_semantic_id"]
            for link in links
            if link["representation"] == role
            and link["family"] == family
            and link["query_semantic_id"] is not None
        }
        require(len(ids) <= 1, "PRIMARY")
        if ids:
            return bytes(next(iter(ids)))
    return None


def _pairs() -> ev.Results:
    return ev.Results(top={k: ev.PairMetric() for k in (1, 2, 3)})


def fixed_pool(rows: list[development.DevelopmentRow], labels: Row) -> Row:
    """Compare the exact same K multiset. The service defines no inter-query order."""
    truth = {
        (
            ev._source(r, json_input=True),
            bytes.fromhex(r["request_execution_id"]),
            r["pelias_rank"],
        ): r["relevance"]
        for r in labels["labels"]
    }
    union, first = _pairs(), _pairs()
    availability: Counter[str] = Counter()
    changes: Counter[str] = Counter()
    agreement: Counter[str] = Counter()
    dropped: dict[str, Counter[str]] = {
        f: Counter() for f in ("postcode", "street", "house")
    }
    for row in rows:
        ranked = paired._ranking(row)
        source = ranked.source
        semantic = {s.key: s.semantic_id for s in row.score.candidates}

        def label(hit: ev.Hit) -> str:
            return str(truth.get((source, *hit.key), ev.UNJUDGED))

        original = sorted(ranked.hits, key=lambda h: (semantic[h.key], *h.key))
        statuses = [r.status for r in ranked.requests.values()]
        identity = ev._source_record(source)
        union.add(identity, ranked.hits, original, statuses, statuses, label)
        q = primary(row.links)
        if q is not None:
            subset = [h for h in ranked.hits if semantic[h.key] == q]
            status = [ranked.requests[q].status]
            first.add(
                identity,
                subset,
                sorted(subset, key=lambda h: h.key[1]),
                status,
                status,
                label,
            )
        agreement.update(row.score.agreements)
        changes["different_union_order"] += ranked.hits != original
        changes["duplicate_raw_associations"] = (
            changes["duplicate_raw_associations"]
            + len(original)
            - len({h.feature_sha for h in original})
        )
        # Repeated raw features retain all K values. Check the effect of
        # collapsing copies only as a separate availability diagnostic.
        distinct: dict[bytes, str] = {}
        for hit in ranked.hits:
            verdict = label(hit)
            if distinct.setdefault(hit.feature_sha, verdict) != verdict:
                distinct[hit.feature_sha] = ev.AMBIGUOUS
        changes["ambiguous_repeated_features"] += sum(
            x == ev.AMBIGUOUS for x in distinct.values()
        )
        changes["contradictory_candidates"] += sum(bool(h.conflicts) for h in original)
        for hits in ranked.by_request().values():
            changes["different_request_order"] += hits != sorted(
                hits, key=lambda h: h.key[1]
            )
        roles = {
            role: {
                link["query_semantic_id"]
                for link in row.links
                if link["representation"] == role
                and link["query_semantic_id"] is not None
            }
            for role in ("STANDARD", "NATIVE")
        }
        relevant = {semantic[h.key] for h in ranked.hits if label(h) == ev.RELEVANT}
        for name, queries in roles.items():
            availability[name + "_eligible"] += bool(queries)
            availability[name + "_relevant"] += bool(relevant & queries)
            availability["loss_without_" + name] += bool(
                relevant
                and relevant.isdisjoint(
                    set().union(*(v for k, v in roles.items() if k != name))
                )
            )
        availability["shared_role_requests"] += len(roles["STANDARD"] & roles["NATIVE"])
        availability["primary_relevant"] += q in relevant
        availability["native_first_relevant"] += primary(row.links, True) in relevant
        availability["additional_relevant_rows"] += bool(relevant and q not in relevant)
        for field, counter in dropped.items():

            def key(s: policy.CandidateScore) -> tuple[Any, ...]:
                order = s.order
                return (
                    order[0],
                    order[1] + s.evidence[field]["exact_points"],
                    *order[2:],
                )

            shuffled = sorted(row.score.candidates, key=key)
            counter["order_changed"] += shuffled != row.score.candidates
            counter["top1_changed"] += shuffled[:1] != row.score.candidates[:1]
            counter["nonempty_rows"] += bool(shuffled)
            counter["field_credited_rows"] += any(
                s.evidence[field]["exact_points"] for s in shuffled
            )
    return dict(
        union_by_semantic_then_pelias=union.report(),
        within_primary=first.report(),
        order_changes=changes,
        availability_only=availability,
        agreement=agreement,
        remove_field_points_fixed_pool=dropped,
    )


def preregister(reader: Any, root: Path) -> Row:
    """Pick primary from lineage before reading any features. Truth sees no scorer."""
    stored = reader.manifest["publication_bindings"]
    binding: dict[str, Any] = dict(
        stage12_projection_id=stored["response_projection_id"],
        stage12_manifest_sha256=reader.expected_hash.hex(),
        stage11_manifest_sha256=reader.catalog.binding["manifest_sha256"],
        n_decision_sha256=stored["owner_freeze_sha256"],
    )
    links: dict[ev.SourceKey, list[Row]] = defaultdict(list)
    for link in reader.catalog.family_mapback():
        links[ev._source(link, json_input=True)].append(link)
    primaries = []
    for key, edges in sorted(links.items()):
        q = primary(edges)
        if q is not None:
            primaries.append({**ev._source_record(key), "query_semantic_id": q.hex()})
    plan: dict[str, Any] = {
        **binding,
        "version": paired.PLAN_VERSION,
        "top_k": [2, 3],
        "primary_queries": primaries,
    }
    io.write(root / "plan.json", encode(plan))
    # One verified read per unique synthetic request. The fictional crosswalk
    # applies only inside these pinned raw projections, never to a name or ID
    # in an unregistered namespace. Do not feed any review field back to scoring.
    hits = {q: reader.read(q)[0].candidates for q in reader.ids()}
    require(len(hits) == 8 and sum(map(len, hits.values())) == 14, "TRUTH_PROJECTION")
    cases = []
    for key, edges in sorted(links.items()):
        for q in sorted(
            {
                edge["query_semantic_id"]
                for edge in edges
                if edge["query_semantic_id"] is not None
            }
        ):
            for hit in hits[q]:
                require(
                    (hit["source"], hit["layer"]) == ("synthetic", "address"),
                    "GAZETTEER_SCOPE",
                )
                cases.append(
                    {
                        **ev._source_record(key),
                        "request_execution_id": hit["request_execution_id"].hex(),
                        "pelias_rank": hit["rank"],
                        "raw_feature_sha256": hit["raw_feature_sha256"].hex(),
                        "source_address": target(key),
                        "candidate_address": hit["gid"],
                    }
                )
    labels, blinding = _resolve(cases, binding)
    io.write(root / "blinding.json", encode(blinding))
    io.write(root / "labels.json", encode(labels))
    return {
        name: b.sha(encode(doc)).hex()
        for name, doc in (("labels", labels), ("plan", plan))
    }


def evaluate(
    rows: list[development.DevelopmentRow],
    root: Path,
    extras: dict[ev.SourceKey, Row],
    pins: Row,
) -> Row:
    binding = {k: rows[0].binding[v] for k, v in experiments.BINDINGS.items()}
    limit = rows[0].binding["result_limit"]
    labels = ev._read_json(root / "labels.json", pins["labels"])
    plan = ev._read_json(root / "plan.json", pins["plan"])
    rankings = {}
    entities = {}
    for row in rows:
        key = ev._source(row.source)
        require(key not in rankings, "DUPLICATE_R")
        entities[key] = [
            "target/" + target(key),
            "file/" + row.source["source_file_sha256"].hex(),
            *[
                "address/" + link["stage06_exact_candidate_id"].hex()
                for link in row.links
            ],
            *["reference/" + a["evidence_id"].hex() for a in row.reference_attempts],
        ]
        rankings[key] = paired._ranking(row)
    header: dict[str, Any] = dict(
        **binding,
        version=paired.VERSION,
        population_scope=b.SYNTHETIC,
        fixture_result_limit=limit,
        scoring_contract_sha256=policy.CONTRACT_SHA256,
        labels_sha256=pins["labels"],
        plan_sha256=pins["plan"],
    )
    comparison = ev._compare_rankings(
        rankings, labels, plan, ev._top_depths(plan, limit), header
    )
    grouped_report = experiments.study(
        rows,
        comparison,
        labels_path=root / "labels.json",
        plan_path=root / "plan.json",
        entities=entities,
        source_attributes=extras,
        resampling=grouped.Resampling(SEED, 1000, Fraction(95, 100), 2, 950),
        partition_seed=SEED,
        validation_groups=1,
        variants=sorted(experiments.VARIANTS - {"experimental_parser_credit"}),
        parser_points=0,
    )
    grouped_report["connected_entities"] = [
        {**ev._source_record(k), "entities": sorted(set(v))}
        for k, v in sorted(entities.items())
    ]
    io.write(root / "groups.json", encode(grouped_report))
    per_file: dict[str, Counter[str]] = defaultdict(Counter)
    for key, ranked in rankings.items():
        stats = per_file[key[0]]
        stats["sources"] += 1
        stats["eligible"] += bool(ranked.requests)
        stats["mapped_hits"] += len(ranked.hits)
        stats["distinct_requests_within_row"] += len(ranked.requests)
    report: dict[str, Any] = dict(
        source_files=per_file,
        primary_and_union_availability=comparison,
        paired=fixed_pool(rows, labels),
        groups=grouped_report["grouping"]["group_count"],
    )
    io.write(root / "study.json", encode(report))
    return report
