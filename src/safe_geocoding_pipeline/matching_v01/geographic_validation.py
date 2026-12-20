"""Descriptive endpoints after reopening. No inference code imports these labels."""

from __future__ import annotations

from collections import Counter, defaultdict
from fractions import Fraction
from ..scoring_v01 import development_evaluation as paired, evaluation as ev, grouped
from ..preprocessing.stages import s12_b2_contract as b2
from .model import Packet, Row, Occurrence, check, digest, identity
from ..scoring_v01.primary import primary as primary_request
from .boundary import FIXTURE
from .spatial import metres, physical, coords

# A separate invented adjudication sheet for the two specified records in
# the *new* six-row survey only. No human or empirical validation is implied.
_SURVEY_MANIFESTS = {
    "c1d082c98ab28d573118bb68e81052b032ba7557c8ae62f62add16eaa67f1039",
    "3ff98642e5c1f5b8472a7982dd4934fb21f197ae5c4755351e3e9a012e38cec9",
}
_SHEET = {
    (
        "invented_0.csv",
        3,
        bytes.fromhex(
            "5e841ef731318db98a4a3a839878ebdd659d62b2cfad493ef38fb5d94872705d"
        ),
    ): (10.125003, 50.250001),
    (
        "invented_1.csv",
        1,
        bytes.fromhex(
            "b84e342d5b89de7b47a04f1d3feb56733da17becf6c72cfc2f11c2a982a97e38"
        ),
    ): (10.125003, 50.250001),
}
_ENTITIES = {
    "ADMIN": '["DE","region"]',
    "LOCALITY": '["DE","town"]',
    "POSTCODE": "00123",
    "STREET": '["DE","town","road"]',
    "STREET_ADDRESS": '["DE","town","road","12"]',
    "EXACT_ADDRESS": '["DE","town","road","12"]#unit-5',
}


def evaluate(
    packets: list[Packet], decisions: dict[Occurrence, Row], *, survey: bool
) -> Row:
    """Compare within R × semantic request. Count the wider pool separately."""
    check(
        {p.r for p in packets} == decisions.keys() and len(decisions) == len(packets),
        "EVALUATION_TOTALITY",
    )
    if survey:
        windows = {p.row.binding["stage12_manifest_sha256"] for p in packets}
        check(
            len(windows) == 1
            and windows <= _SURVEY_MANIFESTS
            and _SHEET.keys() <= decisions.keys(),
            "LABEL_PROJECTION",
        )
    labels = []
    primary = []
    rankings = {}
    edges: dict[Occurrence, list[str]] = {}
    strata: dict[str, Counter[str]] = defaultdict(Counter)
    count: Counter[str] = Counter(
        dict.fromkeys(
            (
                "accepted",
                "accepted_labeled",
                "accepted_unjudged",
                "key_agreement_at_reported_level",
                "exact_claims_labeled",
                "simulated_points",
                "points_with_control",
                "points_unjudged",
                "within_declared_uncertainty",
                "sources_labeled",
                "labeled_abstentions",
                "labeled_with_relevant_hit",
                "labeled_with_ranking_choice",
            ),
            0,
        )
    )
    for p in packets:
        d = decisions[p.r]
        check(identity(d) == p.r, "EVALUATION_SOURCE")
        row = p.row
        rankings[p.r] = paired._ranking(row)
        s = row.source
        country = s["stage03_clean_country_iso_code"]
        counts = strata[country]
        counts["sources"] += 1
        counts[d["decision_status"]] += 1
        counts["with_candidates"] += bool(row.score.candidates)
        counts["simulated_points"] += d["point_usable"]
        counts["manual_review"] += d["manual_review"]
        counts["country_conflict"] += "COUNTRY_CONFLICT" in d["reasons"]
        target = _SHEET.get(p.r) if survey else None
        accepted = d["decision_status"] == "ACCEPTED"
        count["accepted"] += accepted
        count["accepted_unjudged"] += accepted and target is None
        count["simulated_points"] += d["point_usable"]
        count["points_unjudged"] += d["point_usable"] and target is None
        count["sources_labeled"] += target is not None
        edges[p.r] = [
            *(
                "point:" + digest(physical(coords(c))).hex()
                for c in row.score.candidates
            ),
            *(
                "control:" + ctrl.target
                for _, g in p.authority.by_feature
                for ctrl in g.controls
            ),
            *(
                "entity:" + scope.feature_code
                for _, g in p.authority.by_feature
                for scope in g.scopes
                if scope.target == "ADDRESS"
            ),
            s["source_file_sha256"].hex(),
            *(v.hex() for k, v in s.items() if k.endswith("_exact_candidate_id") and v),
        ]
        if target:
            edges[p.r].append("adjudication:common-address")
            counts["labeled"] += 1
            count["labeled_abstentions"] += d["decision_status"] == "ABSTAINED"
            count["labeled_with_ranking_choice"] += any(
                v["candidate_count"] > 1 for v in row.stage12_executions.values()
            )
            available = False
            if d["decision_status"] == "ACCEPTED":
                count["accepted_labeled"] += 1
                level = d["granularity"]
                count["key_agreement_at_reported_level"] += (
                    d["selected_entity"]["code"] == _ENTITIES[level]
                )
                count["exact_claims_labeled"] += level == "EXACT_ADDRESS"
            if d["point_usable"]:
                count["points_with_control"] += 1
                distance = metres((d["longitude"], d["latitude"]), target)
                count["within_declared_uncertainty"] += (
                    distance <= d["uncertainty"]["metres"]
                )
            for c in row.score.candidates:
                f = c.feature
                relevant = (
                    f["country_a"],
                    f["locality"],
                    f["street"],
                    f["housenumber"],
                ) == ("DE", "Exampletown", "α road", "12")
                available |= relevant
                labels.append(
                    dict(
                        **ev._source_record(p.r),
                        request_execution_id=c.key[0].hex(),
                        pelias_rank=c.key[1],
                        raw_feature_sha256=f["raw_feature_sha256"].hex(),
                        relevance=ev.RELEVANT if relevant else ev.NOT_RELEVANT,
                    )
                )
            count["labeled_with_relevant_hit"] += available
        # Free-form decision fixtures have no authoritative Q1/Q2 lineage.
        q = None if row.binding["projection_kind"] == FIXTURE else primary_request(row.links)
        if q is not None:
            primary.append(
                {
                    **ev._source_record(p.r),
                    "query_semantic_id": q.hex(),
                }
            )
    groups = grouped.connect_groups(
        {p.r: list(p.row.stage12_executions) for p in packets},
        edges,
        scope=b2.SYNTHETIC,
        population_sha256=digest(sorted(rankings)).hex(),
    )
    units: tuple[list[ev.UnitMetrics], list[ev.UnitMetrics]] = ([], [])
    report = ev._compare_rankings(
        rankings,
        {"labels": labels},
        {"primary_queries": primary},
        [1, 3],
        {},
        unit_metrics=units,
    )
    plan = grouped.Resampling(24, 128, Fraction(95, 100), 2, 64)
    within = report["request_level"]
    return dict(
        label_domain="INVENTED_CIVIC_AND_SEPARATE_ENTITY_AND_POINT_CHECKS"
        if survey
        else "UNAVAILABLE",
        maximal_tier_and_method="UNJUDGED",
        sheet_sha256=digest((sorted(windows), _SHEET, _ENTITIES, labels)).hex()
        if survey
        else None,
        denominator="R by request for ranking, R for coverage, accepted labeled R for entity, labeled simulated points for uncertainty",
        request_top=within["paired_top_k"],
        request_labels=within["label_counts"],
        ranking=grouped.summarize(units[0], groups, plan, depths=[1, 3]),
        population=len(packets),
        eligible=sum(bool(p.row.stage12_executions) for p in packets),
        groups=len(set(groups.membership.values())),
        strata={k: dict(v) for k, v in strata.items()},
        identity_and_point=dict(count),
        linked_group_sha256=groups.membership_sha256,
        selection="Do not generalize from the returned, labeled or accepted subsets.",
    )
