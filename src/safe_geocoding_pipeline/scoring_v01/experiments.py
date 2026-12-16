"""Fixed-pool synthetic sensitivity and subgroup analysis for B2 rankings."""

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, replace
from fractions import Fraction
from pathlib import Path

from ..delivery_v01.inputs import DeliveryError, Row
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_b2_publication as publication
from . import development, development_evaluation as paired, evaluation as ev, grouped
from .policy import CONTRACT_SHA256, CandidateScore

VARIANTS = frozenset(
    {
        "without_address_points",
        "without_geographic_points",
        "without_conflict_tier",
        "without_reference_credit",
        "without_convergence",
        "experimental_parser_credit",
    }
)
BINDINGS = {
    "stage12_projection_id": "response_projection_id",
    "stage12_manifest_sha256": "stage12_manifest_sha256",
    "n_decision_sha256": "owner_freeze_sha256",
    "stage11_manifest_sha256": "stage11_manifest_sha256",
}


def _variant_key(
    score: CandidateScore, variant: str, parser_points: int
) -> tuple[int, int, int, int, bytes, bytes, int]:
    conflicts, points, reference, convergence = score.score
    if variant in ("without_address_points", "without_geographic_points"):
        fields = (
            ("postcode", "street", "house")
            if variant == "without_address_points"
            else ("country", "locality", "admin")
        )
        points -= sum(score.evidence[field]["exact_points"] for field in fields)
    if variant == "experimental_parser_credit":
        points += parser_points * sum(
            score.evidence[field]["state"] == "COMPATIBLE"
            and score.evidence[field]["reason"] == "TYPED_PARSER_ONLY"
            for field in ("street", "house")
        )
    return (
        0 if variant == "without_conflict_tier" else conflicts,
        -points,
        0 if variant == "without_reference_credit" else -reference,
        0 if variant == "without_convergence" else -convergence,
        score.semantic_id,
        *score.key,
    )


def _rank_variant(
    row: development.DevelopmentRow,
    original: ev.SourceRanking,
    variant: str,
    parser_points: int,
) -> ev.SourceRanking:
    by_key = {hit.key: hit for hit in original.hits}
    ordered = sorted(
        (_variant_key(score, variant, parser_points), score.key)
        for score in row.score.candidates
    )
    if len(ordered) != len(by_key) or {key for _, key in ordered} != by_key.keys():
        raise DeliveryError("STAGE13_EXPERIMENT_POOL_CHANGED")
    groups: dict[tuple[int, int, int, int], int] = {}
    return replace(
        original,
        hits=[
            replace(
                by_key[key],
                position=i,
                evidence_tie=groups.setdefault(order[:4], len(groups) + 1),
            )
            for i, (order, key) in enumerate(ordered, 1)
        ],
    )


def _intersection(
    baseline: Sequence[ev.UnitMetrics],
    variant: Sequence[ev.UnitMetrics],
    depths: Sequence[int],
) -> Row:
    result = {}
    pairs = list(zip(baseline, variant, strict=True))
    for before, after in pairs:
        if (
            before.source,
            before.semantic,
            before.pelias_oracle,
            before.stage13_oracle,
            sorted(before.labels),
        ) != (
            after.source,
            after.semantic,
            after.pelias_oracle,
            after.stage13_oracle,
            sorted(after.labels),
        ):
            raise DeliveryError("STAGE13_EXPERIMENT_POOL_CHANGED")
    for metric in ("reciprocal_rank", *(f"top_{k}" for k in depths)):
        both: list[Fraction] = []
        baseline_comparable = variant_comparable = unresolved = outside = 0
        for before, after in pairs:
            first, second = before.pairs.get(metric), after.pairs.get(metric)
            if first is None or second is None:
                outside += 1
                continue
            if first[0] != second[0]:
                raise DeliveryError("STAGE13_EXPERIMENT_BASELINE_CHANGED")
            old = first[0] is not None and first[1] is not None
            new = second[0] is not None and second[1] is not None
            baseline_comparable += old
            variant_comparable += new
            if old and new and first[1] is not None and second[1] is not None:
                both.append(Fraction(second[1]) - Fraction(first[1]))
            else:
                unresolved += 1
        result[metric] = {
            "intersection_denominator": len(both),
            "baseline_comparable": baseline_comparable,
            "variant_comparable": variant_comparable,
            "outside_cohort": outside,
            "unresolved": unresolved,
            "mean_variant_minus_adopted": str(sum(both, Fraction()) / len(both))
            if both
            else None,
        }
    return result


def _attributes(
    row: development.DevelopmentRow,
    extras: Mapping[str, str],
    group_size: int,
    fanout: int,
    semantic: bytes | None,
) -> dict[str, set[str]]:
    roles = [
        role
        for role in ("STANDARD", "NATIVE")
        if row.source.get(f"stage08_{role.lower()}_representation_status") == "PRESENT"
    ]
    relevant = [
        score
        for score in row.score.candidates
        if semantic is None or score.semantic_id == semantic
    ]
    references = "ATTEMPT_RECORDED" if row.reference_attempts else "NO_RECORDED_ATTEMPT"
    return {
        "country": {row.source["stage03_clean_country_iso_code"] or "MISSING"},
        "script": {extras.get("script", "UNAVAILABLE")},
        "representation_availability": {"+".join(roles) or "NEITHER"},
        "country_presence": {
            "PRESENT" if row.source["stage03_clean_country_iso_code"] else "MISSING"
        },
        "postcode_presence": {
            "PRESENT" if row.source["stage03_clean_postcode"] else "MISSING"
        },
        "address_completeness": {extras.get("address_completeness", "UNAVAILABLE")},
        "house_number_ambiguity": {extras.get("house_number_ambiguity", "UNAVAILABLE")},
        "reference_coverage": {references},
        "reference_credit": {
            "CREDITED"
            if any(score.independent for score in relevant)
            else "NO_CREDIT_ESTABLISHED"
        },
        "layer_present": {score.feature["layer"] for score in relevant}
        or {"NO_CANDIDATE"},
        "provider_present": {score.feature["source"] for score in relevant}
        or {"NO_CANDIDATE"},
        "group_size": {str(group_size)},
        "shared_request_fanout": {str(fanout)},
    }


def study(
    scored: Sequence[development.DevelopmentRow],
    report: Row,
    *,
    labels_path: Path,
    plan_path: Path,
    entities: Mapping[ev.SourceKey, Sequence[str] | None],
    source_attributes: Mapping[ev.SourceKey, Mapping[str, str]],
    resampling: grouped.Resampling,
    partition_seed: int,
    validation_groups: int,
    variants: Sequence[str],
    parser_points: int,
) -> Row:
    """Compare explicit order-only ablations on the already admitted synthetic pool."""
    if (
        not scored
        or report.get("version") != paired.VERSION
        or report.get("population_scope") != b2.SYNTHETIC
        or report.get("scoring_contract_sha256") != CONTRACT_SHA256
        or any(
            row.binding.get("population_scope") != b2.SYNTHETIC
            or row.binding.get("projection_kind")
            != b2.SYNTHETIC + "_" + publication.FINAL
            or any(
                report.get(key) != row.binding.get(field)
                for key, field in BINDINGS.items()
            )
            or row.binding.get("result_limit") != report.get("fixture_result_limit")
            for row in scored
        )
    ):
        raise DeliveryError("STAGE13_EXPERIMENT_REQUIRES_SYNTHETIC_B2_RANKING")
    if (
        set(variants) - VARIANTS
        or len(set(variants)) != len(variants)
        or (
            type(parser_points) is not int
            or parser_points < 0
            or (parser_points > 0) != ("experimental_parser_credit" in variants)
        )
    ):
        raise DeliveryError("STAGE13_EXPERIMENT_VARIANT_PARAMETERS")

    labels = ev._read_json(labels_path, report["labels_sha256"])
    plan = ev._read_json(plan_path, report["plan_sha256"])
    if any(
        item.get("version") != version
        or any(item.get(key) != report.get(key) for key in BINDINGS)
        for item, version in (
            (labels, paired.LABELS_VERSION),
            (plan, paired.PLAN_VERSION),
        )
    ):
        raise DeliveryError("STAGE13_EXPERIMENT_LABEL_OR_PLAN_BINDING")
    depths = ev._top_depths(plan, report["fixture_result_limit"])
    rankings = {ev._source(row.source): paired._ranking(row) for row in scored}
    if len(scored) != len(rankings) or set(source_attributes) - rankings.keys():
        raise DeliveryError("STAGE13_EXPERIMENT_SOURCE_BINDING")
    captured: tuple[list[ev.UnitMetrics], list[ev.UnitMetrics]] = ([], [])
    check = ev._compare_rankings(
        rankings, labels, plan, depths, {}, unit_metrics=captured
    )
    axes = ("request_level", "source_row_level")
    if any(check[axis] != report[axis] for axis in axes):
        raise DeliveryError("STAGE13_EXPERIMENT_ADOPTED_REPORT_CHANGED")

    if (
        type(partition_seed) is not int
        or type(validation_groups) is not int
        or validation_groups < 1
    ):
        raise DeliveryError("STAGE13_GROUPS_PARTITION_PARAMETERS")
    linked = grouped.connect_groups(
        {source: tuple(ranking.requests) for source, ranking in rankings.items()},
        entities,
        scope=b2.SYNTHETIC,
        population_sha256=report["stage11_manifest_sha256"],
    )
    group_record = linked.record()
    if (
        not linked.information_complete
        or group_record["group_count"] <= validation_groups
    ):
        assignment: Row = {
            "status": "INSUFFICIENT_PARTITION_INFORMATION",
            "seed": partition_seed,
            "validation_groups": validation_groups,
        }
    else:
        assignment = grouped.partition(
            linked, seed=partition_seed, validation_groups=validation_groups
        )

    sensitivity = {}
    for variant in variants:
        adjusted: tuple[list[ev.UnitMetrics], list[ev.UnitMetrics]] = ([], [])
        reranked = {
            ev._source(row.source): _rank_variant(
                row, rankings[ev._source(row.source)], variant, parser_points
            )
            for row in scored
        }
        ev._compare_rankings(reranked, labels, plan, depths, {}, unit_metrics=adjusted)
        sensitivity[variant] = {
            axis: _intersection(before, after, (1, *depths))
            for axis, before, after in zip(axes, captured, adjusted, strict=True)
        }

    sizes = Counter(linked.membership.values())
    query_fanout = Counter(q for ranking in rankings.values() for q in ranking.requests)
    rows_by_source = {ev._source(row.source): row for row in scored}
    subgroups = {}
    for axis, units in zip(axes, captured, strict=True):
        buckets: dict[str, dict[str, list[ev.UnitMetrics]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for unit in units:
            fanout = (
                query_fanout[unit.semantic]
                if unit.semantic is not None
                else max(
                    (query_fanout[q] for q in rankings[unit.source].requests), default=0
                )
            )
            for field, categories in _attributes(
                rows_by_source[unit.source],
                source_attributes.get(unit.source, {}),
                sizes[linked.membership[unit.source]],
                fanout,
                unit.semantic,
            ).items():
                for category in categories:
                    buckets[field][category].append(unit)
        subgroups[axis] = {
            field: {
                category: grouped.summarize(
                    part, linked, resampling, depths=(1, *depths)
                )
                for category, part in sorted(categories.items())
            }
            for field, categories in sorted(buckets.items())
        }
    return {
        "version": "STAGE13_SYNTHETIC_B2_EXPERIMENTS_V1",
        "population_scope": b2.SYNTHETIC,
        **{
            key: report[key]
            for key in (
                *BINDINGS,
                "labels_sha256",
                "plan_sha256",
                "scoring_contract_sha256",
            )
        },
        "resampling": {**asdict(resampling), "confidence": str(resampling.confidence)},
        "grouping": group_record,
        "analysis_population": "ALL_ADMITTED_SYNTHETIC_ROWS",
        "partition_demonstration": assignment,
        "grouped": {
            axis: grouped.summarize(units, linked, resampling, depths=(1, *depths))
            for axis, units in zip(axes, captured, strict=True)
        },
        "sensitivity_order_only": sensitivity,
        "candidate_pool_changed": False,
        "experimental_parser_points": parser_points,
        "subgroups_overlapping_when_multiple_layers_or_providers": subgroups,
    }
