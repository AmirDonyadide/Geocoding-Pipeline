"""Synthetic-only, descriptive S14 review; never imported by decision inference.

Forms are for two independent reviewers and a separate blinded adjudicator.
An independence declaration is an audit field, not proof of reference independence.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from copy import deepcopy
from datetime import date
import math
from pathlib import Path
import random
from typing import Any

from ..preprocessing.stages import s12_b2_contract as b2
from ..scoring_v01 import registered
from . import boundary
from .model import Occurrence, Packet, Row, TARGETS, check, digest, identity
from .spatial import metres, physical

STATES = ("TRUE", "FALSE", "UNKNOWN", "AMBIGUOUS", "UNJUDGED")
TIERS = {
    "ADDRESS": ("UNRESOLVED", "STREET_ADDRESS", "EXACT_ADDRESS"),
    **{axis: ("UNRESOLVED", axis) for axis in TARGETS[1:]},
}
METHODS = (
    "NONE",
    "UNKNOWN",
    "INTERPOLATED",
    "COARSE_CENTROID",
    "PARCEL_CLAIM",
    "ROOF_CLAIM",
    "VERIFIED_BUILDING",
    "VERIFIED_ENTRANCE",
    "UNJUDGED",
    "AMBIGUOUS",
)
ADDRESS_FIELDS = (
    "country_a",
    "region",
    "locality",
    "postalcode",
    "street",
    "housenumber",
)


def _hash(value: object) -> str:
    return digest(value).hex()


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _hex(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(c in "0123456789abcdef" for c in value)
    )


def _binding(packets: Sequence[Packet], decisions: Mapping[Occurrence, Row]) -> str:
    check(len({p.r for p in packets}) == len(packets), "REVIEW_DUPLICATE_OCCURRENCE")
    check({p.r for p in packets} == set(decisions), "REVIEW_TOTALITY")
    check(
        all(p.row.binding.get("population_scope") == b2.SYNTHETIC for p in packets),
        "REVIEW_SYNTHETIC_ONLY",
    )
    check(
        all(identity(decisions[p.r]) == p.r for p in packets),
        "REVIEW_DECISION_IDENTITY",
    )
    return _hash(
        sorted(
            (registered.occurrence_digests(p.row), p.proof(), decisions[p.r])
            for p in packets
        )
    )


def _addresses(
    packets: Sequence[Packet],
    originals: tuple[registered.VerifiedScores, Path] | None,
) -> dict[Occurrence, Row]:
    if originals is None:
        check(
            all(
                p.row.binding.get("projection_kind") == boundary.FIXTURE
                and "stage13_publication_sha256" not in p.row.binding
                and isinstance(p.row.source.get("address"), dict)
                for p in packets
            ),
            "REVIEW_ORIGINALS_REQUIRED",
        )
        return {
            p.r: {
                k: p.row.source["address"].get(k)
                for k in ("country", "postcode", "locality", "admin", "street", "house")
            }
            for p in packets
        }

    scores, scratch = originals
    check(
        isinstance(scores, registered.VerifiedScores)
        and all(
            p.row.binding.get("stage13_publication_sha256") == scores.sha256
            and p.row.binding.get("projection_kind") != boundary.FIXTURE
            for p in packets
        ),
        "REVIEW_PUBLICATION",
    )
    verified = scores.review_addresses(scratch)
    keys = [registered.occurrence_digests(p.row) for p in packets]
    check(set(keys) == set(verified), "REVIEW_SOURCE_OR_SCORE")
    return {key[0]: verified[key] for key in keys}


def prepare(
    packets: Sequence[Packet],
    decisions: Mapping[Occurrence, Row],
    *,
    protocol_sha256: str,
    seed: int,
    point_targets: Mapping[Occurrence, Row] | None = None,
    registered_sources: tuple[registered.VerifiedScores, Path] | None = None,
) -> tuple[Row, Row]:
    """Return blinded identity/geometry forms and a private occurrence/candidate map.

    Keep the map and decisions away from reviewers. Identity review precedes
    geometry review; neither sheet exposes policy outcomes or rank/order.
    Repeated source occurrences remain separate cases, including empty pools.
    """
    binding = _binding(packets, decisions)
    check(_hex(protocol_sha256) and type(seed) is int, "REVIEW_PROTOCOL")
    point_targets = point_targets or {}
    check(set(point_targets) <= set(decisions), "REVIEW_POINT_TARGET_SCOPE")
    for target in point_targets.values():
        check(
            set(target) == {"target", "epoch", "crs"}
            and _text(target["target"])
            and target["crs"] == "OGC:CRS84",
            "REVIEW_POINT_TARGET",
        )
        check(
            date.fromisoformat(target["epoch"]).isoformat() == target["epoch"],
            "REVIEW_POINT_TARGET_DATE",
        )
    supplied = _addresses(packets, registered_sources)
    rng = random.Random(seed)
    rows = sorted(packets, key=lambda p: p.r)
    rng.shuffle(rows)
    cases: list[Row] = []
    geometry: list[Row] = []
    private: Row = {}
    questions: Row = {}
    for i, packet in enumerate(rows):
        cid = f"case-{i + 1:06d}"
        candidates = sorted(packet.row.score.candidates, key=lambda c: c.key)
        rng.shuffle(candidates)
        addresses, points, keys = {}, {}, {}
        for j, candidate in enumerate(candidates):
            aid = f"candidate-{j + 1:04d}"
            addresses[aid] = {k: candidate.feature.get(k) for k in ADDRESS_FIELDS}
            points[aid] = {
                k: candidate.feature.get(k) for k in ("longitude", "latitude")
            }
            keys[aid] = dict(
                key=candidate.key,
                feature_sha256=candidate.feature["raw_feature_sha256"],
            )
            for axis in TARGETS:
                questions[f"identity|{cid}|{aid}|{axis}"] = list(STATES)
                questions[f"entity|{cid}|{aid}|{axis}"] = (
                    "INDEPENDENT_ENTITY_OR_INDETERMINATE"
                )
            questions[f"method|{cid}|{aid}"] = list(METHODS)
        for axis in TARGETS:
            questions[f"tier|{cid}|{axis}"] = [
                *TIERS[axis],
                "UNKNOWN",
                "AMBIGUOUS",
                "UNJUDGED",
            ]
        questions[f"opportunity|{cid}"] = list(STATES)
        questions[f"control|{cid}"] = "INDEPENDENT_CONTROL_OR_UNJUDGED"
        cases.append(
            dict(
                case_id=cid,
                supplied_address=supplied[packet.r],
                candidates=addresses,
            )
        )
        geometry.append(
            dict(
                case_id=cid,
                candidates=points,
                measurement_target=point_targets.get(packet.r),
            )
        )
        private[cid] = dict(
            occurrence=packet.r,
            candidates=keys,
            point_target=point_targets.get(packet.r),
        )
    presentation = dict(
        version="S14_SYNTHETIC_REVIEW_V1",
        population_scope=b2.SYNTHETIC,
        protocol_sha256=protocol_sha256,
        identity_cases=cases,
        geometry_cases=geometry,
        questions=questions,
    )
    mapping = dict(
        version="S14_SYNTHETIC_REVIEW_MAP_V1",
        binding=binding,
        presentation_sha256=_hash(presentation),
        cases=private,
        seed=seed,
    )
    return deepcopy(presentation), deepcopy(mapping)


def _value(question: str, value: Any, allowed: Any) -> None:
    if question.startswith("entity|"):
        if value in ("UNKNOWN", "AMBIGUOUS", "UNJUDGED"):
            return
        check(
            isinstance(value, dict)
            and set(value) == {"namespace", "version", "level", "code"}
            and all(_text(v) for v in value.values()),
            "REVIEW_ENTITY",
        )
        check(value["level"] == question.split("|")[-1], "REVIEW_ENTITY_AXIS")
        return
    if not question.startswith("control|"):
        check(value in allowed, "REVIEW_VALUE")
        return
    if value in ("UNKNOWN", "AMBIGUOUS", "UNJUDGED"):
        return
    check(
        isinstance(value, dict)
        and set(value)
        == {
            "longitude",
            "latitude",
            "target",
            "epoch",
            "crs",
            "method",
            "uncertainty_kind",
            "uncertainty_m",
            "coverage",
        },
        "REVIEW_CONTROL",
    )
    physical((value["longitude"], value["latitude"]))
    check(
        value["crs"] == "OGC:CRS84"
        and all(_text(value[k]) for k in ("target", "method")),
        "REVIEW_CONTROL_METADATA",
    )
    check(
        date.fromisoformat(value["epoch"]).isoformat() == value["epoch"],
        "REVIEW_CONTROL_DATE",
    )
    uncertainty = value["uncertainty_m"]
    check(
        type(uncertainty) in (float, int)
        and math.isfinite(uncertainty)
        and uncertainty >= 0,
        "REVIEW_CONTROL_UNCERTAINTY",
    )
    check(
        value["uncertainty_kind"] == "HARD_BOUND"
        and value["coverage"] is None
        or value["uncertainty_kind"] == "CONDITIONAL_QUANTILE"
        and type(value["coverage"]) in (int, float)
        and 0 < value["coverage"] < 1,
        "REVIEW_CONTROL_UNCERTAINTY",
    )


def review(
    presentation: Row,
    reviewer_id: str,
    judgments: Sequence[Row],
    *,
    prior_reviews: Sequence[str] = (),
) -> Row:
    """Import judgments with independent references, preserving missing endpoints.

    Judgment fields: question, value, reference_id, reference_date,
    reference_independence (INDEPENDENT/DEPENDENT/UNKNOWN), reason.
    Conclusive labels require declared INDEPENDENT evidence.
    """
    check(
        presentation.get("version") == "S14_SYNTHETIC_REVIEW_V1"
        and presentation.get("population_scope") == b2.SYNTHETIC,
        "REVIEW_PRESENTATION",
    )
    check(_text(reviewer_id), "REVIEW_REVIEWER")
    check(
        not prior_reviews
        or len(prior_reviews) == 2
        and len(set(prior_reviews)) == 2
        and all(_hex(v) for v in prior_reviews),
        "REVIEW_PRIORS",
    )
    found = {}
    for judgment in judgments:
        check(
            set(judgment)
            == {
                "question",
                "value",
                "reference_id",
                "reference_date",
                "reference_independence",
                "reason",
            },
            "REVIEW_JUDGMENT",
        )
        q = judgment["question"]
        check(q in presentation["questions"] and q not in found, "REVIEW_QUESTION")
        _value(q, judgment["value"], presentation["questions"][q])
        check(
            _text(judgment["reason"])
            and judgment["reference_independence"]
            in ("INDEPENDENT", "DEPENDENT", "UNKNOWN"),
            "REVIEW_EVIDENCE",
        )
        if judgment["value"] not in ("UNKNOWN", "AMBIGUOUS", "UNJUDGED"):
            check(
                judgment["reference_independence"] == "INDEPENDENT"
                and _text(judgment["reference_id"]),
                "REVIEW_INDEPENDENCE",
            )
            check(
                date.fromisoformat(judgment["reference_date"]).isoformat()
                == judgment["reference_date"],
                "REVIEW_REFERENCE_DATE",
            )
        found[q] = deepcopy(judgment)
    return dict(
        version="S14_SYNTHETIC_JUDGMENTS_V1",
        presentation_sha256=_hash(presentation),
        reviewer_id=reviewer_id,
        prior_reviews=list(prior_reviews),
        judgments=list(found.values()),
    )


def resolve(
    presentation: Row,
    private_map: Row,
    reviews: Sequence[Row],
    *,
    expected_presentation_sha256: str,
    expected_map_sha256: str,
    expected_review_sha256: Sequence[str],
    adjudication: Row | None = None,
    expected_adjudication_sha256: str | None = None,
) -> Row:
    """Resolve each endpoint separately; a third reviewer cannot fill missing votes."""
    check(
        _hash(presentation) == expected_presentation_sha256
        and _hash(private_map) == expected_map_sha256
        and private_map["presentation_sha256"] == expected_presentation_sha256,
        "REVIEW_BINDING",
    )
    check(len(reviews) == len(expected_review_sha256) == 2, "REVIEW_TWO_REQUIRED")

    def verified(doc: Row, expected: str, prior: Sequence[str] = ()) -> dict[str, Row]:
        check(
            _hash(doc) == expected
            and doc
            == review(
                presentation, doc["reviewer_id"], doc["judgments"], prior_reviews=prior
            ),
            "REVIEW_DOCUMENT_BINDING",
        )
        return {j["question"]: j for j in doc["judgments"]}

    left, right = [
        verified(doc, sha)
        for doc, sha in zip(reviews, expected_review_sha256, strict=True)
    ]
    check(
        reviews[0]["reviewer_id"] != reviews[1]["reviewer_id"],
        "REVIEW_DUPLICATE_REVIEWER",
    )
    disputes = {
        q for q in left.keys() & right.keys() if left[q]["value"] != right[q]["value"]
    }
    third: dict[str, Row] = {}
    check(
        (adjudication is None) == (expected_adjudication_sha256 is None),
        "REVIEW_ADJUDICATION_BINDING",
    )
    if adjudication is not None and expected_adjudication_sha256 is not None:
        check(
            adjudication["reviewer_id"] not in {d["reviewer_id"] for d in reviews},
            "REVIEW_THIRD_INDEPENDENT",
        )
        third = verified(
            adjudication, expected_adjudication_sha256, expected_review_sha256
        )
        check(
            third.keys()
            <= {
                q
                for q in disputes
                if left[q]["value"] != "UNJUDGED" and right[q]["value"] != "UNJUDGED"
            },
            "REVIEW_ADJUDICATION_SCOPE",
        )
    outcomes: Row = {}
    tables: dict[str, Counter[str]] = {}
    for q in presentation["questions"]:
        a, b = left.get(q), right.get(q)
        kind = q.split("|")[0]
        table = tables.setdefault(kind, Counter())
        if a and b:
            table[str(a["value"]) + " | " + str(b["value"])] += 1
        status, value = "MISSING", "UNJUDGED"
        if a and b and a["value"] != "UNJUDGED" and b["value"] != "UNJUDGED":
            status = "AGREED" if q not in disputes else "DISPUTED"
            value = a["value"] if status == "AGREED" else "UNJUDGED"
            if q in third:
                status, value = "ADJUDICATED", third[q]["value"]
        outcomes[q] = dict(
            status=status, value=value, first=a, second=b, adjudication=third.get(q)
        )
    return dict(
        version="S14_SYNTHETIC_RESOLVED_V1",
        map_sha256=expected_map_sha256,
        presentation_sha256=expected_presentation_sha256,
        review_sha256=list(expected_review_sha256),
        adjudication_sha256=expected_adjudication_sha256,
        endpoints=outcomes,
        agreement=dict(
            doubly_rated=len(left.keys() & right.keys()),
            disagreements=len(disputes),
            adjudicated=len(third),
        ),
        cross_tabs={k: dict(v) for k, v in tables.items()},
    )


def evaluate(
    packets: Sequence[Packet],
    decisions: Mapping[Occurrence, Row],
    private_map: Row,
    resolved: Row,
    *,
    expected_resolved_sha256: str,
) -> Row:
    """Descriptive unweighted occurrence counts only; no empirical acceptance.

    Parallel postcode/locality/admin axes are never placed on one ordinal scale.
    Errors are WGS84 geodesics; reference and model uncertainty stay separate.
    """
    check(_hash(resolved) == expected_resolved_sha256, "REVIEW_RESOLVED_BINDING")
    check(
        _binding(packets, decisions) == private_map["binding"]
        and _hash(private_map) == resolved["map_sha256"],
        "REVIEW_EVALUATION_BINDING",
    )

    def label(q: str) -> Any:
        return resolved["endpoints"][q]["value"]

    counts: Counter[str] = Counter()
    tier_confusion: Counter[str] = Counter()
    method_confusion: Counter[str] = Counter()
    errors = []
    for cid, mapped in private_map["cases"].items():
        d = decisions[mapped["occurrence"]]
        counts["population"] += 1
        counts[d["decision_status"]] += 1
        accepted = d["decision_status"] == "ACCEPTED"
        opportunity = label(f"opportunity|{cid}")
        counts["opportunity_" + opportunity] += 1
        counts["avoidable_abstentions"] += (
            d["decision_status"] == "ABSTAINED" and opportunity == "TRUE"
        )
        counts["correct_abstentions"] += (
            d["decision_status"] == "ABSTAINED" and opportunity == "FALSE"
        )
        counts["false_acceptances_no_opportunity"] += (
            accepted and opportunity == "FALSE"
        )
        if not accepted:
            continue
        axis = (
            "ADDRESS" if d["granularity"] in TIERS["ADDRESS"][1:] else d["granularity"]
        )
        check(axis in TIERS, "REVIEW_TIER_AXIS")
        selected = [
            aid
            for aid, c in mapped["candidates"].items()
            if c["key"] == (d["selected_request_execution_id"], d["pelias_rank"])
        ]
        check(len(selected) == 1, "REVIEW_SELECTED_CANDIDATE")
        aid = selected[0]
        truth = label(f"identity|{cid}|{aid}|{axis}")
        entity = label(f"entity|{cid}|{aid}|{axis}")
        maximal = label(f"tier|{cid}|{axis}")
        method = label(f"method|{cid}|{aid}")
        counts["identity_" + truth] += 1
        tier_confusion[f"{axis}|{maximal}|{d['granularity']}"] += 1
        method_confusion[f"{method}|{d['geometry_class']}"] += 1
        overclaim = maximal in TIERS[axis] and TIERS[axis].index(
            d["granularity"]
        ) > TIERS[axis].index(maximal)
        counts["tier_overclaims"] += overclaim
        key_wrong = isinstance(entity, dict) and d["selected_entity"] != entity
        counts["entity_key_mismatches"] += key_wrong
        inconsistent = (
            opportunity == "FALSE"
            and truth == "TRUE"
            and isinstance(entity, dict)
            and maximal in TIERS[axis][1:]
        )
        if inconsistent:
            counts["inconsistent_independent_labels"] += 1
            counts["accepted_indeterminate"] += 1
        elif opportunity == "FALSE" or truth == "FALSE" or key_wrong or overclaim:
            counts["accepted_wrong"] += 1
        elif truth == "TRUE" and isinstance(entity, dict) and maximal in TIERS[axis]:
            counts["accepted_correct"] += 1
        else:
            counts["accepted_indeterminate"] += 1
        control = label(f"control|{cid}")
        if d["point_usable"]:
            counts["released_points"] += 1
            counts[
                "control_" + (control if isinstance(control, str) else "PROVIDED")
            ] += 1
            target = mapped.get("point_target")
            if (
                isinstance(control, dict)
                and target is not None
                and all(control[k] == target[k] for k in ("target", "epoch", "crs"))
            ):
                distance = metres(
                    (d["longitude"], d["latitude"]),
                    (control["longitude"], control["latitude"]),
                )
                errors.append(
                    dict(
                        case_id=cid,
                        error_m=distance,
                        address_identity=truth,
                        reference_control=deepcopy(control),
                        model_uncertainty=deepcopy(d["uncertainty"]),
                        application_acceptance="UNVALIDATED",
                    )
                )
            else:
                counts["points_without_comparable_independent_control"] += 1
                counts["points_without_independent_control"] += not isinstance(
                    control, dict
                )
                counts["points_with_incompatible_or_undeclared_target"] += isinstance(
                    control, dict
                )
    labeled = counts["accepted_correct"] + counts["accepted_wrong"]
    accepted_total = counts["ACCEPTED"]
    # Partial identification over all acceptances, without imputing a missing vote.
    bounds = (
        {
            "lower": counts["accepted_correct"] / accepted_total,
            "upper": (accepted_total - counts["accepted_wrong"]) / accepted_total,
        }
        if accepted_total
        else None
    )
    return dict(
        scope="SYNTHETIC_DESCRIPTIVE_ONLY",
        counts=dict(counts),
        accepted_precision=counts["accepted_correct"] / labeled if labeled else None,
        accepted_label_coverage=labeled / accepted_total if accepted_total else None,
        accepted_precision_bounds=bounds,
        tier_confusion=dict(tier_confusion),
        method_confusion=dict(method_confusion),
        positional_errors=errors,
        sampling_uncertainty="NOT_ESTIMATED",
        scientific_acceptance="OPEN",
    )
