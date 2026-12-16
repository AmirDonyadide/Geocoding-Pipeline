"""Experimental, in-memory blinded adjudication for synthetic B2 fixtures."""

from collections import Counter
from collections.abc import Sequence
from datetime import date
import re

from ..delivery_v01.inputs import DeliveryError, Row
from ..preprocessing.stages import s12_b2_contract as b2
from . import development_evaluation as development
from . import evaluation

PRESENTATION_VERSION = "STAGE13_SYNTHETIC_BLINDED_PRESENTATION_V1"
MAP_VERSION = "STAGE13_SYNTHETIC_BLINDED_MAP_V1"
REVIEW_VERSION = "STAGE13_SYNTHETIC_BLINDED_REVIEW_V1"
BINDING_FIELDS = (
    "stage11_manifest_sha256",
    "stage12_manifest_sha256",
    "stage12_projection_id",
    "n_decision_sha256",
)
IDENTITY_FIELDS = (
    "source_file",
    "source_logical_record_number",
    "stable_source_row_id_v1",
    "request_execution_id",
    "pelias_rank",
    "raw_feature_sha256",
)
DISPLAY_FIELDS = ("source_address", "candidate_address")
OUTCOMES = (
    evaluation.RELEVANT,
    evaluation.NOT_RELEVANT,
    evaluation.UNKNOWN,
    evaluation.AMBIGUOUS,
)
CONCLUSIVE = (evaluation.RELEVANT, evaluation.NOT_RELEVANT)
JUDGMENT_FIELDS = (
    "case_id",
    "relevance",
    "reference_id",
    "reference_date",
    "reference_independence",
    "reason",
)


def _require(condition: bool, reason: str) -> None:
    if not condition:
        raise DeliveryError(f"STAGE13_BLINDED_{reason}")


def _is_text(value: object) -> bool:
    return type(value) is str and bool(value.strip())


def _is_digest(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _check_binding(binding: Row) -> None:
    _require(
        set(binding) == set(BINDING_FIELDS)
        and all(_is_digest(binding[field]) for field in BINDING_FIELDS),
        "BINDING_INVALID",
    )


def _identity_key(identity: Row) -> tuple[str, int, bytes, str, int]:
    _require(
        set(identity) == set(IDENTITY_FIELDS)
        and _is_text(identity["source_file"])
        and all(
            _is_digest(identity[field])
            for field in (
                "stable_source_row_id_v1",
                "request_execution_id",
                "raw_feature_sha256",
            )
        )
        and all(
            type(identity[field]) is int and identity[field] > 0
            for field in ("source_logical_record_number", "pelias_rank")
        ),
        "IDENTITY_INVALID",
    )
    return (
        *evaluation._source(identity, json_input=True),
        identity["request_execution_id"],
        identity["pelias_rank"],
    )


def _envelope(version: str) -> Row:
    return {"version": version, "population_scope": b2.SYNTHETIC}


def _header_ok(doc: Row, version: str) -> bool:
    return all(doc.get(k) == v for k, v in _envelope(version).items())


def _presentation_ids(presentation: Row) -> set[str]:
    _require(
        set(presentation) == {"version", "population_scope", "cases"}
        and _header_ok(presentation, PRESENTATION_VERSION)
        and type(presentation["cases"]) is list,
        "PRESENTATION_INVALID",
    )
    ids = set()
    for index, case in enumerate(presentation["cases"], 1):
        case_id = f"case-{index:06d}"
        _require(
            type(case) is dict
            and set(case) == {"case_id", *DISPLAY_FIELDS}
            and case["case_id"] == case_id
            and all(_is_text(case[field]) for field in DISPLAY_FIELDS),
            "PRESENTATION_INVALID",
        )
        ids.add(case_id)
    return ids


def prepare(
    cases: Sequence[Row], *, binding: Row, population_scope: str, seed: int
) -> tuple[Row, Row]:
    """Build the public review sheet and a separate, privately retained case map.

    Callers supply only invented display text from a verified synthetic fixture.
    Equal raw features in the same execution can have multiple original ranks.
    Their rank only breaks an otherwise indistinguishable presentation tie.
    """
    _require(population_scope == b2.SYNTHETIC, "SYNTHETIC_FIXTURE_REQUIRED")
    _check_binding(binding)
    _require(type(seed) is int, "SEED_INVALID")
    ordered = []
    seen = set()
    displays: dict[tuple[str, int, bytes, str, str], tuple[str, str]] = {}
    for case in cases:
        _require(
            type(case) is dict
            and set(case) == set(IDENTITY_FIELDS + DISPLAY_FIELDS)
            and all(_is_text(case[field]) for field in DISPLAY_FIELDS),
            "CASE_INVALID",
        )
        identity = {field: case[field] for field in IDENTITY_FIELDS}
        key = _identity_key(identity)
        _require(key not in seen, "DUPLICATE_IDENTITY")
        seen.add(key)
        display_key = (*key[:-1], identity["raw_feature_sha256"])
        display = (case["source_address"], case["candidate_address"])
        _require(
            displays.setdefault(display_key, display) == display,
            "DISPLAY_IDENTITY_CONFLICT",
        )
        priority = b2.digest(
            {
                "seed": seed,
                "identity": {
                    field: identity[field]
                    for field in IDENTITY_FIELDS
                    if field != "pelias_rank"
                },
            }
        )
        ordered.append((priority, key, case, identity))

    visible = []
    identities = {}
    for index, (_, _, case, identity) in enumerate(sorted(ordered), 1):
        case_id = f"case-{index:06d}"
        visible.append(
            {"case_id": case_id, **{field: case[field] for field in DISPLAY_FIELDS}}
        )
        identities[case_id] = identity
    presentation = {**_envelope(PRESENTATION_VERSION), "cases": visible}
    private_map = {
        **_envelope(MAP_VERSION),
        "binding": dict(binding),
        "seed": seed,
        "presentation_sha256": b2.digest(presentation),
        "identities": identities,
    }
    return presentation, private_map


def _check_date(value: object) -> bool:
    if type(value) is not str:
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _judgments(rows: Sequence[Row], ids: set[str]) -> dict[str, Row]:
    result = {}
    for row in rows:
        _require(
            type(row) is dict
            and set(row) == set(JUDGMENT_FIELDS)
            and _is_text(row["case_id"])
            and row["case_id"] in ids
            and row["case_id"] not in result
            and row["relevance"] in OUTCOMES
            and row["reference_independence"] in ("INDEPENDENT", "OVERLAP", "UNKNOWN")
            and _is_text(row["reference_id"])
            and _is_text(row["reason"])
            and _check_date(row["reference_date"]),
            "JUDGMENT_INVALID",
        )
        result[row["case_id"]] = dict(row)
    return result


def review(
    presentation: Row,
    reviewer_id: str,
    judgments: Sequence[Row],
    *,
    prior_reviews: Sequence[str] = (),
) -> Row:
    """Create one synthetic sheet. An adjudicator pins both independent reviews."""
    prior = list(prior_reviews)
    _require(
        _is_text(reviewer_id)
        and (not prior or len(prior) == 2 and prior[0] != prior[1])
        and all(_is_digest(digest) for digest in prior),
        "REVIEWER_INVALID",
    )
    decisions = _judgments(judgments, _presentation_ids(presentation))
    return {
        **_envelope(REVIEW_VERSION),
        "reviewer_id": reviewer_id,
        "presentation_sha256": b2.digest(presentation),
        "prior_reviews": prior,
        "judgments": [decisions[key] for key in sorted(decisions)],
    }


def _verified_review(
    presentation: Row, document: Row, digest: str, prior: Sequence[str] = ()
) -> dict[str, Row]:
    _require(
        b2.digest(document) == digest
        and _header_ok(document, REVIEW_VERSION)
        and set(document)
        == {
            "version",
            "population_scope",
            "reviewer_id",
            "presentation_sha256",
            "prior_reviews",
            "judgments",
        }
        and document["presentation_sha256"] == b2.digest(presentation)
        and document["prior_reviews"] == list(prior)
        and _is_text(document["reviewer_id"])
        and type(document["judgments"]) is list,
        "REVIEW_BINDING_INVALID",
    )
    return _judgments(document["judgments"], _presentation_ids(presentation))


def resolve(
    presentation: Row,
    private_map: Row,
    reviews: Sequence[Row],
    *,
    binding: Row,
    expected_presentation_sha256: str,
    expected_map_sha256: str,
    expected_review_sha256: Sequence[str],
    adjudication: Row | None = None,
    expected_adjudication_sha256: str | None = None,
) -> tuple[Row, Row]:
    """Import independently bound reviews and return existing B2 labels and dispositions.

    UNJUDGED remains absent from the label list by the evaluator's convention.
    Assessments without independent references cannot establish conclusive relevance.
    """
    _check_binding(binding)
    _require(
        b2.digest(presentation) == expected_presentation_sha256
        and b2.digest(private_map) == expected_map_sha256
        and _header_ok(private_map, MAP_VERSION)
        and set(private_map)
        == {
            "version",
            "population_scope",
            "binding",
            "seed",
            "presentation_sha256",
            "identities",
        }
        and private_map["presentation_sha256"] == expected_presentation_sha256
        and private_map["binding"] == binding
        and type(private_map["seed"]) is int,
        "MAP_BINDING_INVALID",
    )
    ids = _presentation_ids(presentation)
    identities = private_map["identities"]
    _require(
        type(identities) is dict and set(identities) == ids,
        "IDENTITY_INVALID",
    )
    _require(
        len({_identity_key(identity) for identity in identities.values()}) == len(ids),
        "DUPLICATE_IDENTITY",
    )
    _require(len(reviews) == len(expected_review_sha256) == 2, "TWO_REVIEWS_REQUIRED")
    left, right = [
        _verified_review(presentation, doc, sha)
        for doc, sha in zip(reviews, expected_review_sha256, strict=True)
    ]
    judges = {doc["reviewer_id"] for doc in reviews}
    _require(len(judges) == 2, "DUPLICATE_REVIEWER")
    conflicts = {
        key
        for key in left.keys() & right
        if left[key]["relevance"] != right[key]["relevance"]
    }
    _require(
        (adjudication is None) == (expected_adjudication_sha256 is None),
        "ADJUDICATION_BINDING_INVALID",
    )
    decisions = {}
    if adjudication is not None and expected_adjudication_sha256 is not None:
        decisions = _verified_review(
            presentation,
            adjudication,
            expected_adjudication_sha256,
            expected_review_sha256,
        )
        _require(
            adjudication["reviewer_id"] not in judges and decisions.keys() <= conflicts,
            "ADJUDICATION_SCOPE_INVALID",
        )
    labels, outcomes = [], []
    for key in sorted(ids):
        if key not in left or key not in right:
            outcome, reason = evaluation.UNJUDGED, "PAIR_INCOMPLETE"
        elif key in conflicts and key not in decisions:
            outcome, reason = evaluation.UNKNOWN, "DISAGREEMENT_UNRESOLVED"
        else:
            chosen = [decisions[key]] if key in decisions else [left[key], right[key]]
            outcome = chosen[0]["relevance"]
            reason = "ADJUDICATED" if key in decisions else "AGREED"
            if outcome in CONCLUSIVE and any(
                judge["reference_independence"] != "INDEPENDENT" for judge in chosen
            ):
                outcome, reason = (
                    evaluation.UNKNOWN,
                    "REFERENCE_INDEPENDENCE_UNRESOLVED",
                )
        if outcome != evaluation.UNJUDGED:
            labels.append({**identities[key], "relevance": outcome})
        outcomes.append({"case_id": key, "relevance": outcome, "disposition": reason})

    report = {
        "population_scope": b2.SYNTHETIC,
        "binding": dict(binding),
        "presentation_sha256": expected_presentation_sha256,
        "map_sha256": expected_map_sha256,
        "review_sha256": list(expected_review_sha256),
        "adjudication_sha256": expected_adjudication_sha256,
        "jointly_reviewed_cases": len(left.keys() & right),
        "disagreements": len(conflicts),
        "outcome_counts": dict(
            sorted(Counter(row["relevance"] for row in outcomes).items())
        ),
        "cases": outcomes,
    }
    return {**binding, "version": development.LABELS_VERSION, "labels": labels}, report
