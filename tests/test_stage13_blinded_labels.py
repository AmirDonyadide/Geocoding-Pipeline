"""Invented fixtures for an experimental blinded label round trip."""

from __future__ import annotations
from typing import Any, Sequence
from pathlib import Path
import json
from hashlib import sha256

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.scoring_v01 import blinded_labels as blind
from safe_geocoding_pipeline.scoring_v01 import development_evaluation as development


def digest(text: str) -> str:
    return sha256(text.encode()).hexdigest()


BINDING = {key: digest(key) for key in blind.BINDING_FIELDS}


def cases() -> list[dict[str, Any]]:
    return [
        {
            "source_file": "invented.csv",
            "source_logical_record_number": i,
            "stable_source_row_id_v1": digest(f"invented-source-{i}"),
            "request_execution_id": digest("invented shared execution"),
            "pelias_rank": i,
            "raw_feature_sha256": digest(f"invented-feature-{i}"),
            "source_address": f"Invented source address {i}",
            "candidate_address": f"Invented candidate address {i}",
        }
        for i in range(1, 7)
    ]


def prepare(items: Any, **overrides: Any) -> Any:
    return blind.prepare(
        items,
        **{
            "binding": BINDING,
            "population_scope": b2.SYNTHETIC,
            "seed": 152,
            **overrides,
        },
    )


def judgment(case_id: Any, relevance: Any, reference_independence: str="INDEPENDENT") -> dict[str, Any]:
    return {
        "case_id": case_id,
        "relevance": relevance,
        "reference_id": "invented-independent-reference-record",
        "reference_date": "2025-01-02",
        "reference_independence": reference_independence,
        "reason": "Invented adjudication evidence",
    }


def _package() -> tuple[Any, Any, list[Any], dict[Any, Any]]:
    shown, mapping = prepare(cases())
    slots = {
        int(case["candidate_address"].split()[-1]): case["case_id"]
        for case in shown["cases"]
    }
    left = blind.review(
        shown,
        "judge-a",
        [
            judgment(slots[1], "RELEVANT"),
            judgment(slots[2], "NOT_RELEVANT"),
            judgment(slots[3], "RELEVANT"),
            judgment(slots[4], "AMBIGUOUS"),
            judgment(slots[5], "RELEVANT"),
            judgment(slots[6], "NOT_RELEVANT"),
        ],
    )
    right = blind.review(
        shown,
        "judge-b",
        [
            judgment(slots[1], "RELEVANT"),
            judgment(slots[2], "RELEVANT"),
            judgment(slots[3], "NOT_RELEVANT"),
            judgment(slots[4], "AMBIGUOUS"),
            judgment(slots[5], "RELEVANT", "OVERLAP"),
        ],
    )
    return shown, mapping, [left, right], slots


def _resolve(
    shown: dict[str, Any],
    mapping: dict[str, Any],
    reviews: Sequence[dict[str, Any]],
    **overrides: Any,
) -> tuple[dict[str, Any], dict[str, Any]]:
    return blind.resolve(
        shown,
        mapping,
        reviews,
        **{
            "binding": BINDING,
            "expected_presentation_sha256": b2.digest(shown),
            "expected_map_sha256": b2.digest(mapping),
            "expected_review_sha256": [b2.digest(doc) for doc in reviews],
            **overrides,
        },
    )


def test_order_is_reproducible_without_revealing_identity_or_rank() -> None:
    original = cases()
    shown, mapping = prepare(original)
    assert prepare(list(reversed(original))) == (shown, mapping)
    assert prepare(original, seed=153)[0] != shown
    reranked = [{**case, "pelias_rank": 7 - case["pelias_rank"]} for case in original]
    assert prepare(reranked)[0] == shown
    assert prepare(reranked)[1] != mapping
    assert set(shown) == {"version", "population_scope", "cases"}
    assert all(
        set(item) == {"case_id", "source_address", "candidate_address"}
        for item in shown["cases"]
    )
    assert all(
        set(entry) == set(blind.IDENTITY_FIELDS)
        for entry in mapping["identities"].values()
    )
    with pytest.raises(DeliveryError, match="SYNTHETIC_FIXTURE_REQUIRED"):
        prepare(original, population_scope=b2.DEVELOPMENT)
    with pytest.raises(DeliveryError, match="CASE_INVALID"):
        prepare([{**original[0], "score": "leak"}])


def test_serialized_blinded_import_preserves_disagreement_and_reference_uncertainty(
    tmp_path: Path,
) -> None:
    shown, mapping, reviews, slots = _package()
    shas = [b2.digest(doc) for doc in reviews]
    adjudication = blind.review(
        shown,
        "judge-c",
        [judgment(slots[2], "NOT_RELEVANT")],
        prior_reviews=shas,
    )
    restored = []
    for index, document in enumerate([shown, mapping, *reviews, adjudication]):
        path = tmp_path / f"synthetic-sheet-{index}.json"
        path.write_bytes(b2.canonical(document))
        restored.append(json.loads(path.read_bytes()))

    labels, report = blind.resolve(
        restored[0],
        restored[1],
        restored[2:4],
        binding=BINDING,
        expected_presentation_sha256=b2.digest(shown),
        expected_map_sha256=b2.digest(mapping),
        expected_review_sha256=shas,
        adjudication=restored[4],
        expected_adjudication_sha256=b2.digest(adjudication),
    )
    assert labels["version"] == development.LABELS_VERSION
    assert {key: labels[key] for key in BINDING} == BINDING
    assert report["jointly_reviewed_cases"] == 5
    assert report["disagreements"] == 2
    assert report["outcome_counts"] == {
        "RELEVANT": 1,
        "NOT_RELEVANT": 1,
        "UNKNOWN": 2,
        "AMBIGUOUS": 1,
        "UNJUDGED": 1,
    }
    by_source = {
        item["source_logical_record_number"]: item for item in labels["labels"]
    }
    assert {k: item["relevance"] for k, item in by_source.items()} == {
        1: "RELEVANT",
        2: "NOT_RELEVANT",
        3: "UNKNOWN",
        4: "AMBIGUOUS",
        5: "UNKNOWN",
    }
    for source, label in by_source.items():
        assert {k: v for k, v in label.items() if k != "relevance"} == {
            k: v for k, v in cases()[source - 1].items() if k in blind.IDENTITY_FIELDS
        }
    assert {item["disposition"] for item in report["cases"]} == {
        "AGREED",
        "ADJUDICATED",
        "DISAGREEMENT_UNRESOLVED",
        "REFERENCE_INDEPENDENCE_UNRESOLVED",
        "PAIR_INCOMPLETE",
    }


def test_unresolved_reference_in_adjudication_cannot_create_a_known_label() -> None:
    shown, mapping, reviews, slots = _package()
    decision = blind.review(
        shown,
        "judge-c",
        [judgment(slots[2], "NOT_RELEVANT", "UNKNOWN")],
        prior_reviews=[b2.digest(doc) for doc in reviews],
    )
    labels, _ = _resolve(
        shown,
        mapping,
        reviews,
        adjudication=decision,
        expected_adjudication_sha256=b2.digest(decision),
    )
    target = next(x for x in labels["labels"] if x["source_logical_record_number"] == 2)
    assert target["relevance"] == "UNKNOWN"


def test_reject_duplicate_and_mismatched_cases_or_judgments() -> None:
    sample = cases()
    with pytest.raises(DeliveryError, match="DUPLICATE_IDENTITY"):
        prepare([*sample, {**sample[0], "raw_feature_sha256": digest("different")}])
    shown, mapping, reviews, slots = _package()
    with pytest.raises(DeliveryError, match="JUDGMENT_INVALID"):
        blind.review(shown, "judge-a", [judgment("case-bad", "RELEVANT")])
    item = judgment(slots[1], "RELEVANT")
    with pytest.raises(DeliveryError, match="JUDGMENT_INVALID"):
        blind.review(shown, "judge-a", [item, item])
    with pytest.raises(DeliveryError, match="JUDGMENT_INVALID"):
        blind.review(shown, "judge-a", [{**item, "reference_date": "20250230"}])
    with pytest.raises(DeliveryError, match="DUPLICATE_REVIEWER"):
        _resolve(shown, mapping, [reviews[0], {**reviews[1], "reviewer_id": "judge-a"}])

    duplicate_map = {
        **mapping,
        "identities": {
            **mapping["identities"],
            slots[1]: mapping["identities"][slots[2]],
        },
    }
    with pytest.raises(DeliveryError, match="DUPLICATE_IDENTITY"):
        _resolve(shown, duplicate_map, reviews)


@pytest.mark.parametrize("target", ["presentation", "map", "review", "binding"])
def test_reject_altered_or_incompatible_bindings(target: str) -> None:
    shown, mapping, reviews, slots = _package()
    expected: dict[str, Any] = {
        "expected_presentation_sha256": b2.digest(shown),
        "expected_map_sha256": b2.digest(mapping),
        "expected_review_sha256": [b2.digest(doc) for doc in reviews],
    }
    if target == "presentation":
        shown["cases"][0]["candidate_address"] += " altered"
    elif target == "map":
        mapping["identities"][slots[1]]["pelias_rank"] = 17
    elif target == "review":
        reviews[0]["judgments"][0]["relevance"] = "UNKNOWN"
    else:
        expected["binding"] = {**BINDING, "stage12_projection_id": digest("unrelated")}
    with pytest.raises(DeliveryError, match="BINDING_INVALID"):
        _resolve(shown, mapping, reviews, **expected)


@pytest.mark.parametrize("defect", ["same_reviewer", "wrong_hashes", "no_dispute"])
def test_adjudicator_requires_independent_identity_and_actual_conflict(defect: str) -> None:
    shown, mapping, reviews, slots = _package()
    shas = [b2.digest(doc) for doc in reviews]
    decision = blind.review(
        shown,
        "judge-a" if defect == "same_reviewer" else "judge-c",
        [judgment(slots[1 if defect == "no_dispute" else 2], "NOT_RELEVANT")],
        prior_reviews=shas if defect != "wrong_hashes" else list(reversed(shas)),
    )
    with pytest.raises(
        DeliveryError, match="ADJUDICATION_SCOPE_INVALID|REVIEW_BINDING_INVALID"
    ):
        _resolve(
            shown,
            mapping,
            reviews,
            adjudication=decision,
            expected_adjudication_sha256=b2.digest(decision),
        )


def test_shared_response_retains_separate_source_relevance() -> None:
    one, two = cases()[:2]
    two = {
        **two,
        "pelias_rank": one["pelias_rank"],
        "raw_feature_sha256": one["raw_feature_sha256"],
        "candidate_address": one["candidate_address"],
    }
    shown, mapping = prepare([one, two])
    sheets = []
    for reviewer in ("judge-a", "judge-b"):
        sheets.append(
            blind.review(
                shown,
                reviewer,
                [
                    judgment(
                        case["case_id"],
                        "RELEVANT"
                        if case["source_address"] == one["source_address"]
                        else "NOT_RELEVANT",
                    )
                    for case in shown["cases"]
                ],
            )
        )
    labels, _ = _resolve(shown, mapping, sheets)
    evidence = labels["labels"]
    for field in ("request_execution_id", "pelias_rank", "raw_feature_sha256"):
        assert evidence[0][field] == evidence[1][field]
    assert {
        item["stable_source_row_id_v1"]: item["relevance"] for item in evidence
    } == {
        one["stable_source_row_id_v1"]: "RELEVANT",
        two["stable_source_row_id_v1"]: "NOT_RELEVANT",
    }


def test_repeated_raw_features_at_distinct_ranks_have_identical_displays() -> None:
    first = cases()[0]
    second = {**first, "pelias_rank": 2}
    shown, mapping = prepare([first, second])
    assert prepare([second, first]) == (shown, mapping)
    assert len(shown["cases"]) == 2
    assert {row["candidate_address"] for row in shown["cases"]} == {
        first["candidate_address"]
    }
    assert {row["pelias_rank"] for row in mapping["identities"].values()} == {1, 2}
    for field in ("candidate_address", "source_address"):
        with pytest.raises(DeliveryError, match="DISPLAY_IDENTITY_CONFLICT"):
            prepare([first, {**second, field: "Inconsistent display"}])
