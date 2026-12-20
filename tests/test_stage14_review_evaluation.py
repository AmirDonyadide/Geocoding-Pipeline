"""Small invented, hand-counted independent Stage 14 review examples."""

from copy import deepcopy
from typing import Any

import pytest

from safe_geocoding_pipeline.matching_v01 import engine, model
from safe_geocoding_pipeline.matching_v01 import review_evaluation as r
from safe_geocoding_pipeline.matching_v01.spatial import metres
from safe_geocoding_pipeline.matching_v01.fixtures import example


def data() -> tuple[list[model.Packet], dict[model.Occurrence, model.Row]]:
    packets = [*example(1), *example(14)]
    packets[1].row.source["source_file"] = "no-query.csv"
    decisions = {
        p.r: engine.decide(
            p, "SYNTHETIC", lambda _: (False, {}), b"a" * 32, b"b" * 32, lambda _: False
        ).decision
        for p in packets
    }
    return packets, decisions


def judgment(q: str, value: Any) -> model.Row:
    return dict(
        question=q,
        value=value,
        reference_id="fictional-independent-survey-1",
        reference_date="2026-01-01",
        reference_independence="INDEPENDENT",
        reason="Invented independently recorded address evidence.",
    )


def known_entity() -> model.Row:
    return dict(
        namespace="fiction/DE",
        version="v1",
        level="ADDRESS",
        code='["DE","town-1","street-1","civic-1"]#unit1',
    )


def setup() -> tuple[Any, ...]:
    packets, decisions = data()
    public, private = r.prepare(
        packets,
        decisions,
        protocol_sha256="a" * 64,
        seed=4,
        point_targets={
            packets[0].r: dict(
                target="invented-building", epoch="2026-01-01", crs="OGC:CRS84"
            )
        },
    )
    cid = next(k for k, v in private["cases"].items() if v["candidates"])
    aid = next(iter(private["cases"][cid]["candidates"]))
    labels = [
        judgment(f"identity|{cid}|{aid}|ADDRESS", "TRUE"),
        judgment(f"tier|{cid}|ADDRESS", "EXACT_ADDRESS"),
        judgment(f"method|{cid}|{aid}", "VERIFIED_BUILDING"),
        *[
            judgment(f"opportunity|{k}", "TRUE" if k == cid else "FALSE")
            for k in private["cases"]
        ],
    ]
    labels.append(judgment(f"entity|{cid}|{aid}|ADDRESS", known_entity()))
    return packets, decisions, public, private, cid, aid, labels


def resolved(
    public: model.Row,
    private: model.Row,
    left: model.Row,
    right: model.Row,
    third: model.Row | None = None,
) -> model.Row:
    return r.resolve(
        public,
        private,
        [left, right],
        expected_presentation_sha256=r._hash(public),
        expected_map_sha256=r._hash(private),
        expected_review_sha256=[r._hash(left), r._hash(right)],
        adjudication=third,
        expected_adjudication_sha256=r._hash(third) if third else None,
    )


def test_blinded_totality_and_cross_file_identity() -> None:
    packets, decisions, public, private, *_ = setup()
    text = str(public)
    for key in (
        "source_file",
        "pelias_rank",
        "score_position",
        "decision_status",
        "confidence",
        "selected_entity",
    ):
        assert key not in text
    assert len(public["identity_cases"]) == len(packets) == 2
    assert any(not x["candidates"] for x in public["identity_cases"])
    assert any(x["supplied_address"]["house"] for x in public["identity_cases"])
    duplicate = deepcopy(packets[0])
    duplicate.row.source["source_file"] = "identical-copy.csv"
    decisions[duplicate.r] = {
        **decisions[packets[0].r],
        "source_file": "identical-copy.csv",
    }
    _, mapping = r.prepare(
        [*packets, duplicate], decisions, protocol_sha256="a" * 64, seed=4
    )
    assert len(mapping["cases"]) == 3
    assert private != mapping


def test_hand_counted_accuracy_missingness_method_and_tier() -> None:
    packets, decisions, public, private, cid, _, labels = setup()
    left, right = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, left, right)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    assert report["counts"]["population"] == 2
    assert report["counts"]["ACCEPTED"] == 1
    assert report["counts"]["NO_QUERY"] == 1
    assert report["accepted_precision"] == 1
    assert report["accepted_label_coverage"] == 1
    assert report["tier_confusion"] == {"ADDRESS|EXACT_ADDRESS|EXACT_ADDRESS": 1}
    assert report["method_confusion"] == {"VERIFIED_BUILDING|VERIFIED_BUILDING": 1}
    assert report["counts"]["points_without_independent_control"] == 1
    assert result["agreement"]["doubly_rated"] == 6
    assert result["endpoints"][f"tier|{cid}|POSTCODE"]["status"] == "MISSING"


def test_separate_axis_overclaim_and_indeterminate() -> None:
    packets, decisions, public, private, cid, _, labels = setup()
    labels[1]["value"] = "STREET_ADDRESS"
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    assert report["counts"]["tier_overclaims"] == 1
    assert report["accepted_precision"] == 0
    labels[1]["value"] = "UNKNOWN"
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    assert report["accepted_precision"] is None
    assert report["counts"]["accepted_indeterminate"] == 1
    assert f"tier|{cid}|LOCALITY" in public["questions"]
    assert "POSTCODE" not in public["questions"][f"tier|{cid}|LOCALITY"]


def test_third_adjudicator_disagreement_and_missing_preserved() -> None:
    _, _, public, private, cid, aid, labels = setup()
    left = r.review(public, "one", labels)
    changed = deepcopy(labels)
    changed[0]["value"] = "FALSE"
    changed.pop(-2)
    right = r.review(public, "two", changed)
    result = resolved(public, private, left, right)
    q = f"identity|{cid}|{aid}|ADDRESS"
    assert result["endpoints"][q]["status"] == "DISPUTED"
    assert result["agreement"] == dict(doubly_rated=5, disagreements=1, adjudicated=0)
    prior = [r._hash(left), r._hash(right)]
    third = r.review(public, "three", [labels[0]], prior_reviews=prior)
    result = resolved(public, private, left, right, third)
    assert result["endpoints"][q]["value"] == "TRUE"
    assert result["endpoints"][q]["first"]["value"] == "TRUE"
    assert result["endpoints"][q]["second"]["value"] == "FALSE"
    third["reviewer_id"] = "one"
    with pytest.raises(model.Invalid, match="THIRD_INDEPENDENT"):
        resolved(public, private, left, right, third)


def test_independent_control_geodesic_and_uncertainty_remain_separate() -> None:
    packets, decisions, public, private, cid, _, labels = setup()
    d = decisions[private["cases"][cid]["occurrence"]]
    control = dict(
        longitude=d["longitude"],
        latitude=d["latitude"],
        target="invented-building",
        epoch="2026-01-01",
        crs="OGC:CRS84",
        method="independent-survey",
        uncertainty_kind="HARD_BOUND",
        uncertainty_m=2.0,
        coverage=None,
    )
    labels.append(judgment(f"control|{cid}", control))
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    (error,) = report["positional_errors"]
    assert error["error_m"] == pytest.approx(0, abs=1e-8)
    assert error["reference_control"]["uncertainty_m"] == 2
    assert error["model_uncertainty"] == d["uncertainty"]
    assert error["application_acceptance"] == "UNVALIDATED"
    # WGS84 equatorial degree, independent known geodesic example.
    assert metres((0, 0), (1, 0)) == pytest.approx(111319.49079327357, abs=1e-6)


def test_binding_and_reference_rejection() -> None:
    packets, decisions, public, private, _, _, labels = setup()
    labels[0]["reference_independence"] = "DEPENDENT"
    with pytest.raises(model.Invalid, match="INDEPENDENCE"):
        r.review(public, "one", labels)
    labels[0]["value"] = "UNKNOWN"
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    bad = deepcopy(decisions)
    bad[packets[0].r]["geometry_class"] = "NONE"
    with pytest.raises(model.Invalid, match="EVALUATION_BINDING"):
        r.evaluate(
            packets, bad, private, result, expected_resolved_sha256=r._hash(result)
        )
    packets[0].row.binding["population_scope"] = "DEVELOPMENT"
    with pytest.raises(model.Invalid, match="SYNTHETIC_ONLY"):
        r.prepare(packets, decisions, protocol_sha256="a" * 64, seed=1)


def test_contradictory_consensus_is_indeterminate() -> None:
    packets, decisions, public, private, cid, _, labels = setup()
    for item in labels:
        if item["question"] == f"opportunity|{cid}":
            item["value"] = "FALSE"
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    assert report["accepted_precision"] is None
    assert report["counts"]["accepted_indeterminate"] == 1
    assert report["counts"]["inconsistent_independent_labels"] == 1


@pytest.mark.parametrize(
    "field,value", [("target", "unrelated-centroid"), ("epoch", "1900-01-01")]
)
def test_control_target_or_epoch_mismatch_withholds_error(
    field: str, value: str
) -> None:
    packets, decisions, public, private, cid, _, labels = setup()
    d = decisions[private["cases"][cid]["occurrence"]]
    control = dict(
        longitude=d["longitude"],
        latitude=d["latitude"],
        target="invented-building",
        epoch="2026-01-01",
        crs="OGC:CRS84",
        method="independent-survey",
        uncertainty_kind="HARD_BOUND",
        uncertainty_m=2.0,
        coverage=None,
    )
    control[field] = value
    labels.append(judgment(f"control|{cid}", control))
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    assert report["positional_errors"] == []
    assert report["counts"]["points_with_incompatible_or_undeclared_target"] == 1


@pytest.mark.parametrize("missing", ["OMITTED", "UNJUDGED"])
def test_adjudicator_cannot_fill_either_missing_vote_representation(
    missing: str,
) -> None:
    _, _, public, private, _, _, labels = setup()
    left = r.review(public, "one", labels)
    changed = deepcopy(labels)
    if missing == "OMITTED":
        changed.pop(0)
    else:
        changed[0]["value"] = "UNJUDGED"
    right = r.review(public, "two", changed)
    third = r.review(
        public, "three", [labels[0]], prior_reviews=[r._hash(left), r._hash(right)]
    )
    with pytest.raises(model.Invalid, match="ADJUDICATION_SCOPE"):
        resolved(public, private, left, right, third)
    imported = resolved(public, private, left, right)
    assert imported["endpoints"][labels[0]["question"]]["value"] == "UNJUDGED"


@pytest.mark.parametrize("state", ["UNKNOWN", "AMBIGUOUS", "UNJUDGED"])
def test_control_indeterminate_states_remain_distinct(state: str) -> None:
    packets, decisions, public, private, cid, _, labels = setup()
    labels.append(judgment(f"control|{cid}", state))
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    assert report["positional_errors"] == []
    assert report["counts"]["control_" + state] == 1


def test_opportunity_is_independent_of_abstention_and_missing_identity() -> None:
    packets = [example(i)[0] for i in (1, 2, 9, 7, 8, 13)]
    decisions = {}
    for i, packet in enumerate(packets):
        packet.row.source["source_file"] = f"synthetic-{i}.csv"
        decisions[packet.r] = engine.decide(
            packet,
            "SYNTHETIC",
            lambda _: (False, {}),
            b"a" * 32,
            b"b" * 32,
            lambda _: False,
        ).decision
    public, private = r.prepare(packets, decisions, protocol_sha256="c" * 64, seed=13)
    cases = {case["occurrence"]: cid for cid, case in private["cases"].items()}
    cid = cases[packets[0].r]
    (aid,) = private["cases"][cid]["candidates"]
    labels = [
        judgment(f"identity|{cid}|{aid}|ADDRESS", "TRUE"),
        judgment(f"tier|{cid}|ADDRESS", "EXACT_ADDRESS"),
        judgment(f"entity|{cid}|{aid}|ADDRESS", known_entity()),
        judgment(f"opportunity|{cases[packets[1].r]}", "FALSE"),
        judgment(f"opportunity|{cases[packets[3].r]}", "TRUE"),
        judgment(f"opportunity|{cases[packets[4].r]}", "FALSE"),
    ]
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    counts = report["counts"]
    assert counts["ACCEPTED"] == counts["ABSTAINED"] == 3
    assert counts["avoidable_abstentions"] == counts["correct_abstentions"] == 1
    assert counts["accepted_indeterminate"] == 1
    assert report["accepted_precision"] == 1 / 2
    assert report["accepted_label_coverage"] == 2 / 3
    assert report["accepted_precision_bounds"] == {"lower": 1 / 3, "upper": 2 / 3}


def test_no_accepted_decisions_has_no_precision_bounds() -> None:
    packets, decisions = data()
    del decisions[packets.pop(0).r]
    public, private = r.prepare(packets, decisions, protocol_sha256="d" * 64, seed=13)
    docs = [r.review(public, who, []) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    assert report["accepted_precision"] is None
    assert report["accepted_label_coverage"] is None
    assert report["accepted_precision_bounds"] is None


def test_negative_pool_opportunity_alone_establishes_wrong_acceptance() -> None:
    packets, decisions, public, private, cid, _, _ = setup()
    labels = [judgment(f"opportunity|{cid}", "FALSE")]
    docs = [r.review(public, who, labels) for who in ("one", "two")]
    result = resolved(public, private, *docs)
    report = r.evaluate(
        packets, decisions, private, result, expected_resolved_sha256=r._hash(result)
    )
    assert report["accepted_precision"] == 0
    assert report["counts"]["accepted_wrong"] == 1
    assert report["counts"]["false_acceptances_no_opportunity"] == 1
