"""Sensitivity variants use the original evidence ordering components."""

from __future__ import annotations
from typing import Any
from fractions import Fraction

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.delivery_v01.model import Status
from safe_geocoding_pipeline.scoring_v01 import evaluation as ev, experiments
from safe_geocoding_pipeline.scoring_v01.policy import CandidateScore


def test_each_variant_changes_only_its_declared_component() -> None:
    evidence = {
        "country": {"exact_points": 2, "contradiction": False, "state": "MATCH"},
        "locality": {"exact_points": 2, "contradiction": False, "state": "MATCH"},
        "admin": {"exact_points": 0, "contradiction": False, "state": "MISSING_SOURCE"},
        "postcode": {"exact_points": 3, "contradiction": False, "state": "MATCH"},
        "street": {
            "exact_points": 0,
            "contradiction": False,
            "state": "COMPATIBLE",
            "reason": "TYPED_PARSER_ONLY",
        },
        "house": {
            "exact_points": 0,
            "contradiction": True,
            "state": "STRONG_CONTRADICTION",
        },
    }
    score = CandidateScore(
        {"request_execution_id": b"r" * 32, "rank": 2}, b"s" * 32, evidence, {}, 1, 1
    )
    expected = {
        "without_address_points": (1, -4, -1, -1),
        "without_geographic_points": (1, -3, -1, -1),
        "without_conflict_tier": (0, -7, -1, -1),
        "without_reference_credit": (1, -7, 0, -1),
        "without_convergence": (1, -7, -1, 0),
        "experimental_parser_credit": (1, -8, -1, -1),
    }
    for variant, dimensions in expected.items():
        key = experiments._variant_key(score, variant, parser_points=1)
        assert key[:4] == dimensions and key[4:] == score.order[4:]
    assert score.order[:4] == (1, -7, -1, -1)


def test_fixed_intersection_retains_variant_unresolved_denominators() -> None:
    source = "synthetic.csv", 1, b"s" * 32
    common: dict[str, Any] = dict(
        source=source,
        semantic=None,
        status=Status.CANDIDATES_RETURNED,
        pelias_oracle="RELEVANT_RETRIEVED",
        stage13_oracle="RELEVANT_RETRIEVED",
        labels=(ev.RELEVANT, ev.UNKNOWN),
        ranking_eligible=True,
    )
    old = ev.UnitMetrics(
        **common, pairs={"top_1": (False, True), "reciprocal_rank": (Fraction(1, 2), Fraction(1))}
    )
    new = ev.UnitMetrics(
        **common,
        pairs={"top_1": (False, None), "reciprocal_rank": (Fraction(1, 2), None)},
    )
    for details in experiments._intersection([old], [new], [1]).values():
        assert details["intersection_denominator"] == 0
        assert details["baseline_comparable"] == 1
        assert details["variant_comparable"] == 0
        assert details["unresolved"] == 1
        assert details["mean_variant_minus_adopted"] is None
    with pytest.raises(DeliveryError, match="POOL_CHANGED"):
        experiments._intersection(
            [old],
            [
                ev.UnitMetrics(**{**common, "labels": (ev.RELEVANT,)}, pairs={}),
            ],
            [1],
        )
