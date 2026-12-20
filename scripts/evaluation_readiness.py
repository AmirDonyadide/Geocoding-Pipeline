"""Fixed synthetic planning arithmetic for the existing evaluation proposal.

No input files, labels, service, authority or real evaluation entry point.
The idealized independent-unit illustration cannot size clustered row review.
"""

from __future__ import annotations

import argparse
from fractions import Fraction
import json
from typing import Any


def _zero_error_units(
    precision: Fraction, error_budget: Fraction, *, limit: int = 5_000
) -> int | None:
    """First n with precision**n <= error_budget, using exact arithmetic.

    This inverts the probability of n successes under an independent Bernoulli
    model at the hypothesized precision. Real clustered or stratified sampling
    requires the separately preregistered design and its own calculation.
    """
    if (
        type(precision) is not Fraction
        or type(error_budget) is not Fraction
        or not 0 < precision < 1
        or not 0 < error_budget < 1
        or max(precision.denominator, error_budget.denominator) > 10_000
        or type(limit) is not int
        or not 1 <= limit <= 5_000
    ):
        raise ValueError("INVALID_SYNTHETIC_PRECISION_PLAN")
    tail = Fraction(1)
    for units in range(1, limit + 1):
        tail *= precision
        if tail <= error_budget:
            return units
    return None


def _concentration(weights: tuple[int, ...]) -> dict[str, int | str]:
    """Describe contributing weights without claiming statistical independence."""
    if not 1 <= len(weights) <= 100_000 or any(
        type(w) is not int or not 1 <= w <= 1_000_000_000 for w in weights
    ):
        raise ValueError("INVALID_SYNTHETIC_GROUP_WEIGHTS")
    total = sum(weights)
    return {
        "rows": total,
        "groups": len(weights),
        "effective_weight_contributors": str(
            Fraction(total * total, sum(w * w for w in weights))
        ),
        "largest_weight_share": str(Fraction(max(weights), total)),
    }


def demonstration() -> dict[str, Any]:
    return {
        "scope": "SYNTHETIC_PLANNING_ONLY",
        "scientific_acceptance": "UNASSESSED",
        "real_sample_size": None,
        "independent_bernoulli_zero_error_illustration": {
            "one_sided_error_budget": "1/20",
            "unadjusted_claims": [
                {
                    "hypothesized_precision": str(p),
                    "minimum_all_successful_units": _zero_error_units(
                        p, Fraction(1, 20)
                    ),
                }
                for p in (Fraction(95, 100), Fraction(98, 100), Fraction(99, 100))
            ],
            "ten_claims_equal_error_allocation_at_99_percent": _zero_error_units(
                Fraction(99, 100), Fraction(1, 200)
            ),
        },
        "same_row_count_different_concentration": {
            "balanced": _concentration((100,) * 10),
            "dominated": _concentration((991,) + (1,) * 9),
            "inseparable": _concentration((1000,)),
        },
        "limitations": [
            "The precision values are existing discussion proposals, not adopted targets.",
            "All-success arithmetic assumes independent Bernoulli units and zero errors.",
            "Real sample sizes need design, strata, exposure, nonresponse and group evidence.",
            "Effective weight contributors describe concentration, not independent sample size.",
        ],
    }


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__, allow_abbrev=False).parse_args()
    print(json.dumps(demonstration(), indent=2, allow_nan=False))
