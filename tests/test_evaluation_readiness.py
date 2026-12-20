"""Independent exact planning checks for the fixed, generated demonstration."""

from fractions import Fraction
from itertools import combinations
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

import evaluation_readiness as example


@pytest.mark.parametrize(
    "p,expected",
    [(Fraction(95, 100), 59), (Fraction(98, 100), 149), (Fraction(99, 100), 299)],
)
def test_zero_error_boundary_is_minimal(p: Fraction, expected: int) -> None:
    alpha = Fraction(1, 20)
    n = example._zero_error_units(p, alpha)
    assert n == expected
    assert p**n <= alpha < p ** (n - 1)


def test_multiplicity_and_finite_search_limit() -> None:
    p = Fraction(99, 100)
    assert example._zero_error_units(p, Fraction(1, 20), limit=298) is None
    n = example._zero_error_units(p, Fraction(1, 200))
    assert n == 528
    assert p**n <= Fraction(1, 200) < p ** (n - 1)


@pytest.mark.parametrize(
    "p,a,limit",
    [
        (0.99, Fraction(1, 20), 5000),
        (Fraction(1), Fraction(1, 20), 5000),
        (Fraction(0), Fraction(1, 20), 5000),
        (Fraction(9, 10), Fraction(0), 5000),
        (Fraction(9, 10), Fraction(1), 5000),
        (Fraction(9, 10), 0.05, 5000),
        (Fraction(10000, 10001), Fraction(1, 20), 5000),
        (Fraction(9, 10), Fraction(1, 20), True),
        (Fraction(9, 10), Fraction(1, 20), 5001),
        (Fraction(9, 10), Fraction(1, 20), 0),
    ],
)
def test_invalid_plan(p: Any, a: Any, limit: Any) -> None:
    with pytest.raises(ValueError, match="INVALID_SYNTHETIC_PRECISION_PLAN"):
        example._zero_error_units(p, a, limit=limit)


def test_concentration_distinguishes_same_row_totals() -> None:
    report = example.demonstration()
    cases = report["same_row_count_different_concentration"]
    assert {v["rows"] for v in cases.values()} == {1000}
    assert cases["balanced"]["effective_weight_contributors"] == "10"
    assert cases["dominated"]["effective_weight_contributors"] == "100000/98209"
    assert cases["dominated"]["largest_weight_share"] == "991/1000"
    assert cases["inseparable"]["effective_weight_contributors"] == "1"
    assert report["real_sample_size"] is None
    assert report["scientific_acceptance"] == "UNASSESSED"


@pytest.mark.parametrize(
    "weights", [(), (0,), (-1,), (True,), (1.1,), (1_000_000_001,)]
)
def test_invalid_group_weights(weights: Any) -> None:
    with pytest.raises(ValueError, match="INVALID_SYNTHETIC_GROUP_WEIGHTS"):
        example._concentration(weights)


def test_fixed_cli_accepts_no_real_inputs(tmp_path: Path) -> None:
    command = [sys.executable, "-B", str(Path(example.__file__).resolve())]
    result = json.loads(subprocess.check_output(command, cwd=tmp_path))
    assert result == example.demonstration()
    for arg in (
        "--input=population.json",
        "--execute",
        "--approve",
        "--scope=DEVELOPMENT",
    ):
        failed = subprocess.run([*command, arg], cwd=tmp_path, capture_output=True)
        assert failed.returncode == 2 and not failed.stdout
    assert not list(tmp_path.iterdir())


def test_finite_lower_counts_match_every_small_sample() -> None:
    # Enumerate labelled subsets directly, independent of the recurrence.
    for total in range(1, 10):
        for n in range(total + 1):
            samples = list(combinations(range(total), n))
            for alpha in (Fraction(1, 20), Fraction(1, 4), Fraction(1, 2)):
                for hits in range(n + 1):
                    expected = next(
                        good
                        for good in range(total + 1)
                        if sum(
                            sum(i < good for i in subset) >= hits for subset in samples
                        )
                        > alpha * len(samples)
                    )
                    assert example._lower_count(total, n, hits, alpha) == expected


def test_strata_use_release_counts_and_pessimistic_labels() -> None:
    report = example._fixed_frame(
        ((10, 10, 7, 2), (90, 0, 0, 0), (0, 0, 0, 0)), comparisons=6
    )
    assert report["per_comparison_alpha"] == "1/120"
    assert [c["lower_count"] for c in report["cells"]] == [7, 0, 0]
    assert report["cells"][0]["wrong"] == 1
    assert report["precision_lower"] == "7/100"
    empty = example._fixed_frame(((0, 0, 0, 0),), comparisons=1)
    assert empty["precision_lower"] is None
    plan = ((35_000, 500, 500, 0),)
    a = example._fixed_frame(plan, comparisons=1)
    b = example._fixed_frame(plan, comparisons=10)
    assert 500 < b["lower_successes"] < a["lower_successes"] < 35_000


@pytest.mark.parametrize(
    "cells,k",
    [
        ((), 1),
        (((3, 1, 1, 1),), 1),
        (((2, 3, 0, 0),), 1),
        (((1, 1, 0, -1),), 1),
        (((5, 2, True, 0),), 1),
        (((5, 2, 1),), 1),
        (((2, 1, 0, 0), (3, 1, 1, 0)), 1),
        (((35_000, 0, 0, 0), (1, 0, 0, 0)), 2),
        (((5, 3, 1, 0),), True),
    ],
)
def test_invalid_fixed_frame(cells: Any, k: Any) -> None:
    with pytest.raises(ValueError, match="INVALID_SYNTHETIC_FRAME"):
        example._fixed_frame(cells, comparisons=k)
