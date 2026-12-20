"""Arithmetic checks for the aggregate-only Stage 12 timing scenarios."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import pytest

import stage12_runtime_scenarios as timing
import stage12_workload_rehearsal as workload


def example(**changes: str) -> list[str]:
    values = {
        "requests": "1000000",
        "target-rps": "40",
        "sustained-rps": "32",
        "retry-attempts": "20000",
        "control-attempts": "4000",
        "preprocessing-hours": "2",
        "downstream-hours": "1.5",
        "validation-hours": "0.5",
        "copy-hours": "0.25",
        "publication-hours": "0.25",
        "reopen-hours": "0.5",
        "recovery-hours": "0.5",
        "headroom-percent": "15",
    }
    values.update(changes)
    return ["--budget", *(part for k, v in values.items() for part in ("--" + k, v))]


def test_two_distinct_workloads_and_three_global_rates() -> None:
    dev = workload.development()
    assert timing.DEVELOPMENT_ROWS == dev["sources"]
    assert timing.DEVELOPMENT_REQUESTS == dev["distinct_requests"]
    assert timing.PRODUCTION_ROWS == 141_048_582
    table = timing.scenarios()
    assert [(r["requests"], r["global_target_rps"]) for r in table] == [
        (n, r) for n in (141_048_582, 426_389_864) for r in (20, 40, 60)
    ]
    assert [r["ideal_capture_seconds"] for r in table] == [
        7_052_430,
        3_526_215,
        2_350_810,
        21_319_494,
        10_659_747,
        7_106_498,
    ]
    assert all("elapsed_budget_days" not in row for row in table)


def test_replace_scenarios_with_count_even_when_zero() -> None:
    assert timing.plan(["--requests", "105805"])["scenarios"] == timing.scenarios(
        105805
    )
    assert [r["ideal_capture_seconds"] for r in timing.scenarios(105805)] == [
        5291,
        2646,
        1764,
    ]
    assert [r["ideal_capture_seconds"] for r in timing.scenarios(0)] == [0, 0, 0]
    with pytest.raises(ValueError):
        timing.scenarios(True)


def test_never_infer_queue_or_multiply_by_workers() -> None:
    result = timing.plan(example())
    assert result["total_attempts"] == 1_024_000
    assert result["capture_seconds"] == 32_000
    assert result["execution_seconds_before_headroom"] == 51_800
    assert result["headroom_seconds"] == 7_770
    assert result["execution_budget_seconds"] == 59_570
    assert result["queue_hours"] is None
    assert result["elapsed_budget_seconds"] is result["elapsed_budget_days"] is None
    for wait in (0, 2):
        with_queue = timing.plan(example() + ["--queue-hours", str(wait)])
        assert with_queue["execution_budget_seconds"] == 59_570
        assert with_queue["elapsed_budget_seconds"] == 59_570 + wait * 3600
    with pytest.raises(SystemExit):
        timing.plan(example() + ["--workers", "4"])


def test_fractional_seconds_round_only_after_addition() -> None:
    changes = {cost + "-hours": "0" for cost in timing.COSTS}
    changes.update(
        {
            "requests": "1",
            "retry-attempts": "0",
            "control-attempts": "0",
            "sustained-rps": "2.5",
            "headroom-percent": "10",
            "queue-hours": "0.0001",
        }
    )
    result = timing.plan(example(**changes))
    # 0.4 capture + 0.04 margin + 0.36 queue uses 0.8 seconds.
    assert result["capture_seconds"] == result["headroom_seconds"] == 1
    assert result["execution_budget_seconds"] == result["elapsed_budget_seconds"] == 1


@pytest.mark.parametrize(
    "flag,value",
    [
        ("requests", "-1"),
        ("requests", "1.1"),
        ("retry-attempts", "-1"),
        ("requests", str(2**64)),
        ("control-attempts", "1e4"),
        ("target-rps", "80"),
        ("sustained-rps", "0"),
        ("sustained-rps", "40.001"),
        ("validation-hours", "NaN"),
        ("headroom-percent", "inf"),
        ("queue-hours", "-2"),
    ],
)
def test_bad_budgets_are_refused(flag: str, value: str) -> None:
    with pytest.raises(SystemExit):
        timing.plan(example(**{flag: value}))


def test_missing_cost_is_not_zero_and_budget_flags_cannot_be_ignored() -> None:
    for args in (
        example()[:-2],
        example()[1:],
        ["--budget"],
        ["--queue-hours", "0"],
        example(**{"requests": "0", "control-attempts": "0"}),
    ):
        with pytest.raises(SystemExit):
            timing.plan(args)


def test_standalone_cli_uses_no_local_inputs(tmp_path: Path) -> None:
    cmd = [sys.executable, "-IB", str(Path(timing.__file__).resolve())]
    done = subprocess.run(cmd, check=True, capture_output=True, cwd=tmp_path)
    assert json.loads(done.stdout) == timing.plan([])
    assert not list(tmp_path.iterdir())
