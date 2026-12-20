"""Offline timing scenarios for one Stage 12 retrieval policy and workload.

Only aggregate numbers are accepted. No data input, cluster or service access.
"""

from __future__ import annotations

import argparse
import json
import math
import re
from collections.abc import Sequence
from fractions import Fraction

# D013 (production population) and the accepted Stage 12A DEVELOPMENT catalogue.
PRODUCTION_ROWS = 141_048_582
DEVELOPMENT_ROWS = 35_000
DEVELOPMENT_REQUESTS = 105_805
TARGETS = (20, 40, 60)
COSTS = (
    "preprocessing",
    "downstream",
    "validation",
    "copy",
    "publication",
    "reopen",
    "recovery",
)
HOUR = 3600
DAY = 24 * HOUR


def _count(text: str) -> int:
    if not re.fullmatch(r"[0-9]+", text):
        raise argparse.ArgumentTypeError("expected a nonnegative integer count")
    value = int(text)
    if value >= 2**64:
        raise argparse.ArgumentTypeError("count exceeds unsigned 64-bit range")
    return value


def _amount(text: str) -> Fraction:
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text):
        raise argparse.ArgumentTypeError("expected a nonnegative decimal")
    value = Fraction(text)
    if value >= 2**64 or value.denominator > 10**18:
        raise argparse.ArgumentTypeError("amount exceeds supported numeric precision")
    return value


def scenarios(requests: int | None = None) -> list[dict[str, str | int | float]]:
    """One pass with continuous ideal pacing. Ratios are sensitivity cases only."""
    if requests is not None and (
        type(requests) is not int or not 0 <= requests < 2**64
    ):
        raise ValueError("invalid request count")
    cases = (
        [("specified_count", requests)]
        if requests is not None
        else [
            ("one_per_row", PRODUCTION_ROWS),
            (
                "development_ratio",
                math.ceil(
                    Fraction(PRODUCTION_ROWS * DEVELOPMENT_REQUESTS, DEVELOPMENT_ROWS)
                ),
            ),
        ]
    )
    return [
        {
            "assumption": name,
            "requests": count,
            "global_target_rps": rate,
            "ideal_capture_seconds": math.ceil(Fraction(count, rate)),
            "ideal_capture_days": round(count / (DAY * rate), 4),
        }
        for name, count in cases
        for rate in TARGETS
    ]


def _budget(args: argparse.Namespace) -> dict[str, object]:
    """Account for each non-overlapping cost once. Keep queue outside the margin."""
    hours = {cost: getattr(args, cost + "_hours") for cost in COSTS}
    attempts = args.requests + args.retry_attempts + args.control_attempts
    capture = attempts / args.sustained_rps
    execution = capture + HOUR * sum(hours.values())
    margin = execution * args.headroom_percent / 100
    budget = execution + margin
    queue = args.queue_hours
    return {
        "mode": "conditional_budget",
        "requests": args.requests,
        "retry_attempts": args.retry_attempts,
        "control_attempts": args.control_attempts,
        "total_attempts": attempts,
        "global_target_rps": args.target_rps,
        "sustained_attempts_per_second": float(args.sustained_rps),
        "capture_seconds": math.ceil(capture),
        "nonoverlapping_hours": {k: float(v) for k, v in hours.items()},
        "execution_seconds_before_headroom": math.ceil(execution),
        "headroom_percent": float(args.headroom_percent),
        "headroom_seconds": math.ceil(margin),
        "execution_budget_seconds": math.ceil(budget),
        "execution_budget_days": round(float(budget / DAY), 4),
        "queue_hours": None if queue is None else float(queue),
        "elapsed_budget_seconds": None
        if queue is None
        else math.ceil(budget + HOUR * queue),
        "elapsed_budget_days": None
        if queue is None
        else round(float(budget / DAY + queue / 24), 4),
    }


def plan(argv: Sequence[str] | None = None) -> dict[str, object]:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--requests", type=_count, help="distinct requests for one fixed pass"
    )
    parser.add_argument(
        "--budget", action="store_true", help="use explicit attempt rate and costs"
    )
    group = parser.add_argument_group(
        "budget inputs",
        "All except queue hours must be supplied, including explicit zeros.",
    )
    group.add_argument("--target-rps", type=int, choices=TARGETS)
    group.add_argument(
        "--sustained-rps",
        type=_amount,
        help="all attempts / active capture wall seconds",
    )
    group.add_argument("--retry-attempts", type=_count)
    group.add_argument("--control-attempts", type=_count)
    for cost in COSTS:
        group.add_argument(
            f"--{cost}-hours", type=_amount, help="additional critical-path time only"
        )
    group.add_argument("--headroom-percent", type=_amount)
    group.add_argument("--queue-hours", type=_amount, help="omit for unknown")
    args = parser.parse_args(argv)
    options = {k: v for k, v in vars(args).items() if k not in ("budget", "requests")}
    if not args.budget:
        if any(value is not None for value in options.values()):
            parser.error("time, rate or attempt assumptions require --budget")
        return {
            "mode": "ideal_capture_only",
            "production_rows": PRODUCTION_ROWS,
            "development_rows": DEVELOPMENT_ROWS,
            "development_requests": DEVELOPMENT_REQUESTS,
            "scenarios": scenarios(args.requests),
        }
    required = {"requests": args.requests, **options}
    missing = [
        "--" + key.replace("_", "-")
        for key, value in required.items()
        if key != "queue_hours" and value is None
    ]
    if missing:
        parser.error("missing budget inputs " + ", ".join(missing))
    if not 0 < args.sustained_rps <= args.target_rps:
        parser.error("sustained rate must be positive and within the global target")
    if args.requests == 0 and args.retry_attempts and not args.control_attempts:
        parser.error("retries require a request or control attempt")
    return _budget(args)


if __name__ == "__main__":
    print(json.dumps(plan(), indent=2, allow_nan=False))
