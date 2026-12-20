"""Measure Stage 12 pacing and durable throughput using invented responses only."""

# ruff: noqa: E402 -- checkout-only imports, also used by stage12_offline.py
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import time
from typing import Any, NoReturn

if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    sys.path[:0] = [str(root / "src"), str(root / "tests")]

import pytest
from test_stage12_public_operations_v2 import (
    H,
    KEY,
    FakeAuthority,
    inputs,
    offline,
    rebind,
)
from safe_geocoding_pipeline.preprocessing import stage12_probe_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_public_operations as operations,
    s12_public_scheduler as scheduler,
    s12_storage as storage,
    s12_transport as transport,
)

RATES = (1, 20, 40, 60)
BODY = b'{"type":"FeatureCollection","features":[]}'
SECOND = 1_000_000_000


class Clock:
    """Real monotonic waits mapped into the synthetic campaign calendar."""

    def __init__(self) -> None:
        self.epoch = time.monotonic_ns()

    def now_ns(self) -> int:
        return time.monotonic_ns()

    def utc(self) -> str:
        elapsed = timedelta(microseconds=(self.now_ns() - self.epoch) // 1000)
        return (datetime(2026, 1, 1, tzinfo=timezone.utc) + elapsed).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ"
        )

    def wait_until(self, ns: int) -> None:
        scheduler.sleep_until_ns(ns, self.now_ns)


def deny(*args: Any, **kwargs: Any) -> NoReturn:
    raise RuntimeError("BENCHMARK_TRANSPORT_FORBIDDEN")


def spacing(rate: int, count: int) -> int:
    if (
        type(rate) is not int
        or rate not in RATES
        or type(count) is not int
        or not 4 <= count <= 120
    ):
        raise ValueError("Invalid benchmark rate or count")
    return operations.interval({"num": rate, "den": 1})


def cadence(writes: list[int], interval: int) -> dict[str, Any]:
    minimum = min(b - a for a, b in zip(writes, writes[1:]))
    if minimum < interval:
        raise RuntimeError("Synthetic writes exceeded the global limit")
    return {
        "min_gap_ns": minimum,
        "required_gap_ns": interval,
        "write_rps": round((len(writes) - 1) * SECOND / (writes[-1] - writes[0]), 3),
    }


def ticker_only(rate: int, count: int) -> dict[str, Any]:
    """Isolate clock and timer overhead without creating any campaign."""
    interval = spacing(rate, count)
    clock = Clock()
    ticker = scheduler.RateTicker(clock.now_ns(), operations.checked)
    ticks = []
    for _ in range(count):
        while clock.now_ns() < ticker.due_ns:
            clock.wait_until(ticker.due_ns)
        ticks.append(clock.now_ns())
        ticker.record(ticks[-1], interval)
    return {
        "scope": "OFFLINE_TICKER_ONLY",
        "target_rps": rate,
        "ticks": count,
        **cadence(ticks, interval),
    }


def measure(rate: int, slots: int, delay_ms: int, count: int) -> dict[str, Any]:
    """Run one finite exploratory block. No caller-supplied target or transport."""
    interval = spacing(rate, count)
    if (
        type(slots) is not int
        or slots not in (2, 4)
        or type(delay_ms) is not int
        or not 0 <= delay_ms <= 500
    ):
        raise ValueError("Invalid benchmark settings")

    # The coordinator already paces starts and actual writes globally. Record
    # inside its serialized emission callback, never in the admission queue.
    writes: list[int] = []

    def dispatch(
        work: Any, target: bytes, hooks: transport.TimingHooks
    ) -> transport.Capture:
        started = clock.now_ns()
        hooks.started(started)
        hooks.emit(lambda: writes.append(clock.now_ns()), lambda: None)
        if delay_ms:
            time.sleep(delay_ms / 1000)
        result = transport.Capture(
            "VALIDATION_REQUIRED",
            "OK",
            200,
            "application/json",
            "identity",
            None,
            BODY,
            len(BODY),
            (clock.now_ns() - started) // 1_000_000,
        )
        hooks.signal(200, result.outcome, result.reason, None)
        hooks.completed(result)
        return result

    with pytest.MonkeyPatch.context() as patch, tempfile.TemporaryDirectory() as tmp:
        getattr(offline, "__wrapped__")(patch)
        patch.setattr(transport, "send", deny)
        profile, plan, start, rows, runtime = inputs(count, rate)
        state = profile["states"][0]
        state.update(connections=slots, admitted_operations=slots)
        profile["resources"].update(
            admission_memory_bytes=slots * operations.RESERVATION,
            job_memory_bytes=(slots + 1) * operations.RESERVATION,
        )
        rebind(profile, plan, start)
        output = Path(tmp).resolve(strict=True) / "synthetic"
        clock = Clock()
        report = cli.run_operations_block(
            profile,
            plan,
            start,
            work_factory=lambda: iter(rows),
            block_id=1,
            output=output,
            clock=clock,
            authority=FakeAuthority(),
            dispatch=dispatch,
            runtime_inventory=runtime,
            runtime_key=KEY,
            control_adapters={},
            monitor=None,
            free_bytes=lambda: 2**42,
            segment_authority=H,
            writer_exclusion_evidence=H,
            epoch=H,
            writer_release_evidence=H,
        )
        if not (
            report["disposition"] == "COMPLETED"
            and report["protected_readiness"] == "BLOCKED"
            and report["scientific_identity_verified"] is False
            and (output / "_SEGMENT_SEALED").is_file()
            and storage.metadata(storage.read(output / "campaign_report.json"))
            == report
        ):
            raise RuntimeError("Incomplete synthetic campaign")
        wall_ns = clock.now_ns() - clock.epoch

    block = report["blocks"][0]
    if not (
        block["status"] == "EXPLORATORY_ONLY"
        and block["receipts_complete"]
        and block["counts"]["durable_valid_data"]["value"] == count == len(writes)
        and block["counts"]["retry_attempt_starts"]["value"] == 0
    ):
        raise RuntimeError("Incomplete synthetic observations")
    return {
        "scope": "OFFLINE_SYNTHETIC_ONLY",
        "target_rps": rate,
        "slots": slots,
        "delay_ms": delay_ms,
        "requests": count,
        **cadence(writes, interval),
        "durable_rps": round(count * SECOND / block["duration_ns"], 3),
        "wall_rps": round(count * SECOND / wall_ns, 3),
        "wall_ms": round(wall_ns / 1e6, 1),
        "slot_p95_ms": block["latencies"]["full_slot_data"]["p95_ms"],
        "peak_slots": block["peaks"]["admitted"],
        "sampling_complete": block["resource_sampling_complete"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--rate", type=int, choices=RATES)
    parser.add_argument(
        "--ticker-only", action="store_true", help="Time the pacing clock alone"
    )
    parser.add_argument(
        "--slots", type=int, choices=(2, 4), help="Synthetic concurrency (default 2)"
    )
    parser.add_argument(
        "--delay-ms", type=int, help="Invented service delay (default 50 ms)"
    )
    parser.add_argument("--count", type=int, default=60)
    args = parser.parse_args()
    if args.ticker_only and (args.slots is not None or args.delay_ms is not None):
        parser.error("--slots and --delay-ms apply only to synthetic campaigns")
    delay = 50 if args.delay_ms is None else args.delay_ms
    if not (4 <= args.count <= 120 and 0 <= delay <= 500):
        parser.error("Use 4–120 requests and 0–500 ms of simulated response delay")
    for rate in (args.rate,) if args.rate else RATES[1:]:
        result = (
            ticker_only(rate, args.count)
            if args.ticker_only
            else measure(rate, args.slots or 2, delay, args.count)
        )
        print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
