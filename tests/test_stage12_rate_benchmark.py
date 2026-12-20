"""The offline rate diagnostic must never become public qualification."""

from __future__ import annotations

import sys
import time
from typing import Any

import pytest

import stage12_rate_benchmark as benchmark
from safe_geocoding_pipeline.preprocessing import stage12_probe_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_runtime as development,
    s12_operations as v1,
    s12_probe as probe,
    s12_public_corpus_policy as corpus,
    s12_public_operations as operations,
    s12_public_runtime as public,
    s12_public_scheduler as scheduler,
    s12_retrieval_contract as contract,
    s12_transport as transport,
)
from test_stage12_public_operations_v2 import (
    FakeClock,
    offline,  # noqa: F401 -- deny credentials, network and subprocesses
)
from test_stage12_public_runtime import config_test_only


@pytest.mark.parametrize(
    "rate,ns", [(1, 10**9), (20, 50_000_000), (40, 25_000_000), (60, 16_666_667)]
)
def test_global_ticker_never_catches_up(rate: int, ns: int) -> None:
    step = benchmark.spacing(rate, 8)
    assert step == ns
    ticker = scheduler.RateTicker(0, operations.checked)
    for expected in range(1, rate + 1):
        ticker.record(ticker.due_ns, step)
        assert ticker.due_ns == expected * ns
    assert ticker.due_ns >= 10**9
    late = ticker.due_ns + 4 * ns
    ticker.record(late, step)
    assert ticker.due_ns == late + ns
    ticker.slow_down(2 * step)
    ticker.slow_down(step)
    assert ticker.due_ns == late + 2 * ns
    with pytest.raises(contract.Stage12Error):
        ticker.record(operations.MAX_U, step)
    assert ticker.last_ns == late and ticker.due_ns == late + 2 * ns


@pytest.mark.parametrize(
    "clock_type", [benchmark.Clock, public.Clock, development.Clock]
)
def test_wait_uses_monotonic_deadline_and_sleeps(
    monkeypatch: pytest.MonkeyPatch, clock_type: Any
) -> None:
    clock = clock_type()
    fake = FakeClock()
    waits: list[int] = []

    def sleep(seconds: float) -> None:
        delay = round(seconds * 1e9)
        assert 0 < delay <= 50_000_000
        waits.append(delay)
        fake.advance(delay // 2 if len(waits) == 1 else delay)

    monkeypatch.setattr(clock, "now_ns", fake.now_ns)
    monkeypatch.setattr(time, "sleep", sleep)
    clock.wait_until(0)
    assert not waits
    clock.wait_until(116_666_667)
    assert 1 < len(waits) < 15 and fake.now_ns() == 116_666_667


def test_corpus_stays_byte_exact_and_fresh() -> None:
    first = probe.fixtures()
    assert len(first) == 64
    canonical = contract.canonical(first)
    assert contract.sha(canonical).hex() == corpus.FIXTURE_SHA256
    first[0]["core"]["endpoint"] = "mutated"
    first.pop()
    assert probe.fixture_bytes() == contract.canonical(probe.fixtures()) == canonical


def test_diagnostic_cannot_raise_authorized_ceiling() -> None:
    assert v1.Operations().requests_per_second == 1
    config = config_test_only()
    public.validate_config(config)
    item = config["campaigns"][-1]
    assert item["label"] == "rate40"
    item["profile"]["states"][0]["rate"]["num"] = 60
    item["plan"]["operations_profile_sha256"] = operations.digest(item["profile"])
    with pytest.raises(contract.Stage12Error):
        public.validate_config(config)


@pytest.mark.parametrize(
    "values",
    [
        (True, 2, 0, 10),
        (61, 4, 0, 20),
        (60, 5, 0, 10),
        (40, 2, -1, 10),
        (20, 2, 501, 10),
        (60, 4, 50, 121),
        (1, 2, 0, 3),
    ],
)
def test_reject_out_of_scope_settings(values: tuple[int, int, int, int]) -> None:
    with pytest.raises(ValueError):
        benchmark.measure(*values)


@pytest.mark.parametrize(
    "args",
    [
        ["--live"],
        ["--endpoint", "invalid"],
        ["--ticker-only", "--slots", "4"],
        ["--rate", "61"],
    ],
)
def test_closed_cli(monkeypatch: pytest.MonkeyPatch, args: list[str]) -> None:
    monkeypatch.setattr(sys, "argv", ["benchmark", *args])
    with pytest.raises(SystemExit) as caught:
        benchmark.main()
    assert caught.value.code == 2


def test_measures_gaps_not_event_count_over_short_interval() -> None:
    assert benchmark.cadence([0, 25_000_000, 50_000_000], 25_000_000)["write_rps"] == 40
    with pytest.raises(RuntimeError, match="global limit"):
        benchmark.cadence([0, 10_000_000, 50_000_000], 25_000_000)


def test_closed_failure_for_incomplete_run(monkeypatch: pytest.MonkeyPatch) -> None:
    def incomplete(*args: Any, **kwargs: Any) -> dict[str, str]:
        with pytest.raises(RuntimeError, match="BENCHMARK_TRANSPORT_FORBIDDEN"):
            getattr(transport, "send")()
        with pytest.raises(AssertionError, match="forbidden"):
            transport.Secret.runtime()
        return {"disposition": "INCOMPLETE"}

    monkeypatch.setattr(cli, "run_operations_block", incomplete)
    with pytest.raises(RuntimeError, match="Incomplete synthetic campaign"):
        benchmark.measure(40, 2, 0, 4)


@pytest.mark.parametrize("rate,slots", [(40, 2), (60, 4)])
def test_real_coordinator_synthetic_responses(rate: int, slots: int) -> None:
    result = benchmark.measure(rate, slots, 25, 8)
    assert result["scope"] == "OFFLINE_SYNTHETIC_ONLY"
    assert result["requests"] == 8 and result["sampling_complete"]
    assert result["min_gap_ns"] >= result["required_gap_ns"]
    assert 0 < result["write_rps"] <= rate
    assert 0 < result["wall_rps"] <= result["durable_rps"]
    assert 1 <= result["peak_slots"] <= slots
