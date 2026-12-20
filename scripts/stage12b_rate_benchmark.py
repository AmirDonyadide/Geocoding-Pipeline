"""Time the offline Stage 12B segment and the public control on invented data."""

# ruff: noqa: E402 -- run in isolation from the checkout
from __future__ import annotations

import argparse
import hashlib
import json
import os
from collections.abc import Iterator
from pathlib import Path
import resource
import shutil
import sys
import tempfile
from threading import Lock
import time
from typing import Any

if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    sys.path[:0] = [str(root / name) for name in ("src", "tests", "scripts")]

import pytest

import stage12_rate_benchmark as control
from stage12_b2_synthetic import World, offline
from stage12_synthetic import body, feature
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_audit as audit,
    s12_b2_catalog as catalog,
    s12_b2_contract as contract,
    s12_b2_recovery as recovery,
    s12_b2_reporting as reporting,
    s12_paged_history as history,
    s12_public_fresh_reads as fresh,
    s12_public_journal as journal,
    s12_public_operational_audit as public_audit,
    s12_public_operations as operations,
    s12_public_scheduler as scheduler,
    s12_response as response,
    s12_retrieval_contract as retrieval,
    s12_storage as storage,
    s12_transport as transport,
)


def timers(patch: pytest.MonkeyPatch, *, starts: int = 0) -> dict[str, dict[str, int]]:
    """Collect inclusive times only. Calls can overlap or contain other calls."""
    totals: dict[str, dict[str, int]] = {
        label: {"calls": 0, "ns": 0}
        for label in ("scan_admitted", "scan_ticket_waiting", "scan_other_return")
    }
    lock = Lock()

    def watch(owner: Any, method: str, label: str) -> None:
        original = getattr(owner, method)
        tally = totals[label] = {"calls": 0, "ns": 0}

        def timed(*args: Any, **kwargs: Any) -> Any:
            # One coordinator calls admit synchronously. Its scan runs on the
            # writer thread, so use counter deltas across the call, not TLS.
            if label == "admitted":
                with lock:
                    before = totals["storage_reconcile"].copy()
            start = time.monotonic_ns()
            value = original(*args, **kwargs)
            elapsed = time.monotonic_ns() - start
            if label == "admitted":
                category = "scan_admitted"
                if value is None:
                    with args[0].safety:
                        waiting = any(
                            s.ticket is not None for s in args[0].slots.values()
                        )
                    category = "scan_ticket_waiting" if waiting else "scan_other_return"
                with lock:
                    if (
                        value is not None
                        and args[0].journal.accounted_bytes is not None
                        and totals["storage_reconcile"]["calls"] - before["calls"] != 1
                    ):
                        raise RuntimeError(
                            "Expected one fresh physical scan for this start"
                        )
                    # Compare the same thirds as write_windows, including when
                    # the workload is not a multiple of three. No per-row log.
                    block = None
                    if starts and value is not None:
                        ordinal = tally["calls"]
                        third = int(ordinal >= starts // 3) + int(
                            ordinal >= 2 * starts // 3
                        )
                        block = totals.setdefault(
                            f"admission_scan_third_{third + 1}", {"calls": 0, "ns": 0}
                        )
                    for key in ("calls", "ns"):
                        delta = totals["storage_reconcile"][key] - before[key]
                        totals[category][key] += delta
                        if block is not None:
                            block[key] += delta
            if label != "admitted" or value is not None:
                with lock:
                    tally["calls"] += 1
                    tally["ns"] += elapsed
                    if label == "fresh_history":
                        target = args[1] if len(args) > 1 else kwargs.get("target")
                        if target and "attempts/" in target:
                            category = (
                                "attempt_pages_chain"
                                if isinstance(args[0], history.ChainFresh)
                                else "attempt_pages_segment"
                            )
                            pages = totals.setdefault(category, {"calls": 0, "ns": 0})
                            pages["calls"] += 1
                            pages["ns"] += elapsed
            return value

        patch.setattr(owner, method, timed)

    watch(scheduler.Coordinator, "admit", "admitted")
    watch(fresh, "work_manifest_digest", "public_manifest")
    watch(public_audit, "begin_data", "public_begin")
    watch(public_audit, "finish_data", "public_finish")
    watch(catalog.Catalog, "core", "catalog_lookup")
    watch(catalog.Catalog, "verify", "catalog_verify")
    watch(audit, "begin", "b2_begin")
    watch(audit, "finish", "b2_finish")
    watch(audit, "reopen", "b2_receipt_reopen")
    watch(response, "extract", "response_validation")
    watch(reporting.Index, "__init__", "report_index")
    watch(reporting, "measurement", "measurement")
    # Time the outer operation once. tree_bytes recursively calls itself.
    watch(journal.Journal, "_check_storage", "storage_check")
    watch(journal.Journal, "verify_storage", "storage_reconcile")
    watch(journal.Writer, "release", "writer_release")
    watch(history.Fresh, "_snapshot", "fresh_history")
    watch(recovery, "reopen", "sealed_reopen")
    return totals


def payload(features: int) -> bytes:
    entries = []
    for i in range(1, features + 1):
        entry = feature()
        entry["properties"].update(
            gid=f"synthetic:address:{i:04d}",
            source_id=f"{i:04d}",
            label=f"Invented Café {i}, Example Passage, Test District, Sample City",
            street="Example Passage",
            postalcode="00123",
            locality="Sample City",
            region="Invented Region",
            country="Example Country",
        )
        entries.append(entry)
    return body(entries)


def inventory(root: Path) -> tuple[int, int, bytes]:
    """Hash framed membership and every file without retaining two whole trees."""
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError("Invalid synthetic inventory root")

    def entries(directory: Path) -> Iterator[tuple[Path, bool]]:
        with os.scandir(directory) as scan:
            ordered = sorted(scan, key=lambda e: e.name)
        for item in ordered:
            path = Path(item.path)
            if item.is_dir(follow_symlinks=False):
                yield path, True
                yield from entries(path)
            elif item.is_file(follow_symlinks=False):
                yield path, False
            else:
                raise RuntimeError(
                    "Unexpected link or special file in synthetic output"
                )

    digest = hashlib.sha256()
    files = total = 0
    for path, is_dir in entries(root):
        relative = os.fsencode(path.relative_to(root))
        digest.update(b"D" if is_dir else b"F")
        digest.update(len(relative).to_bytes(8, "big"))
        digest.update(relative)
        if not is_dir:
            with path.open("rb") as source:
                size = os.fstat(source.fileno()).st_size
                digest.update(size.to_bytes(8, "big"))
                digest.update(hashlib.file_digest(source, "sha256").digest())
            files += 1
            total += size
    return files, total, digest.digest()


def copy_check(segment: Path) -> dict[str, Any]:
    """Keep the original copy metric and time both inventories separately."""
    begin = time.monotonic_ns()
    expected = inventory(segment)
    start = time.monotonic_ns()
    copied = shutil.copytree(segment, segment.parent / "copy")
    end = time.monotonic_ns()
    if inventory(copied) != expected:
        raise RuntimeError("Synthetic copy mismatch")
    verified = time.monotonic_ns()
    return {
        "segment_files": expected[0],
        "segment_bytes": expected[1],
        "source_inventory_ms": round((start - begin) / 1e6, 2),
        "local_copy_ms": round((end - start) / 1e6, 2),
        "destination_inventory_ms": round((verified - end) / 1e6, 2),
        "verified_copy_ms": round((verified - begin) / 1e6, 2),
    }


def check(report: dict[str, Any], count: int, features: int, segment: Path) -> None:
    expected = {
        "durable_valid_data": count,
        "durable_valid_zero": 0 if features else count,
        "retry_attempt_starts": 0,
        "unknown_delivery": 0,
        "unprocessed_data": 0,
    }
    if not (
        report["disposition"] == "COMPLETED"
        and report["population_scope"] == contract.SYNTHETIC
        and report["continuous_service_state"] == "NOT_VERIFIED"
        and report["report_complete"]
        and report["receipts_complete"]
        and report["resource_sampling_complete"]
        and all(report["counts"][key]["value"] == n for key, n in expected.items())
        and (segment / "_SEGMENT_SEALED").is_file()
        and storage.metadata(storage.read(segment / "operations_report.json")) == report
    ):
        raise RuntimeError("Incomplete synthetic segment")


def measure(
    rate: int,
    slots: int,
    delay_ms: int,
    count: int,
    features: int = 0,
    *,
    public: bool = False,
    sampled: bool = False,
    page_entries: int | None = None,
    segment_window: bool = False,
    slow_scan: bool = False,
) -> dict[str, Any]:
    """Run one bounded, isolated trial. No endpoint, key or input path is accepted."""
    if (
        any(type(x) is not int for x in (rate, slots, delay_ms, count, features))
        or rate not in (20, 40, 60)
        or slots not in (2, 4)
        or not 0 <= delay_ms <= 500
        or not 4 <= count <= (120 if public else 1200)
        or features not in (0, 2, 5)
        or (public and (features or sampled))
        or type(slow_scan) is not bool
        or (slow_scan and (not sampled or count > 120))
        or (segment_window and (not sampled or count != 1200 or page_entries != 512))
        or (
            page_entries is not None
            and (
                not sampled
                or type(page_entries) is not int
                or page_entries not in (4, 64, 512)
            )
        )
    ):
        raise ValueError("Invalid offline trial settings")

    with pytest.MonkeyPatch.context() as patch:
        getattr(offline, "__wrapped__")(patch)
        patch.setattr(transport, "send", control.deny)
        if slow_scan:
            scan = journal.Journal.verify_storage

            def delayed(writer: journal.Journal) -> int:
                time.sleep(0.010)
                return scan(writer)

            patch.setattr(journal.Journal, "verify_storage", delayed)
        if public:
            totals = timers(patch)
            result = control.measure(rate, slots, delay_ms, count)
        else:
            result, totals = segment_trial(
                patch,
                rate,
                slots,
                delay_ms,
                count,
                features,
                sampled,
                page_entries,
                segment_window,
            )

    if totals["admitted"]["calls"] != count or totals["public_manifest"]["calls"] != (
        count if public else 0
    ):
        raise RuntimeError("Unexpected admission or manifest check count")
    if sampled:
        if totals["scan_admitted"]["calls"] != count:
            raise RuntimeError("Unexpected physical scan count for sampled starts")
        categories = ("scan_admitted", "scan_ticket_waiting", "scan_other_return")
        if any(
            totals["storage_reconcile"][metric]
            != sum(totals[name][metric] for name in categories)
            for metric in ("calls", "ns")
        ):
            raise RuntimeError("Unattributed physical storage scan")
    return {
        **result,
        "simulated_scan_delay_ms": 10 if slow_scan else 0,
        "timings": {
            key: {"calls": entry["calls"], "ms": round(entry["ns"] / 1e6, 3)}
            for key, entry in totals.items()
        },
    }


def _note_incomplete_measurement(error: retrieval.Stage12Error, segment: Path) -> None:
    """Preserve completion flags before temporary synthetic files disappear."""
    try:
        report = storage.metadata(storage.read(segment / "measurement_report.json"))
        fields = ("resource_sampling_complete", "receipts_complete", "report_complete")
        if not all(type(report.get(key)) is bool for key in fields):
            raise ValueError("Invalid completion flags")
    except (ValueError, OSError):
        error.add_note("Synthetic completion flags unavailable.")
    else:
        error.add_note(
            "Synthetic flags: " + ", ".join(f"{key}={report[key]}" for key in fields)
        )


def write_windows(writes: list[int]) -> list[dict[str, int | float]]:
    """Within-third cadence, excluding setup, shutdown and cross-block gaps."""
    result: list[dict[str, int | float]] = []
    for i in range(3):
        part = writes[i * len(writes) // 3 : (i + 1) * len(writes) // 3]
        if len(part) < 2:
            continue
        elapsed = part[-1] - part[0]
        if elapsed <= 0:
            raise RuntimeError("Non-increasing synthetic write clock")
        result.append(
            {
                "writes": len(part),
                "span_ms": round(elapsed / 1e6, 3),
                "write_rps": round((len(part) - 1) * control.SECOND / elapsed, 3),
            }
        )
    return result


def segment_trial(
    patch: pytest.MonkeyPatch,
    rate: int,
    slots: int,
    delay_ms: int,
    count: int,
    features: int,
    sampled: bool,
    page_entries: int | None,
    segment_window: bool,
) -> tuple[dict[str, Any], dict[str, dict[str, int]]]:
    raw = payload(features)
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
            raw,
            len(raw),
            (clock.now_ns() - started) // 1_000_000,
        )
        hooks.signal(200, result.outcome, result.reason, None)
        hooks.completed(result)
        return result

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp).resolve(strict=True)
        setup = time.monotonic_ns()
        if shutil.disk_usage(base).free < (2 * max(512, 65 + 5 * count) + 512) * 2**20:
            raise RuntimeError("Insufficient temporary storage for trial and copy")
        world = World(base, count=count)
        try:
            if sampled:
                from test_stage12_b2_sampling_composition import ap_inputs

                inputs = ap_inputs(
                    world,
                    benchmark=(rate, slots),
                    page_entries=page_entries or 4,
                    segment_window=segment_window,
                )
                clock = world.clock
            else:
                clock = control.Clock()
                patch.setattr(world, "clock", clock)
                patch.setattr(world.gate, "clock", clock)
                inputs = world.inputs(benchmark=(rate, slots))
            segment = base / "segment"
            queue_peak = 0
            execute = journal.Writer._execute

            def observed(writer: journal.Writer, item: Any) -> None:
                nonlocal queue_peak
                queue_peak = max(queue_peak, writer.mailbox.qsize())
                execute(writer, item)

            patch.setattr(journal.Writer, "_execute", observed)
            totals = timers(patch, starts=count if sampled else 0)
            cpu = time.process_time_ns()
            start = time.monotonic_ns()
            try:
                report, _ = world.run(inputs=inputs, dispatch=dispatch)
            except retrieval.Stage12Error as error:
                error.add_note(
                    f"Offline synthetic writes {len(writes)}/{count}. No verified rate."
                )
                if str(error) == "B2_CAMPAIGN_INCOMPLETE":
                    _note_incomplete_measurement(error, segment)
                    # Preserve the initiating failure even if its event chain is partial.
                    try:
                        reason = None
                        for event in recovery.events(segment, inputs[2], inputs[1]):
                            if event["kind"] == "STOP" and reason is None:
                                reason = event["body"]["why"]
                        if reason:
                            error.add_note(f"First recorded stop reason {reason}.")
                    except (ValueError, OSError, KeyError, TypeError):
                        error.add_note("Could not verify the synthetic stop record.")
                raise
            check(report, count, features, segment)
            if sampled and not report["sampling_segments"][-1]["complete"]:
                raise RuntimeError("Incomplete sampling evidence")
            elapsed = time.monotonic_ns() - start
            cpu_ns = time.process_time_ns() - cpu
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            if len(writes) != count:
                raise RuntimeError("Synthetic write count mismatch")
            copy_metrics = copy_check(segment)
            through_copy = time.monotonic_ns() - start
            copy_peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        finally:
            world.catalog.close()

    return {
        "scope": "OFFLINE_SYNTHETIC_12B_ONLY",
        "profile": inputs[0]["schema_version"],
        "page_entries": inputs[1].get("history_limits", {}).get("page_entries"),
        "active_budget_ms": inputs[1]["budgets"]["active_duration_ms"],
        "shutdown_reserve_ms": inputs[1]["shutdown_reserve_ms"],
        "target_rps": rate,
        "slots": slots,
        "delay_ms": delay_ms,
        "features": features,
        "response_bytes": len(raw),
        "requests": count,
        **control.cadence(writes, operations.interval({"num": rate, "den": 1})),
        "durable_rps": round(count * control.SECOND / report["duration_ns"], 3),
        "wall_rps": round(count * control.SECOND / elapsed, 3),
        "setup_ms": round((start - setup) / 1e6, 2),
        "wall_ms": round(elapsed / 1e6, 2),
        "cpu_ms": round(cpu_ns / 1e6, 2),
        "process_peak_mib": round(
            peak / (2**20 if sys.platform == "darwin" else 1024), 2
        ),
        "write_windows": write_windows(writes),
        "max_mailbox_at_writer_entry": queue_peak,
        "slot_p99_ms": report["latencies"]["full_slot_data"]["p99_ms"],
        "writer_p99_ms": report["latencies"]["writer_wait"]["p99_ms"],
        "slot_p95_ms": report["latencies"]["full_slot_data"]["p95_ms"],
        "writer_p95_ms": report["latencies"]["writer_wait"]["p95_ms"],
        "writer_max_ms": report["latencies"]["writer_wait"]["max_ms"],
        "sampling_complete": report["resource_sampling_complete"],
        "through_verified_copy_ms": round(through_copy / 1e6, 2),
        "through_verified_copy_rps": round(count * control.SECOND / through_copy, 3),
        "peak_through_copy_mib": round(
            copy_peak / (2**20 if sys.platform == "darwin" else 1024), 2
        ),
        **copy_metrics,
    }, totals


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--slow-scan",
        action="store_true",
        help="Add 10 ms per physical reconciliation in sampled trials of at most 120 requests",
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--sampled",
        action="store_true",
        help="Use the synthetic AP sampling profile with its original budget",
    )
    modes.add_argument(
        "--public-control",
        action="store_true",
        help="Offline control only, up to 120 empty responses",
    )
    parser.add_argument("--rate", type=int, choices=(20, 40, 60), default=60)
    parser.add_argument("--slots", type=int, choices=(2, 4), default=4)
    parser.add_argument("--delay-ms", type=int, default=50)
    parser.add_argument("--count", type=int, default=30)
    parser.add_argument("--features", type=int, choices=(0, 2, 5), default=0)
    parser.add_argument(
        "--page-entries",
        type=int,
        choices=(4, 64, 512),
        help="History page size for the sampled fixture only (default 4)",
    )
    parser.add_argument(
        "--segment-window",
        action="store_true",
        help="Use the 1,200-second synthetic budget for 1,200 sampled requests and 512-entry pages",
    )
    args = parser.parse_args()
    if args.segment_window and not (
        args.sampled and args.count == 1200 and args.page_entries == 512
    ):
        parser.error(
            "--segment-window requires --sampled --page-entries 512 --count 1200"
        )
    if args.slow_scan and (not args.sampled or args.count > 120):
        parser.error("--slow-scan requires --sampled and at most 120 requests")
    if args.page_entries is not None and not args.sampled:
        parser.error("--page-entries requires --sampled")
    if not (
        4 <= args.count <= (120 if args.public_control else 1200)
        and 0 <= args.delay_ms <= 500
    ) or (args.public_control and args.features):
        parser.error(
            "Use 4–1,200 requests and 0–500 ms delay. The control accepts up to 120 empty responses."
        )
    print(
        json.dumps(
            measure(
                args.rate,
                args.slots,
                args.delay_ms,
                args.count,
                args.features,
                public=args.public_control,
                sampled=args.sampled,
                page_entries=args.page_entries,
                segment_window=args.segment_window,
                slow_scan=args.slow_scan,
            ),
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
