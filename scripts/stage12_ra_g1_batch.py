"""Disconnected representative B. Offline protocol only, with no executable entry point.

Times are integer nanoseconds. UTC intervals include both endpoints. Monotonic
samples are meaningful only within one explicitly identified native process group.
All issuer inputs are independent arguments, never inferred from the work product.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Sequence, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import stage12_ra_g1_allocation as _allocation
import stage12_ra_g1_nonwaiting_submit as wire

allocation = _allocation

S = 10**9
M = 2**20
MEMO = "84d6d14fe1f0aa0911d9d5bc513b388d0bdc4a807d17c5910c0f5a93b6a44e82"
VERSION = "stage12_b_disconnected_v1_OFFLINE_ONLY"
CAN = allocation.canonical
digest = allocation.digest
parse = allocation.parse
read = allocation.read


def need(value: object, reason: str) -> None:
    if not value:
        raise ValueError("BATCH_" + reason)


def uint(*values: Any) -> None:
    need(all(type(v) is int and 0 <= v < 2**63 for v in values), "INTEGER")


def same(actual: object, expected: object, reason: str) -> None:
    need(CAN(actual) == CAN(expected), reason)


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def put(path: Path, raw: bytes) -> None:
    """Exclusive spend even on a short write, failed sync or lost reply."""
    allocation.private(path.parent)
    need(type(raw) is bytes and len(raw) <= 4 * M, "SIZE")
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    try:
        need(os.write(fd, raw) == len(raw), "SHORT")
        os.fsync(fd)
    finally:
        os.close(fd)
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)
    need(read(path) == raw, "READBACK")


def record(path: Path, value: Any) -> str:
    put(path, CAN(value))
    return digest(value)


def get(path: Path) -> Any:
    return parse(read(path))


def private_id(path: Path) -> list[Any]:
    need(path.resolve(strict=True) == path, "PATH")
    return [str(path), *allocation.private(path)[:5]]


@dataclass(frozen=True)
class Review:
    # Must be supplied under separate custody. No runtime grant grammar exists.
    package: str
    rules: str
    root: list[Any]
    ledger: list[Any]
    principal: str
    custodian: str


@dataclass(frozen=True)
class Window:
    start: int
    end: int
    overhead: int

    def check(self, instant: Sequence[int], reserve: int = 0) -> None:
        lo, hi = instant
        uint(self.start, self.end, self.overhead, lo, hi, reserve)
        need(self.start <= lo <= hi and hi + reserve * S + self.overhead < self.end, "EXPIRY")


def ordered(*samples: Any) -> None:
    for lo, hi in samples:
        uint(lo, hi)
        need(lo <= hi, "CLOCK")
    need(all(a[1] <= b[0] for a, b in zip(samples, samples[1:])), "ORDER")


def joined(stream: Any) -> Any:
    same(
        {k: v for k, v in stream.items() if k != "stdout"},
        dict(joined=True, exit=0, stdout_eof=True, stderr_eof=True, stderr=""),
        "CLIENT",
    )
    return stream["stdout"].encode("ascii")


def submitted(stream: Any, nonce: str, end: Any, reserve: int) -> Any:
    parser = wire.SubmitParser(nonce, end, reserve)
    parser.feed(joined(stream))
    return parser.finish(stream["exit"])["submission"]["job_id"]


def accounting(stream: Any, job: int, uid: int, nonce: str, earliest: Any, observed: Any, wall: int) -> Any:
    parser = wire.QueryParser(job, nonce, uid)
    parser.feed(joined(stream))
    result = parser.finish(stream["exit"])
    at = result["native_query_start_epoch_ns"]
    need(observed[0] <= at and at + 999 <= observed[1], "QUERY_CLOCK")
    if result["status"] != "AUTHORITATIVE_TERMINAL":
        need(
            all(
                row["state"] in wire.ACTIVE
                or (row["state"] == "COMPLETED" and row["exit_code"] == "0:0")
                for row in result["rows"]
            ),
            "FAILED",
        )
        return False
    need(result["all_completed_zero"], "FAILED")
    start = result["terminal"]["start_epoch_ns"]
    end = result["terminal"]["end_epoch_ns"]
    # Preserve the second-resolution accounting originals. One whole last tick
    # must fit. A scheduler record supplies no UTC attestation.
    need(earliest <= start and end + S <= at and end + S - start <= wall * S, "JOB_TIME")
    need(
        all(start <= row["start_epoch_ns"] <= row["end_epoch_ns"] <= end for row in result["rows"]),
        "STEP_TIME",
    )
    return next(row for row in result["rows"] if row["job_id_raw"] == str(job) + ".batch")


def contained(step: Any, first: Any, last: Any) -> None:
    # At recorded precision, every possible start must precede the work
    # and even the earliest possible accounting end must cover its release.
    need(
        step["start_epoch_ns"] + S <= first[0] and last[1] <= step["end_epoch_ns"],
        "ACCOUNTING_ORDER",
    )


class Batch:
    """The custodian retains the root and unique spend namespace across processes."""

    def __init__(self, root: Any, ledger: Any, review: Review) -> None:
        self.root, self.ledger, self.review = root, ledger, review
        need(not (root.is_relative_to(ledger) or ledger.is_relative_to(root)), "OVERLAP")
        self.validate()

    def validate(self) -> Any:
        from stage12_ra_g1_environment_launch import validate_batch_package

        same(private_id(self.root), self.review.root, "ROOT")
        same(private_id(self.ledger), self.review.ledger, "LEDGER")
        raw = read(self.root / "package")
        need(sha(raw) == self.review.package, "PACKAGE")
        p = parse(raw)
        selected = get(self.root / "selection")
        validate_batch_package(p, selected, self.review)
        self.p, self.selected = p, selected
        self.window = Window(**p["window"])
        self.nonce = p["nonce"]
        return self

    def active(self, when: Sequence[int], reserve: int = 0) -> None:
        same(private_id(self.ledger), self.review.ledger, "LEDGER")
        same(private_id(self.root), self.review.root, "ROOT")
        self.window.check(when, reserve)
        same(
            get(self.ledger / "scope"),
            dict(
                package=self.review.package,
                version=VERSION,
                rights=["B", "RETURN", "POST_B", "TRANSFER", "INSPECT"],
                principal=self.review.custodian,
                validity=self.p["window"],
                status="FICTIONAL_CURRENT",
            ),
            "AUTHORITY",
        )
        need("revoked" not in os.listdir(self.ledger), "REVOKED")

    def spend(self, role: Any, value: Any) -> Any:
        return record(self.ledger / role, dict(package=self.review.package, role=role, value=value))

    def spent(self, role: Any) -> Any:
        obj = get(self.ledger / role)
        same(obj, dict(package=self.review.package, role=role, value=obj["value"]), "LEDGER")
        return obj["value"]

    def submit(self, entry: Sequence[Any], start: Any, client: Callable[..., Any]) -> Any:
        self.validate()
        self.active(entry, 11220)
        intent: dict[str, Any] = dict(
            entry=entry,
            b0=entry[0],
            nonce=self.nonce,
            submission=start,
            shape=[1, 1, 2, 6, 8400, False],
        )
        self.spend("submit", intent)
        ordered(entry, start)
        self.validate()
        self.active(start, 11220)
        streams, exit_time = client()
        record(self.ledger / "response", streams)
        self.active(exit_time, 11220)
        ordered(start, exit_time)
        need(exit_time[1] - start[0] < 15 * S, "SUBMIT_TIME")
        job = submitted(streams, self.nonce, self.window.end, 11220)
        receipt: dict[str, Any] = dict(
            version=VERSION,
            intent=digest(intent),
            package=self.review.package,
            job=job,
            streams=streams,
            joined_at=exit_time,
        )
        identity = record(self.root / "receipt", receipt)
        self.spend("delivered", identity)
        return self.receipt()[0]

    def receipt(self) -> tuple[Any, Any]:
        self.validate()
        r = get(self.root / "receipt")
        slot = self.spent("submit")
        same(self.spent("delivered"), digest(r), "DELIVERY")
        same(
            slot,
            dict(
                entry=slot["entry"],
                b0=slot["entry"][0],
                nonce=self.nonce,
                submission=slot["submission"],
                shape=[1, 1, 2, 6, 8400, False],
            ),
            "INTENT",
        )
        streams = get(self.ledger / "response")
        job = submitted(streams, self.nonce, self.window.end, 11220)
        same(
            r,
            dict(
                version=VERSION,
                intent=digest(slot),
                package=self.review.package,
                job=job,
                streams=streams,
                joined_at=r["joined_at"],
            ),
            "RECEIPT",
        )
        ordered(slot["entry"], slot["submission"], r["joined_at"])
        for instant in [slot["entry"], slot["submission"]]:
            self.active(instant, 11220)
        self.active(r["joined_at"], 11220)
        need(r["joined_at"][1] - slot["submission"][0] < 15 * S, "SUBMIT_TIME")
        return job, slot["b0"]

    def admitted(self) -> dict[str, Any]:
        job, b0 = self.receipt()
        r = get(self.root / "receipt")
        raw: dict[str, Any] = get(self.root / "collector")
        need(raw["job"] == job and raw["receipt"] == digest(r), "JOB")
        times = raw["times"]
        ordered(r["joined_at"], times["start"]["utc"])
        self.active(times["start"]["utc"], 11220)
        native(self, times, b0, aggregate=True)
        return raw

    def capture(self, trigger: Any, start: Any, query: Callable[..., Any]) -> Any:
        originals = self.terminal_originals()
        self.active(start, 2840)
        ordered(originals["closed"], start)
        same(
            trigger,
            dict(
                kind="FICTIONAL_OWNER_RETURN",
                job=self.receipt()[0],
                closure=digest(originals),
                package=self.review.package,
            ),
            "TRIGGER",
        )
        self.spend("capture", dict(trigger=trigger, units=4, start=start, remaining=0))
        self.active(start, 2840)
        stream, persist, finish = query()
        record(self.ledger / "capture_stream", dict(stream=stream, persist=persist, finish=finish))
        self._query(originals)
        self.spend("terminal", digest(get(self.ledger / "capture_stream")))
        return self.terminal()

    def _query(self, originals: Any) -> Any:
        slot = self.spent("capture")
        job, _ = self.receipt()
        start = slot["start"]
        same(
            slot,
            dict(
                trigger=dict(
                    kind="FICTIONAL_OWNER_RETURN",
                    job=job,
                    closure=digest(originals),
                    package=self.review.package,
                ),
                units=4,
                start=start,
                remaining=0,
            ),
            "TRIGGER",
        )
        q = get(self.ledger / "capture_stream")
        persist, finish = q["persist"], q["finish"]
        ordered(originals["closed"], start, persist, finish)
        self.active(start, 2840)
        self.active(persist)
        self.active(finish)
        need(
            persist[1] - start[0] < 15 * S
            and finish[1] - persist[0] < 5 * S
            and finish[1] - start[0] < 20 * S
            and persist[1] + S // 4 < start[0] + 15 * S,
            "CAPTURE",
        )
        initial = get(self.root / "receipt")["joined_at"]
        step = accounting(
            q["stream"], job, self.p["uid"], self.nonce, initial[1], [start[0], persist[1]], 8400
        )
        need(step, "INCOMPLETE")
        times = get(self.root / "collector")["times"]
        contained(step, times["start"]["utc"], originals["closed"])
        return q

    def terminal(self) -> dict[str, Any]:
        originals = self.terminal_originals()
        q = self._query(originals)
        same(self.spent("terminal"), digest(q), "TERMINAL")
        return dict(
            job=self.receipt()[0],
            source=self.selected["source_sha"],
            original=digest(originals),
            capture=digest(q),
            finished=q["finish"],
        )

    def joins(self, worker: str) -> dict[str, Any]:
        """Reopen the local parent's joined process originals, outside the worker tree."""
        need(worker in ("worker", "gap"), "ROLE")
        waits = {}
        last = 0
        for role in ("submit", "binder", worker):
            row = get(self.root.parent / (role + ".wait"))
            need(set(row) == {"pid", "exit", "entered", "joined"}, "JOIN_FIELDS")
            uint(*row.values())
            need(
                row["pid"] > 0 and row["exit"] == 0 and last <= row["entered"] < row["joined"],
                "JOIN",
            )
            last = row["joined"]
            waits[role] = row
        return dict(
            role=worker,
            waits=waits,
            delivery=self.spent("delivered"),
            worker=digest(self.spent("worker")),
            workload=digest(self.spent("workload")),
        )

    def terminal_originals(self) -> Any:
        from stage12_ra_g1_terminal_verify import verify_batch_closure

        return verify_batch_closure(self)


def native(batch: Batch, times: dict[str, Any], b0: int, *, aggregate: bool = False) -> None:
    """Check phase deadlines and optionally retain historical internal microlimits."""
    need(type(aggregate) is bool, "NATIVE_PROFILE")
    keys = (
        "start",
        "review",
        "fetch",
        "checked_from",
        "factual_publish",
        "factual_done",
        "bind",
        "exact_from",
        "exact_publish",
        "exact_done",
        "handoff",
        "worker",
        "final",
        "closed",
    )
    need(set(times) == set(keys), "NATIVE_FIELDS")
    stamps = [times[k] for k in keys]
    ordered(*(p["utc"] for p in stamps))
    n = {k: times[k]["ns"] for k in keys}
    uint(*n.values())
    need(list(n.values()) == sorted(n.values()), "MONOTONIC")
    # The fictional issuer supplies a common same-boot offset envelope.
    # Pairwise overlap with just the first observation is insufficient.
    lower = max(p["utc"][0] - p["ns"] for p in stamps)
    upper = min(p["utc"][1] - p["ns"] for p in stamps)
    need(lower <= upper, "MAPPING")
    for k, p in zip(keys, stamps):
        need(set(p) == {"utc", "ns", "boot", "uptime"} and p["boot"] == batch.p["boot"], "BOOT")
        uint(p["uptime"])
        need(0 <= p["ns"] - p["uptime"] * 10_000_000 < 10_000_000, "WATCHDOG")
        # No conversion between Mac and node elapsed time. The native clocks
        # and UTC uncertainty must agree with the issuer's fictional mapping.
        base = times["start"]
        delta = p["ns"] - base["ns"]
        left = 8160 * S - delta
        need(left > 10_000_000, "PROCESSING")
        batch.active(p["utc"], 2840)
        need(p["utc"][1] + left + 2840 * S + batch.window.overhead < batch.window.end, "RESERVE")
    # Include the durable worker release and final supervisor closure.
    need(times["closed"]["utc"][1] < b0 + 8400 * S, "QUEUE")
    for first, last, seconds in [
        ("start", "review", 120),
        ("review", "bind", 480),
        ("bind", "handoff", 240),
        ("review", "handoff", 720),
        ("handoff", "final", 7200),
        ("final", "closed", 120),
    ]:
        need(n[last] - n[first] < (seconds - 5) * S - 10_000_000, "PHASE")
    if not aggregate:
        need(n["fetch"] < n["review"] + 420 * S and n["checked_from"] - n["fetch"] <= 60 * S, "FETCH")
    outer = min(b0 + 8400 * S, batch.window.end - batch.window.overhead) - upper
    for key, check, limit in [
        ("factual", "checked_from", n["review"] + 480 * S),
        ("exact", "exact_from", n["bind"] + 240 * S if aggregate else min(n["bind"] + 240 * S, n["factual_publish"] + 260 * S)),
    ]:
        end = min(limit, outer, n["start"] + 8160 * S, n["review"] + 720 * S)
        start = n[key + "_publish"]
        done = n[key + "_done"]
        need(done < end - 5 * S, "PUBLICATION")
        if not aggregate:
            if key == "factual":
                need(n["fetch"] < end - 60 * S, "FETCH")
            need(
                start - n[check] <= 120 * S
                and done - start <= 45 * S
                and start < ((end - 45 * S) // S) * S,
                "PUBLICATION",
            )
