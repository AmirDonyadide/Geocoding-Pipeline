"""Read-only replay of OFFLINE B originals. Never a native phase certificate."""
from __future__ import annotations
from pathlib import Path

import os
import zlib

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_public_matrix as matrix,
    s12_public_response as response,
    s12_public_sampling as sampling,
    s12_ra_g1_rep_coverage_contract as ap,
    s12_retrieval_contract as contract,
)
import stage12_ra_g1_diagnostic as diagnostic
from stage12_ra_g1_batch import (
    CAN,
    S,
    M,
    allocation,
    digest,
    get,
    need,
    parse,
    read,
    same,
    sha,
    uint,
)


from typing import Any
def payloads(data: dict[str, Any]) -> tuple[Any, bytes]:
    return diagnostic.materialize_response_bodies(data), CAN(
        {"type": "FeatureCollection", "features": [], "geocoding": {"version": "TEST_ONLY"}}
    )


def check_response(work: Any, plan: dict[str, Any], raw: bytes, expected: Any, negative: Any) -> str:
    if negative:
        need(raw == b"{broken", "NEGATIVE")
        try:
            response.shapes(raw, work, version=response.CORPUS_VERSION)
        except contract.Stage12Error as exc:
            need(
                type(exc) is contract.Stage12Error and exc.args == ("RESPONSE_CONTRACT_INVALID",),
                "NEGATIVE_CODE",
            )
            return str(exc)
        raise ValueError("BATCH_NEGATIVE_ACCEPTED")
    bodies, control = expected
    if work["kind"] == "SERVICE_CONTROL":
        need(raw == control, "CONTROL")
        key = work["recipe_id"]
        recipes = plan["control_recipes"]
        return sha(matrix.adapters(plan)[key].validate(recipes[key - 1], raw))
    need(raw == bodies[work["fixture_id"], work["result_limit"]], "BODY")
    response.shapes(raw, work, version=response.CORPUS_VERSION)
    return sha(raw)


def ap_original(path: Path, item: Any, phase: dict[str, Any], first: Any, last: Any) -> tuple[Any, Any, Any, int, int, str]:
    packed = read(path)
    decoder = zlib.decompressobj()
    raw = decoder.decompress(packed, 32 * M)
    need(decoder.eof and not decoder.unused_data and not decoder.unconsumed_tail, "COMPRESSED")
    lines = raw.splitlines(keepends=True)
    maximum = item["plan"]["sampling_budget"]["maximum_observations"]
    need(0 < len(lines) <= 2 * maximum + 4 and all(len(line) <= 4096 for line in lines), "AP_LIMIT")
    events = [parse(line) for line in lines]
    need(
        all(
            row["kind"]
            in {"SEGMENT_OPEN", "SAMPLING_OPEN", "RESOURCE_SAMPLE", "SAMPLE_ACK", "SAMPLING_CLOSE"}
            and row["epoch_id"] == phase["epoch_id"]
            for row in events
        ),
        "EVENT",
    )
    (summary,) = sampling.inspect(
        lambda: iter(events), item["profile"], phase["start"], maximum_segments=1, contract=ap
    )
    need(
        events[0]["kind"] == "SEGMENT_OPEN"
        and events[1]["kind"] == "SAMPLING_OPEN"
        and events[-1]["kind"] == "SAMPLING_CLOSE"
        and all(
            event["kind"] == ("RESOURCE_SAMPLE" if j % 2 == 0 else "SAMPLE_ACK")
            for j, event in enumerate(events[2:-1])
        ),
        "AP_MEMBERSHIP",
    )
    need(
        summary["workload_complete"] is True
        and summary["acquired"]["value"] <= maximum
        and summary["maximum_outstanding_count"] <= 16
        and summary["anchor_mono_ns"] == first
        and summary["end_observed_mono_ns"] >= last,
        "AP_CLOSURE",
    )
    acks = [row["mono_ns"] for row in events if row["kind"] == "SAMPLE_ACK"]
    need(len(acks) > phase["hold_regular_acks"], "HOLD")
    return summary, acks, events[-1]["mono_ns"], len(lines), len(raw), sha(packed)


def monitor(rows: list[Any], start: Any, end: Any, job: int) -> None:
    need(2 <= len(rows) <= 16342, "ADMIN_LIMIT")
    previous = start
    for i, (tag, ts, identity) in enumerate(rows):
        uint(ts, identity)
        need(
            identity == job
            and tag == ("START" if i == 0 else "FINAL" if i == len(rows) - 1 else "REGULAR")
            and 0 <= ts - previous <= S
            and start <= ts <= end,
            "ADMIN",
        )
        previous = ts
    need(rows[0][1] == start and previous == end, "FINAL")


def process_scope(original: Any, context: dict[str, Any], pid: int) -> Any:
    """The owner of a proc file does not establish process identity."""
    need(
        original["origin"] == "SYNTHETIC_TEST_ONLY"
        and original["self_pid"] == pid
        and not original["native"]
        and len(original["kernel_records"]) == 3
        and all(r["pid"] == pid for r in original["kernel_records"]),
        "PROCESS",
    )
    texts = {r["source"]: r["text"] for r in original["kernel_records"]}
    need(set(texts) == {"PID_CGROUP", "PID_STATUS", "PID_STAT"}, "PROCESS")
    cgroup = context["visible_cgroup_path"]
    prefix = "/sys/fs/cgroup"
    need(
        cgroup.startswith(prefix + "/")
        and texts["PID_CGROUP"] == "0::" + cgroup[len(prefix) :] + "\n",
        "PROCESS_CGROUP",
    )
    uids = [
        line[4:].split() for line in texts["PID_STATUS"].splitlines() if line.startswith("Uid:")
    ]
    need(uids == [[str(context["worker_uid"])] * 4], "PROCESS_UID")
    return original["registered_process_start_ticks"]


def resource_trace(path: Path, selected: Any, collector: Any, phase_intervals: Any) -> dict[str, Any]:
    """Replay typed, independently packed monitor and kernel originals through FINAL."""
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_monitor as m

    packed = read(path)
    decoder = zlib.decompressobj()
    raw = decoder.decompress(packed, 32 * M)
    need(decoder.eof and not decoder.unused_data and not decoder.unconsumed_tail, "MONITOR_PACK")
    lines = raw.splitlines(keepends=True)
    need(
        0 < len(lines) <= selected["limits"]["monitor_rows"]
        and len(raw) <= selected["limits"]["monitor_bytes"],
        "MONITOR_VOLUME",
    )
    stream = iter(lines)
    identity = digest(selected)
    processes: dict[str, Any] = {}
    for phase, start, end in phase_intervals:
        seed = digest([identity, digest(collector), phase])
        coverage = m.Coverage(
            binding_sha256=digest(collector),
            selection_sha256=identity,
            phase_id=phase,
            seed_sha256=seed,
            selected=selected,
            scope_start_ns=start,
        )
        role = {6: "collector", 7: "binder", 8: "binder"}.get(phase, "worker")
        for line in stream:
            need(len(line) <= 16384, "ROW_CAP")
            codec, original = parse(line)
            row = m.unpack_observation(bytes.fromhex(codec))
            need(
                row["visible_identity_inventory_sha256"] == digest(original)
                and original["self_pid"] == collector["roster"][role]
                and all(
                    i["identity"][3] == collector["context"]["worker_uid"]
                    and row["enter_mono_ns"] <= i["acquired_mono_ns"] <= row["exit_mono_ns"]
                    for i in original["kernel_records"]
                ),
                "MONITOR_BINDING",
            )
            m.validate_original_observation(original, observation=row, allow_synthetic=True)
            ticks = process_scope(original, collector["context"], collector["roster"][role])
            same(ticks, processes.setdefault(role, ticks), "PID_REUSE")
            coverage.add(row)
            if coverage.final is not None:
                break
        coverage.require_complete(opener_return_ns=end, last_ack_ns=end)
        need(coverage.first == start and coverage.last_exit == end, "MONITOR_TAIL")
    need(next(stream, None) is None, "MONITOR_EXTRA")
    return dict(packed=sha(packed), rows=len(lines), bytes=len(raw))


def admission(timeline: Any, hold_end: Any) -> None:
    pending: list[Any] = []
    prior = hold_end
    for row in timeline:
        admitted = row["admission"]
        uint(admitted, row["start"], row["emit"], row["done"])
        pending = [finish for finish in pending if finish > admitted]
        need(
            prior <= admitted <= row["start"] <= row["emit"] <= row["done"] and len(pending) < 2,
            "ADMISSION",
        )
        pending.append(row["done"])
        prior = admitted


def inspect(root: Path, *, publishing: bool=False) -> Any:
    """Check all four original data, control and negative observations from bytes."""
    from stage12_ra_g1_terminal_verify import workload_contract

    selected = get(root / "selection")
    need(workload_contract(selected) is ap, "POLICY")
    data = get(root / "prepared/input.json")
    diagnostic.validate_envelope(data, selected["source_sha"], for_execution=False)
    diagnostic.validate_workloads(data)
    collector = get(root / "collector")
    t = collector["times"]
    folder = root / "work"
    allocation.private(folder)
    need(
        set(os.listdir(folder))
        == {
            "monitor",
            "resource.bin",
            *(() if publishing else ("release",)),
            *(str(i) + ext for i in range(4) for ext in (".ap", ".raw")),
        },
        "WORK_MEMBERSHIP",
    )
    raw = read(folder / "monitor")
    rows = parse(raw)
    monitor(rows, t["start"]["ns"], t["closed"]["ns"], collector["job"])
    previous = collector["start_ack"][3]
    intervals = [
        (6, t["start"]["ns"], t["review"]["ns"]),
        (7, t["review"]["ns"], t["bind"]["ns"]),
        (8, t["bind"]["ns"], t["handoff"]["ns"]),
    ]
    last_start = 0
    expected = payloads(data)
    phases = []
    attempts = events = ap_bytes = 0
    for i, (item, phase) in enumerate(
        zip(data["configuration"]["campaigns"], data["phases"], strict=True)
    ):
        label, duration, hold, count = diagnostic.REP512_PHASES[i]
        need(
            item["label"] == phase["label"] == label and phase["hold_regular_acks"] == hold, "PHASE"
        )
        body = read(folder / (str(i) + ".raw"))
        original = parse(body)
        same(
            sorted(original),
            sorted(["attempts", "start", "released", "reopened", "label"]),
            "PHASE_FIELDS",
        )
        entries = original["attempts"]
        start, release, reopened = original["start"], original["released"], original["reopened"]
        uint(start, release, reopened)
        negative = i == 3
        need(
            original["label"] == label
            and previous <= start < release <= reopened < start + duration * 10**6
            and (len(entries) in (2, 3) if negative else len(entries) == count),
            "PHASE_DEADLINE",
        )
        summary, acks, close, size, volume, packed = ap_original(
            folder / (str(i) + ".ap"), item, phase, start, entries[-1]["done"]
        )
        need(
            close <= release and max(r["done"] for r in entries) <= summary["end_observed_mono_ns"],
            "WRITER_RELEASE",
        )
        events += size
        ap_bytes += volume
        admission(entries, acks[hold - 1] if hold else start)
        for j, r in enumerate(entries):
            work = item["work"][j]
            at = r["start"]
            uint(at, r["done"], r["admission"], r["emit"])
            need(
                start <= r["admission"] <= at <= r["emit"] <= r["done"] <= release
                and last_start + S <= at < start + duration * 10**6 - 80 * S
                and (not hold or acks[hold - 1] <= at),
                "ATTEMPT",
            )
            last_start = at
            payload = r["raw"].encode()
            result = check_response(work, item["plan"], payload, expected, negative)
            same(
                r,
                dict(
                    work=digest(work),
                    attempt=1,
                    raw=r["raw"],
                    start=at,
                    done=r["done"],
                    admission=r["admission"],
                    emit=r["emit"],
                    result=result,
                ),
                "ATTEMPT_BODY",
            )
            attempts += 1
        if negative:
            need(entries[0]["done"] >= entries[1]["start"], "NEGATIVE_PAIR")
        intervals.append((i + 1, start, reopened))
        previous = reopened
        phases.append(
            dict(
                label=label,
                packed=packed,
                attempts=len(entries),
                workload=sha(body),
                ap=digest(summary),
                coverage=summary["ap_coverage_complete"],
            )
        )
    need(
        previous <= t["final"]["ns"]
        and t["final"]["ns"] - previous < 115 * S
        and 106 <= attempts <= 107
        and events <= 57237
        and ap_bytes <= 72 * 2**30 - 256 * M,
        "CLOSURE",
    )
    intervals.append((5, previous, t["final"]["ns"]))
    resource_record = get(
        root
        / "prepared/binding/resource_evidence"
        / (selected["resource_selection_sha256"] + ".record")
    )
    trace = resource_trace(folder / "resource.bin", resource_record, collector, intervals)
    report = dict(
        trace=trace,
        selection=digest(selected),
        input=digest(data),
        source=selected["source_sha"],
        monitor=sha(raw),
        rows=len(rows),
        attempts=attempts,
        phases=phases,
        events=events,
        ap="COMPLETE" if all(r["coverage"] for r in phases) else "INCOMPLETE",
    )
    return report
