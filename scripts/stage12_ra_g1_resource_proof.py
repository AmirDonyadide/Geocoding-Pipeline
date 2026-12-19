"""Offline accounting witnesses for the representative B successor. No run interface.

Use only the checked private source export and synthetic calls. This module is
outside the deployment roster. It cannot authorize a worker or POST_B.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
import sys
import threading
from types import CodeType

import stage12_prepare_ra_g1 as prepare
import stage12_ra_g1_diagnostic as diagnostic
import stage12_ra_g1_native as native
import stage12_ra_g1_native_post as post
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_allocation_limits as limits,
    s12_public_journal as journal,
    s12_public_sampling as sampling,
    s12_ra_g1_accounting as compiler,
    s12_ra_g1_public as app,
    s12_ra_g1_rep_coverage_contract as coverage,
    s12_storage as storage,
    s12_retrieval_contract as contract,
)

from typing import Any
from collections.abc import Callable

need = native.need
REMEDY = "d4fc5b4305af6baf7c605854e47400d6969ea26e16c995d29c0215aad5c79af2"
# This experiment is outside the 571-member native projection. Changes to
# that projection invalidate the arithmetic, even if an input self-rehashes.
PROJECTION = "2dacba9df5d06f8bde507b88cd84a6f85009585bb7a2793271b864a4c8be747e"
PAIR = ("RESOURCE_SAMPLE", "SAMPLE_ACK")
TERMINALS = ("SAMPLING_OPEN", "SAMPLING_FAULT", "SAMPLING_CLOSE")
M = 2**20


@dataclass(frozen=True)
class Phase:
    label: str
    start: str
    epoch: str
    a: int
    q: int
    events: int
    sampling_entries: int
    creation_cap: int

    def prefix(self, samples: list[Any], acks: Any, ordinary: Any, terminals: Any, inventories: Any) -> tuple[Any, Any, Any]:
        """Counts include stopped attempts. The other F-only slots stay reserved."""
        for n in (samples, acks, ordinary, terminals, inventories):
            compiler.uint(n)
        need(acks <= samples <= min(acks + 1, self.a), "R5_PAIR")
        need(ordinary <= 19 * self.q + 40 and terminals <= 4 and inventories <= 8, "R5_RESIDUAL")
        common = samples + acks
        event_only = ordinary + terminals
        # The two terminal allowances are kept separate for this upper bound.
        sampling_only = 2 * self.a + 8 + inventories
        need(
            common + event_only <= self.events and common + sampling_only <= self.sampling_entries,
            "R5_PHASE",
        )
        return common, event_only, sampling_only


def compile_phases(allocation: Any, data: dict[str, Any], resource_raw: Any, inventory: dict[str, Any], *, source_digest: Any, operations_digest: Any) -> Any:
    """Recompute the original compiler rows and require independently supplied pins."""
    native.allocation.validate_selection(allocation)
    selected = native.resource_original(allocation, resource_raw)
    diagnostic.validate_resource_family(data["version"], selected)
    need(
        data["configuration"]["resources"]["resource_selection_sha256"]
        == native.digest(selected)
        == allocation["resource_selection_sha256"],
        "R5_RESOURCE",
    )
    need(inventory["backends"] == allocation["accounting_inventory"]["backends"], "R5_BACKENDS")
    diagnostic.validate_envelope(data, allocation["source_sha"], for_execution=True)
    diagnostic.validate_workloads(data)
    compiler.validate_inventory(inventory)
    need(
        inventory["schema_version"] == compiler.REP_COVERAGE_VERSION
        and inventory["scope"] == native.allocation.SCOPE
        and inventory["source_inventory_sha256"] == source_digest == PROJECTION
        and native.digest(inventory) == operations_digest,
        "R5_SOURCE",
    )
    # Require exact source identity of the checked local callers as well as
    # their projection. No imports from a supplied path or synthetic package.
    pins = {row["path"]: row for row in inventory["sources"]}
    original = {row["path"]: row for row in allocation["source_files"]}
    base = Path(__file__).resolve().parents[1]
    for module in (
        limits,
        storage,
        app,
        journal,
        sampling,
        compiler,
        coverage,
        diagnostic,
        prepare,
        native,
        native.allocation,
        post,
        post.direct,
    ):
        assert module.__file__ is not None
        path = Path(module.__file__).resolve()
        name = path.relative_to(base).as_posix()
        raw = path.read_bytes()
        need(
            pins[name]
            == original[name]
            == dict(path=name, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()),
            "R5_PRODUCER",
        )
    root = selected["limits"]
    cost = native.liabilities()
    need(
        [s["creations"] for s in root["stages"]] == cost["stage_caps"]
        and sum(cost["stage_caps"]) == root["creations"] == 204860
        and root["telemetry_creations"] == 1501
        and root["monitor_creations"] == 32736
        and root["closure_reserve_creations"] == 4096
        and data["limits"]["native_helper_creation_reserve"] == 64,
        "R5_CAPS",
    )
    phases = []
    for i, (spec, task, campaign, stage) in enumerate(
        zip(
            prepare.phases_for(allocation),
            data["phases"],
            data["configuration"]["campaigns"],
            root["stages"][:4],
            strict=True,
        ),
        1,
    ):
        label, ms, hold, count = spec
        q = count * 5
        a = (ms + 49) // 50 + 2
        e, f = 2 * a + 4 + 19 * q + 40, 4 * a + 16
        b = campaign["plan"]["sampling_budget"]
        facts = campaign["plan"]["budgets"]
        need(
            label == task["label"] == campaign["label"]
            and task["hold_regular_acks"] == hold
            and stage["id"] == i
            and stage["deadline_ms"] == ms == facts["active_duration_ms"]
            and stage["attempts"] == q == facts["data_attempts"] + facts["control_http_attempts"]
            and stage["events"] == facts["event_count"] == e
            and b["maximum_segments"] == 1
            and b["maximum_observations"] == a
            and b["additional_event_tokens"] == 2 * a + 4
            and b["additional_file_entries"] == f
            and b["maximum_inventory_versions_per_segment"] == 8,
            "R5_SELECTION",
        )
        phase = Phase(
            label, coverage.digest(task["start"]), task["epoch_id"], a, q, e, f, stage["creations"]
        )
        joint, other, separate = phase.prefix(a, a, 19 * q + 40, 4, 8)
        t = (a + q + 16 + 55) // 56 + (ms + 4999) // 5000 + 3
        rest = 24 * q + 128 + t + 2 * ((ms + 499) // 500 + 2) + 20
        need(
            e + f + rest == phase.creation_cap
            and joint + other + separate + rest <= phase.creation_cap,
            "R5_STAGE",
        )
        phases.append(phase)
    need(
        len(phases) == len({p.start for p in phases}) == 4
        and sum(p.q for p in phases) == 535
        and sum(p.events for p in phases) == root["application_counters"]["EVENT_FILE"] == 57237,
        "R5_TOTAL",
    )
    return tuple(phases)


def _child(code: Any, name: str) -> Any:
    return next(c for c in code.co_consts if type(c) is CodeType and c.co_name == name)


# Fixed, bounded local CPython witness. Do not patch the production writer,
# trace arbitrary frames, or accept a path or a caller-supplied event as proof.
_EVENT = journal.Journal.event.__code__
_CHAIN = (
    limits.claim.__code__,
    limits.exclusive.__code__,
    storage.write.__code__,
    _child(_EVENT, "append_unleased"),
    _child(_EVENT, "append"),
)
_DIAGNOSTIC_EVENT = _child(getattr(diagnostic.instrumentation, "__wrapped__").__code__, "event")
_SERVICE = sampling.Sampler._service.__code__
_DISPATCH = sampling.Sampler.service.__code__


class EventCounter(app.ApplicationControls):
    """Offline counter on the real exclusive call, with the original debit intact.

    No transcript replay, cap adjustment, refunds, or reuse after an uncertain
    event. One instance spans phases. Each writer owns just one phase.
    """

    _owner: Any
    _pending: Any
    _sampler: Any
    def __init__(
        self, allocation: Any, data: dict[str, Any], resource_raw: Any, inventory: dict[str, Any], *, source_digest: Any, operations_digest: Any, check: Callable[[], None]
    ) -> None:
        self.phases = compile_phases(
            allocation,
            data,
            resource_raw,
            inventory,
            source_digest=source_digest,
            operations_digest=operations_digest,
        )
        super().__init__(native.resource_original(allocation, resource_raw), check=check)
        self.reserve_components(
            self.selected["limits"]["telemetry_bytes"]
            + data["limits"]["native_helper_bytes_reserve"],
            self.selected["limits"]["telemetry_creations"]
            + data["limits"]["native_helper_creation_reserve"],
        )
        self._position = -1
        self._owner = None
        self._pending = None
        self._counts = [[0, 0, 0, 0] for _ in self.phases]
        self.stopped = False
        self._gate = threading.Lock()

    @property
    def counts(self) -> Any:
        return tuple(tuple(row) for row in self._counts)

    def bind(self, log: Any) -> None:
        with self._gate:
            index = self._position + 1
            need(
                not self.stopped
                and self._pending is None
                and index < len(self.phases)
                and (
                    self._owner is None
                    or self._owner.segment_closed
                    and not self._owner.writer.thread.is_alive()
                    and not self._owner.writer.failed.is_set()
                ),
                "R5_REBIND",
            )
            phase = self.phases[index]
            need(
                type(log) is journal.Journal
                and log.contract is coverage
                and type(log.writer) is journal.Writer
                and log.writer.allocation_controls is self
                and log.seq == 0
                and log.start_hash == coverage.digest(log.start) == phase.start
                and log.event_budget == phase.events
                and log.block_event_budget == phase.events
                and log.writer.root.name == phase.label,
                "R5_OWNER",
            )
            self._owner, self._position = log, index
            self._root = log.writer.root
            self._sampler = None

    def _classify(self, frame: Any) -> tuple[Any, None] | tuple[Any, tuple[Any, Any, Any, str]]:
        log = self._owner
        need(log is not None and not self.stopped, "R5_CLOSED")
        assert log is not None
        phase = self.phases[self._position]
        log.writer.assert_owner()
        for code in _CHAIN:
            need(frame is not None and frame.f_code is code, "R5_WRITER")
            assert frame is not None
            if code is storage.write.__code__:
                path, raw = frame.f_locals["path"], frame.f_locals["raw"]
            if code is _CHAIN[3]:
                need(frame.f_locals["self"] is log, "R5_OWNER")
                obj = frame.f_locals["obj"]
            frame = frame.f_back
        need(
            log.writer.root == self._root
            and storage.current_allocation_controls() is self
            and log.writer.allocation_controls is self
            and path == self._root / "events" / f"{log.seq + 1:020d}.json"
            and log.start_hash == coverage.digest(log.start) == phase.start
            and log.event_budget == phase.events
            and obj["segment_id"] == 1
            and obj["campaign_start_sha256"] == phase.start
            and obj["epoch_id"] == phase.epoch
            and obj["seq"] == log.seq + 1
            and obj["previous_event_sha256"] == log.last_hash
            and raw == contract.canonical(obj),
            "R5_IDENTITY",
        )
        kind = obj["kind"]
        if kind not in PAIR:
            need(self._pending is None, "R5_INTERRUPTED")
            return (3 if kind in TERMINALS else 2), None
        # A queued or replayed event cannot use either sampler-only partition.
        need(
            frame is not None and frame.f_code is _EVENT and frame.f_locals["writer_inline"],
            "R5_INLINE",
        )
        assert frame is not None
        frame = frame.f_back
        if frame is not None and frame.f_code is _DIAGNOSTIC_EVENT:
            frame = frame.f_back
        need(frame is not None and frame.f_code is _SERVICE, "R5_PRODUCER")
        assert frame is not None
        sampler = log.writer.sampling
        need(
            type(sampler) is sampling.Sampler
            and frame.f_locals["self"] is sampler
            and frame.f_back is not None
            and frame.f_back.f_code is _DISPATCH
            and frame.f_back.f_locals["self"] is sampler
            and (self._sampler is None or self._sampler is sampler)
            and sampler.writer is log.writer
            and sampler.log is log
            and sampler.contract is coverage
            and log.ap_inflight_events == 1
            and sampler.maximum_observations == phase.a
            and log.ap_inventory_limit == 8,
            "R5_SAMPLER",
        )
        assert frame.f_back is not None
        self._sampler = sampler
        i = frame.f_locals["i"]
        observation = frame.f_locals["value"]
        ordinal = observation["acquisition_seq"]
        start = i * sampler.encoded_slot_bytes
        sha = coverage.digest(observation)
        k = PAIR.index(kind)
        body = obj["body"]
        need(
            ordinal == self._counts[self._position][k] + 1 == sampler.ordinals[i]
            and sampler.states[i] == 3 + k
            and sampler.witnessed + 1 == ordinal
            and ordinal <= sampler.acquired <= sampler.reserved <= phase.a
            and observation["campaign_start_sha256"] == phase.start
            and observation["segment_id"] == 1
            and observation["epoch_id"] == phase.epoch
            and sampler.arena[start : start + sampler.lengths[i]]
            == contract.canonical(observation)
            and body["observation_sha256"] == sha,
            "R5_SLOT",
        )
        if k == 0:
            need(self._pending is None and body["observation"] == observation, "R5_SAMPLE")
            return k, (ordinal, sha, obj["seq"], coverage.digest(obj))
        need(
            self._pending
            == (body["acquisition_seq"], sha, body["sample_event_seq"], body["sample_event_sha256"])
            == (ordinal, sha, log.seq, log.last_hash),
            "R5_ACK",
        )
        return k, None

    def claim(self, role: Any, size: int=0) -> Any:
        if role != "EVENT_FILE":
            return super().claim(role, size)
        with self._gate:
            try:
                k, pending = self._classify(sys._getframe(1))
                row = self._counts[self._position].copy()
                row[k] += 1
                self.phases[self._position].prefix(*row, self._owner.ap_inventory_calls)
                super().claim(role, size)
                self._counts[self._position] = row
                setattr(self, '_pending', pending)
            except BaseException:
                self.stopped = True
                raise


def union_quote(counter: Any) -> dict[str, Any]:
    """A positive intersection is a paired debit, never a successful file count."""
    need(type(counter) is EventCounter, "R5_UNTRUSTED")
    totals = [0, 0, 0]
    realized = 0
    for phase, row in zip(counter.phases, counter.counts, strict=True):
        # The inventory allowance stays at its full 8, even at zero observations.
        realized += phase.prefix(*row, 8)[0]
        caps = phase.prefix(phase.a, phase.a, 19 * phase.q + 40, 4, 8)
        totals = [old + new for old, new in zip(totals, caps, strict=True)]
    usage = counter.snapshot()
    need(sum(map(sum, counter.counts)) == usage["invocations"]["EVENT_FILE"], "R5_DEBIT")
    p2 = native.liabilities()
    common, events, sampling_entries = totals
    charges = p2["charges"]
    need(
        common + events == charges["events"] and common + sampling_entries == charges["sampling"],
        "R5_SLOTS",
    )
    separate = sum(v for k, v in charges.items() if k not in ("sampling", "events"))
    return dict(
        rule=REMEDY,
        worksheet=p2["worksheet"],
        comparison=p2["planned"],
        slots=common,
        event_only=events,
        sampling_only=sampling_entries,
        realized=realized,
        conditional_subtotal=separate + sum(totals),
        complete_operation_bound=None,
        execution_permission=False,
    )


def verification_slice() -> dict[str, Any]:
    """One conditional binder comparison. No replication count or access implied."""

    def bound(sizes: Any, extra: Any) -> tuple[Any, Any, Any]:
        calls = sum(compiler.stream_bound(n)["read_calls"] for n in sizes)
        return calls, calls, 3 * calls + 2 * len(sizes) + extra

    return dict(
        collector=bound([M, 4 * M, 65536, 65536, 65536, 16384, 4 * M, 65536, 65536], 1),
        resource=bound([M], 0),
        # Sum over <=128 members, <=16 MiB and the seven separate grant reads.
        materialization=bound([4 * M] * 4 + [0] * 124 + [32768] * 7, 132),
    )


def native_record(size: int, maximum: int) -> dict[str, Any]:
    """One coverage Run.write_raw and readback. A later original is separate."""
    need(type(size) is int and type(maximum) is int and 0 < size <= maximum <= 4 * M, "R5_SIZE")
    return dict(
        attempts=1,
        write_bytes=size,
        write_iterations=size,
        syncs=2,
        readback=compiler.stream_bound(size),
        subsequent_open=compiler.stream_bound(maximum),
    )


def _reads(n: int) -> Any:
    return (n + 65535) // 65536 + 1


def direct_sources(rows: list[Any], inventory_sha: str) -> dict[str, Any]:
    """Read-only arithmetic on the already selected inventory. No path access."""
    need(type(rows) is list and native.digest(rows) == inventory_sha == PROJECTION, "R5_SOURCE")
    consumers = [r for r in rows if r["path"] in post.direct.DIRECT_CONSUMER_PATHS]
    pin = post.direct.consumer_digest(consumers)
    sizes = tuple(row["bytes"] for row in consumers)
    pins = dict(post.direct.diagnostics.DIRECT_RECOVERY_MODULES)
    diagnostic_sizes = tuple(r["bytes"] for r in consumers if r["path"] in pins.values())
    need(len(sizes) == 7 and len(diagnostic_sizes) == 5, "R5_SOURCE")
    return dict(
        inventory=pin,
        mandatory=sum(sizes),
        calls=sum(map(_reads, sizes)),
        byte_short=sum(sizes) + len(sizes),
        two_byte=sum((n + 1) // 2 + 1 for n in sizes),
        diagnostics=sum(diagnostic_sizes),
        diagnostic_calls=sum(map(_reads, diagnostic_sizes)),
    )


def pre_export_refusal(rows: list[Any], inventory_sha: str) -> None:
    """Necessary condition before any export spend. Never approves a submission.

    Even the seven mandatory source hashes alone can exhaust the reader.
    Reject without opening originals or obtaining a new site observation.
    """
    sources = direct_sources(rows, inventory_sha)
    need(sources["byte_short"] <= 131072, "R5_REOPEN_SOURCE_READS_UNPROVED")
    raise RuntimeError("R5_CUSTODY_MEMBERSHIP_AND_GRANT_UNPROVED")


def publication_suffix(role: Any, size: int, failure_size: Any) -> dict[str, Any]:
    """Cost of a final write, substituted readback and subsequent failure attempt.

    For a precise failure price take len(tc.canonical(actual_failure)). This does
    not reserve or publish a failure. No failure writer performs a readback.
    """
    caps: dict[str, Any] = {"export": 65536, "transfer": M, "reopen": 65536}
    need(
        role in caps
        and type(size) is int
        and 0 < size <= caps[role]
        and type(failure_size) is int
        and failure_size > 0,
        "R5_SUFFIX",
    )
    calls = caps[role] + 1
    # Result creation + byte claim, write loop, post-write, last guard,
    # export's extra check. Failure has two claims, its loop and post-write.
    return dict(
        creations=2,
        write_bytes=size + failure_size,
        reads=calls,
        read_bytes=calls,
        operations=4 + int(role == "export") + size + 2 * calls + 3 + failure_size,
    )


def reopen_envelope(rows: list[Any], inventory_sha: str) -> dict[str, Any]:
    """Successful logical bounds for the fixed POST_B reader, never native maxima."""
    src = direct_sources(rows, inventory_sha)
    cap = post.direct.parent.PRACTICAL
    n, m, p = cap["members"], cap["manifest_bytes"], cap["payload_bytes"]
    runs = (n + cap["sort_records"] - 1) // cap["sort_records"]
    fan = cap["merge_fan_in"]
    spills, levels = runs, 1
    while runs > 1:
        runs = (runs + fan - 1) // fan
        spills += runs
        levels += 1
    k = 65536
    # Three metadata streams, five control frames and the magic header.
    archive = p + 3 * (m + 128 * n) + 5 * (cap["record_bytes"] + 4) + len(post.direct.tc.FIFO_MAGIC)
    # Selection and result twice each, two logs, workload, one inert FIFO,
    # and final result. Each successful sort generation is read once, including
    # the final projected comparison. Before is read twice by the archive reader
    # and once more by the mirror. After is read once.
    controls = 6 * k + M + cap["record_bytes"] + k
    # A failed supplemental pin can leave the descriptor uncertain and
    # still allow the opener to proceed. Even after an initial size check,
    # growth on that branch can consume all 64 requests.
    supplemental = 64 * k
    logical = src["mandatory"] + supplemental + archive + (4 + levels) * m + p + controls
    # EOF on seven sources, seven controls, four archive readers, the fourth
    # manifest pass, all files, FIFO, each spill and the final record. Include
    # the full 64-call supplementary source-map allowance separately.
    calls = logical - supplemental + 64 + 7 + 7 + 4 + 1 + n + 1 + spills + 1
    need(archive <= cap["wire_bytes"] and logical + k <= 4 * 2**30, "R5_REOPEN_BYTES")
    return dict(
        sources=src,
        archive=archive,
        manifest_passes=4,
        levels=levels,
        spills=spills,
        diagnostic_byte_allowance=supplemental,
        immutable_source_case=logical - supplemental + src["diagnostics"],
        successful_bytes=logical,
        requested_peak_bound=logical + k,
        conservative_read_calls=calls,
        review_read_limit=131072,
        actual_members=None,
        execution_permission=False,
    )
