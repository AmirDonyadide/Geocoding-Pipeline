"""No site, controller, transport, workload, or production authority."""

from __future__ import annotations
import os
import importlib.util
import sys
import stage12_ra_g1_direct_recovery
from safe_geocoding_pipeline.preprocessing.stages import s12_public_journal
from safe_geocoding_pipeline.preprocessing.stages import s12_public_sampling
import stage12_ra_g1_diagnostic
from pathlib import Path
from typing import Any, Iterator
from copy import deepcopy
from types import SimpleNamespace
import threading
import pytest

from test_stage12_ra_g1_native import (
    ROOT,
    matched as matched,
    offline as offline,
    package,
    private_source as private_source,
    production as production,
)
import stage12_ra_g1_allocation as allocation
import stage12_ra_g1_native as n
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_ra_g1_accounting as accounting,
)
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_ra_g1_rep_coverage_contract as coverage,
)
from test_stage12_public_sampling import component
import stage12_ra_g1_resource_proof as frozen_r5
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as io


@pytest.fixture(scope="module")
def projection(tmp_path_factory: pytest.TempPathFactory) -> tuple[Any, Any]:
    path = tmp_path_factory.mktemp("proposed").resolve()
    rows = package(ROOT, path / "projection")
    pin = n.check_layout(path / "projection", rows)
    return rows, pin


@pytest.fixture(scope="module")
def r5(projection: tuple[Any, Any]) -> Iterator[Any]:
    """Exercise current producers in an isolated synthetic witness instance.

    The shipped witness keeps its historical projection pin. The fixture's
    independently constructed source snapshot supplies the test-only pin here;
    every producer, accounting and failure-path check still executes.
    """
    _, source_digest = projection
    module_name = "synthetic_current_source_r5"
    spec = importlib.util.spec_from_file_location(module_name, frozen_r5.__file__)
    assert spec is not None and spec.loader is not None
    instance = importlib.util.module_from_spec(spec)
    assert module_name not in sys.modules
    sys.modules[module_name] = instance
    original_pin = frozen_r5.PROJECTION
    try:
        spec.loader.exec_module(instance)
        assert getattr(instance, "PROJECTION") == original_pin
        setattr(instance, "PROJECTION", source_digest)
        yield instance
    finally:
        del sys.modules[module_name]
        assert frozen_r5.PROJECTION == original_pin


def test_historical_witness_rejects_current_projection(
    projection: tuple[Any, Any],
) -> None:
    rows, source_digest = projection
    assert source_digest != frozen_r5.PROJECTION
    with pytest.raises(RuntimeError, match="R5_SOURCE"):
        frozen_r5.direct_sources(rows, source_digest)


@pytest.fixture
def counters(r5: Any, matched: Any, projection: tuple[Any, Any]) -> SimpleNamespace:
    rows, sha = projection
    inv, _ = accounting.compile_inventory(
        rows,
        matched.allocation["accounting_inventory"]["backends"],
        allocation.SCOPE,
        bootstrap_successor=True,
        shared_lease_successor=True,
        rep_admin_successor=True,
        first64_512_successor=True,
        foreground_successor=True,
        fair_service_successor=True,
        coverage_successor=True,
    )
    data = allocation.parse(matched.originals["input"])
    kwargs = dict(
        allocation=matched.allocation,
        data=data,
        resource_raw=matched.originals["resource_selection"],
        inventory=inv,
        source_digest=sha,
        operations_digest=n.digest(inv),
    )
    return SimpleNamespace(
        ctrl=r5.EventCounter(**kwargs, check=lambda: None), data=data, kwargs=kwargs
    )


def test_all_phases(r5: Any, counters: SimpleNamespace) -> None:
    ctrl = counters.ctrl
    print(
        "SOURCE", counters.kwargs["source_digest"], counters.kwargs["operations_digest"]
    )
    values = []
    for phase in ctrl.phases:
        a, q = phase.a, phase.q
        assert phase.prefix(0, 0, 0, 0, 0)[0] == 0
        assert phase.prefix(1, 0, 0, 0, 0)[0] == 1
        exact = [a, a, 19 * q + 40, 4, 8]
        values.append(phase.prefix(*exact))
        for i in range(len(exact)):
            over = exact.copy()
            over[i] += 1
            with pytest.raises(RuntimeError):
                phase.prefix(*over)
        with pytest.raises(RuntimeError, match="R5_RESIDUAL"):
            phase.prefix(0, 0, 19 * q + 41, 0, 0)
    assert ctrl.snapshot()["creations"] == 1501 + 64
    print("MAXIMUM SLOTS", values)
    quote = r5.union_quote(ctrl)
    assert quote["realized"] == 0 and quote["conditional_subtotal"] == 158122
    assert (
        quote["complete_operation_bound"] is None and not quote["execution_permission"]
    )
    print("R5", quote)
    print(
        "OPEN",
        r5.reopen_envelope(
            counters.kwargs["inventory"]["sources"], counters.kwargs["source_digest"]
        ),
    )
    common, events, sampling = map(sum, zip(*values))
    assert (common, events, sampling) == (46896, 10341, 46960)
    p2 = n.liabilities()
    other = p2["planned"] - p2["charges"]["sampling"] - p2["charges"]["events"]
    assert other + common + events + sampling == 158122
    with pytest.raises(RuntimeError, match="PLAN_UNPROVEN"):
        n.require_native_release()


def test_historical_compiler_rejects_synthetic_current_source(
    counters: SimpleNamespace,
) -> None:
    # The fixture cannot confer the historical source identity or live permission.
    with pytest.raises(RuntimeError, match="R5_SOURCE"):
        frozen_r5.compile_phases(**counters.kwargs)


def test_stale_bindings(r5: Any, counters: SimpleNamespace) -> None:
    kwargs = counters.kwargs
    for name in ("source_digest", "operations_digest"):
        with pytest.raises(RuntimeError, match="R5_SOURCE"):
            r5.compile_phases(**dict(kwargs, **{name: "0" * 64}))
    data = deepcopy(kwargs["data"])
    data["configuration"]["resources"]["resource_selection_sha256"] = "0" * 64
    with pytest.raises(RuntimeError, match="R5_RESOURCE"):
        r5.compile_phases(**dict(kwargs, data=data))
    with pytest.raises(RuntimeError, match="DIAGNOSTIC_RESOURCE_FAMILY"):
        r5.compile_phases(
            **dict(
                kwargs,
                data=dict(
                    kwargs["data"], version=stage12_ra_g1_diagnostic.REP_FAIR_VERSION
                ),
            )
        )
    stale = deepcopy(kwargs["inventory"])
    prior = stale["backends"][0]["sha256"]
    stale["backends"][0]["sha256"] = f"{int(prior, 16) ^ 1:064x}"
    with pytest.raises(RuntimeError, match="R5_BACKENDS"):
        r5.compile_phases(
            **dict(kwargs, inventory=stale, operations_digest=n.digest(stale))
        )
    bad = deepcopy(kwargs["inventory"])
    bad["cost_rows"].pop()
    with pytest.raises(RuntimeError, match="ACCOUNTING"):
        r5.compile_phases(
            **dict(kwargs, inventory=bad, operations_digest=n.digest(bad))
        )


@pytest.fixture
def writer(counters: SimpleNamespace, tmp_path: Path) -> Iterator[SimpleNamespace]:
    # Narrow component fixture, deterministic acquisition without a background sampler.
    ctrl, data = counters.ctrl, counters.data
    _, co, _, clock = component()
    task = data["phases"][0]
    campaign = data["configuration"]["campaigns"][0]
    plan = campaign["plan"]
    with io.allocation_controls(ctrl):
        owner = s12_public_journal.Writer(
            tmp_path.resolve() / campaign["label"], 2, 5000, lambda: None
        )
    try:
        log = s12_public_journal.Journal(
            owner,
            task["start"],
            clock,
            event_budget=plan["budgets"]["event_count"],
            storage_budget=plan["budgets"]["storage_bytes"],
            closure_events=8,
            contract=coverage,
        )
        ctrl.bind(log)
        co.writer, co.journal, co.plan, co.contract, co.profile = (
            owner,
            log,
            plan,
            coverage,
            campaign["profile"],
        )
        ap = s12_public_sampling.Sampler(co)
        log.segment, log.epoch, log.segment_closed = 1, task["epoch_id"], False
        ap.owner_ident = threading.get_ident()
        ap.head = ap.association = "a" * 64
        ap.anchor = ap.last_observed = clock.now_ns()
        owner.sampling = ap

        def pair() -> Any:
            ap.opened = True
            try:
                return owner.sampling_pair()
            finally:
                ap.opened = False

        yield SimpleNamespace(
            owner=owner, log=log, ap=ap, ctrl=ctrl, run=lambda: owner.call(pair)
        )
    finally:
        owner.abort()


@pytest.mark.parametrize(
    "cut",
    [
        "complete",
        "before",
        "after_sample",
        "ack_open",
        "sample_open",
        "reused",
        "epoch",
        "ordinal",
    ],
)
def test_real_pair(
    r5: Any, writer: SimpleNamespace, cut: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    x = writer
    root = x.owner.root / "events"

    def charged() -> Any:
        return x.ctrl.snapshot()["invocations"]["EVENT_FILE"]

    assert charged() == 0
    if cut == "before":
        return
    if cut in ("sample_open", "ack_open"):
        path = root / (
            "00000000000000000001.json"
            if cut == "sample_open"
            else "00000000000000000002.json"
        )
        path.write_bytes(b"preserved")
        path.chmod(0o600)
    if cut == "after_sample":

        def interrupt() -> None:
            if x.log.seq == 1:
                raise RuntimeError("INTERRUPTED")

        monkeypatch.setattr(x.owner, "storage_guard", interrupt)
    if cut == "reused":
        assert x.ap.acquire() and x.run()
        assert charged() == 2
    assert x.ap.acquire()
    if cut == "epoch":
        x.log.epoch = "b" * 64
    if cut == "ordinal":
        x.ap.ordinals[0] += 1
    if cut == "reused":
        x.ap.witnessed = 0
    if cut == "complete":
        assert x.run()
        assert x.ap.witnessed == 1 and charged() == 2
        assert x.ctrl.counts[0] == (1, 1, 0, 0)
        for j, k in enumerate(r5.PAIR, 1):
            raw = (root / f"{j:020d}.json").read_bytes()
            assert coverage.parse(raw, coverage.EVENT)["kind"] == k
        with pytest.raises(RuntimeError, match="R5_REBIND"):
            x.ctrl.bind(x.log)
    else:
        with pytest.raises(Exception):
            x.run()
        want = {"sample_open": 1, "after_sample": 1, "ack_open": 2, "reused": 2}.get(
            cut, 0
        )
        assert charged() == sum(x.ctrl.counts[0]) == want and x.owner.failed.is_set()
        assert r5.union_quote(x.ctrl)["realized"] == want
        if cut.endswith("_open"):
            assert path.read_bytes() == b"preserved"


def test_identical_external_writer_cannot_spend_pair(writer: SimpleNamespace) -> None:
    x = writer
    assert x.ap.acquire() and x.run()
    path = x.owner.root / "events" / "00000000000000000001.json"
    before = path.read_bytes()
    with pytest.raises(RuntimeError, match="R5_WRITER"):
        x.owner.call(lambda: io.write(path, before))
    assert x.ctrl.stopped and x.ctrl.counts[0] == (1, 1, 0, 0)
    assert path.read_bytes() == before


def test_spoof_ordinary_body_and_cross_phase(
    r5: Any, counters: SimpleNamespace, writer: SimpleNamespace
) -> None:
    x = writer
    phase = x.ctrl.phases[0]
    assert x.log.start_hash == phase.start
    # Replaying a syntactically valid sample outside its live acquisition
    # cannot authorize a second exclusive charge into a paired slot.
    assert x.ap.acquire() and x.run()
    raw = (x.owner.root / "events" / "00000000000000000001.json").read_bytes()
    obj = coverage.parse(raw, coverage.EVENT)
    with pytest.raises(RuntimeError, match="R5_INLINE"):
        x.log.event(obj["kind"], obj["body"])
    assert r5.union_quote(counters.ctrl)["realized"] == 2


def test_closed_source_inventory(r5: Any, projection: tuple[Any, Any]) -> None:
    rows, sha = projection
    src = r5.direct_sources(rows, sha)
    assert src["two_byte"] > 131072
    full = r5.reopen_envelope(rows, sha)
    assert (
        full["successful_bytes"] - full["immutable_source_case"]
        == 64 * 65536 - src["diagnostics"]
    )
    assert full["requested_peak_bound"] <= 4 * 2**30
    with pytest.raises(RuntimeError, match="R5_REOPEN_SOURCE_READS_UNPROVED"):
        r5.pre_export_refusal(rows, sha)
    with pytest.raises(RuntimeError, match="R5_SOURCE"):
        r5.pre_export_refusal(rows[1:], sha)
    changed = deepcopy(rows)
    changed[0]["bytes"] += 1
    with pytest.raises(RuntimeError, match="R5_SOURCE"):
        r5.pre_export_refusal(changed, n.digest(changed))
    assert r5.verification_slice() == dict(
        collector=(9781257, 9781257, 29343790),
        resource=(1048577, 1048577, 3145733),
        materialization=(17006727, 17006727, 51020583),
    )


def test_growth_after_stat_keeps_full_returned_bytes(
    r5: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from os import read

    path = tmp_path.resolve() / "full"
    path.write_bytes(b"a" * 4096)
    path.chmod(0o600)
    usage = [0, 0]

    def growth(fd: int, n: int) -> Any:
        raw = read(fd, n)
        if len(raw) == 4096:
            with path.open("ab") as stream:
                stream.write(b"x")
        return raw

    def charge(calls: Any, size: int) -> None:
        usage[0] += calls
        usage[1] += size

    monkeypatch.setattr(os, "read", growth)
    with pytest.raises(RuntimeError, match="READ_LIMIT"):
        allocation.read(path, limit=4096, read_charge=charge)
    assert usage == [2, 4097]
    cost = r5.native_record(4096, 4096)
    assert cost["readback"]["read_bytes"] == 4097
    assert r5.native_record(r5.M, r5.M)["readback"]["read_bytes"] == r5.M + 1
    with pytest.raises(RuntimeError, match="R5_SIZE"):
        r5.native_record(r5.M + 1, r5.M)


def test_conditional_only_receipt_and_twin_decisions(
    tmp_path: Path,
    matched: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from test_stage12_ra_g1_native import selected, delivery
    import hashlib
    import time

    root = tmp_path.resolve()
    root.chmod(0o700)
    original = selected(root)
    raw = n.receipt_bytes(original, **delivery(original))
    # Independent objects model separate charges. Neither establishes authority.
    client = stage12_ra_g1_direct_recovery.parent.Control(
        time.monotonic_ns(), time.time_ns() + 10**10, 10
    )
    intent = delivery(original)["intent"]
    client.record(root / "fictional-client", intent)
    assert client.creations == 2 and client.write_bytes == len(n.can(intent))
    pending = root / "failed.pending"
    pending.write_bytes(b"partial")
    with pytest.raises(FileExistsError):
        client.record(root / "failed", intent)
    assert client.creations == 4 and client.write_bytes == 2 * len(n.can(intent))
    controller = matched.controller
    monkeypatch.setattr(controller, "now", lambda: matched.allocation["valid_from"])
    run = controller.Run(matched.allocation, stage="bind", stage_seconds=120)
    try:
        # Only a synthetic writer costing example. No worker path or grant.
        view = SimpleNamespace(s=original, original=run.original)
        digest = hashlib.sha256(raw).hexdigest()
        with pytest.raises(FileNotFoundError):
            n.check_delivery(view, raw, digest)
        p = root / "B_SUBMISSION.record"
        run.write_raw(p, raw)
        n.check_delivery(view, raw, digest)
        for label in ("fictional-facts", "fictional-exact"):
            marker = n.can(dict(TEST_ONLY=label, authority=None))
            run.write_raw(root / label, marker)
            assert run.original(root / label, limit=len(marker)) == marker
        assert run.creations == 3 and run.read_bytes == 2 * run.write_bytes
        with pytest.raises(FileExistsError):
            run.write_raw(p, raw)
        assert run.creations == 4 and run.poisoned
        assert p.read_bytes() == raw
        with pytest.raises(RuntimeError, match="CREATION_PLAN_UNPROVEN"):
            allocation.validate_selection(original)
    finally:
        run.close()


def test_closure_debit_and_uncertain_readback(
    r5: Any,
    writer: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    x = writer
    assert x.ap.acquire() and x.run()
    original = io.read

    def substitute(path: Path, **kwargs: Any) -> Any:
        if path.name == "00000000000000000003.json":
            with path.open("ab") as out:
                out.write(b"!")
        return original(path, **kwargs)

    monkeypatch.setattr(io, "read", substitute)
    with pytest.raises(Exception):
        x.log.event(
            "SAMPLING_FAULT",
            dict(
                code="READBACK_FAILED",
                stage="READBACK",
                at_mono_ns=1,
                reserved_seq=1,
                trigger_sample_event_seq=None,
            ),
            closure=True,
        )
    assert x.ctrl.counts[0] == (1, 1, 0, 1)
    assert x.owner.failed.is_set() and x.log.seq == 2
    assert r5.union_quote(x.ctrl)["realized"] == 2
    with pytest.raises(TypeError):
        x.ctrl.counts[0][0] = 0


def test_manual_service_cannot_reuse_prepared_acquisition(
    r5: Any, writer: SimpleNamespace
) -> None:
    x = writer
    assert x.ap.acquire()

    def substituted() -> Any:
        x.ap.opened = True
        try:
            prepared = x.ap._prepare_service()
            return x.ap._service(prepared)
        finally:
            x.ap.opened = False

    with pytest.raises(RuntimeError, match="R5_SAMPLER"):
        x.owner.call(substituted)
    assert x.ctrl.stopped and r5.union_quote(x.ctrl)["realized"] == 0
