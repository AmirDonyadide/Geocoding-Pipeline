"""Fictional authorities, clocks, kernel and scheduler. No live eligibility."""

from __future__ import annotations

from types import SimpleNamespace
import os
from typing import Any
import sys
import subprocess
import zlib
from dataclasses import asdict
from pathlib import Path
from datetime import datetime, timezone

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import stage12_ra_g1_nonwaiting_submit
import stage12_ra_g1_batch as b
import stage12_ra_g1_batch_rules as rules
import stage12_ra_g1_batch_evidence as ev
import stage12_ra_g1_batch_post as post
import stage12_ra_g1_diagnostic as diagnostic
import stage12_ra_g1_environment_launch as launch
from stage12_ra_g1_batch import CAN, S, M, get, put, digest, sha, record, read
import stage12_ra_g1_allocation as allocation
from test_stage12_ra_g1_production_binding import production as production, private_source as private_source
from test_stage12_rep_coverage_producer import coverage_upgrade
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_ra_g1_windows as w,
    s12_ra_g1_execution as ex,
    s12_ra_g1_rep_coverage_contract as ap,
    s12_public_sampling as sampling,
)

ROOT = Path(__file__).resolve().parents[1]

T = 2_000_000_000 * S
JOB = 877001
EXPORT = 877002
BOOT = "1" * 32
NONCE = "4" * 32


def point(n: int) -> list[int]:
    return [T + n * S, T + n * S + 1000]


def timetable() -> dict[str, dict[str, Any]]:
    return {
        key: dict(boot=BOOT, ns=(value - 90) * S, uptime=(value - 90) * 100, utc=point(value))
        for key, value in dict(
            start=100,
            review=120,
            fetch=122,
            checked_from=130,
            factual_publish=140,
            factual_done=145,
            bind=150,
            exact_from=153,
            exact_publish=176,
            exact_done=180,
            handoff=185,
            worker=190,
            final=600,
            closed=610,
        ).items()
    }


def original_stream(raw: str) -> dict[str, Any]:
    return dict(joined=True, exit=0, stdout_eof=True, stderr_eof=True, stdout=raw, stderr="")


def submit_frame(nonce: Any, end: Any, job: Any, reserve: Any) -> dict[str, Any]:
    return original_stream(f"S12SUB3|BEGIN|{nonce}|{end}|{reserve}|5.2.1\n{job}\n")


def query_frame(nonce: Any, job: Any, at: Any, start: int=98, end: int=612, steps: int=3) -> dict[str, Any]:
    def stamp(n: int) -> Any:
        return datetime.fromtimestamp(T // S + n, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    return original_stream(
        f"S12TERM1|BEGIN|{nonce}|{job}|{T // S + at}.000000\n"
        + "".join(
            f"{job}{step}|COMPLETED|0:0|{stamp(start)}|{stamp(end)}|501|footprint|general1\n"
            for step in ["", ".batch", ".extern"][:steps]
        )
    )


def boot(case: Any, s: Any, resource: Any) -> dict[str, Any]:
    t = timetable()
    ctx = dict(
        schema_version=ex.SUPERVISOR_CONTEXT,
        scope=s["scope"],
        run_nonce=s["intent_id"],
        source_git_sha=s["source_sha"],
        selection_sha256=digest(resource),
        adoption_sha256=resource["adoption_sha256"],
        slurm_job_id=JOB,
        boot_id=BOOT,
        created_mono_ns=t["start"]["ns"],
        worker_uid=501,
        cgroup_namespace_inode=1,
        mount_namespace_inode=2,
        visible_cgroup_path="/sys/fs/cgroup/INVENTED",
        supervisor=dict(pid=21, start_ticks=1, uid=501),
        timeout=None,
        private_paths=dict(
            allocation_root=str(case.root),
            resource_evidence_root=s["paths"]["output"],
            scratch_root=str(case.root),
        ),
        protected_paths=None,
    )
    bt = case.bootstrap
    bt["job_id"] = str(JOB)
    roster = dict(supervisor=21, collector=22, binder=23, worker=24)
    bt["resource_execution"]["supervisor_context_sha256"] = digest(ctx)
    bt["kernel_originals"] = dict(
        origin="FICTIONAL",
        uid=501,
        job=JOB,
        boot=BOOT,
        roster=roster,
        mount=2,
        cgroup=1,
        memory=6 * 2**30,
        cpus=2,
        identity=bt["facts"]["visible_identity_inventory_sha256"],
    )
    for reading in bt["facts"].values():
        if isinstance(reading, dict) and reading.get("status") == "KNOWN":
            reading["acquired_mono_ns"] = 15 * S
    bt["facts"]["observation_inventory_sha256"] = digest(bt["kernel_originals"])
    bt["runtime_inventory"] = dict(
        job_id=str(JOB),
        backends=s["accounting_inventory"]["backends"],
        environment=digest(bt["facts"]),
        service=False,
        protected=False,
    )
    cap = bt["capacity"]
    cap.update(
        selection_sha256=digest(resource),
        owner_reported_approval_sha256=s["records"]["project_approval"],
    )
    for k in ("bavail_bytes", "favail"):
        cap[k]["acquired_mono_ns"] = 29 * S
    bt["capacity_originals"] = dict(
        root=[str(case.root)], statvfs={k: cap[k]["value"] for k in ("bavail_bytes", "favail")}
    )
    bt.pop("manifest_sha256")
    bt["manifest_sha256"] = digest(bt)
    wait = dict(
        version="stage12_ra_g1_supervisor_wait_v1",
        source_sha=s["source_sha"],
        selection_sha256=digest(s),
        supervisor_pid=21,
        pid=22,
        exit_code=0,
        wait_status=0,
        acquired_mono_ns=29 * S,
    )
    return dict(
        job=JOB,
        step="batch",
        context=ctx,
        bootstrap=bt,
        wait=wait,
        roster=roster,
        second=bt["facts"],
        kernel2=bt["kernel_originals"],
        start_ack=[11 * S, 31 * S, 61 * S, 101 * S],
        times=t,
    )


@pytest.fixture
def prepared(production: SimpleNamespace) -> Any:  # noqa: F811
    case = production
    for name in (
        *launch.DIRECT_CONSUMER_PATHS,
        "cluster/goethe_nhr/stage12_ra_g1_allocation.sbatch",
    ):
        if not any(row["path"] == name for row in case.allocation["source_files"]):
            raw = (ROOT / name).read_bytes()
            case.allocation["source_files"].append(dict(path=name, sha256=sha(raw), bytes=len(raw)))
    case.allocation["source_files"].sort(key=lambda row: row["path"])
    s = coverage_upgrade(case.allocation)
    s["paths"].update(
        input=str(case.root / "prepared/input.json"),
        binding=str(case.root / "prepared/binding"),
        output=str(case.root / "work"),
        review=str(case.root / "factual"),
        release=str(case.root / "exact"),
    )

    def utc(n: int) -> Any:
        return datetime.fromtimestamp(T // S + n, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    s.update(valid_from=utc(0), valid_until=utc(20000), intent_id=digest([b.VERSION, NONCE]))
    s["rep_admin_budget_adoption"] = dict(
        schema_version=b.VERSION,
        original_adoption=s["rep_admin_budget_adoption"]["original_adoption"],
        memo=b.MEMO,
        valid_from=utc(0),
        valid_until=utc(20000),
        grant="UNISSUED",
        maximum_submissions=1,
        scope=s["scope"],
        coverage_delta=s["rep_coverage_policy_adoption"]["decision_delta_sha256"],
    )
    s["rep_admin_budget_adoption_sha256"] = digest(s["rep_admin_budget_adoption"])
    case.bootstrap["created_utc"] = utc(110)
    # Calculate the pre-job resource pointer without entering either decision gate.
    a = case.preparer.contract_for_allocation(s)
    assurance = case.preparer.m
    desc = {
        name: digest(value)
        for name, value in a.descriptors(
            rep_admin_successor=True,
            first64_512_successor=True,
            foreground_successor=True,
            coverage_successor=True,
            fair_service_successor=True,
        ).items()
    }
    graph = dict(
        schema_version="stage12_ra_g1_representative_invocation_graph_v1",
        source_git_sha=s["source_sha"],
        phases=[
            dict(id=i, label=label, duration_ms=d, hold_regular_acks=h, works=c)
            for i, (label, d, h, c) in enumerate(case.preparer.phases_for(s), 1)
        ],
        python_roles=list(assurance.ROLES),
        maximum_attempts=107,
        expected_attempts=106,
        scope=s["scope"],
        service_authority=False,
    )
    objects = dict(
        resource_selection=case.preparer.resource_selection(
            s,
            policy_sha256=digest(a.descriptors()[assurance.POLICY]),
            adoption_sha256=digest(case.kwargs["adoption"]),
            descriptor_inventory_sha256=digest(desc),
            graph_sha256=digest(graph),
            paths_sha256=digest(
                dict(
                    scope=s["scope"],
                    paths=s["paths"],
                    source_git_sha=s["source_sha"],
                    native_paths=[],
                )
            ),
            implementation_review_sha256=sha(case.kwargs["implementation_report"]),
        )
    )
    resource = objects["resource_selection"]
    s["resource_selection_sha256"] = digest(resource)
    base = case.private
    root = case.root
    ledger = base / "custodian"
    for path in (root, ledger):
        path.mkdir(mode=0o700)
    inputs = {
        k: v
        for k, v in case.kwargs.items()
        if k in ("adoption", "project_approval", "resource_review")
    }
    inputs["implementation_report"] = case.kwargs["implementation_report"].decode()
    checks = sha(Path(rules.__file__).read_bytes())
    comp = dict(
        inventory=s["accounting_inventory"]["source_inventory_sha256"],
        consumers=[r for r in s["source_files"] if r["path"] in launch.DIRECT_CONSUMER_PATHS],
        historical_q2=w.Q2_BUNDLE,
        historical_review=w.Q2_REVIEW,
        live_requalification="UNISSUED",
    )
    p = dict(
        version=b.VERSION,
        memo=b.MEMO,
        selection=record(root / "selection", s),
        window=dict(start=T, end=T + 20000 * S, overhead=S),
        nonce=NONCE,
        uid=501,
        boot=BOOT,
        rules=checks,
        operators=[
            "TEST_SUBMITTER",
            "TEST_BINDER",
            "TEST_SUPERVISOR",
            "TEST_WORKER",
            "TEST_OUTCOME",
        ],
        constraints=dict(
            service=False,
            protected=False,
            retry=False,
            separate_principals=False,
            live=False,
            policy="FICTIONAL_ONLY",
        ),
        compatibility=comp,
        review="TEST_NONAUTHOR",
        inputs=inputs,
    )
    review = b.Review(
        record(root / "package", p),
        checks,
        b.private_id(root),
        b.private_id(ledger),
        "TEST_NONAUTHOR",
        "TEST_CUSTODIAN",
    )
    record(base / "review", asdict(review))
    record(
        ledger / "scope",
        dict(
            package=review.package,
            version=b.VERSION,
            rights=["B", "RETURN", "POST_B", "TRANSFER", "INSPECT"],
            principal=review.custodian,
            validity=p["window"],
            status="FICTIONAL_CURRENT",
        ),
    )
    record(base / "kernel", boot(case, s, resource))
    return b.Batch(root, ledger, review)


def original_client(frame: Any) -> dict[str, Any]:
    # No shell, stdin commands, scheduler, session environment or inherited endpoint.
    proc = subprocess.run(
        [
            sys.executable,
            "-IB",
            "-c",
            "import sys;sys.stdout.buffer.write(sys.stdin.buffer.read(65536))",
        ],
        input=frame["stdout"].encode("ascii"),
        capture_output=True,
        timeout=10,
    )
    return dict(
        original_stream(proc.stdout.decode("ascii")),
        exit=proc.returncode,
        stderr=proc.stderr.decode("ascii"),
    )


def submit(x: Any) -> Any:
    return x.submit(
        point(1),
        point(2),
        lambda: (original_client(submit_frame(NONCE, x.window.end, JOB, 11220)), point(3)),
    )


def collector(x: Any) -> None:
    raw = get(x.root.parent / "kernel")
    record(x.root / "collector", dict(raw, receipt=digest(get(x.root / "receipt"))))


def test_vetoes(prepared: Any) -> None:
    x = prepared
    assert submit(x) == JOB
    collector(x)
    allocation.bind_batch(x)
    with pytest.raises(FileNotFoundError):
        diagnostic.enter_batch_worker(x)
    allocation.supervise_batch(x)
    data = diagnostic.enter_batch_worker(x)
    assert data["selection"]["status"] == "UNISSUED"
    with pytest.raises(RuntimeError):
        diagnostic.validate_envelope(data, data["source_sha"], for_execution=True)
    with pytest.raises(FileExistsError):
        diagnostic.enter_batch_worker(x)


def test_worker_uses_only_bound_bytes(prepared: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    x = prepared
    submit(x)
    collector(x)
    allocation.bind_batch(x)
    allocation.supervise_batch(x)
    order, raw = rules.dispatch_input(x)
    anchor = digest(order)
    assert set(order) == {"scope", "job", "handoff", "source", "input"}
    with pytest.raises(FileExistsError):
        rules.dispatch_input(x)
    with monkeypatch.context() as denial:
        denial.setattr(os, "open", lambda *a, **k: pytest.fail("worker tried to open a file"))
        for header, body, job in (
            (order, raw, JOB + 1),
            (dict(order, source="1" * 40), raw, JOB),
            (dict(order, input=sha(raw + b" ")), raw + b" ", JOB),
            (dict(order, scope="LIVE"), raw, JOB),
            (order, raw[:-1], JOB),
        ):
            with pytest.raises(RuntimeError, match="BATCH_WORKER_INPUT"):
                diagnostic.offline_worker_input(header, body, job=job, order_sha256=anchor)
        data = diagnostic.offline_worker_input(order, raw, job=JOB, order_sha256=anchor)
        assert data["selection"]["status"] == "UNISSUED"


def ap_stream(item: Any, phase: Any, first: Any, last: Any, gap: Any) -> Any:
    """Deterministic raw AP records, with a single optional late acquisition."""
    start = phase["start"]
    profile = item["profile"]
    prefix = dict(campaign_start_sha256=digest(start), segment_id=1, epoch_id=phase["epoch_id"])
    both = dict(prefix, profile_sha256=digest(profile))
    seed = digest(dict(both, schema_version=ap.SEED))
    base = dict(
        connection_slots=0,
        admitted_operations=0,
        pending_count=0,
        pending_bytes=0,
        reserved_bytes=0,
        selected_state_id=1,
    )
    events: list[Any] = []
    previous = None

    def add(kind: str, at: Any, **payload: Any) -> Any:
        nonlocal previous
        event = dict(
            prefix,
            schema_version=ap.EVENT,
            seq=len(events) + 1,
            previous_event_sha256=previous,
            kind=kind,
            body=payload,
            mono_ns=at,
            utc=start["created_utc"],
        )
        events.append(CAN(event))
        previous = sha(events[-1])
        return previous

    add(
        "SEGMENT_OPEN",
        first,
        authority_sha256=start["initial_workload_authority_sha256"],
        predecessor_snapshot_sha256=None,
        writer_exclusion_evidence_sha256=start["initial_workload_authority_sha256"],
        block_id=1,
        state_id=1,
    )
    add(
        "SAMPLING_OPEN",
        first,
        policy_sha256=ap.POLICY_SHA,
        seed_sha256=seed,
        anchor_event_seq=1,
        anchor_event_sha256=previous,
        anchor_mono_ns=first,
        baseline=base,
    )
    head = assoc = seed
    ns = first
    n = 0
    while ns < last:
        prior = ns
        ns += 150_000_000 if gap and n == 10 else 50_000_000
        final = ns >= last
        n += 1
        cut = None
        if final:
            cut = dict(
                both,
                at_mono_ns=ns,
                last_prior_acquisition_seq=n - 1,
                prior_acquisition_head_sha256=head,
                prior_association_head_sha256=assoc,
                prefix_last_event_seq=len(events),
                prefix_last_event_sha256=previous,
                last_witness_reopened_mono_ns=prior,
                resource_revision=0,
            )
        obs = dict(
            prefix,
            schema_version=ap.OBSERVATION,
            acquisition_seq=n,
            previous_observation_sha256=head,
            role="FINAL" if final else "REGULAR",
            acquire_enter_ns=ns,
            occupied_count_after_reserve=1,
            occupied_bytes_after_reserve=4096,
            free_query_start_ns=ns,
            free_query_end_ns=ns,
            observed_mono_ns=ns,
            acquire_exit_ns=ns,
            resource_revision=0,
            state=base,
            free_allocated_disk_bytes=2**40,
            cut=cut,
        )
        head = digest(obs)
        sample = add("RESOURCE_SAMPLE", ns, observation=obs, observation_sha256=head)
        args = dict(
            acquisition_seq=n,
            observation_sha256=head,
            sample_event_seq=len(events),
            sample_event_sha256=sample,
        )
        ack = add("SAMPLE_ACK", ns, event_ack_mono_ns=ns, **args)
        assoc = digest(
            dict(args, previous_sha256=assoc, ack_event_seq=len(events), ack_event_sha256=ack)
        )
    add(
        "SAMPLING_CLOSE",
        ns,
        policy_sha256=ap.POLICY_SHA,
        seed_sha256=seed,
        close_requested_mono_ns=ns,
        producer_closed_mono_ns=ns,
        cut_mono_ns=ns,
        final_acquisition_seq=n,
        final_observed_mono_ns=ns,
        **{
            k: sampling.count(n)
            for k in ("last_reserved_seq", "acquired", "appended", "acknowledged", "witnessed")
        },
        acquisition_head_sha256=head,
        association_head_sha256=assoc,
        failure=None,
        health_gap_count=0,
        maximum_health_age_ns=0,
        result="COMPLETE",
    )
    return zlib.compress(b"".join(events), 1)


def resource_trace(x: Any) -> None:
    from test_s12_ra_g1_core import observation, original_observation
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_monitor as m

    identity = x.selected["resource_selection_sha256"]
    selected = get(x.root / "prepared/binding/resource_evidence" / (identity + ".record"))
    col = get(x.root / "collector")
    binding = digest(col)
    work = x.root / "work"
    ranges = [(6, 10 * S, 30 * S), (7, 30 * S, 60 * S), (8, 60 * S, 95 * S)]
    for i in range(4):
        phase = get(work / (str(i) + ".raw"))
        ranges.append((i + 1, phase["start"], phase["reopened"]))
    ranges.append((5, ranges[-1][-1], 510 * S))
    out = []
    for phase, start, end in ranges:
        role = {6: "collector", 7: "binder", 8: "binder"}.get(phase, "worker")
        pid = col["roster"][role]
        head = digest([identity, binding, phase])
        for seq, at in enumerate([*range(start, end, S // 2), end], 1):
            row = observation(
                selected,
                seq=seq,
                enter=at,
                kind="START" if seq == 1 else "FINAL" if at == end else "PERIODIC",
                previous=head,
            )
            row.update(phase_id=phase, binding_sha256=binding)
            raw = original_observation(row)
            raw.update(self_pid=pid, registered_process_start_ticks=[[pid, 1]])
            for original in raw["kernel_records"]:
                original["pid"] = pid
                original["identity"][3:] = [501, 501]
                original["text"] = (
                    original["text"]
                    .replace("123", str(pid))
                    .replace("42", "501")
                    .replace("/selected", "/INVENTED")
                )
            raw["read_bytes"] = sum(len(r["text"]) for r in raw["kernel_records"])
            row["visible_identity_inventory_sha256"] = digest(raw)
            codec = m.pack_observation(row)
            head = sha(codec)
            out.append(CAN([codec.hex(), raw]))
    put(work / "resource.bin", zlib.compress(b"".join(out), 1))


def worker(x: Any, gap: Any, data: Any) -> None:
    out = x.root / "work"
    out.mkdir(mode=0o700)
    native = get(x.root / "collector")["times"]["start"]
    bodies, control = ev.payloads(data)
    for i, (item, phase) in enumerate(
        zip(data["configuration"]["campaigns"], data["phases"], strict=True)
    ):
        start = (102, 263, 383, 407)[i] * S
        first = start + phase["hold_regular_acks"] * 50_000_000 + S
        attempts = []
        for j, work in enumerate(item["work"][: 2 if i == 3 else None]):
            at = first + j * S
            # Ask the controller to check the fictional scope before every attempt.
            sys.stdout.buffer.write(CAN([edge + at - native["ns"] for edge in native["utc"]]))
            sys.stdout.buffer.flush()
            assert sys.stdin.buffer.read(1) == b"Y"
            raw = (
                b"{broken"
                if i == 3
                else (control if i == 2 else bodies[work["fixture_id"], work["result_limit"]])
            )
            result = ev.check_response(work, item["plan"], raw, (bodies, control), i == 3)
            attempts.append(
                dict(
                    work=digest(work),
                    attempt=1,
                    raw=raw.decode(),
                    start=at,
                    done=at + (2 * S if i == 3 else 10**6),
                    admission=at,
                    emit=at,
                    result=result,
                )
            )
        last = attempts[-1]["done"] + S
        put(out / (str(i) + ".ap"), ap_stream(item, phase, start, last, gap and i == 0))
        record(
            out / (str(i) + ".raw"),
            dict(
                label=item["label"],
                attempts=attempts,
                start=start,
                released=last + S,
                reopened=last + 2 * S,
            ),
        )
    record(
        out / "monitor",
        [
            [("START" if i == 20 else "FINAL" if i == 1040 else "REGULAR"), i * S // 2, JOB]
            for i in range(20, 1041)
        ],
    )
    resource_trace(x)
    result = ev.inspect(x.root, publishing=True)
    record(out / "release", result)


def child(x: Any, role: str, expected: int=0) -> None:
    import time
    import select

    args = [sys.executable, "-IB", str(Path(__file__).resolve()), str(x.root), role]
    packet = None
    if role in ("worker", "gap"):
        order, raw = rules.dispatch_input(x)
        args.extend([digest(order), str(len(raw))])
        packet = CAN(order) + raw
    start = time.monotonic_ns()
    with subprocess.Popen(
        args,
        stdin=subprocess.PIPE if packet else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as proc:
        if packet:
            transcript = bytearray()
            try:
                assert proc.stdin is not None
                proc.stdin.write(packet)
                proc.stdin.flush()
                for _ in range(106):
                    left = 120 - (time.monotonic_ns() - start) / S
                    assert left > 0 and select.select([proc.stdout], [], [], left)[0]
                    assert proc.stdout is not None
                    request = proc.stdout.readline(128)
                    assert proc.stderr is not None
                    assert request, proc.stderr.read()[-1500:]
                    instant = b.parse(request)
                    x.active(instant, 2840)
                    transcript.extend(request)
                    assert proc.stdin is not None
                    proc.stdin.write(b"Y")
                    proc.stdin.flush()
                tail, stderr = proc.communicate(timeout=120 - (time.monotonic_ns() - start) / S)
                stdout = bytes(transcript) + tail
            except BaseException:
                proc.kill()
                raise
        else:
            stdout, stderr = proc.communicate(timeout=120)
    stop = time.monotonic_ns()
    put(x.root.parent / (role + ".out"), stdout)
    put(x.root.parent / (role + ".err"), stderr)
    record(
        x.root.parent / (role + ".wait"),
        dict(pid=proc.pid, exit=proc.returncode, entered=start, joined=stop),
    )
    assert proc.returncode == expected, stderr.decode()[-1500:]
    if packet:
        x.spend("workload", get(x.root / "work/release"))


def disconnected(x: Any, gap: Any) -> dict[str, Any]:
    child(x, "submit")
    assert x.receipt()[0] == JOB
    child(x, "binder")
    assert (
        get(x.root.parent / "submit.wait")["joined"] < get(x.root.parent / "binder.wait")["entered"]
    )
    allocation.supervise_batch(x)
    role = "gap" if gap else "worker"
    child(x, role)
    x.spend("joins", x.joins(role))
    result = get(x.root / "work/release")
    closure = dict(
        handoff=digest(get(x.root / "handoff")),
        workload=digest(result),
        worker_exit=0,
        closed=point(610),
    )
    record(x.root / "closure", closure)
    x.spend("closure", closure)
    return dict(
        kind="FICTIONAL_OWNER_RETURN", job=JOB, closure=digest(closure), package=x.review.package
    )


def fictional_controller(x: Any, plan: dict[str, Any]) -> None:
    base = x.root.parent
    # Fictional custodian inputs only. No real grant or native issuer format.
    scope = dict(
        scope=b.VERSION,
        plan=digest(plan),
        nonce=plan["nonce"],
        validity=x.p["window"],
        jobs=1,
        transactions=1,
        observations=16,
        units_per_read=4,
        spacing=120,
        principal="TEST_EXPORT_CONTROLLER",
        continuous=True,
        service=False,
        protected=False,
    )
    x.spend("post_scope", scope)
    post.vacant(x, plan)
    native = dict(
        scope=b.VERSION,
        observed=point(9006),
        plan=sha(read(base / "plan")),
        source=x.selected["source_sha"],
        inventory=x.p["compatibility"]["inventory"],
        root=x.review.root,
        private_plan=str(base / "plan"),
        export=str(base / "export"),
        logs=plan["export_logs"],
        previous_members=[],
        issuer="TEST_PREFLIGHT",
    )
    x.spend("preflight", native)
    x.spend(
        "activation",
        dict(
            scope=b.VERSION,
            principal="TEST_NONAUTHOR",
            reviewed=point(9007),
            request=digest([plan, scope, native, x.review.package]),
            no_live_authority=True,
        ),
    )


def ready_for_export(x: Any) -> Any:
    trigger = disconnected(x, False)
    x.capture(
        trigger, point(9000), lambda: (query_frame(NONCE, JOB, 9001), point(9002), point(9003))
    )
    plan = post.construct(x, point(9005))
    record(x.root.parent / "plan", plan)
    with pytest.raises(FileNotFoundError):
        post.authorization(x, plan, point(9010))
    fictional_controller(x, plan)
    return plan


@pytest.mark.parametrize("cut", ["post_response", "read0"])
def test_observation_needs_current_scope(prepared: Any, monkeypatch: pytest.MonkeyPatch, cut: str) -> None:
    x = prepared
    plan = ready_for_export(x)
    spent = x.spent

    def unavailable(key: str) -> Any:
        if key == "post_scope" and (x.ledger / cut).exists():
            raise FileNotFoundError("test controller permission absent")
        return spent(key)

    monkeypatch.setattr(x, "spent", unavailable)
    with pytest.raises(FileNotFoundError, match="controller permission"):
        post.transaction(
            x,
            plan,
            point(9010),
            point(9020),
            lambda: (
                original_client(submit_frame(plan["nonce"], x.window.end, EXPORT, 2820)),
                point(9021),
            ),
            [(point(9030), lambda: pytest.fail("unpermitted observation"))],
        )
    assert (x.ledger / "read0").exists() is (cut == "read0")
    assert not (x.ledger / "post_closed").exists() and not (x.ledger / "observed0").exists()
    with pytest.raises(FileExistsError):
        export(x)


def test_interrupted_export(prepared: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    x = prepared
    plan = ready_for_export(x)
    real = x.spent
    for role, field, value in (
        ("post_scope", "jobs", 2),
        ("post_scope", "observations", 17),
        ("preflight", "source", "f" * 40),
        ("preflight", "observed", point(9011)),
        ("activation", "principal", "TEST_BINDER"),
        ("activation", "request", "f" * 64),
    ):
        with monkeypatch.context() as m:
            m.setattr(
                x,
                "spent",
                lambda key: dict(real(key), **{field: value}) if key == role else real(key),
            )
            with pytest.raises(ValueError):
                post.authorization(x, plan, point(9010))
    child(x, "lost", 51)
    assert x.spent("read1")["units"] == 4
    with pytest.raises(FileExistsError):
        export(x)
    with pytest.raises(FileNotFoundError):
        post.verify_transaction(x, plan)
    assert not (x.ledger / "inspected").exists()


def main() -> None:
    checking_worker = False

    def deny(event: str, args: Any) -> None:
        if event.startswith("socket.") or event in ("os.system", "os.exec"):
            raise AssertionError("OFFLINE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = os.fsdecode(args[0]).lower()
            if checking_worker and ("/custodian/" in path or path.endswith(("/receipt", "/custodian"))):
                raise AssertionError("WORKER_READ_PRIVATE_RECORD")
            if sys.argv[2] == "damaged" and "/local/mirror/originals/allocation/" in path:
                os._exit(52)
            if any(
                k in path
                for k in (
                    "/.ssh/",
                    "/panfs/",
                    "/holdout/",
                    "/derived/controlled/",
                    "pelias_api_key",
                )
            ):
                raise AssertionError("OFFLINE")

    sys.addaudithook(deny)
    root = Path(sys.argv[1])
    role = sys.argv[2]
    if role in ("worker", "gap"):
        from types import SimpleNamespace

        checking_worker = True
        size = int(sys.argv[4])
        assert 0 < size <= 4 * M
        data = diagnostic.offline_worker_input(
            b.parse(sys.stdin.buffer.readline(2048)),
            sys.stdin.buffer.read(size),
            job=JOB,
            order_sha256=sys.argv[3],
        )
        worker(SimpleNamespace(root=root, selected=get(root / "selection")), role == "gap", data)
        return
    x = b.Batch(root, root.parent / "custodian", b.Review(**get(root.parent / "review")))
    if role == "submit":
        submit(x)
    elif role == "binder":
        collector(x)
        allocation.bind_batch(x)
    elif role in ("post", "lost"):
        export(x, role == "lost")
    elif role in ("independent", "damaged"):
        inspect(x)
    else:
        raise ValueError(role)


def export(x: Any, lost: bool=False) -> None:
    base = x.root.parent
    plan = get(base / "plan")

    def submit_export() -> tuple[dict[str, Any], list[int]]:
        return original_client(submit_frame(plan["nonce"], x.window.end, EXPORT, 2820)), point(9021)

    def run_export() -> tuple[dict[str, Any], list[int]]:
        if lost:
            os._exit(51)
        cli = ROOT / "scripts/stage12_ra_g1_direct_recovery.py"
        proc = subprocess.run(
            [
                sys.executable,
                "-B",
                str(cli),
                "export",
                "--plan",
                str(base / "plan"),
                "--plan-sha256",
                digest(plan),
                "--output",
                str(base / "export"),
                "--window-end-epoch-ns",
                str(x.window.end),
                "--export-end-epoch-ns",
                str(T + 9800 * S),
                "--offline-invented",
                "--test-root",
                str(base),
            ],
            capture_output=True,
            timeout=60,
            env=dict(PATH="/usr/bin:/bin", PYTHONPATH=str(ROOT / "src")),
        )
        put(base / "export.stdout", proc.stdout)
        put(base / "export.stderr", proc.stderr)
        assert proc.returncode == 0, proc.stderr
        post.bind_export(x, plan, EXPORT, point(9052), point(9158))
        return query_frame(plan["nonce"], EXPORT, 9201, 9050, 9160), point(9202)

    post.transaction(
        x,
        plan,
        point(9010),
        point(9020),
        submit_export,
        [
            (point(9030), lambda: (query_frame(plan["nonce"], EXPORT, 9031, steps=0), point(9032))),
            (point(9200), run_export),
        ],
    )


def inspect(x: Any) -> None:
    base = x.root.parent
    summary, manifest = post.independent(
        x, get(base / "plan"), get(base / "proof"), point(9300), point(9390)
    )
    record(base / "inspected", summary)
    put(base / "manifest", manifest)


def readers(x: Any, summary: Any, manifest: Any) -> None:
    import stage12_prepare_ra_g1_public as preparer
    import stage12_ra_g1_public_workflow as workflow
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_public as runtime
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_assurance as authority

    assert x.spent("inspected") == digest(summary)
    assert sha(manifest) == summary["manifest"]
    report = CAN(summary)
    result = summary["content"]
    assert result["selection"] == sha(read(x.root / "selection"))
    assert result["input"] == sha(read(x.root / "prepared/input.json"))
    assert result["source"] == x.selected["source_sha"]
    # A fictional wire example only. Never persisted as an approval or launch input.
    outcome = dict(
        schema_version=authority.REP_COVERAGE_OUTCOME,
        scope=allocation.SCOPE,
        source_git_sha=result["source"],
        selection_sha256=result["selection"],
        input_sha256=result["input"],
        artifact_manifest_sha256=sha(manifest),
        independent_report_sha256=sha(report),
        disposition="PASS_COMPLETE_REPRESENTATIVE_WORKLOAD",
        expected_attempts=106,
        maximum_attempts=107,
        scenarios_completed=len(result["phases"]),
        actual_reopening=True,
        workload_evidence_complete=True,
        ap_coverage_status=result["ap"],
        administrative_monitor_coverage="COMPLETE_SELECTED_SCOPE",
        sampling_policy_version=ap.POLICY_VERSION,
        sampling_policy_sha256=ap.POLICY_SHA,
        authority_attribution="INDEPENDENT_AGENT_OUTCOME_NOT_HUMAN_OR_OPERATOR",
    )
    for field in ("input_sha256", "selection_sha256"):
        with pytest.raises(ValueError, match="INDEPENDENT_BINDING"):
            post.verify_outcome(
                x, dict(outcome, **{field: "b" * 64}), report, manifest, point(9392)
            )
    with pytest.raises(ValueError, match="EXPIRY"):
        post.verify_outcome(x, outcome, report, manifest, point(20000))
    # Faults hide single inventory entries in memory, leaving the originals intact.
    from unittest.mock import patch

    original = os.listdir
    for name in ("binder", "terminal", "observed0", "inspect", "transferred", "delivered", "scope"):
        with patch.object(
            os, "listdir", lambda path: [k for k in original(path) if path != x.ledger or k != name]
        ):
            with pytest.raises(ValueError, match="CUSTODY"):
                post.verify_outcome(x, outcome, report, manifest, point(9392))
    post.verify_outcome(x, outcome, report, manifest, point(9392))
    assert x.spent("outcome_hash")["hash"] == digest(outcome)
    base = x.root.parent / "consumer"
    base.mkdir(mode=0o700)
    folder = base / "resource_evidence"
    folder.mkdir(mode=0o700)
    records = {}
    for role, ext, raw in [
        ("outcome", ".record", CAN(outcome)),
        ("report", ".md", report),
        ("manifest", ".manifest", manifest),
    ]:
        records["representative_" + role] = sha(raw)
        put(folder / (sha(raw) + ext), raw)
    selection = dict(source_sha=result["source"], records=records, paths=dict(records=str(folder)))
    assert workflow.verify_launch_gate(selection, read) == (outcome, report, manifest)

    class ReadOnly(runtime.Authority):
        service_authority = False
        test_only = True

        def __init__(self) -> None:
            self.git_sha = result["source"]
            self.config = dict(representative_validation_sha256=digest(outcome))
            self.review = dict(resource_evidence=dict(representative_outcomes=[digest(outcome)]))
            self.bundle = base
            self.used = 0

        def _deadline_check(self) -> None:
            assert self.used <= 9 * M

        def charge_original(self, calls: Any, size: int) -> None:
            self.used += size
            self._deadline_check()

    assert ReadOnly().verify_representative_release() == outcome
    from safe_geocoding_pipeline.preprocessing.stages.s12_retrieval_contract import Stage12Error

    oversized = b"x" * (4 * M + 1)
    for rep, inv in ((b"", manifest), (report, b""), (oversized, manifest), (report, oversized)):
        with pytest.raises(Stage12Error):
            preparer.verify_representative(
                dict(
                    outcome, independent_report_sha256=sha(rep), artifact_manifest_sha256=sha(inv)
                ),
                rep,
                inv,
                result["source"],
            )
    with pytest.raises(Stage12Error):
        preparer.verify_representative(outcome, report, manifest, "f" * 40)
    print(
        "OFFLINE_READERS",
        result["ap"],
        "attempts",
        result["attempts"],
        "report",
        len(report),
        "manifest",
        len(manifest),
        "reads",
        summary["review_reads"],
        "bytes",
        summary["review_bytes"],
    )


@pytest.mark.parametrize("gap", [False, True, "interrupt"])
def test_chain(prepared: Any, gap: bool | str, monkeypatch: pytest.MonkeyPatch) -> None:
    from test_stage12_direct_recovery import endpoints

    x = prepared
    base = x.root.parent
    trigger = disconnected(x, gap)
    x.capture(
        trigger, point(9000), lambda: (query_frame(NONCE, JOB, 9001), point(9002), point(9003))
    )
    plan = post.construct(x, point(9005))
    record(base / "plan", plan)
    fictional_controller(x, plan)
    child(x, "post")
    step = dict(start_epoch_ns=T + 9050 * S, end_epoch_ns=T + 9160 * S)
    with pytest.raises(ValueError, match="EXPORT_JOB"):
        post.export_original(x, plan, EXPORT + 1, step)
    with pytest.raises(ValueError, match="EXPORT_ORDER"):
        post.export_original(x, plan, EXPORT, dict(step, end_epoch_ns=T + 9060 * S))
    monkeypatch.setenv("SAFE_STAGE12_INVENTED_TRANSPORT", "1")
    proof = post.transfer(x, plan, point(9210), point(9250), endpoints(base))
    record(base / "proof", proof)
    if gap == "interrupt":
        child(x, "damaged", 52)
        assert (x.ledger / "inspect").exists()
        assert not any((x.ledger / key).exists() for key in ("inspected", "outcome_hash"))
        return
    child(x, "independent")
    summary = get(base / "inspected")
    assert summary["evidence_scope"] == "SYNTHETIC_DIAGNOSTIC_ONLY"
    assert summary["unanchored_logs"] == "INTEGRITY_FROM_FIRST_CAPTURE"
    assert summary["receipt"] == sha(read(x.root / "receipt"))
    assert summary["content"]["attempts"] == 106
    assert 0 < summary["review_reads"] <= 131072
    assert 0 < summary["review_bytes"] <= 4 * 2**30
    assert summary["content"]["ap"] == ("INCOMPLETE" if gap else "COMPLETE")
    readers(x, summary, read(base / "manifest"))
    with pytest.raises(FileExistsError):
        post.independent(x, plan, proof, point(9300), point(9390))


@pytest.mark.parametrize("seconds", [11220, 2840, 2820, 1020, 120])
def test_exclusive_reserves(seconds: int) -> None:
    win = b.Window(0, 20000 * S, 73)
    edge = win.end - seconds * S - win.overhead
    win.check([edge - 100, edge - 1], seconds)
    for high in (edge, edge + 1):
        with pytest.raises(ValueError):
            win.check([edge - 100, high], seconds)
    with pytest.raises(ValueError):
        b.Window(10, 100, 0).check([9, 11])


@pytest.mark.parametrize("late", [0, 1])
def test_queue_and_watch(late: int) -> None:
    x = type(
        "Clock",
        (),
        dict(
            window=b.Window(T, T + 20000 * S, S),
            p=dict(boot=BOOT),
            active=lambda self, at, reserve: self.window.check(at, reserve),
        ),
    )()
    t = timetable()
    for name, n in (("handoff", 240), ("worker", 250)):
        t[name] = dict(boot=BOOT, utc=point(n), ns=(n - 90) * S, uptime=(n - 90) * 100)
    base = t["closed"]["utc"][1] - 8400 * S
    b.native(x, t, base + 1)
    with pytest.raises(ValueError):
        b.native(x, t, base - late)
    post.watch([T, T], [T + 1785 * S - 1] * 2)
    with pytest.raises(ValueError):
        post.watch([T, T], [T + 1785 * S + late] * 2)
    post.watch([T, T], [T + 120 * S + 1] * 2, [T, T + 1])
    with pytest.raises(ValueError):
        post.watch([T, T], [T + 120 * S - late] * 2, [T, T + 1])


@pytest.mark.parametrize(
    "key,offset",
    [
        ("checked_from", 3),
        ("factual_publish", 156),
        ("factual_done", 48),
        ("exact_publish", 166),
        ("exact_done", 53),
        ("closed", 708),
    ],
)
def test_nested_veto(prepared: Any, key: str, offset: int) -> None:
    t = timetable()
    t[key] = {"utc": point(offset + 90), "ns": offset * S, "uptime": offset * 100, "boot": BOOT}
    with pytest.raises(ValueError):
        b.native(prepared, t, T)


@pytest.mark.parametrize(
    "kind",
    [
        "missing",
        "lost",
        "partial",
        "early",
        "expired",
        "revoke",
        "identity",
        "modified",
        "wrong_step",
        "kernel",
        "boot",
        "unlisted",
        "wait",
        "stale",
        "wrong_job",
        "reserve",
    ],
)
def test_before_work(prepared: Any, kind: str) -> None:
    x = prepared
    if kind == "missing":
        with pytest.raises(FileNotFoundError):
            x.receipt()
    elif kind == "lost":
        with pytest.raises(ConnectionError):
            x.submit(point(1), point(2), lambda: (_ for _ in ()).throw(ConnectionError()))
        with pytest.raises(FileExistsError):
            submit(x)
    elif kind == "early":
        with pytest.raises(FileNotFoundError):
            allocation.bind_batch(x)
        submit(x)
        with pytest.raises(FileExistsError):
            allocation.bind_batch(x)
    elif kind == "partial":
        with pytest.raises(ValueError):
            x.submit(
                point(1),
                point(2),
                lambda: (
                    dict(submit_frame(NONCE, x.window.end, JOB, 11220), stderr_eof=False),
                    point(3),
                ),
            )
    elif kind == "expired":
        with pytest.raises(ValueError):
            x.submit(point(19999), point(20000), lambda: pytest.fail("called"))
    else:
        submit(x)
        collector(x)
        if kind == "identity":
            (x.ledger / "scope").unlink()
        if kind == "revoke":
            put(x.ledger / "revoked", b"")
        if kind == "modified":
            (x.root / "receipt").write_bytes(CAN(dict(get(x.root / "receipt"), job=EXPORT)))
        obj = get(x.root / "collector")
        if kind == "wrong_step":
            obj["step"] = "extern"
        if kind == "kernel":
            obj["kernel2"]["memory"] = 2
        if kind == "boot":
            obj["times"]["handoff"]["boot"] = "2" * 32
        if kind == "unlisted":
            obj["unreviewed"] = True
        if kind == "wait":
            obj["wait"]["wait_status"] = 1
        if kind == "stale":
            obj["start_ack"][0] = 99 * S
        if kind == "wrong_job":
            obj["job"] = EXPORT
        if kind == "reserve":
            obj["times"]["start"]["utc"][0] += 12000 * S
        (x.root / "collector").write_bytes(CAN(obj))
        with pytest.raises((ValueError, RuntimeError, FileNotFoundError)):
            allocation.bind_batch(x)
    assert not (x.root / "factual").exists()
    assert not (x.root / "work").exists()
    assert not (x.ledger / "worker").exists()


@pytest.mark.parametrize(
    "path", ["factual", "exact", "prepared/input.json", "prepared/binding/owner.record", "handoff"]
)
def test_substitution(prepared: Any, path: str) -> None:
    x = prepared
    submit(x)
    collector(x)
    allocation.bind_batch(x)
    allocation.supervise_batch(x)
    victim = x.root / path
    assert victim.is_file()
    victim.write_bytes(CAN(dict(get(victim), authority="LIVE_REVIEW_PASS")))
    with pytest.raises((ValueError, RuntimeError)):
        diagnostic.enter_batch_worker(x)
    assert not (x.ledger / "worker").exists()


def test_no_legacy_or_forged_review(prepared: Any) -> None:
    x = prepared
    with pytest.raises((ValueError, RuntimeError)):
        allocation.validate_selection(x.selected)
    for field in ("custodian", "package", "principal", "rules"):
        with pytest.raises((ValueError, RuntimeError)):
            b.Batch(x.root, x.ledger, b.Review(**dict(asdict(x.review), **{field: "other"})))
    with pytest.raises(RuntimeError):
        launch.validate_batch_package(dict(x.p, version="B06"), x.selected, x.review)
    with pytest.raises(ValueError):
        launch.validate_batch_package(
            dict(x.p, constraints=dict(x.p["constraints"], separate_principals=True)),
            x.selected,
            x.review,
        )


@pytest.mark.parametrize("steps", [0, 1, 2])
def test_missing_steps(steps: int) -> None:
    assert not b.accounting(
        query_frame(NONCE, JOB, 1000, steps=steps), JOB, 501, NONCE, T, point(1000), 8400
    )


@pytest.mark.parametrize("mutation", ["CANCELLED", "TIMEOUT", "FAILED", "nonzero", "unknown"])
def test_failed_accounting(mutation: str) -> None:
    q = query_frame(NONCE, JOB, 1000)
    if mutation == "nonzero":
        q["stdout"] = q["stdout"].replace("|0:0|", "|1:0|")
    elif mutation == "unknown":
        q["stdout"] = q["stdout"].replace(".extern", ".other")
    else:
        q["stdout"] = q["stdout"].replace("|COMPLETED|", "|" + mutation + "|")
    with pytest.raises((ValueError, stage12_ra_g1_nonwaiting_submit.Stop)):
        b.accounting(q, JOB, 501, NONCE, T, point(1000), 8400)


def test_one_capture_after_partial(prepared: Any) -> None:
    x = prepared
    trigger = disconnected(x, True)
    from unittest.mock import patch

    with patch.object(x, "joins", return_value={}):
        with pytest.raises(ValueError, match="JOINS"):
            x.capture(trigger, point(9000), lambda: pytest.fail("missing native wait"))
    assert not (x.ledger / "capture").exists()
    with pytest.raises(ValueError):
        x.capture(dict(trigger, job=EXPORT), point(9000), lambda: pytest.fail("wrong job"))
    with pytest.raises(ValueError):
        x.capture(
            trigger,
            point(9000),
            lambda: (query_frame(NONCE, JOB, 9001, steps=2), point(9002), point(9003)),
        )
    with pytest.raises(FileExistsError):
        x.capture(trigger, point(9000), lambda: pytest.fail("duplicate"))
    assert x.spent("capture")["units"] == 4 and not (x.ledger / "terminal").exists()


def test_monitor_negative_and_unknown() -> None:
    rows = [["START", 0, JOB], ["FINAL", S, JOB]]
    ev.monitor(rows, 0, S, JOB)
    for bad in (rows[:1], [rows[0], ["FINAL", S + 1, JOB]], [rows[0], ["REGULAR", S, JOB]]):
        with pytest.raises(ValueError):
            ev.monitor(bad, 0, S, JOB)
    with pytest.raises(ValueError):
        ev.check_response({}, {}, b"{}", None, True)
    with pytest.raises(ValueError):
        b.ordered([1, 4], [3, 6])


@pytest.mark.parametrize("kind", ["uid", "cgroup", "origin", "pid"])
def test_monitor_identity(kind: str) -> None:
    from test_s12_ra_g1_core import original_observation

    raw = original_observation(dict(enter_mono_ns=S, counters={}))
    ctx = dict(worker_uid=42, visible_cgroup_path="/sys/fs/cgroup/selected")
    ev.process_scope(raw, ctx, 123)
    if kind == "uid":
        raw["kernel_records"][1]["text"] = raw["kernel_records"][1]["text"].replace("42", "77")
    elif kind == "cgroup":
        raw["kernel_records"][0]["text"] = "0::/outsider\n"
    elif kind == "origin":
        raw["origin"] = "LIVE_KERNEL_OBSERVATION"
    else:
        raw["kernel_records"][1]["pid"] = 77
    with pytest.raises(ValueError, match="PROCESS"):
        ev.process_scope(raw, ctx, 123)


def test_concurrent_and_early_admissions() -> None:
    rows = [dict(start=i * S, done=i * S + 10, emit=i * S, admission=0) for i in range(4)]
    with pytest.raises(ValueError, match="ADMISSION"):
        ev.admission(rows, 0)
    with pytest.raises(ValueError, match="ADMISSION"):
        ev.admission(rows[:1], 1)


def test_batch_step_enclosure() -> None:
    original = query_frame(NONCE, JOB, 1000)
    lines = original["stdout"].splitlines()
    fields = lines[2].split("|")
    fields[4] = fields[3]
    lines[2] = "|".join(fields)
    original["stdout"] = "\n".join(lines) + "\n"
    step = b.accounting(original, JOB, 501, NONCE, T, point(1000), 8400)
    with pytest.raises(ValueError, match="ACCOUNTING_ORDER"):
        b.contained(step, point(100), point(610))


@pytest.mark.parametrize("kind", ["context", "capacity", "kernel"])
def test_collector_clock(prepared: Any, kind: str) -> None:
    x = prepared
    submit(x)
    obj = get(x.root.parent / "kernel")
    bt = obj["bootstrap"]
    if kind == "context":
        obj["context"]["created_mono_ns"] = 800 * S
        bt["resource_execution"]["supervisor_context_sha256"] = digest(obj["context"])
    elif kind == "capacity":
        bt["capacity"]["favail"]["acquired_mono_ns"] -= 1
    else:
        bt["facts"]["memory_high_bytes"]["acquired_mono_ns"] = 1
    bt.pop("manifest_sha256")
    bt["manifest_sha256"] = digest(bt)
    record(x.root / "collector", dict(obj, receipt=digest(get(x.root / "receipt"))))
    with pytest.raises(ValueError, match="WAIT|CAPACITY_TIME|KERNEL_TIME"):
        allocation.bind_batch(x)
    assert not (x.root / "factual").exists()


@pytest.mark.parametrize("late", [False, True])
def test_precharge_originals(prepared: Any, late: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    x = prepared

    def change() -> None:
        (x.root / "package").write_bytes(b"{}")

    if late:
        spend = x.spend

        def charged(*args: Any) -> None:
            spend(*args)
            change()

        monkeypatch.setattr(x, "spend", charged)
    else:
        change()
    with pytest.raises(ValueError, match="PACKAGE"):
        x.submit(point(1), point(2), lambda: pytest.fail("stale package submitted"))
    assert (x.ledger / "submit").exists() is late
    assert not (x.root / "receipt").exists()


def test_impossible_offset() -> None:
    t = timetable()
    for i, stamp in enumerate(list(t.values())[1:]):
        stamp["utc"] = [stamp["utc"][i % 2]] * 2
    with pytest.raises(ValueError, match="MAPPING"):
        b.native(object.__new__(b.Batch), t, T)


if __name__ == "__main__":
    main()
