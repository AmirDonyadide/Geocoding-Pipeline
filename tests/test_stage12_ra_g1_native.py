"""Offline boundary probes. No site impersonation, submission, work or issuer."""

from __future__ import annotations
from typing import Any, cast
import hashlib
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import stage12_ra_g1_direct_recovery
import stage12_ra_g1_native as n
import stage12_ra_g1_native_post as post
import stage12_ra_g1_diagnostic as diagnostic
import stage12_ra_g1_environment_launch as launch
import stage12_ra_g1_terminal_collect
import stage12_ra_g1_terminal_parent
from stage12_ra_g1_native import M as M, S as S, digest
import stage12_ra_g1_allocation as allocation
from test_stage12_rep_coverage_producer import matched as matched, production as production, private_source as private_source, offline as offline  # noqa:F401
from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_public as app
from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_accounting as accounting
from safe_geocoding_pipeline.preprocessing.stages import s12_public_runtime as runtime
from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_rep_coverage_contract as coverage

ROOT = Path(__file__).resolve().parents[1]

JOB = 70000000000071
UID = 60099
NONCE = "a" * 32
VALID = (S, 20000 * S, 10)
SOURCE = "e" * 40


def test_native_liability(matched: Any) -> None:  # noqa:F811
    data = allocation.parse(matched.originals["input"])
    selected = allocation.parse(matched.originals["resource_selection"])
    original = matched.originals["resource_selection"]
    assert n.resource_original(matched.allocation, original) == selected
    for changes in (dict(source_sha="1" * 40), dict(rep_admin_budget_adoption_sha256="1" * 64)):
        with pytest.raises(RuntimeError, match="NATIVE_RESOURCE"):
            n.resource_original(dict(matched.allocation, **changes), original)
    limits = selected["limits"]
    cost = n.liabilities()
    assert [r["creations"] for r in limits["stages"]] == cost["stage_caps"]
    assert sum(cost["stage_caps"]) == limits["creations"] == 204860
    assert sum(r["logical_write_bytes"] for r in limits["stages"][:4]) == cost["campaign_bytes"]
    assert limits["logical_write_bytes"] == 72 * 2**30
    assert limits["telemetry_creations"] == 1501 and limits["telemetry_bytes"] == 98304000
    assert limits["monitor_creations"] == 32736 and limits["monitor_rows"] == 16342
    assert limits["application_counters"]["EVENT_FILE"] == 57237
    assert (cost["worksheet"], cost["planned"], cost["margin"]) == (204196, 205018, -158)
    assert cost["prompt10"] == 74132881408 and cost["b_components"] == 73881223168
    assert cost["non_b_unpartitioned"] == 136 and cost["non_b_unpartitioned_bytes"] == 16 * M
    assert cost["charges"]["helper"] == data["limits"]["native_helper_creation_reserve"]
    assert cost["charges"]["closure"] == limits["closure_reserve_creations"]
    assert cost["b_with_preparation"] < limits["logical_write_bytes"]
    # Independent aggregation experiment on the actual old counter. No workload.
    observer = app.ApplicationControls(selected, check=lambda: None)
    observer.reserve_components(
        limits["telemetry_bytes"] + data["limits"]["native_helper_bytes_reserve"],
        limits["telemetry_creations"] + data["limits"]["native_helper_creation_reserve"],
    )
    other = sum(
        v
        for k, v in cost["charges"].items()
        if k not in ("helper", "telemetry", "preparation_logs")
    )
    observer.reserve_components(0, other)
    assert observer.snapshot()["creations"] == 204860 - 1890
    observer.reserve_components(0, 1890)
    assert observer.snapshot()["creations"] == 204860
    with pytest.raises(Exception, match="RA_G1_COUNTER_LIMIT"):
        observer.reserve_components(0, 1)
    assert observer.snapshot()["creations"] == 204861
    print("CLOSED COUNTER EXPERIMENT", cost)


def test_separate_export_envelope() -> None:
    p = stage12_ra_g1_terminal_parent.PRACTICAL
    assert 3 * p["write_bytes"] == stage12_ra_g1_direct_recovery.POOL_BYTES == 24 * 2**30
    assert 3 * p["creations"] == 420000 and stage12_ra_g1_direct_recovery.POOL_CREATIONS == 450000
    assert p["seconds"] == 900 and p["members"] == 131072
    assert 0 < 4 * M < p["manifest_bytes"]


def selected(root: Path) -> dict[str, Any]:
    from test_stage12_rep_coverage_producer import coverage_adoption

    policy = coverage_adoption()
    terms = dict(
        schema_version=n.NATIVE,
        state="UNISSUED",
        memo_sha256="84d6d14fe1f0aa0911d9d5bc513b388d0bdc4a807d17c5910c0f5a93b6a44e82",
        sampling_policy_sha256=coverage.POLICY_SHA,
    )
    return dict(
        valid_from="1970-01-01T00:00:01.000000Z",
        valid_until="1970-01-01T05:33:20.000000Z",
        rep_coverage_policy_adoption=policy,
        rep_coverage_policy_adoption_sha256=digest(policy),
        rep_admin_budget_adoption_sha256=digest(terms),
        source_sha=SOURCE,
        scope=allocation.SCOPE,
        version=allocation.REP_COVERAGE_VERSION,
        intent_id="b" * 64,
        rep_admin_budget_adoption=terms,
        paths=dict(
            records=str(root),
            allocation_root=str(root / "allocation"),
            bootstrap=str(root / "bootstrap"),
        ),
    )


def stream(stdout: Any) -> dict[str, Any]:
    return dict(
        exit=0,
        joined=True,
        stdout_eof=True,
        stderr_eof=True,
        stderr="",
        truncated=False,
        cleanup_uncertain=False,
        stdout=stdout,
    )


def delivery(s: Any) -> dict[str, Any]:
    stop = VALID[1] - VALID[2] - 11220 * S
    intent = dict(
        nonce=NONCE,
        intent_id=s["intent_id"],
        source_sha=SOURCE,
        selection_sha256=digest(s),
        entered=[2 * S, 2 * S + 1],
        submitted=[3 * S, 3 * S + 1],
        gate_sha256="3" * 64,
        argv_sha256="9" * 64,
        submit_stop_ns=stop,
    )
    original = stream(f"S12SUB3|BEGIN|{NONCE}|{stop}|8400|5.1.8(1)-release\n{JOB}\n")
    op = dict(
        actual_exit=0,
        argv_sha256="9" * 64,
        joined=True,
        eof=["stderr", "stdout"],
        signals=[],
        within_deadline=True,
        cleanup_uncertain=False,
        first_safe_error=None,
        returned_bytes=len(original["stdout"]),
        entry_mono_ns=S,
        complete_mono_ns=2 * S,
        deadline_mono_ns=16 * S,
    )
    return dict(
        job=JOB,
        valid=VALID,
        intent=intent,
        stream=original,
        operation=op,
        finished=[4 * S, 4 * S + 1],
    )


@pytest.mark.parametrize(
    "damage", ["early", "swap", "hardlink", "mode", "missing_boot", "synthetic_facts"]
)
def test_private_receipt_at_real_collector_boundary(tmp_path: Path, damage: str) -> None:
    root = tmp_path.resolve()
    root.chmod(0o700)
    run = SimpleNamespace(s=selected(root), original=allocation.read, check=lambda: None)
    kwargs = delivery(run.s)
    raw = n.receipt_bytes(run.s, **kwargs)
    receipt = root / "B_SUBMISSION.record"
    if damage != "early":
        receipt.write_bytes(raw if damage != "swap" else raw + b" ")
        receipt.chmod(0o644 if damage == "mode" else 0o600)
        if damage == "hardlink":
            (root / "duplicate").hardlink_to(receipt)
    if damage == "synthetic_facts":
        boot = root / "bootstrap"
        boot.mkdir(mode=0o700)
        b = dict(
            job_id=str(JOB),
            scope=allocation.SCOPE,
            source_sha=SOURCE,
            facts=dict(origin="SYNTHETIC_TEST_ONLY"),
        )
        manifest = dict(
            schema_version="stage12_ra_g1_bootstrap_manifest_v1",
            source_sha=SOURCE,
            scope=allocation.SCOPE,
            bootstrap_sha256=digest(b),
            originals_status="ACTUAL_SCOPED_OBSERVATIONS_NOT_CONTAINMENT_PROOF",
        )
        for key, value in (("bootstrap", b), ("manifest", manifest)):
            path = boot / (key + ".record")
            path.write_bytes(n.can(value))
            path.chmod(0o600)
    with pytest.raises(
        (FileNotFoundError, RuntimeError),
        match=dict(
            early="B_SUBMISSION",
            swap="NATIVE_RECEIPT",
            mode="RA_G1_ORIGINAL_CHANGED",
            hardlink="RA_G1_ORIGINAL_CHANGED",
            missing_boot="bootstrap",
            synthetic_facts="NATIVE_COLLECTOR",
        )[damage],
    ):
        n.reopen_collector(
            run, resource_raw=b"", uid=UID, receipt_sha256=hashlib.sha256(raw).hexdigest(), **kwargs
        )
    assert not (root / "allocation").exists()


@pytest.mark.parametrize(
    "damage",
    [
        "selection",
        "exit",
        "stdout_eof",
        "stderr_eof",
        "stderr",
        "truncated",
        "joined",
        "job",
        "gate",
        "clock",
        "cutoff",
        "offline",
    ],
)
def test_submit_veto(tmp_path: Path, damage: str) -> None:
    s = selected(tmp_path)
    kw = delivery(s)
    if damage == "selection":
        s["paths"]["records"] += "/changed"
    elif damage == "job":
        kw["job"] += 1
    elif damage == "gate":
        kw["intent"]["gate_sha256"] = "0" * 64
    elif damage == "clock":
        kw["finished"] = [1, 0]
    elif damage == "cutoff":
        kw["finished"] = [17 * S] * 2
    elif damage == "offline":
        s["rep_admin_budget_adoption"]["schema_version"] = "stage12_b_disconnected_v1_OFFLINE_ONLY"
    else:
        kw["stream"][damage] = {"exit": 7, "truncated": True, "stderr": "!"}.get(damage, False)
    with pytest.raises(RuntimeError):
        n.receipt_bytes(s, **kw)


def test_no_fallback_or_grant(tmp_path: Path) -> None:
    s = selected(tmp_path)
    with pytest.raises(RuntimeError, match="CREATION_PLAN_UNPROVEN"):
        allocation.validate_selection(s)
    with pytest.raises(RuntimeError, match="CREATION_PLAN_UNPROVEN"):
        launch.validate_gate({}, s, {}, now_epoch_ns=1)
    for version in (None, "stage12_b_disconnected_v1_OFFLINE_ONLY", "unknown"):
        s["rep_admin_budget_adoption"] = {"schema_version": version}
        with pytest.raises(RuntimeError):
            allocation.validate_selection(s)
        with pytest.raises(RuntimeError):
            launch.validate_gate({}, s, {}, now_epoch_ns=1)


@pytest.mark.parametrize("edge", [11220, 2840, 2820, 1020, 120])
def test_reserves(edge: int) -> None:
    n.interval((1, 2), (1, edge * S + 13, 10), edge)
    with pytest.raises(RuntimeError):
        n.interval((1, 3), (1, edge * S + 13, 10), edge)
    with pytest.raises(RuntimeError):
        n.interval((0, 1), (1, edge * S + 13, 10), edge)


def test_handoff() -> None:
    n.admission([S, S + 1], [2 * S, 2 * S + 1], [8401 * S - 2, 8401 * S - 1], VALID, remaining=8160)
    with pytest.raises(RuntimeError):
        n.admission([S, S + 1], [2 * S, 2 * S + 1], [8401 * S - 1, 8401 * S], VALID, remaining=8160)


@pytest.mark.parametrize(
    "damage", ["none", "missing", "wrong", "failed", "late", "wrong_step", "partial"]
)
def test_original_accounting(damage: str) -> None:
    top = 1660000000
    body = f"S12TERM1|BEGIN|{NONCE}|{JOB}|{top + 300}.000000\n"
    for suffix in ("", ".batch", ".extern"):
        if suffix and damage == "missing":
            continue
        code = "1:0" if suffix and damage == "failed" else "0:0"
        body += f"{JOB}{suffix}|COMPLETED|{code}|2022-08-08T23:06:40|2022-08-08T23:10:00|{UID if not suffix else ''}|footprint|{'general1' if not suffix else ''}\n"

    def read() -> Any:
        return post.terminal_rows(
            stream(body[:-1] if damage == "partial" else body),
            job=JOB + (damage == "wrong"),
            nonce=NONCE,
            uid=UID,
            earliest=top * S,
            first=[(top + (0 if damage == "wrong_step" else 2)) * S] * 2,
            last=[(top + 100) * S] * 2,
            observed=[(top + 300) * S, (top + 300) * S + (998 if damage == "late" else 999)],
            scheduler_s=8400,
        )

    if damage == "none":
        assert len(read()) == 3
    else:
        with pytest.raises(RuntimeError):
            read()


def test_export_clock_no_new_origin() -> None:
    assert post.watch_offsets(20 * S) == [i * S for i in range(20, 1701, 120)]
    assert post.watch_offsets(105 * S)[-1] == 1665 * S
    post.observation_due(0, 1580 * S, 1700 * S, 1715 * S - 1, 14)
    for args in [
        (0, 1580 * S + 1, 1700 * S, 1701 * S, 14),
        (0, 1665 * S, 1785 * S, 1786 * S, 14),
        (0, None, 20 * S, 35 * S, 0),
        (0, 1680 * S, 1800 * S, 1800 * S, 15),
        (0, None, 20 * S, 21 * S, 1),
    ]:
        with pytest.raises(RuntimeError):
            post.observation_due(*args)


def test_exact_readback_and_historical_grammar(matched: Any) -> None:  # noqa:F811
    case = matched
    data = allocation.parse(case.originals["input"])
    obj = case.objects
    report = case.kwargs["implementation_report"]
    bundle = Path(case.allocation["paths"]["binding"])

    def write(name: str, raw: bytes) -> None:
        path = bundle / name
        if path.exists():
            assert allocation.read(path) == raw
        else:
            path.write_bytes(raw)
            path.chmod(0o600)

    for name, val in obj["role_records"].items():
        write(name + ".record", n.can(val))
    for name in ("diagnostic_selection", "diagnostic_resources"):
        write(name + ".record", n.can(obj[name]))
    for values in obj["resource_evidence"].values():
        for key, val in values.items():
            write("resource_evidence/" + key + ".record", n.can(val))
    write("integration_review.md", report)
    run = SimpleNamespace(s=case.allocation, original=allocation.read, check=lambda: None)
    n.reopen_materialization(run, data, obj, report)
    diagnostic.validate_grants(data, bundle)
    print(
        "SYNTHETIC BINDING",
        len(list(p for p in bundle.rglob("*") if p.is_file())) + 1,
        sum(p.stat().st_size for p in bundle.rglob("*") if p.is_file())
        + len(case.originals["input"]),
    )
    with pytest.raises(RuntimeError, match="SUBSTITUTION"):
        n.reopen_materialization(run, data, obj, report + b"!")
    write("surprise", b"x")
    with pytest.raises(RuntimeError, match="EXTRA"):
        n.reopen_materialization(run, data, obj, report)


def test_native_waits(tmp_path: Path) -> None:
    s = selected(tmp_path)
    ctx = dict(supervisor=dict(pid=1234))
    pids = [17701, 17702, 17703]
    waits = [
        dict(
            version="stage12_ra_g1_supervisor_wait_v1",
            source_sha=SOURCE,
            selection_sha256=digest(s),
            supervisor_pid=1234,
            pid=pid,
            acquired_mono_ns=(i + 1) * S,
            exit_code=0,
            wait_status=0,
        )
        for i, pid in enumerate(pids)
    ]
    terminal = dict(
        version="stage12_ra_g1_supervisor_terminal_intent_v1",
        B_service_authority=False,
        source_sha=SOURCE,
        selection_sha256=digest(s),
        exit_code=0,
        python_invocations=4,
        utility_invocations=10,
        status="COMPLETE_REPRESENTATIVE_NO_SERVICE",
        observed_mono_ns_lower=4 * S,
        deadline_mono_ns=8160 * S,
    )
    n.check_waits(s, ctx, waits, pids, terminal, origin_ns=0)
    for key, value in (
        ("pid", 17703),
        ("exit_code", False),
        ("wait_status", 256),
        ("acquired_mono_ns", 0),
    ):
        with pytest.raises(RuntimeError):
            n.check_waits(
                s,
                ctx,
                [waits[0], dict(waits[1], **{key: value}), waits[2]],
                pids,
                terminal,
                origin_ns=0,
            )
    with pytest.raises(RuntimeError):
        n.check_waits(s, ctx, waits[:2], pids, terminal, origin_ns=0)
    with pytest.raises(RuntimeError):
        n.check_waits(s, ctx, waits, pids, dict(terminal, status="INCOMPLETE"), origin_ns=0)
    with pytest.raises(RuntimeError):
        n.check_waits(s, ctx, waits, pids, terminal, origin_ns=1)
    with pytest.raises(RuntimeError):
        n.check_waits(s, ctx, waits, pids, dict(terminal, utility_invocations=256), origin_ns=0)
    with pytest.raises(RuntimeError):
        n.check_waits(
            s, ctx, [dict(row, pid=1234) for row in waits], [1234] * 3, terminal, origin_ns=0
        )


def source_rows(base: Any, names: Any) -> list[Any]:
    rows = []
    for name in sorted(names):
        raw = (base / name).read_bytes()
        rows.append(dict(path=name, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()))
    return rows


def post_inputs() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    # Path strings only. Never stat, read or write the represented site.
    direct = stage12_ra_g1_direct_recovery
    base = "/panfs/vdura1/footprint/donyadidegan/safe_geocoding_pipeline/derived/controlled/stage12/client_diagnostics/FICTION_ONLY"
    s = selected(Path(base) / "records")
    project = base.split("/derived/")[0]
    root = str(Path(base).parent / "ra_g1_FICTION_ONLY")
    s["paths"].update(
        source=project + "/integration_stage12/FICTION_ONLY",
        allocation_root=root,
        input=root + "/input.json",
        binding=root + "/binding",
        context=root + "/context.record",
        output=root + "/diagnostic",
        log=base + "/records/slurm.log",
        bootstrap=root + "/bootstrap",
    )
    inv = source_rows(ROOT, direct.DIRECT_CONSUMER_PATHS)
    s["source_files"] = inv
    original = dict(
        role="B",
        job_id=JOB,
        source_git_sha=SOURCE,
        identity_kind="ALLOCATION_SELECTION",
        identity_sha256=digest(s),
        terminal_sha256="7" * 64,
    )
    template = dict(
        version=stage12_ra_g1_terminal_collect.FIFO_VERSION,
        scope="NATIVE_TERMINAL_ORIGINALS",
        state="TEMPLATE",
        approval_sha256=None,
        source_uid=UID,
        source_gid=UID,
        job_id=JOB,
        source_git_sha=SOURCE,
        roots=[dict(label="allocation", path=root), dict(label="records", path=base + "/records")],
        external_files=[],
        required_logs=["records/slurm.log", "records/slurm.err"],
        inert_fifos=[],
        valid_until_epoch_ns=VALID[1],
        limits=stage12_ra_g1_terminal_parent.PRACTICAL.copy(),
    )
    plan = dict(
        version=direct.PLAN_VERSION,
        scope=direct.SCOPE,
        purpose="POST_B",
        test_only=False,
        originals=[original],
        approval_sha256="6" * 64,
        nonce="4" * 32,
        software=dict(
            source_git_sha=SOURCE,
            consumer_inventory=inv,
            inventory_sha256=direct.consumer_digest(inv),
        ),
        selection_template=template,
        window_end_epoch_ns=VALID[1],
        allowed_inert_fifos=["allocation/supervisor_wait.fifo"],
        required_inert_fifos=["allocation/supervisor_wait.fifo"],
        export_logs=[
            dict(
                label="export_" + k,
                path=str(
                    Path(base).parent
                    / ("stage12_direct_catalog_" + "4" * 32)
                    / "logs"
                    / ("export." + k)
                ),
            )
            for k in ("stdout", "stderr")
        ],
        original_workload=dict(
            selection_path=base + "/records/FINAL_SELECTION.record",
            selection_sha256=digest(s),
            verifier_sha256=next(
                r["sha256"] for r in inv if r["path"].endswith("terminal_verify.py")
            ),
            required_for_B_acceptance=True,
        ),
    )
    return (
        plan,
        s,
        dict(source=SOURCE, job=JOB, terminal_sha256="7" * 64, validity=VALID, now=[2 * S] * 2),
    )


def test_controller_keeps_private_receipt(tmp_path: Path) -> None:
    s = selected(tmp_path)
    s["rep_admin_budget_adoption"] = n.bounded_terms()
    s["rep_admin_budget_adoption_sha256"] = digest(s["rep_admin_budget_adoption"])
    kwargs = delivery(s)
    raw = n.receipt_bytes(s, **kwargs)
    assert allocation.parse(raw)["version"] == n.BOUNDED
    reads = []

    def first_read(path: Path, **kw: Any) -> None:
        reads.append(path)
        raise FileNotFoundError(path)

    run = SimpleNamespace(s=s, original=first_read)
    pin = hashlib.sha256(raw).hexdigest()
    for changed, original in ((pin, None), (pin, raw[:-1] + b" "), ("0" * 64, raw)):
        with pytest.raises(RuntimeError, match="NATIVE_RECEIPT"):
            n.reopen_collector(run, resource_raw=b"", uid=UID, receipt_sha256=changed,
                               controller_original=original, **kwargs)
    assert not reads
    with pytest.raises(FileNotFoundError):
        n.reopen_collector(run, resource_raw=b"", uid=UID, receipt_sha256=pin,
                           controller_original=raw, **kwargs)
    assert reads == [tmp_path / "bootstrap" / "bootstrap.record"]
    with pytest.raises(RuntimeError, match="NATIVE_JOB"):
        n.receipt_bytes(s, **dict(kwargs, job=JOB + 1))
    with pytest.raises(RuntimeError, match="NATIVE_RELEASE_UNISSUED"):
        allocation.validate_selection(s)
    with pytest.raises(RuntimeError, match="NATIVE_RELEASE_UNISSUED"):
        launch.validate_gate({}, s, {}, now_epoch_ns=0)
    import stage12_prepare_ra_g1 as builder
    from safe_geocoding_pipeline.preprocessing.stages.s12_retrieval_contract import Stage12Error
    with pytest.raises(Stage12Error, match="RA_G1_BOOTSTRAP_REVIEW_REQUIRED"):
        builder.build(s, dict(source_sha=SOURCE, scope=allocation.SCOPE),
                      implementation_report="", source_files=[], adoption={}, project_approval={},
                      resource_review={}, independent_bootstrap_review={}, issued=True)
    s["rep_admin_budget_adoption"]["state"] = "ISSUED"
    s["rep_admin_budget_adoption_sha256"] = digest(s["rep_admin_budget_adoption"])
    with pytest.raises(RuntimeError, match="NATIVE_TERMS"):
        n.check_terms(s, VALID)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("bounded", [False, True])
def test_direct_parser_and_no_activation(tmp_path: Path, bounded: bool) -> None:
    plan, s, kw = post_inputs()
    if bounded:
        s["rep_admin_budget_adoption"] = n.bounded_terms()
        s["rep_admin_budget_adoption_sha256"] = digest(s["rep_admin_budget_adoption"])
        with pytest.raises(RuntimeError):
            post.post_join(plan, s, **kw)
        plan["originals"][0]["identity_sha256"] = digest(s)
        plan["original_workload"]["selection_sha256"] = digest(s)
    post.post_join(plan, s, **kw)
    with pytest.raises(RuntimeError, match="DIRECT_UNISSUED"):
        stage12_ra_g1_direct_recovery.recover_archive(
            plan, tmp_path / "remote", tmp_path / "local", export_terminal={}
        )
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "damage",
    [
        "source",
        "selection",
        "missing",
        "job",
        "approval",
        "nonce",
        "terminal",
        "limits",
        "time",
        "test_only",
        "fifo",
    ],
)
def test_export_binding(damage: str) -> None:
    plan, s, kw = post_inputs()
    if damage == "source":
        plan["software"]["source_git_sha"] = "f" * 40
    if damage == "selection":
        s["intent_id"] = "8" * 64
    if damage == "missing":
        plan["software"]["consumer_inventory"].pop()
    if damage == "job":
        kw["job"] += 1
    if damage == "approval":
        plan["approval_sha256"] = "0" * 64
    if damage == "nonce":
        plan["nonce"] = ""
    if damage == "terminal":
        kw["terminal_sha256"] = "9" * 64
    if damage == "limits":
        plan["selection_template"]["limits"]["creations"] += 1
    if damage == "time":
        kw["now"] = [VALID[1] - 2820 * S] * 2
    if damage == "test_only":
        plan["test_only"] = True
    if damage == "fifo":
        plan["required_inert_fifos"] = []
    with pytest.raises(RuntimeError):
        post.post_join(plan, s, **kw)


@pytest.mark.parametrize("size", [0, 4 * M + 1])
@pytest.mark.parametrize("field", ["manifest", "report"])
def test_publication_bounds(size: int, field: str) -> None:
    inputs = dict(report=b"test", manifest=b"test")
    inputs[field] = b"x" * size
    with pytest.raises(RuntimeError, match="NATIVE_PUBLICATION_SIZE"):
        post.check_publications(
            {},
            {},
            export_job=JOB,
            source=SOURCE,
            selection_sha256="a" * 64,
            input_sha256="b" * 64,
            outcome=cast(Any, None),
            review=cast(Any, None),
            review_sha256=cast(Any, None),
            **inputs,
        )


def paths(base: Any) -> list[Any]:
    names = (
        set(n.ROLES)
        | set(n.DOCS)
        | set(launch.DIRECT_CONSUMER_PATHS)
        | {n.B_SHELL, "pyproject.toml"}
    )
    for pattern in ("src/**/*.py", "docs/scientific_assets/*.json"):
        names.update(str(p.relative_to(base)) for p in base.glob(pattern))
    return sorted(names)


def package(base: Any, destination: Path) -> list[Any]:
    """Project only the tracked code and frozen assets from a clean Git export."""
    destination.mkdir(mode=0o700)
    rows = source_rows(base, paths(base))
    for row in rows:
        rel = row["path"]
        src = base / rel
        assert src.resolve(strict=True) == src
        out = destination / rel
        out.parent.mkdir(exist_ok=True, parents=True, mode=0o700)
        out.write_bytes(src.read_bytes())
        out.chmod(0o600)
    return rows


def test_new_source_compiles_with_reviewed_controls(tmp_path: Path, matched: Any) -> None:  # noqa:F811
    base = tmp_path.resolve() / "source"
    rows = package(ROOT, base)
    identity = n.check_layout(base, rows)
    assert accounting.validate_sources(rows) == rows
    diagnostic._ReviewedSourceReads(base, rows, identity)
    opts = dict(
        rep_admin_successor=True,
        first64_512_successor=True,
        foreground_successor=True,
        fair_service_successor=True,
        coverage_successor=True,
    )
    runtime.verify_successor_assets(base, contract=coverage, **opts)
    inventory, counters = accounting.compile_inventory(
        rows,
        matched.allocation["accounting_inventory"]["backends"],
        allocation.SCOPE,
        bootstrap_successor=True,
        shared_lease_successor=True,
        **opts,
    )
    accounting.validate_inventory(inventory)
    assert (
        inventory["source_inventory_sha256"] == identity
        and inventory["schema_version"] == accounting.REP_COVERAGE_VERSION
    )
    print(
        "PROPOSED SOURCE",
        len(rows),
        sum(r["bytes"] for r in rows),
        identity,
        "EXISTING COUNTERS",
        counters,
    )
    with pytest.raises(RuntimeError):
        n.check_layout(base, [r for r in rows if r["path"] != n.POST_SHELL])
    target = base / n.ROLES[-1]
    raw = target.read_bytes()
    target.write_bytes(b"!" + raw[1:])
    with pytest.raises(RuntimeError, match="SOURCE"):
        n.check_layout(base, rows)
    target.unlink()
    with pytest.raises(RuntimeError, match="MEMBERSHIP"):
        n.check_layout(base, rows)


@pytest.mark.parametrize("damage", ["window", "policy", "status", "truncated", "admin", "grant"])
def test_rehashed_mixed_originals(tmp_path: Path, damage: str) -> None:
    s = selected(tmp_path)
    if damage == "window":
        s["rep_admin_budget_adoption"]["window"] = {"legacy": True}
        s["rep_admin_budget_adoption_sha256"] = digest(s["rep_admin_budget_adoption"])
    if damage == "policy":
        s["rep_coverage_policy_adoption"]["coverage_limit_ms"] = 101
        s["rep_coverage_policy_adoption_sha256"] = digest(s["rep_coverage_policy_adoption"])
    if damage == "admin":
        s["valid_until"] = "1970-01-01T10:00:00.000000Z"
    if damage == "grant":
        s["grant"] = "offline"
    kw = delivery(s)
    if damage == "status":
        kw["operation"]["status"] = "FAILURE"
    if damage == "truncated":
        kw["operation"]["stdout_truncated"] = True
    with pytest.raises((RuntimeError, ValueError)):
        n.receipt_bytes(s, **kw)


@pytest.mark.parametrize("role", ["records", "allocation_root"])
def test_original_namespace_never_export_logs(role: str) -> None:
    plan, s, kw = post_inputs()
    plan["export_logs"][0]["path"] = s["paths"][role] + "/slurm.log"
    with pytest.raises(RuntimeError, match="NATIVE_EXPORT_PATH"):
        post.post_join(plan, s, **kw)


@pytest.mark.parametrize(
    "damage",
    [
        "duplicate",
        "missing",
        "gap",
        "identity",
        "equivalence",
        "repaired",
        "nonfinal",
        "malformed",
        "substitute",
    ],
)
def test_negative_phase_evidence(damage: str) -> None:
    # Only the verifier's row shape. No proof, job result or outcome is created.
    data = [
        dict(
            label=k,
            original_data_reopened=True,
            report_sha256=None if k == "malformed" else "b" * 64,
        )
        for k in ("first64", "deep32_size40", "controls8", "malformed")
    ]
    resources: list[dict[str, Any]] = [
        dict(
            phase_id=i,
            rows=3,
            maximum_gap_ns=S,
            head_sha256="f" * 64,
            current_content_revalidated=True,
            historical_identity_not_a_current_environment_claim=True,
        )
        for i in range(1, 9)
    ]
    actual = dict(
        scope=allocation.SCOPE,
        data_phases=data,
        resource_phases=resources,
        current_environment_or_old_clock_equivalence_asserted=False,
        original_timed_acceptance_repaired=False,
        administrative_monitor_coverage_complete=True,
    )
    post.check_phase_evidence(actual)
    if damage == "duplicate":
        data[-1] = data[0]
    if damage == "missing":
        resources.pop()
    if damage == "gap":
        resources[6]["maximum_gap_ns"] += 1
    if damage == "identity":
        resources[3]["phase_id"] = 1
    if damage == "equivalence":
        actual["current_environment_or_old_clock_equivalence_asserted"] = True
    if damage == "repaired":
        actual["original_timed_acceptance_repaired"] = True
    if damage == "malformed":
        data[-1]["report_sha256"] = "b" * 64
    if damage == "nonfinal":
        actual["administrative_monitor_coverage_complete"] = False
    if damage == "substitute":
        resources[0]["current_content_revalidated"] = False
    with pytest.raises(RuntimeError, match="NATIVE_PHASES"):
        post.check_phase_evidence(actual)
