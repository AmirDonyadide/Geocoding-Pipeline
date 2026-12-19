"""Disconnected B native package and original checks. No enrolled release.

These are structural vetoes, never an issuer, command runner or verdict writer.
Retain the production parsers and the selection's paths. No offline selector.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
import re
import stat

import stage12_ra_g1_allocation as _allocation
import stage12_ra_g1_nonwaiting_submit as _wire

from typing import Any
from collections.abc import Sequence

allocation = _allocation
wire = _wire

S = 10**9
M = 2**20
NATIVE = "stage12_b_disconnected_native_v1"
BOUNDED = "stage12_b_disconnected_native_v2"
B_SHELL = "cluster/goethe_nhr/stage12_ra_g1_allocation.sbatch"
POST_SHELL = "cluster/goethe_nhr/stage12_ra_g1_direct_export.sbatch"
DOCS = (
    "docs/stages/STAGE12_ENVIRONMENT_DIAGNOSTIC_GATE_SUCCESSOR.md",
    "docs/stages/STAGE12_COLLECTION_FIRST_SUCCESSOR.md",
)
V2_SHELL = "cluster/goethe_nhr/stage12_ra_g1_bounded.sbatch"
ROLES = (
    V2_SHELL,
    "scripts/stage12_ra_g1_task_assets/b_nonwaiting_commands.py",
    "scripts/stage12_ra_g1_one_shot_controls.py",
    "scripts/stage12_ra_g1_collection_driver.py",
    "scripts/stage12_scale120_diagnostic.py",
    "scripts/stage12_ra_g1_allocation.py",
    "scripts/stage12_ra_g1_diagnostic.py",
    "scripts/stage12_prepare_ra_g1.py",
    "scripts/stage12_ra_g1_environment_launch.py",
    "scripts/stage12_ra_g1_nonwaiting_submit.py",
    "scripts/stage12_ra_g1_native.py",
    "scripts/stage12_ra_g1_native_post.py",
    "scripts/stage12_ra_g1_enrollment.py",
    "scripts/stage12_ra_g1_bounded.py",
)
need = allocation.need
digest = allocation.digest
can = allocation.canonical


def liabilities() -> dict[str, Any]:
    """P3 full simultaneous planning test with the 512 successor and real T3 debit.

    Do not add the sum of stage caps to the components inside those same caps.
    Count permanent T3 once in place of calculated cuts. Neither ledger can lend.
    """
    attempts = samples = events = selected = 0
    cuts = 1  # task close
    for ms, q in ((512000, 320), (300000, 160), (180000, 40), (180000, 15)):
        a = (ms + 49) // 50 + 2
        f = 4 * a + 8
        attempts += q
        samples += f + 8
        selected += (q + 1) * 2**27 + 4096 * f + 8 * (512 * f + 4096)
        events += 19 * q + 40 + 2 * a + 4
        cuts += (a + q + 16 + 55) // 56 + (ms + 4999) // 5000 + 3
    rows = (8160000 + 499) // 500 + 2 * 9 + 4
    charges: dict[str, Any] = dict(
        sampling=samples,
        events=events,
        attempts=24 * attempts,
        phases=128 * 4,
        task=128,
        telemetry=1501,
        helper=64,
        monitor=2 * rows + 4 * 9 + 16,
        preparation_logs=2048,
        closure=4096,
    )
    total = sum(charges.values())
    original = selected + 2 * 1500 * 32768 + 128 * M + 268173312 + 256 * M
    # Compare Prompt 10 explicitly. Non-B is separately partitioned in native code.
    return dict(
        charges=charges,
        worksheet_timing=cuts,
        worksheet=total - 1501 + cuts,
        planned=total,
        margin=204860 - total,
        stage_caps=[77767, 44478, 24369, 23293, 30177, 760, 2008, 2008],
        campaign_bytes=selected,
        b_components=original,
        prompt10=original + 240 * M,
        b_with_preparation=original + 128 * M,
        non_b_bytes=240 * M,
        non_b_creations=1544,
        non_b_unpartitioned_bytes=(240 - 32 - 160 - 32) * M,
        non_b_unpartitioned=1544 - 256 - 1024 - 128,
    )


def require_native_release(version: Any=NATIVE, **bindings: Any) -> Any:
    """Never infer authority from a descriptor, offline proof or caller pin."""
    if version == BOUNDED and bindings:
        from stage12_ra_g1_enrollment import require
        return require(**bindings)
    if version == NATIVE:
        need(liabilities()["margin"] >= 0, "RA_G1_NATIVE_CREATION_PLAN_UNPROVEN")
    # Removing a planning discrepancy cannot enroll a release or supply site facts.
    raise RuntimeError("RA_G1_NATIVE_RELEASE_UNISSUED")


def bounded_terms() -> dict[str, Any]:
    """Unissued no-service diagnostic. No external custody or capacity guarantee."""
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_rep_coverage_contract as policy

    return dict(
        schema_version=BOUNDED,
        state="UNISSUED",
        sampling_policy_sha256=policy.POLICY_SHA,
        receipt="CONTROLLER_ORIGINAL_ONLY",
        resources="ENFORCE_CAPS_STOP_ON_EXHAUSTION",
        unanchored_logs="INTEGRITY_FROM_FIRST_CAPTURE",
        use="SYNTHETIC_DIAGNOSTIC_ONLY",
    )


QUEUE = dict(
    version="stage12_b_allocated_clocks_v1",
    B=[2, 6, 8400, 8160, 11220, 2840],
    POST_B=[2, 4, 1800, 900, 2820, 1040, 1020, 120],
    submission_phase=880, terminal_capture=20, captures_per_job=1,
)


def queue_terms() -> dict[str, Any]:
    return dict(bounded_terms(), queue_policy_sha256=digest(QUEUE))


def queued(s: dict[str, Any]) -> bool:
    return s.get("rep_admin_budget_adoption") == queue_terms()


def check_layout(source: Any, inventory: list[dict[str, Any]]) -> str:
    """Match an independently pinned source inventory in a clean proposed tree.

    Offline, prior to release. No working tree discovery, Git call or staging.
    """
    from stage12_ra_g1_environment_launch import DIRECT_CONSUMER_PATHS

    need(source.is_absolute() and source.resolve(strict=True) == source, "NATIVE_ROOT")
    required = (
        set(ROLES)
        | set(DOCS)
        | set(DIRECT_CONSUMER_PATHS)
        | {B_SHELL, "pyproject.toml", "src/safe_geocoding_pipeline/__init__.py"}
    )
    need(type(inventory) is list and 0 < len(inventory) <= 2048, "NATIVE_INVENTORY")
    names = [r["path"] for r in inventory]
    need(names == sorted(set(names)) and required <= set(names), "NATIVE_INVENTORY")
    need(
        not any(path.is_symlink() for path in source.rglob("*"))
        and {str(p.relative_to(source)) for p in source.rglob("*") if not p.is_dir()} == set(names),
        "NATIVE_MEMBERSHIP",
    )
    size = 0
    for row in inventory:
        name = row["path"]
        rel = Path(name)
        need(
            set(row) == {"path", "bytes", "sha256"}
            and str(rel) == name
            and not rel.is_absolute()
            and ".." not in rel.parts
            and (
                name in (B_SHELL, POST_SHELL, "pyproject.toml")
                or name.startswith("src/")
                and rel.suffix == ".py"
                or name.startswith("docs/scientific_assets/")
                and rel.suffix == ".json"
                or name in DOCS
                or name in ROLES
                or name in DIRECT_CONSUMER_PATHS
            ),
            "NATIVE_PATH",
        )
        item = source / rel
        st = item.lstat()
        size += st.st_size
        need(
            item.resolve(strict=True) == item
            and stat.S_ISREG(st.st_mode)
            and st.st_nlink == 1
            and type(row["bytes"]) is int
            and st.st_size == row["bytes"] <= 4 * M
            and size <= 64 * M,
            "NATIVE_SOURCE",
        )
        raw = item.read_bytes()
        need(hashlib.sha256(raw).hexdigest() == row["sha256"], "NATIVE_SOURCE")
    return digest(inventory)


def interval(bounds: Any, valid: Any, reserve: int=0) -> None:
    """Integer ns from an independently checked mapping, never a clock source."""
    lo, hi = bounds
    start, end, overhead = valid
    need(
        all(type(n) is int and n >= 0 for n in (lo, hi, start, end, overhead, reserve))
        and start <= lo <= hi
        and hi + overhead + reserve * S < end,
        "NATIVE_VALIDITY",
    )


def admission(intent: Sequence[Any], submitted: Any, now: Any, valid: Any, *, remaining: Any, allocated: bool=False) -> None:
    for bounds in (intent, submitted, now):
        interval(bounds, valid, 11220)
    need(type(remaining) is int and 0 <= remaining <= 8160, "NATIVE_REMAINING")
    interval(now, valid, remaining + 2840)
    need(
        intent[1] <= submitted[0] <= submitted[1] <= now[0] and (allocated or now[1] < intent[0] + 8400 * S),
        "NATIVE_HANDOFF",
    )


def joined(stream: Any) -> Any:
    need(
        type(stream) is dict
        and "stdout" in stream
        and type(stream["stdout"]) is str
        and can({k: v for k, v in stream.items() if k != "stdout"})
        == can(
            dict(
                exit=0,
                joined=True,
                stdout_eof=True,
                stderr_eof=True,
                stderr="",
                truncated=False,
                cleanup_uncertain=False,
            )
        ),
        "NATIVE_STREAMS",
    )
    return stream["stdout"].encode("ascii")


def check_terms(selected: Any, valid: Any) -> None:
    """Unissued projection only. Never reinterpret a dated adoption or an offline grant."""
    from stage12_ra_g1_environment_launch import epoch_ns
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_assurance as assurance
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_ra_g1_rep_coverage_contract as policy,
    )

    expected: dict[str, Any] = dict(
        schema_version=NATIVE,
        state="UNISSUED",
        memo_sha256="84d6d14fe1f0aa0911d9d5bc513b388d0bdc4a807d17c5910c0f5a93b6a44e82",
        sampling_policy_sha256=policy.POLICY_SHA,
    )
    terms = selected.get("rep_admin_budget_adoption")
    if isinstance(terms, dict) and terms.get("schema_version") == BOUNDED:
        expected = queue_terms() if queued(selected) else bounded_terms()
    need(
        terms == expected
        and selected.get("rep_admin_budget_adoption_sha256") == digest(expected)
        and selected.get("version") == allocation.REP_COVERAGE_VERSION
        and selected.get("scope") == allocation.SCOPE
        and not (
            set(selected)
            & {"window", "grant", "rep_ack_policy_adoption", "rep_fair_policy_adoption"}
        )
        and epoch_ns(selected["valid_from"]) == valid[0]
        and epoch_ns(selected["valid_until"]) == valid[1],
        "NATIVE_TERMS",
    )
    assurance.validate_rep_coverage_adoption(
        selected["rep_coverage_policy_adoption"],
        dict(
            rep_coverage_policy_sha256=policy.POLICY_SHA,
            rep_coverage_policy_adoption_sha256=selected["rep_coverage_policy_adoption_sha256"],
        ),
    )


def receipt_bytes(selected: Any, intent: dict[str, Any], stream: Any, *, job: int, valid: Any, finished: Any, operation: dict[str, Any]) -> bytes:
    """Reconstruct the proposed delivery from independent intent/client originals."""
    check_terms(selected, valid)
    need(
        type(job) is int
        and job > 0
        and selected["version"] == allocation.REP_COVERAGE_VERSION
        and selected["scope"] == allocation.SCOPE
        and selected["rep_admin_budget_adoption"]["schema_version"] in (NATIVE, BOUNDED),
        "NATIVE_FAMILY",
    )
    need(
        set(intent)
        == {
            "nonce",
            "intent_id",
            "selection_sha256",
            "source_sha",
            "entered",
            "submitted",
            "gate_sha256",
            "argv_sha256",
            "submit_stop_ns",
        }
        and re.fullmatch("[0-9a-f]{32}", intent["nonce"])
        and allocation.h(intent["gate_sha256"])
        and allocation.h(intent["intent_id"])
        and intent["intent_id"] == selected["intent_id"]
        and intent["source_sha"] == selected["source_sha"]
        and allocation.h(selected["source_sha"], 40)
        and intent["selection_sha256"] == digest(selected),
        "NATIVE_INTENT",
    )
    admission(intent["entered"], intent["submitted"], finished, valid, remaining=8160)
    need(finished[1] - intent["entered"][0] < 15 * S, "NATIVE_SUBMIT")
    # The shell compares EPOCHREALTIME directly to the submit stop. Its
    # separate SECONDS guard is the scheduler shape, never a reserve.
    stop = intent["submit_stop_ns"]
    need(type(stop) is int and finished[1] < stop <= valid[1] - valid[2] - 11220 * S, "NATIVE_STOP")
    actual = submission_original(stream, operation, intent["argv_sha256"], intent["nonce"], stop, 8400, job)
    return can(
        dict(
            version=selected["rep_admin_budget_adoption"]["schema_version"],
            intent=intent,
            stream=stream,
            finished=finished,
            submission=actual,
            operation_sha256=digest(operation),
        )
    )


def submission_original(stream: Any, operation: dict[str, Any], argv_sha256: str, nonce: str, stop: Any, seconds: int, job: int) -> Any:
    """Same joined, within-cap client proof for both one-shot submissions."""
    raw = joined(stream)
    need(
        type(operation) is dict
        and set(operation)
        == {
            "argv_sha256",
            "joined",
            "eof",
            "signals",
            "within_deadline",
            "cleanup_uncertain",
            "first_safe_error",
            "actual_exit",
            "returned_bytes",
            "entry_mono_ns",
            "complete_mono_ns",
            "deadline_mono_ns",
        }
        and operation["argv_sha256"] == argv_sha256
        and allocation.h(argv_sha256)
        and operation["joined"] is True
        and operation["eof"] == ["stderr", "stdout"]
        and operation["signals"] == []
        and operation["within_deadline"] is True
        and operation["cleanup_uncertain"] is False
        and operation["first_safe_error"] is None
        and operation["actual_exit"] == stream["exit"]
        and operation["returned_bytes"] == len(raw)
        and all(
            type(operation[k]) is int
            for k in (
                "entry_mono_ns",
                "complete_mono_ns",
                "deadline_mono_ns",
                "returned_bytes",
                "actual_exit",
            )
        )
        and 0
        <= operation["entry_mono_ns"]
        <= operation["complete_mono_ns"]
        < operation["deadline_mono_ns"]
        <= operation["entry_mono_ns"] + 15 * S,
        "NATIVE_CLIENT",
    )
    parser = wire.SubmitParser(nonce, stop, seconds)
    parser.feed(raw)
    actual = parser.finish(stream["exit"])
    need(actual["submission"]["job_id"] == job, "NATIVE_JOB")
    return actual


def check_delivery(run: Any, expected: Any, receipt_sha256: str, *, controller_original: Any=None) -> None:
    """Compare the original retained by the submitting controller, never a worker copy."""
    need(
        0 < len(expected) <= M and hashlib.sha256(expected).hexdigest() == receipt_sha256,
        "NATIVE_RECEIPT",
    )
    if run.s["rep_admin_budget_adoption"] in (bounded_terms(), queue_terms()):
        # The controller already has the wire bytes. No receipt in the job tree.
        need(type(controller_original) is bytes and controller_original == expected, "NATIVE_RECEIPT")
        return
    need(controller_original is None, "NATIVE_RECEIPT")
    path = Path(run.s["paths"]["records"]) / "B_SUBMISSION.record"
    need(run.original(path, limit=M) == expected, "NATIVE_RECEIPT")


def check_waits(selected: Any, context: dict[str, Any], waits: Any, pids: Any, terminal: dict[str, Any], *, origin_ns: int) -> None:
    """Join canonical shell originals, never infer wait success from file presence."""
    identity = digest(selected)
    supervisor = context["supervisor"]["pid"]
    need(type(supervisor) is int and supervisor > 0 and len(pids) == len(waits) == 3, "NATIVE_WAIT")
    need(type(origin_ns) is int and origin_ns >= 0 and len({*pids, supervisor}) == 4, "NATIVE_WAIT")
    prior = origin_ns
    for value, pid in zip(waits, pids, strict=True):
        need(
            all(type(value[k]) is int for k in ("exit_code", "wait_status", "supervisor_pid"))
            and type(pid) is int
            and 0 < prior + 1 <= value["acquired_mono_ns"],
            "NATIVE_WAIT",
        )
        allocation.validate_wait_record(
            value,
            source_sha=selected["source_sha"],
            allocation_selection_sha256=identity,
            supervisor_pid=supervisor,
            process_pid=pid,
        )
        prior = value["acquired_mono_ns"]
    need(
        set(terminal)
        == {
            "version",
            "B_service_authority",
            "source_sha",
            "selection_sha256",
            "status",
            "exit_code",
            "python_invocations",
            "utility_invocations",
            "observed_mono_ns_lower",
            "deadline_mono_ns",
        }
        and terminal["version"] == "stage12_ra_g1_supervisor_terminal_intent_v1"
        and terminal["selection_sha256"] == identity
        and terminal["source_sha"] == selected["source_sha"]
        and terminal["status"] == "COMPLETE_REPRESENTATIVE_NO_SERVICE"
        and terminal["B_service_authority"] is False
        and all(
            type(terminal[k]) is int
            for k in (
                "exit_code",
                "python_invocations",
                "utility_invocations",
                "deadline_mono_ns",
                "observed_mono_ns_lower",
            )
        )
        and terminal["exit_code"] == 0
        and terminal["python_invocations"] == 4
        and 0 < terminal["utility_invocations"] < 256
        and terminal["deadline_mono_ns"] == origin_ns + 8160 * S
        and prior <= terminal["observed_mono_ns_lower"]
        and terminal["observed_mono_ns_lower"] + 10_000_000 < terminal["deadline_mono_ns"],
        "NATIVE_TERMINAL",
    )


def resource_original(s: dict[str, Any], raw: bytes) -> Any:
    """Match the separately supplied original. Never reconstruct it from a builder cache."""
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_assurance as assurance

    need(
        type(raw) is bytes
        and 0 < len(raw) <= M
        and hashlib.sha256(raw).hexdigest() == s["resource_selection_sha256"],
        "NATIVE_RESOURCE",
    )
    resource = allocation.parse(raw)
    assurance.validate_selection(resource)
    need(
        resource["schema_version"] == assurance.REP_COVERAGE_SELECTION
        and resource["source_git_sha"] == s["source_sha"]
        and resource["scope"] == s["scope"] == allocation.SCOPE
        and resource["adoption_sha256"] == s["records"]["adoption"]
        and all(
            resource[k] == s[k]
            for k in (
                "valid_from",
                "valid_until",
                "bootstrap_prefix_adoption_sha256",
                "rep_admin_budget_adoption_sha256",
                "rep_first64_512_adoption_sha256",
                "rep_coverage_policy_adoption_sha256",
            )
        ),
        "NATIVE_RESOURCE",
    )
    return resource


def check_collector_costs(carried: Any, totals: Any, limits: dict[str, Any]) -> None:
    """Check original signs before relying on the handoff's fixed suffix."""
    prefix = carried["counter_prefix"]
    usage = prefix["monitor_usage"]
    metadata = prefix["metadata"]
    need(
        carried["stage"] == "collect"
        and type(metadata) is dict
        and type(usage) is dict
        and set(metadata) == {"collect"}
        and type(metadata["collect"]) is dict
        and set(metadata["collect"]) == {"creations", "file_attempts", "write_bytes"}
        and set(usage) == {"bytes", "creations", "directories", "rows"},
        "NATIVE_PREFIX",
    )
    row = metadata["collect"]
    need(
        all(
            type(v) is int and v >= 0
            for v in (
                prefix["source_read_calls"],
                prefix["source_read_bytes"],
                prefix["checks"],
                *row.values(),
                *usage.values(),
            )
        ),
        "NATIVE_PREFIX",
    )
    # Use the actual serialized length, never an externally estimated suffix.
    size = len(can(carried))
    need(
        0 < size <= 65536 and totals == allocation.handoff_counters(carried, size), "NATIVE_PREFIX"
    )
    phase = limits["stages"][5]
    final = totals["metadata"]["collect"]
    need(
        phase["id"] == 6
        and final["file_attempts"] <= final["creations"] <= 256
        and final["write_bytes"] <= 32 * M
        and usage["directories"] <= usage["creations"] <= phase["creations"]
        and usage["rows"]
        <= usage["creations"] - usage["directories"]
        <= limits["application_counters"]["ADMIN_FILE"]
        and 15360 * usage["rows"] <= usage["bytes"] <= phase["logical_write_bytes"],
        "NATIVE_PARTITION",
    )


def reopen_collector(
    run: Any, *, job: int, uid: int, intent: dict[str, Any], stream: Any, valid: Any, finished: Any, operation: dict[str, Any], receipt_sha256: str, resource_raw: Any,
    controller_original: Any=None,
) -> Any:
    """Necessary same-job vetoes on the original collector prefix, before a build.

    No issuance. The original controller must also verify current identity, the
    live REVIEW session and the monitored tail. An untrusted receipt cannot
    provide the expected intent or digest.
    """
    s = run.s
    expected = receipt_bytes(
        s, intent, stream, job=job, valid=valid, finished=finished, operation=operation
    )
    check_delivery(run, expected, receipt_sha256, controller_original=controller_original)
    return verify_collector_prefix(run, job=job, uid=uid, valid=valid, finished=finished,
                                   resource_raw=resource_raw)


def verify_collector_prefix(run: Any, *, job: int, uid: int, valid: Any, finished: Any, resource_raw: Any) -> dict[str, Any]:
    """Node-side originals only. Receipt bytes stay with the submission controller."""
    from stage12_ra_g1_environment_launch import epoch_ns
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_ra_g1_assurance as assurance,
        s12_ra_g1_execution as execution,
    )

    s = run.s
    paths = s["paths"]
    root = Path(paths["allocation_root"])
    boot = Path(paths["bootstrap"])
    raw = run.original(boot / "bootstrap.record")
    manifest = run.original(boot / "manifest.record", limit=65536)
    b = allocation.validate_bootstrap_originals(run, raw, manifest)
    need(
        b["job_id"] == str(job)
        and all(
            b.get(key, {}).get("origin") == "LIVE_KERNEL_OBSERVATION"
            for key in ("facts", "second_facts")
        ),
        "NATIVE_COLLECTOR",
    )
    created = epoch_ns(b["created_utc"])
    interval((created, created + 999), valid)
    need(
        finished[1] <= created
        and set(b)
        == set(
            "capacity capacity_method capacity_originals capacity_restrictions counters created_utc ended_mono_ns "
            "facts job_id kernel_originals resource_execution runtime_inventory scope second_facts "
            "second_kernel_originals source_sha started_mono_ns".split()
        ),
        "NATIVE_COLLECTOR",
    )
    context = allocation.parse(run.original(paths["context"], limit=65536))
    execution.validate_supervisor_context(context)
    need(
        type(uid) is int
        and uid > 0
        and context["worker_uid"] == uid
        and context["slurm_job_id"] == job
        and context["source_git_sha"] == s["source_sha"]
        and context["run_nonce"] == s["intent_id"]
        and context["selection_sha256"] == s["resource_selection_sha256"]
        and context["protected_paths"] is None
        and context["private_paths"]
        == dict(
            allocation_root=str(root),
            scratch_root=str(root),
            resource_evidence_root=paths["output"],
        )
        and b["resource_execution"]
        == dict(
            schema_version=execution.EXECUTION_REQUEST,
            supervisor_context_path=paths["context"],
            supervisor_context_sha256=digest(context),
        ),
        "NATIVE_CONTEXT",
    )
    for prefix in ("", "second_"):
        facts, kernel = b[prefix + "facts"], b[prefix + "kernel_originals"]
        assurance.validate_environment_originals(facts, kernel)
        need(
            all(
                facts[k] == context[k]
                for k in ("boot_id", "cgroup_namespace_inode", "mount_namespace_inode")
            )
            and facts["visible_identity_inventory_sha256"]
            == b["facts"]["visible_identity_inventory_sha256"]
            and all(
                b["started_mono_ns"] <= r["acquired_mono_ns"] <= b["ended_mono_ns"]
                for r in kernel["records"].values()
            ),
            "NATIVE_KERNEL",
        )
    cap = b["capacity"]
    assurance.validate_capacity(cap, selection_sha256=context["selection_sha256"], scope=s["scope"])
    evidence = b["capacity_originals"]
    assurance.validate_capacity_originals(
        cap,
        evidence["root"],
        evidence["statvfs"],
        b["capacity_method"],
        b["capacity_restrictions"],
        root_path=str(root),
    )
    at = cap["bavail_bytes"]["acquired_mono_ns"]
    need(
        evidence["root"][0][0] == str(root)
        and cap["owner_reported_approval_sha256"] == s["records"]["project_approval"]
        and cap["favail"]["acquired_mono_ns"] == at
        and b["started_mono_ns"] <= at <= b["ended_mono_ns"],
        "NATIVE_CAPACITY",
    )
    # Original arithmetic only. A later write needs a fresh live margin check.
    assurance.check_capacity(cap, next_write_bytes=240 * M, next_creations=1544, now_mono_ns=at)
    runtime = b["runtime_inventory"]
    actual = runtime["wf_ap2_runtime"]
    backends = s["accounting_inventory"]["backends"]
    need(
        runtime["job_id"] == str(job)
        and runtime["scientific_identity_verified"] is False
        and runtime["resource_sampling_is_service_monitoring"] is False
        and actual["environment_observation_sha256"] == digest(b["facts"])
        and len(actual["backends"]) == len(backends) == 5
        and sorted((r["module"], r["binary_sha256"]) for r in actual["backends"])
        == sorted((r["module"], r["sha256"]) for r in backends),
        "NATIVE_RUNTIME",
    )
    binding = allocation.parse(
        run.original(root / "collector_resources" / "admin_binding.record", limit=65536)
    )
    execution.AdministrativePhaseSession.validate_binding(None, binding)
    need(
        binding["supervisor_context_sha256"] == digest(context)
        and binding["process_uid"] == uid
        and binding["role"] == "COLLECTOR"
        and binding["phase_id"] == 6
        and binding["source_git_sha"] == s["source_sha"]
        and binding["selection_sha256"] == context["selection_sha256"],
        "NATIVE_BINDING",
    )
    wait = allocation.parse(run.original(root / "collector.wait.record", limit=16384))
    need(
        all(type(wait[k]) is int for k in ("supervisor_pid", "exit_code", "wait_status"))
        and binding["process_pid"] != context["supervisor"]["pid"],
        "NATIVE_WAIT",
    )
    allocation.validate_wait_record(
        wait,
        source_sha=s["source_sha"],
        allocation_selection_sha256=digest(s),
        supervisor_pid=context["supervisor"]["pid"],
        process_pid=binding["process_pid"],
    )
    # Reuse the production handoff reader without advancing or writing a session.
    resource = resource_original(s, resource_raw)
    review = run.record("resource_review")
    need(
        review["source_sha"] == s["source_sha"]
        and review["disposition"] == "PASS"
        and review["scope"] == allocation.SCOPE
        and review["source_files"] == len(s["source_files"])
        and review["source_bytes"] == sum(r["bytes"] for r in s["source_files"])
        and review["accounting_inventory_sha256"] == digest(s["accounting_inventory"])
        and all(
            resource[k] == review[k]
            for k in ("descriptor_inventory_sha256", "workload_graph_sha256", "paths_sha256")
        ),
        "NATIVE_REVIEW",
    )
    carried, totals, _, reopened = allocation.load_handoff_prefix(
        context, resource, stage="collect", check=run.check, read_charge=run.read_charge
    )
    check_collector_costs(carried, totals, resource["limits"])
    need(
        can(reopened) == can(wait)
        and carried["allocation_selection_sha256"] == digest(s)
        and carried["predecessor_handoff_sha256"] is None
        and all(
            totals[k] <= s["accounting"][limit]
            for k, limit in (
                ("checks", "check_calls"),
                ("source_read_calls", "original_read_calls"),
                ("source_read_bytes", "original_read_bytes"),
            )
        )
        and all(
            totals["monitor_usage"][k] <= resource["limits"]["monitor_" + k]
            for k in ("rows", "bytes", "creations")
        ),
        "NATIVE_HANDOFF",
    )
    run.check()
    return dict(b, manifest_sha256=hashlib.sha256(manifest).hexdigest())


def reopen_materialization(run: Any, data: dict[str, Any], objects: dict[str, Any], report: Any, *, issued: bool=True) -> None:
    """Compare every original with *independently* reconstructed bytes.

    Does not delegate decisions to the builder or accept a digest as a review.
    """
    import stage12_ra_g1_diagnostic as diagnostic

    selected = run.s
    paths = selected["paths"]
    bundle = Path(paths["binding"])
    expected = {Path(paths["input"]): can(data)}

    def add(name: str, raw: bytes) -> None:
        rel = Path(name)
        path = bundle / rel
        need(
            not rel.is_absolute()
            and ".." not in rel.parts
            and (path not in expected or expected[path] == raw),
            "NATIVE_MEMBER",
        )
        expected[path] = raw

    for values in objects["resource_evidence"].values():
        for key, value in values.items():
            need(key == digest(value), "NATIVE_RESOURCE")
            add("resource_evidence/" + key + ".record", can(value))
    for role, value in objects["role_records"].items():
        add(role + ".record", can(value))
    for name in ("diagnostic_selection", "diagnostic_resources"):
        add(name + ".record", can(objects[name]))
    add("integration_review.binding.json", can(objects["integration_review"]))
    add("integration_review.md", report)
    need(
        0 < len(expected) <= 128
        and all(type(raw) is bytes and len(raw) <= 4 * M for raw in expected.values())
        and sum(map(len, expected.values())) <= 16 * M
        and digest(objects["resource_selection"]) == selected["resource_selection_sha256"],
        "NATIVE_MATERIALIZATION",
    )
    for folder in (bundle, bundle / "resource_evidence"):
        run.check()
        allocation.private(folder)
        members = {p for p in expected if p.parent == folder}
        if folder == bundle:
            members.add(bundle / "resource_evidence")
        for path in folder.iterdir():
            run.check()
            need(path in members, "NATIVE_EXTRA")
            members.remove(path)
        need(not members, "NATIVE_MISSING")
    for path, raw in expected.items():
        # Even a stale last member must stay inside the reconstructed read quote.
        # Run.original checks size before open and charges every read, including EOF.
        need(run.original(path, limit=len(raw)) == raw, "NATIVE_SUBSTITUTION")
    need(data["selection"]["status"] == ("ISSUED" if issued else "UNISSUED"), "NATIVE_INPUT")
    diagnostic.validate_envelope(data, selected["source_sha"], for_execution=issued)
    diagnostic.validate_workloads(data)
    diagnostic.validate_resource_family(data["version"], objects["resource_selection"])
    # The bundle's diagnostic TEST_ONLY_NO_SERVICE controls confer no operating rights.
    diagnostic._check_grant_bytes(data, bundle, run.original)
    run.check()
