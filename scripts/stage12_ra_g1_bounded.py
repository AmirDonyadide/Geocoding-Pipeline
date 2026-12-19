"""Representative B v2. Pure bindings and bounded original I/O, never a grant.

The controller owns the spend and original response. Only a scoped acknowledgement
leaves it. The allocation receives no private path or response stream.
"""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import time

import stage12_ra_g1_native as _n
from stage12_ra_g1_enrollment import charge, provisioned
from stage12_ra_g1_native import BOUNDED as BOUNDED, M, S as S, allocation as _a, can, digest as digest, need

from typing import Any
from collections.abc import Callable, Iterator, Sequence

n = _n
a = _a

ACK = "B_ADMISSION.record"
FACT = "stage12_b_v2_factual"
ORDER = "stage12_b_v2_exact"
TERMS = "SYNTHETIC_DIAGNOSTIC_ONLY"


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def selected(s: dict[str, Any]) -> Any:
    return s.get("rep_admin_budget_adoption", {}).get("schema_version") == BOUNDED


def terms(s: dict[str, Any], resource: dict[str, Any] | None=None) -> tuple[Any, Any]:
    from stage12_ra_g1_environment_launch import epoch_ns

    need(selected(s), "V2_SELECTOR")
    start, end = map(epoch_ns, (s["valid_from"], s["valid_until"]))
    n.check_terms(s, (start, end, 0))
    need(start < end, "V2_INTERVAL")
    if resource is not None:
        from safe_geocoding_pipeline.preprocessing.stages import (
            s12_ra_g1_assurance as ra,
        )

        need(
            resource["schema_version"] == ra.REP_COVERAGE_SELECTION
            and resource["rep_admin_budget_policy_sha256"]
            == digest(ra.rep_admin_policy_descriptor())
            and all(
                resource[k] == s[k]
                for k in (
                    "valid_from",
                    "valid_until",
                    "rep_admin_budget_adoption_sha256",
                    "rep_coverage_policy_adoption_sha256",
                    "scope",
                )
            ),
            "V2_RESOURCE",
        )
    return start, end


def allocated(clock: dict[str, Any]) -> bool:
    if "queue_policy_sha256" not in clock:
        return False
    need(clock["queue_policy_sha256"] == digest(n.QUEUE), "V2_CLOCK")
    return True


def timing(s: dict[str, Any], clock: dict[str, Any]) -> Any:
    need(allocated(clock) == n.queued(s), "V2_CLOCK")
    return allocated(clock)


def submit_command(s: dict[str, Any], intent: dict[str, Any], clock: dict[str, Any]) -> Any:
    """Render only. The caller must precharge and check independent authority."""
    from stage12_ra_g1_task_assets.b_nonwaiting_commands import render_submission

    timing(s, clock)

    need(
        terms(s) == tuple(clock["valid"][:2])
        and intent["gate_sha256"] == clock["gate_sha256"]
        and intent["nonce"] == clock["grant_nonce"][:32],
        "V2_CLOCK",
    )
    a._validate_selection(s, batch_template=False)
    (helper,) = [
        r
        for r in s["source_files"]
        if r["path"] == "scripts/stage12_ra_g1_allocation.py"
    ]
    command = render_submission(
        allocation=s,
        selection_sha256=digest(s),
        gate_sha256=intent["gate_sha256"],
        helper_sha256=helper["sha256"],
        nonce=intent["nonce"],
        shared=n.wire,
        deadline_epoch_ns=intent["submit_stop_ns"],
        handoff_stop_ns=handoff_stop(intent["entered"], clock),
    )
    if allocated(clock):
        command.update(
            online_handoff_watch_seconds=None,
            online_handoff_watch_changed=True,
            queue_policy_sha256=digest(n.QUEUE),
        )
    return command


def precharge(control: Any, directory: Path, s: dict[str, Any], intent: dict[str, Any], clock: dict[str, Any]) -> Any:
    """The exclusive reservation survives a lost submission reply or process."""
    provisioned()
    charge(control)
    n.require_native_release(
        BOUNDED, selection=s, root=directory, clock=clock, submitting=True
    )
    bracket(time.time_ns(), clock, 11220)
    command = submit_command(s, intent, clock)
    need(a.h(intent["gate_sha256"]) and a.h(intent["nonce"], 32), "V2_INTENT")
    verify_intent_fields(intent, clock, command, s)
    control.record(directory / "intent", dict(intent=intent, units=4))
    now = bracket(time.time_ns(), clock, 11220)
    need(
        intent["entered"][1] <= now[0] and now[1] < intent["submit_stop_ns"],
        "V2_INTENT",
    )
    n.require_native_release(
        BOUNDED, selection=s, root=directory, clock=clock, submitting=True
    )
    return command


def verify_intent(reader: Any, root: Path, s: dict[str, Any], clock: dict[str, Any]) -> None:
    intent = view(reader, root / "intent")["intent"]
    verify_intent_fields(intent, clock, submit_command(s, intent, clock), s)


def verify_intent_fields(intent: dict[str, Any], clock: dict[str, Any], command: Any, s: dict[str, Any]) -> None:
    valid = clock["valid"]
    n.interval(intent["entered"], valid, 11220)
    n.interval(intent["submitted"], valid, 11220)
    slack = clock["uncertainty_ns"] + 999 if timing(s, clock) else 0
    need(
        terms(s) == tuple(valid[:2])
        and intent["entered"][1] <= intent["submitted"][0]
        and intent["submitted"][1]
        < intent["submit_stop_ns"]
        <= min(intent["entered"][0] + 15 * S, valid[1] - valid[2] - 11220 * S) - slack
        and intent["selection_sha256"] == digest(s)
        and intent["intent_id"] == s["intent_id"]
        and intent["source_sha"] == s["source_sha"]
        and intent["argv_sha256"] == sha(json.dumps(command["submit_argv"]).encode()),
        "V2_INTENT",
    )


def controller_ack(control: Any, directory: Path, s: dict[str, Any], receipt_pin: Any) -> dict[str, Any]:
    """Reconstruct from the actual original intent and both retained client streams."""
    from stage12_ra_g1_terminal_parent import read_original

    spent = a.parse(read_original(directory / "intent", control, 65536))
    original = a.parse(read_original(directory / "response", control, M))
    need(spent == dict(intent=original["intent"], units=4), "V2_INTENT")
    expected = n.receipt_bytes(s, **original)
    need(terms(s) == tuple(original["valid"][:2]), "V2_ACK")
    raw = read_original(directory / "receipt", control, M)
    n.check_delivery(_ControllerView(s), expected, receipt_pin, controller_original=raw)
    i = original["intent"]
    return dict(
        schema=BOUNDED,
        scope=TERMS,
        job=original["job"],
        selection=digest(s),
        source=s["source_sha"],
        nonce=i["nonce"],
        gate=i["gate_sha256"],
        intent=digest(i),
        entered=i["entered"],
        submitted=i["submitted"],
        finished=original["finished"],
        valid=list(original["valid"]),
        receipt=receipt_pin,
    )


class _ControllerView:
    def __init__(self, selection: dict[str, Any]) -> None:
        self.s = selection


def retain(control: Any, directory: Path, s: dict[str, Any], **original: Any) -> Any:
    """Persist first, including ambiguous replies. On error there is no handoff."""
    control.record(directory / "response", original, maximum=M)
    raw = n.receipt_bytes(s, **original)
    pin = control.record(directory / "receipt", a.parse(raw), maximum=M)
    return controller_ack(control, directory, s, pin)


def check_ack(s: dict[str, Any], ack: dict[str, Any], *, job: int, gate: str, now: Any, valid: Any) -> None:
    need(
        set(ack)
        == set(
            "schema scope job selection source nonce gate intent entered submitted finished valid receipt".split()
        )
        and ack["schema"] == BOUNDED
        and ack["scope"] == TERMS
        and type(ack["job"]) is int
        and ack["job"] == job > 0
        and ack["source"] == s["source_sha"]
        and ack["selection"] == digest(s)
        and ack["gate"] == gate
        and a.h(gate)
        and a.h(ack["nonce"], 32)
        and a.h(ack["intent"])
        and a.h(ack["receipt"])
        and terms(s) == tuple(valid[:2])
        and can(ack["valid"]) == can(list(valid)),
        "V2_ACK",
    )
    n.admission(
        ack["entered"], ack["submitted"], ack["finished"], valid, remaining=8160
    )
    n.admission(
        ack["entered"],
        ack["submitted"],
        now,
        valid,
        remaining=8160,
        allocated=n.queued(s),
    )
    need(
        ack["finished"][1] <= now[0]
        and ack["finished"][1] - ack["entered"][0] < 15 * S,
        "V2_EARLY",
    )


def factual(s: dict[str, Any], boot: dict[str, Any], ack: dict[str, Any]) -> dict[str, Any]:
    """Closed projection. The caller reopens the collector evidence first."""
    terms(s)
    need(
        boot["job_id"] == str(ack["job"])
        and boot["source_sha"] == s["source_sha"]
        and boot["scope"] == a.SCOPE
        and ack["selection"] == digest(s)
        and s["valid_from"] <= boot["created_utc"] < s["valid_until"],
        "V2_FACTUAL",
    )
    return dict(
        schema=FACT,
        decision="DELEGATED_FACTS_CHECKED",
        selection=digest(s),
        source=s["source_sha"],
        job=ack["job"],
        bootstrap=digest(boot),
        context=boot["resource_execution"]["supervisor_context_sha256"],
        ack=digest(ack),
        resource=s["resource_selection_sha256"],
    )


def publish(run: Any, key: str, value: Any, deadline: int) -> Any:
    start = time.monotonic_ns()
    need(start < ((deadline - 45 * S) // S) * S, "V2_PUBLISH")
    path = run.s["paths"][key]
    run.write(path, value)
    need(run.original(path, limit=len(can(value))) == can(value), "V2_READBACK")
    end = time.monotonic_ns()
    need(start <= end <= start + 45 * S and end < deadline - 5 * S, "V2_PUBLISH")
    return start


def node_facts(run: Any, boot: dict[str, Any], deadline: int) -> Any:
    """Factual veto runs inside the existing monitored REVIEW session."""
    s = run.s
    started = time.monotonic_ns()
    need(started < deadline - 60 * S, "V2_ACQUISITION")
    gate = run.v2_gate
    job = int(os.environ["SLURM_JOB_ID"])
    need(os.environ.get("SLURM_STEP_ID", "batch") == "batch", "V2_STEP")
    ack = pinned_ack(run, gate["gate_sha256"])
    check_ack(
        s, ack, job=job, gate=gate["gate_sha256"], now=utc(gate), valid=gate["valid"]
    )
    need(ack["nonce"] == gate["grant_nonce"][:32], "V2_NONCE")
    resource_raw = run.original(
        Path(s["paths"]["records"]) / (s["resource_selection_sha256"] + ".record"),
        limit=M,
    )
    checked = n.verify_collector_prefix(
        run,
        job=job,
        uid=os.geteuid(),
        valid=gate["valid"],
        finished=ack["finished"],
        resource_raw=resource_raw,
    )
    need(
        time.monotonic_ns() <= started + 60 * S and can(checked) == can(boot),
        "V2_ACQUISITION",
    )
    need(can(run.v2_ack) == can(ack), "V2_ACK")
    record = factual(s, checked, ack)
    need(time.monotonic_ns() <= started + 120 * S, "V2_FACTUAL")
    run.v2_factual_start = publish(run, "review", record, deadline)
    return record


def pin_path(s: dict[str, Any], gate: str) -> Any:
    """Controller-only publication lane, separate from the allocation and exported tree."""
    need(a.h(gate), "V2_PIN")
    return Path(s["paths"]["records"]).parent / (gate + ".admission-pin.record")


def confirm(control: Any, directory: Path, s: dict[str, Any], receipt_pin: Any, remote_readback: Any) -> tuple[Any, bytes]:
    """Release the detached pin only after exclusive ACK delivery and exact readback."""
    n.require_native_release(BOUNDED, selection=s, root=directory, submitting=True)
    value = readback(control, directory, s, receipt_pin, remote_readback)
    control.record(directory / "confirmed", value)
    return pin_path(s, value["gate"]), can(value)


def readback(control: Any, directory: Path, s: dict[str, Any], receipt_pin: Any, remote_readback: Any) -> dict[str, Any]:
    ack = controller_ack(control, directory, s, receipt_pin)
    need(
        type(remote_readback) is bytes
        and remote_readback == can(ack) == can(view(control, directory / ACK, 4096)),
        "V2_READBACK",
    )
    return dict(gate=ack["gate"], job=ack["job"], selection=digest(s), ack=digest(ack))


def pinned_ack(run: Any, gate: str) -> Any:
    ack = read_ack(run)
    need(
        run.original(pin_path(run.s, gate), limit=4096)
        == can(
            dict(gate=gate, job=ack["job"], selection=digest(run.s), ack=digest(ack))
        ),
        "V2_PIN",
    )
    return ack


def read_ack(run: Any) -> Any:
    return a.parse(run.original(Path(run.s["paths"]["records"]) / ACK, limit=4096))


def utc(gate: dict[str, Any]) -> list[Any]:
    t = time.time_ns()
    error = gate["uncertainty_ns"]
    return [t - error, t + error]


def order(s: dict[str, Any], review: dict[str, Any], data: dict[str, Any], review_hash: Any) -> dict[str, Any]:
    """Only these public-to-worker fields cross the supervisor boundary."""
    return dict(
        schema=ORDER,
        scope=TERMS,
        decision="DELEGATED_INPUT_CHECKED",
        job=review["job"],
        source=s["source_sha"],
        selection=digest(s),
        factual=digest(review),
        input=digest(data),
        review=review_hash,
        context=review["context"],
        resource=s["resource_selection_sha256"],
    )


def exact(run: Any, data: dict[str, Any], report: Any, deadline: int, *, issued: Any) -> Any:
    """Rebuild from fresh originals, then verify every actual member and grant."""
    import stage12_prepare_ra_g1 as builder

    started = time.monotonic_ns()
    s = run.s
    paths = s["paths"]
    root = Path(paths["bootstrap"])
    manifest = run.original(root / "manifest.record")
    boot = a.validate_bootstrap_originals(
        run, run.original(root / "bootstrap.record"), manifest
    )
    boot["manifest_sha256"] = sha(manifest)
    ack = pinned_ack(run, run.v2_gate["gate_sha256"]) if issued else read_ack(run)
    need(can(ack) == can(run.v2_ack), "V2_ACK")
    review = factual(s, boot, ack)
    need(
        run.original(paths["review"]) == can(review)
        and sha(report) == run.record("software_review")["report_sha256"],
        "V2_FACTUAL",
    )
    kwargs = {
        k: run.record(k) for k in ("resource_review", "project_approval", "adoption")
    }
    expected, objects = builder.build(
        s,
        boot,
        implementation_report=report,
        independent_bootstrap_review=review,
        source_files=s["source_files"],
        issued=issued,
        **kwargs,
    )
    need(
        can(data) == can(expected)
        and expected["runtime_inventory"] == boot["runtime_inventory"]
        and expected["configuration"]["resource_execution"]
        == boot["resource_execution"]
        and objects["integration_review"]["source_files"] == s["source_files"]
        and objects["integration_review"]["configuration_sha256"]
        == digest(expected["configuration"])
        and expected["configuration"]["command_paths"]
        == dict(
            source=paths["source"],
            input=paths["input"],
            output=paths["output"],
            evidence_bundle=paths["binding"],
        ),
        "V2_EXACT",
    )
    for item, phase in zip(
        expected["configuration"]["campaigns"], expected["phases"], strict=True
    ):
        start = phase["start"]
        need(
            start["client_git_sha"] == s["source_sha"]
            and start["implementation_review_sha256"]
            == digest(objects["integration_review"])
            and start["profile_sha256"] == digest(item["profile"])
            and start["plan_sha256"] == digest(item["plan"])
            and start["sampling_policy_sha256"]
            == n.bounded_terms()["sampling_policy_sha256"],
            "V2_CAMPAIGN",
        )
    n.reopen_materialization(run, expected, objects, report, issued=issued)
    decision = order(s, review, expected, digest(objects["integration_review"]))
    need(time.monotonic_ns() <= started + 120 * S, "V2_EXACT")
    publish(run, "release", decision, min(deadline, run.v2_factual_start + 260 * S))
    return decision


def worker_input(
    decision: Any, raw: bytes, *, pin: Any, job: int, source: Any, selection: str, review: str, factual_sha: str, issued: Any
) -> Any:
    """Check only the supplied order and already pinned input. No private I/O."""
    need(
        type(raw) is bytes
        and 0 < len(raw) <= 4 * M
        and digest(decision) == pin
        and set(decision)
        == set(
            "schema scope decision job source selection factual input review context resource".split()
        )
        and decision["schema"] == ORDER
        and decision["scope"] == TERMS
        and decision["decision"] == "DELEGATED_INPUT_CHECKED"
        and type(decision["job"]) is int
        and decision["job"] == job > 0
        and decision["source"] == source
        and decision["selection"] == selection
        and decision["review"] == review
        and decision["factual"] == factual_sha
        and all(
            a.h(decision[k])
            for k in ("selection", "review", "factual", "context", "resource")
        )
        and decision["input"] == sha(raw),
        "V2_ORDER",
    )
    data = a.parse(raw)
    import stage12_ra_g1_diagnostic as diagnostic

    need(
        data["source_sha"] == source
        and data["scope"] == a.SCOPE
        and data["version"] == diagnostic.REP_COVERAGE_VERSION
        and data["configuration"]["resource_execution"]["supervisor_context_sha256"]
        == decision["context"]
        and data["selection"]["status"] == ("ISSUED" if issued else "UNISSUED"),
        "V2_INPUT",
    )
    diagnostic.validate_envelope(
        data, source, for_execution=issued, defer_response_payloads=issued
    )
    return data


def gate_clock(s: dict[str, Any], gate: dict[str, Any], binding: dict[str, Any], now: int) -> dict[str, Any]:
    """Validate the scoped mapping supplied by the release, never infer UTC accuracy."""
    window = gate["window"]
    start, end = terms(s)
    need(
        set(window)
        == set(
            "version valid_from valid_until overhead_ns uncertainty_ns mapping_sha256 grant_nonce owner_authority_sha256".split()
        )
        and window["version"] == BOUNDED
        and digest(window) == binding["window_policy_sha256"]
        and window["grant_nonce"] == binding["grant_nonce"]
        and window["owner_authority_sha256"] == binding["owner_authority_sha256"]
        and gate["valid_from"] == window["valid_from"] == s["valid_from"]
        and gate["outer_window_end"]
        == gate["valid_until"]
        == window["valid_until"]
        == s["valid_until"]
        and a.h(window["mapping_sha256"])
        and type(window["uncertainty_ns"]) is int
        and window["uncertainty_ns"] > 0,
        "V2_CLOCK",
    )
    error = window["uncertainty_ns"]
    valid = [start, end, window["overhead_ns"]]
    n.interval([now - error, now + error], valid)
    return dict(
        valid=valid,
        uncertainty_ns=error,
        gate_sha256=digest(gate),
        grant_nonce=binding["grant_nonce"],
        **({"queue_policy_sha256": digest(n.QUEUE)} if n.queued(s) else {}),
    )


def attach_gate(run: Any, launch: Any) -> None:
    """Reopen on every node role without moving either origin."""
    identity = run.environment_gate_sha256
    gate = a.parse(
        run.original(launch.gate_path(run.s, identity), limit=launch.MAX_BYTES)
    )
    binding = launch.validate_binding(
        run.record("software_review")["environment_gate_binding"], run.s
    )
    need(
        digest(gate) == identity
        and gate["selection_sha256"] == digest(run.s)
        and gate["source_git_sha"] == run.s["source_sha"]
        and gate["source_tree"] == os.environ.get("STAGE12_RA_OBSERVED_TREE"),
        "V2_GATE",
    )
    clock = gate_clock(run.s, gate, binding, time.time_ns())
    from stage12_ra_g1_enrollment import HEAD_READ

    run.read_charge(1, HEAD_READ)
    n.require_native_release(
        BOUNDED, selection=run.s, gate=gate, clock=clock, node=True
    )
    ack = pinned_ack(run, identity)
    now = utc(clock)
    need(ack["nonce"] == clock["grant_nonce"][:32], "V2_NONCE")
    need(
        os.environ.get("STAGE12_RA_HANDOFF_STOP_NS")
        == str(handoff_stop(ack["entered"], clock)),
        "V2_HANDOFF",
    )
    if run.stage in ("ready", "collect", "bind"):
        check_ack(
            run.s,
            ack,
            job=int(os.environ["SLURM_JOB_ID"]),
            gate=identity,
            now=now,
            valid=clock["valid"],
        )
    else:
        need(
            ack["selection"] == digest(run.s)
            and ack["gate"] == identity
            and ack["job"] == int(os.environ["SLURM_JOB_ID"]),
            "V2_ACK",
        )
    run.v2_admitted = now
    run.v2_gate = clock
    run.v2_ack = ack
    cutoff = handoff_stop(ack["entered"], clock) + clock["uncertainty_ns"]

    def check() -> None:
        t = utc(clock)
        remaining = max(0, (run.started + 8160 * S - time.monotonic_ns() + S - 1) // S)
        n.interval(t, clock["valid"], 2840 + remaining)
        need(t[1] < cutoff, "V2_HANDOFF")

    run.v2_check = check
    run.check()


def check_chain(s: dict[str, Any], ack: dict[str, Any], boot: dict[str, Any], review: dict[str, Any], decision: Any, data: dict[str, Any], integration: Any, context: dict[str, Any]) -> str:
    """Read-only join used at terminal verification and again on retained originals."""
    need(
        data["configuration"]["resource_execution"] == boot["resource_execution"]
        and data["source_sha"] == s["source_sha"]
        and data["scope"] == a.SCOPE
        and digest(context) == boot["resource_execution"]["supervisor_context_sha256"]
        and context["slurm_job_id"] == ack["job"]
        and context["selection_sha256"] == s["resource_selection_sha256"]
        and context["run_nonce"] == s["intent_id"]
        and integration["configuration_sha256"] == digest(data["configuration"])
        and integration["source_files"] == s["source_files"]
        and can(review) == can(factual(s, boot, ack))
        and can(decision) == can(order(s, review, data, digest(integration))),
        "V2_CHAIN",
    )
    return digest(decision)


def supervisor_input(
    raw: bytes, *, job: int, source: Any, selection: str, review: str, context: dict[str, Any], resource: dict[str, Any], handoff: Any
) -> Any:
    """The supervisor supplies its own hashes, never any controller originals."""
    decision = a.parse((os.environ["STAGE12_RA_ORDER"] + "\n").encode())
    worker_input(
        decision,
        raw,
        pin=os.environ["STAGE12_RA_ORDER_SHA"],
        job=job,
        source=source,
        selection=selection,
        review=review,
        factual_sha=os.environ["STAGE12_RA_FACT_SHA"],
        issued=True,
    )
    need(
        context["slurm_job_id"] == job
        and decision["context"] == digest(context)
        and decision["resource"] == digest(resource) == context["selection_sha256"]
        and handoff["original"]["allocation_selection_sha256"] == selection
        and resource["rep_admin_budget_adoption_sha256"] == digest(n.queue_terms()),
        "V2_HANDOFF",
    )
    return decision


def handoff_stop(entered: Sequence[Any], clock: dict[str, Any]) -> Any:
    start, end, extra = clock["valid"]
    error = clock["uncertainty_ns"]
    need(type(error) is int and error > 0, "V2_CLOCK")
    n.interval(entered, (start, end, extra), 11220)
    expiry = end - extra - 2840 * S
    return (expiry if allocated(clock) else min(entered[0] + 8400 * S, expiry)) - error


def worker_time(now: Any) -> None:
    stop = os.environ.get("STAGE12_RA_HANDOFF_STOP_NS", "")
    need(
        stop.isascii() and stop.isdecimal() and len(stop) <= 19 and now < int(stop),
        "V2_HANDOFF",
    )


def deliver(control: Any, directory: Path, s: dict[str, Any], receipt_pin: Any, clock: dict[str, Any], now: Any) -> bytes:
    """Controller transport payload only. No private file path in this record."""
    n.require_native_release(
        BOUNDED, selection=s, root=directory, clock=clock, submitting=True
    )
    bracket(time.time_ns(), clock, 11220)
    ack = delivery_record(control, directory, s, receipt_pin, clock, now)
    control.record(directory / ACK, ack)
    return can(ack)


def delivery_record(control: Any, directory: Path, s: dict[str, Any], receipt_pin: Any, clock: dict[str, Any], now: Any) -> Any:
    ack = controller_ack(control, directory, s, receipt_pin)
    check_ack(
        s, ack, job=ack["job"], gate=clock["gate_sha256"], now=now, valid=clock["valid"]
    )
    verify_intent(control, directory, s, clock)
    need(ack["nonce"] == clock["grant_nonce"][:32], "V2_NONCE")
    need(len(can(ack)) <= 4096, "V2_ACK")
    return ack


def reopen_chain(s: dict[str, Any], read: Callable[..., Any], data: dict[str, Any], context: dict[str, Any], expected_ack: Any, *, state: dict[str, Any] | None=None) -> Any:
    """Join original records under a caller's existing reader and budget."""
    from types import SimpleNamespace

    paths = s["paths"]
    root = Path(paths["allocation_root"])
    boot = Path(paths["bootstrap"])
    manifest = read(boot / "manifest.record", limit=65536)
    captured = a.validate_bootstrap_originals(
        SimpleNamespace(s=s), read(boot / "bootstrap.record", limit=4 * M), manifest
    )
    captured["manifest_sha256"] = sha(manifest)

    def get(path: Path, limit: int=65536) -> Any:
        return a.parse(read(Path(path), limit=limit))

    ack = get(Path(paths["records"]) / ACK, 4096)
    need(can(ack) == can(expected_ack), "V2_ACK")
    identity = check_chain(
        s,
        ack,
        captured,
        get(paths["review"]),
        get(paths["release"]),
        data,
        get(Path(paths["binding"]) / "integration_review.binding.json", 4 * M),
        context,
    )
    if state is not None:
        h = get(paths["tail"], M)["handoff"]
        need(
            h["order"] == identity
            and h["ack"] == digest(ack)
            and h["job"] == ack["job"],
            "V2_CLOSURE",
        )
        waits = [
            get(root / "collector.wait.record"),
            get(root / "binder.wait.record"),
            get(paths["worker_return"]),
        ]
        pids = [
            get(root / (name + "_resources") / "admin_binding.record")["process_pid"]
            for name in ("collector", "binder")
        ]
        pids.append(waits[-1]["pid"])
        n.check_waits(s, context, waits, pids, state, origin_ns=h["origin_ns"])
    return identity


def view(reader: Any, path: Path, limit: int=65536) -> Any:
    from stage12_ra_g1_terminal_parent import read_original

    return a.parse(read_original(Path(path), reader, limit))


def capture(s: dict[str, Any], ack: dict[str, Any], accounting: Any, clock: dict[str, Any]) -> str:
    """Replay the single original B observation. No polling, status inference or new query."""
    import stage12_ra_g1_native_post as post

    queued = timing(s, clock)
    first, last = accounting["first"], accounting["last"]
    check_ack(
        s,
        ack,
        job=accounting["job"],
        gate=clock["gate_sha256"],
        now=first,
        valid=clock["valid"],
    )
    need(
        accounting["role"] == "B"
        and accounting["nonce"] == ack["nonce"]
        and ack["nonce"] == clock["grant_nonce"][:32]
        and accounting["earliest"] == ack["submitted"][0]
        and accounting["joined_by"] == ack["finished"][1]
        and (queued or last[1] < ack["entered"][0] + 8400 * S),
        "V2_CAPTURE",
    )
    n.interval(last, clock["valid"], 2840)
    bracket(accounting["entry"][1], clock, 2840)
    bracket(accounting["closed"][1], clock, 2820)
    post.check_observations(b_job=ack["job"], **accounting)
    need(
        accounting["operations"][0][0]["deadline_mono_ns"]
        <= accounting["entry"][0] + 15 * S,
        "V2_CAPTURE",
    )
    # A zero shell exit includes the final sync. Require even the upper edge
    # of the scheduler's one-second batch cell to precede the handoff stop.
    (batch,) = [
        r
        for r in accounting["operations"][-1][0]["facts"]["rows"]
        if r["job_id_raw"] == str(ack["job"]) + ".batch"
    ]
    upper = batch["end_epoch_ns"] + S - 1 + clock["uncertainty_ns"]
    need(queued or upper < ack["entered"][0] + 8400 * S, "V2_HANDOFF")
    n.interval([upper, upper], clock["valid"], 2840)
    return digest(dict(ack=digest(ack), accounting=accounting))


def bracket(epoch: int, clock: dict[str, Any], reserve: int) -> Any:
    error = clock["uncertainty_ns"]
    need(type(error) is int and error > 0, "V2_CLOCK")
    at = [epoch - error, epoch + error]
    n.interval(at, clock["valid"], reserve)
    return at


def post_originals(reader: Any, s: dict[str, Any], plan: dict[str, Any], controller: Any, *, entry: Sequence[Any]) -> Any:
    """Constructor and transaction both reopen originals under external pins."""
    import stage12_ra_g1_native_post as post
    from stage12_ra_g1_terminal_parent import read_original

    clock, root = controller["clock"], controller["root"]
    ack = controller_ack(reader, root, s, controller["receipt"])
    need(
        read_original(root / ACK, reader, 4096) == can(ack)
        and view(reader, root / "confirmed")
        == dict(gate=ack["gate"], job=ack["job"], selection=digest(s), ack=digest(ack)),
        "V2_ACK",
    )
    verify_intent(reader, root, s, clock)
    account = view(reader, root / "B.capture", M)
    debit = view(reader, root / "B.intent")
    need(
        can(account["entry"]) == can(debit["entry"])
        and debit["units"] == 4
        and debit["ack"] == digest(ack)
        and debit["trigger"] == controller["trigger"]
        and a.h(debit["trigger"])
        and account["closed"][1] <= entry[0],
        "V2_CAPTURE",
    )
    closure_pin = verify_closure(reader, root, s, ack, controller, account)
    need(
        debit["closure"] == closure_pin
        and debit["trigger"] == digest(return_scope(s, ack, closure_pin)),
        "V2_CLOSURE",
    )
    check_queries(reader, root, account)
    terminal = capture(s, ack, account, clock)
    need(terminal == controller["terminal"], "V2_CAPTURE")
    post.post_join(
        plan,
        s,
        source=s["source_sha"],
        job=ack["job"],
        terminal_sha256=terminal,
        validity=clock["valid"],
        now=entry,
    )
    return ack


def export_cohort(plan: dict[str, Any], role: Any, entry_epoch_ns: int) -> None:
    """Pre-data check on the export node. No local controller or ledger here."""
    import stage12_ra_g1_native_post as post
    import stage12_ra_g1_environment_launch as launch

    work = plan["original_workload"]
    s = view(role, work["selection_path"], M)
    need(digest(s) == work["selection_sha256"] and selected(s), "V2_SELECTION")
    a.validate_selection(s)
    root = Path(s["paths"]["records"])
    ack = view(role, root / ACK, 4096)
    identity = ack["gate"]
    gate = view(role, launch.gate_path(s, identity), launch.MAX_BYTES)
    review = view(role, root / (s["records"]["software_review"] + ".record"), 16384)
    need(
        digest(gate) == identity
        and digest(review) == s["records"]["software_review"]
        and gate["selection_sha256"] == digest(s),
        "V2_GATE",
    )
    binding = launch.validate_binding(review["environment_gate_binding"], s)
    clock = gate_clock(s, gate, binding, time.time_ns())
    n.require_native_release(
        BOUNDED,
        plan=plan,
        selection=s,
        gate=gate,
        clock=clock,
        node=True,
        export_entry=entry_epoch_ns,
    )
    bracket(entry_epoch_ns, clock, 2820)
    bracket(time.time_ns(), clock, 2820)
    post.cohort(
        plan,
        s,
        source=s["source_sha"],
        job=ack["job"],
        terminal_sha256=plan["originals"][0]["terminal_sha256"],
        validity=clock["valid"],
    )
    need(
        ack["nonce"] == clock["grant_nonce"][:32]
        and type(ack["job"]) is int
        and ack["job"] != int(os.environ["SLURM_JOB_ID"])
        and role.epoch_end
        == clock["valid"][1] - clock["valid"][2] - clock["uncertainty_ns"] - 1040 * S,
        "V2_EXPORT",
    )
    for private in ("B_SUBMISSION.record", "receipt", "response", "intent", "ledger"):
        role.check()
        try:
            (root / private).lstat()
        except FileNotFoundError:
            continue
        raise RuntimeError("V2_PRIVATE")


def check_export(ack: dict[str, Any], plan: dict[str, Any], observation: dict[str, Any], terminal: dict[str, Any], clock: dict[str, Any]) -> None:
    import stage12_ra_g1_native_post as post

    job = terminal["job_id"]
    need(
        observation["role"] == ("POST_RETURN" if allocated(clock) else "POST_B")
        and observation["job"] == job != ack["job"]
        and observation["nonce"] == plan["nonce"]
        and terminal["terminal_sha256"] == digest(observation)
        and terminal["kind"] == "SLURM_TERMINAL"
        and terminal["scheduler_state"] == "COMPLETED"
        and terminal["exit_code"] == terminal["signal"] == 0,
        "V2_EXPORT",
    )
    bracket(observation["entry"][1], clock, 1040 if allocated(clock) else 2820)
    bracket(observation["earliest"], clock, 2820)
    bracket(observation["closed"][1], clock, 1020)
    if observation["first"] is observation["last"] is None:
        post.check_export_accounting(b_job=ack["job"], **observation)
    else:
        post.check_observations(b_job=ack["job"], **observation)


def inspect_retained(role: Any, retained: Any, plan: dict[str, Any], proof: dict[str, Any], controller: Any) -> None:
    """Same independent role and budget through all reads and final marker."""
    import stage12_ra_g1_native_post as post
    from stage12_ra_g1_terminal_parent import read_original

    post.direct.verify_phase(
        role,
        controller["root"],
        "transfer",
        plan,
        digest(proof["export_terminal"]),
        retained,
        can(proof),
    )
    original = retained / "mirror" / "originals"
    s = view(role, original / "records" / "FINAL_SELECTION.record", M)
    need(
        selected(s) and digest(s) == plan["original_workload"]["selection_sha256"],
        "V2_SELECTION",
    )
    clock = controller["clock"]
    ack, obs, command = reopen_export(
        role, s, plan, controller, proof["export_terminal"]
    )
    exported = proof["export"]
    export_clocks(ack, obs, exported, clock)
    need(
        exported["submission_seal"] == controller["post_seal"]
        and proof["export_terminal"]["job_id"] == exported["export_job_id"]
        and exported["entry_epoch_ns"]
        <= exported["completed_epoch_ns"]
        <= obs["closed"][1]
        and exported["completed_epoch_ns"]
        < exported["export_end_epoch_ns"]
        == command["export_end"]
        and (allocated(clock) or command["export_end"] <= obs["entry"][1] + 1800 * S)
        and obs["closed"][1] <= proof["entry_epoch_ns"]
        and proof["completed_epoch_ns"] - proof["entry_epoch_ns"] < 900 * S
        and digest(proof) == controller["recovery"]
        and can(proof)
        == read_original(retained / "DIRECT_RECOVERY_RESULT.record", role, M),
        "V2_RECOVERY",
    )
    bracket(proof["entry_epoch_ns"], clock, 1020)

    def read(path: Any, *, limit: int) -> Any:
        path = Path(path)
        for label, key in (("records", "records"), ("allocation", "allocation_root")):
            root = Path(s["paths"][key])
            if path.is_relative_to(root) and ".." not in path.parts:
                return read_original(
                    original / label / path.relative_to(root), role, limit
                )
        raise RuntimeError("V2_PRIVATE")

    def record(key: str, limit: int=65536) -> Any:
        return a.parse(read(s["paths"][key], limit=limit))

    data = record("input", 4 * M)
    reopen_chain(
        s, read, data, record("context"), ack, state=record("supervisor_state")
    )
    result = proof["workload_verification"]
    need(
        result["complete"] is True
        and result["first_failure"] is None
        and result["required_for_B_acceptance"] is True,
        "V2_INCOMPLETE",
    )
    actual = result["proof"]
    post.direct._coverage_workload_shape(actual)
    post.check_phase_evidence(actual)
    summary = a.parse(read(Path(s["paths"]["output"]) / "summary.json", limit=M))
    tail = record("tail", M)
    need(
        digest(tail) == controller["tail"]
        and digest(record("supervisor_state")) == controller["state"],
        "V2_CLOSURE",
    )
    need(
        actual["input_sha256"]
        == digest(data)
        == tail["input_sha256"]
        == controller["input"]
        and actual["allocation_selection_sha256"]
        == digest(s)
        == tail["selection_sha256"]
        and actual["source_sha"] == s["source_sha"]
        and actual["summary_sha256"] == digest(summary) == tail["summary_sha256"]
        and summary["complete"] is True
        and 106 <= summary["attempts"] <= 107
        and all(
            actual[k] == summary[k] == tail[k]
            for k in (
                "qualification_outcome",
                "administrative_monitor_coverage_complete",
                "ap_coverage_complete",
            )
        ),
        "V2_RESULT",
    )
    bracket(time.time_ns(), clock, 0)
    role.check()


def export_command(s: dict[str, Any], plan: dict[str, Any], entry: Sequence[Any], clock: dict[str, Any]) -> dict[str, Any]:
    """Render the direct exporter from a previously checked B terminal capture."""
    import shlex
    import stage12_ra_g1_native_post as post
    from stage12_ra_g1_task_assets.b_nonwaiting_commands import (
        NATIVE_PYTHON,
        selected_native_layout,
    )

    (original,) = plan["originals"]
    lower, upper = bracket(entry[1], clock, 2820)
    post.post_join(
        plan,
        s,
        source=s["source_sha"],
        job=original["job_id"],
        terminal_sha256=original["terminal_sha256"],
        validity=clock["valid"],
        now=[lower, upper],
    )
    need(selected(s), "V2_SELECTION")
    layout = selected_native_layout(s["paths"])
    base = Path(layout["controlled_parent"])
    nonce = plan["nonce"]
    catalog = base / ("stage12_direct_catalog_" + nonce)
    output = base / ("stage12_direct_export_" + nonce)
    source = layout["source"]
    start, end, extra = clock["valid"]
    stop = (
        end - extra - 1040 * S
        if timing(s, clock)
        else min(lower + 1800 * S, end - extra - 1020 * S)
    ) - clock["uncertainty_ns"]
    submit_stop = min(stop, end - extra - 2820 * S - clock["uncertainty_ns"] - 999)
    if allocated(clock):
        submit_stop = min(submit_stop, lower + 880 * S - clock["uncertainty_ns"] - 999)
    need(start <= lower and upper < submit_stop, "V2_WINDOW")
    env: dict[str, Any] = dict(
        SOURCE=source,
        SHA=s["source_sha"],
        PYTHON=NATIVE_PYTHON,
        PLAN=str(catalog / "controls" / "plan.record"),
        PLAN_SHA=digest(plan),
        OUTPUT=str(output),
        WINDOW_END_NS=end,
        EXPORT_END_NS=stop,
    )
    prefix = "\n".join(
        "export STAGE12_DR_" + k + "=" + shlex.quote(str(v)) for k, v in env.items()
    )
    prefix += (
        '\ntest ! -e "$STAGE12_DR_OUTPUT" && test ! -L "$STAGE12_DR_OUTPUT" || exit 2'
    )
    args = [
        "sbatch",
        "--parsable",
        "--no-requeue",
        "--account=footprint",
        "--partition=general1",
        "--nodes=1",
        "--ntasks=1",
        "--cpus-per-task=2",
        "--mem=4G",
        "--time=00:30:00",
        "--job-name=safe-stage12-direct-export",
        "--comment=s12-direct-" + nonce + "-" + digest(plan),
        "--chdir=" + source,
        "--output=" + plan["export_logs"][0]["path"],
        "--error=" + plan["export_logs"][1]["path"],
        str(Path(source) / n.POST_SHELL),
    ]
    return dict(
        argv=n.wire.submission_argv(prefix, args, nonce, submit_stop, 1800),
        deadline=submit_stop,
        export_end=stop,
        output=str(output),
    )


def begin_export(control: Any, s: dict[str, Any], plan: dict[str, Any], controller: Any) -> tuple[Any, Any]:
    """Return one prepaid command and its single-use joined-response callback."""
    entry = (time.monotonic_ns(), time.time_ns())
    pid = os.getpid()
    clock, root = controller["clock"], controller["root"]
    provisioned()
    charge(control)
    n.require_native_release(BOUNDED, selection=s, controller=controller, plan=plan)
    a.validate_selection(s)
    at = bracket(entry[1], clock, 2820)
    ack = post_originals(control, s, plan, controller, entry=at)
    command = export_command(s, plan, entry, clock)
    control.end = min(control.end, entry[0] + 880 * S)
    control.epoch_end = min(control.epoch_end, command["deadline"])
    control.check()
    argv_hash = sha(json.dumps(command["argv"]).encode())
    pin = digest(plan)
    control.record(
        root / "POST.intent",
        dict(
            entry=list(entry),
            plan=pin,
            owner=pid,
            ack=digest(ack),
            argv=argv_hash,
            units=4,
        ),
    )
    consumed = False

    def check(now: Any, reserve: int) -> None:
        control.check()
        n.require_native_release(BOUNDED, plan=plan, controller=controller)
        need(
            os.getpid() == pid
            and entry[0] <= time.monotonic_ns() < entry[0] + 880 * S
            and entry[1] <= now < command["export_end"]
            and digest(plan) == pin,
            "V2_TRANSACTION",
        )
        bracket(now, clock, reserve)

    check(time.time_ns(), 2820)

    def finish(response: dict[str, Any]) -> tuple[Any, Any, Any]:
        nonlocal consumed
        need(not consumed, "V2_SPENT")
        consumed = True
        control.record(root / "POST.response", response, maximum=M)
        check(time.time_ns(), 2820)
        closed = [time.monotonic_ns(), time.time_ns()]
        check_submission(ack, plan, response, entry, closed, command, clock)
        binding = export_binding(ack, plan, response, entry, closed, command, control)
        path, payload = export_admission(plan, binding)
        # One scoped private acknowledgement. The original response stays here.
        pending = True

        def confirm_export(original: Any) -> Any:
            nonlocal pending
            need(pending, "V2_SPENT")
            pending = False
            check(time.time_ns(), 2820)
            need(type(original) is bytes and original == payload, "V2_READBACK")
            check_delivery_usage(binding, control)
            need(
                binding["response"] == digest(response)
                and binding["command"] == digest(command),
                "V2_TRANSACTION",
            )
            control.record(root / "POST.sealed", binding)
            check(time.time_ns(), 2820)
            return binding

        return path, payload, confirm_export

    return command["argv"], finish


def export_paths(plan: dict[str, Any]) -> tuple[Any, Any]:
    # The validated B original fixes both the catalog and the sole output.
    base = Path(plan["selection_template"]["roots"][0]["path"]).parent
    head = base / ("stage12_direct_catalog_" + plan["nonce"]) / "controls"
    return head / "POST_ADMISSION.record", base / (
        "stage12_direct_export_" + plan["nonce"]
    )


def export_admission(plan: dict[str, Any], binding: dict[str, Any]) -> tuple[Any, bytes]:
    need(binding["plan"] == digest(plan), "V2_EXPORT")
    return export_paths(plan)[0], can(
        dict(plan=digest(plan), job=binding["job"], seal=digest(binding))
    )


def check_export_entry(plan: dict[str, Any], output: Path, job: int, raw: bytes) -> Any:
    record = a.parse(raw)
    need(
        type(job) is int
        and job > 0
        and job != plan["originals"][0]["job_id"]
        and type(record["job"]) is int
        and record == dict(plan=digest(plan), job=job, seal=record["seal"])
        and a.h(record["seal"])
        and output == export_paths(plan)[1],
        "V2_EXPORT",
    )
    return record["seal"]


def check_submission(ack: dict[str, Any], plan: dict[str, Any], response: dict[str, Any], entry: Sequence[Any], closed: Any, command: Any, clock: dict[str, Any]) -> None:
    """Check only same-process elapsed intervals and bounded absolute timestamps."""
    need(allocated(clock), "V2_CLOCK")
    op = response["operation"]
    job = response["job"]
    need(
        type(job) is int
        and job > 0
        and job != ack["job"]
        and entry[0]
        <= op["entry_mono_ns"]
        <= op["complete_mono_ns"]
        <= closed[0]
        < entry[0] + 880 * S
        and entry[1]
        <= response["earliest"]
        <= response["joined_by"]
        <= closed[1]
        < command["deadline"],
        "V2_TRANSACTION",
    )
    bracket(closed[1], clock, 2820)
    n.submission_original(
        response["stream"],
        op,
        sha(json.dumps(command["argv"]).encode()),
        plan["nonce"],
        command["deadline"],
        1800,
        job,
    )


# Reserve delivery/readback and the controller seal before exposing either.
# Allow one KiB each, two creations each and bytewise reads with EOF.
_CLIENT_LIMITS = dict(
    read_calls=262144, read_bytes=8 * 2**30, write_bytes=16 * 2**20, creations=128
)


_RECORD = dict(read_calls=1025, read_bytes=1024, write_bytes=1024, creations=2)


def check_delivery_usage(binding: dict[str, Any], control: Any) -> None:
    need(
        all(
            getattr(control, k) + extra <= binding["used"][k]
            for k, extra in _RECORD.items()
        ),
        "V2_LIMIT",
    )


def export_binding(ack: dict[str, Any], plan: dict[str, Any], response: dict[str, Any], entry: Sequence[int], closed: Any, command: Any, control: Any) -> Any:
    used = {k: getattr(control, k) + 2 * extra for k, extra in _RECORD.items()}
    need(all(used[k] <= v for k, v in _CLIENT_LIMITS.items()), "V2_LIMIT")
    value: dict[str, Any] = dict(
        plan=digest(plan),
        ack=digest(ack),
        job=response["job"],
        response=digest(response),
        entry=list(entry),
        closed=closed,
        command=digest(command),
        used=used,
    )
    need(len(can(value)) <= 1024, "V2_LIMIT")
    return value


def check_seal(reader: Any, controller: Any, ack: dict[str, Any], plan: dict[str, Any], response: dict[str, Any], intent: dict[str, Any], command: Any) -> Any:
    binding = view(reader, controller["root"] / "POST.sealed", 1024)
    check_submission(
        ack,
        plan,
        response,
        intent["entry"],
        binding["closed"],
        command,
        controller["clock"],
    )
    need(
        digest(binding) == controller["post_seal"]
        and binding
        == dict(
            plan=digest(plan),
            ack=digest(ack),
            job=response["job"],
            response=digest(response),
            entry=intent["entry"],
            closed=binding["closed"],
            command=digest(command),
            used=binding["used"],
        )
        and intent["plan"] == digest(plan)
        and intent["ack"] == digest(ack)
        and intent["argv"] == response["operation"]["argv_sha256"]
        and intent["units"] == 4,
        "V2_TRANSACTION",
    )
    return binding


def return_debit(binding: dict[str, Any], entry: Sequence[int]) -> dict[str, Any]:
    return dict(
        trigger=digest(
            dict(scope="ONE_POST_RETURN", seal=digest(binding), job=binding["job"])
        ),
        entry=list(entry),
        units=4,
    )


def carry(control: Any, used: Any) -> None:
    need(used.keys() == _CLIENT_LIMITS.keys(), "V2_LIMIT")
    for key, limit in _CLIENT_LIMITS.items():
        need(
            type(used[key]) is int and 0 < used[key] <= limit - getattr(control, key),
            "V2_LIMIT",
        )
    for key in used:
        setattr(control, key, getattr(control, key) + used[key])


def _post_return(control: Any, s: dict[str, Any], plan: dict[str, Any], controller: Any, trigger: Any) -> tuple[Any, Any, Any, Any, Any]:
    """Explicit later return only. Reopen the prepaid identity before the sole query."""
    entry = [time.monotonic_ns(), time.time_ns()]
    clock, root = controller["clock"], controller["root"]
    provisioned()
    restore(control, controller)
    n.require_native_release(BOUNDED, selection=s, controller=controller, plan=plan)
    bracket(entry[1], clock, 1040)
    control.end = min(control.end, entry[0] + 20 * S)
    control.epoch_end = min(
        control.epoch_end,
        entry[1] + 20 * S,
        clock["valid"][1] - clock["valid"][2] - clock["uncertainty_ns"] - 1020 * S,
    )
    resume_debit(control, controller, trigger, entry)
    intent = view(control, root / "POST.intent")
    response = view(control, root / "POST.response", M)
    ack = controller_ack(control, root, s, controller["receipt"])
    command = export_command(s, plan, intent["entry"], clock)
    check_seal(control, controller, ack, plan, response, intent, command)
    return entry, ack, response, command, intent


def restore(control: Any, controller: Any) -> None:
    # The controller retains the seal AND its separate original digest.
    # No disk bootstrap of previous charges, even for an incomplete return.
    binding = controller["post_handoff"]
    need(digest(binding) == controller["post_seal"], "V2_TRANSACTION")
    carry(control, binding["used"])
    charge(control)


def resume_debit(control: Any, controller: Any, trigger: Any, entry: Sequence[Any]) -> None:
    binding = controller["post_handoff"]
    debit = return_debit(binding, entry)
    need(trigger == debit["trigger"] and binding["closed"][1] <= entry[1], "V2_TRIGGER")
    control.record(controller["root"] / "POST.return", debit)


def export_terminal(ack: dict[str, Any], plan: dict[str, Any], observation: dict[str, Any], response: dict[str, Any], clock: dict[str, Any], command: Any, entry: Sequence[Any]) -> Any:
    returned = allocated(clock)
    need(
        0 < len(observation["operations"]) <= (1 if returned else 15)
        and (
            entry[1]
            <= response["earliest"]
            <= response["joined_by"]
            <= observation["entry"][1]
            if returned
            else can(observation["entry"]) == can(entry)
        )
        and observation["joined_by"] < command["deadline"]
        and (returned or observation["closed"][1] < command["export_end"])
        and (
            observation["last"] is None
            or observation["last"][1] <= observation["closed"][1]
        )
        and entry[0]
        <= response["operation"]["entry_mono_ns"]
        <= response["operation"]["complete_mono_ns"]
        and (
            response["operation"]["complete_mono_ns"] < entry[0] + 880 * S
            if returned
            else response["operation"]["complete_mono_ns"]
            <= observation["operations"][0][0]["entered_mono_ns"]
        ),
        "V2_TRANSACTION",
    )
    job = observation["job"]
    need(
        all(response[k] == observation[k] for k in ("job", "earliest", "joined_by")),
        "V2_EXPORT",
    )
    n.submission_original(
        response["stream"],
        response["operation"],
        sha(json.dumps(command["argv"]).encode()),
        plan["nonce"],
        command["deadline"],
        1800,
        job,
    )
    terminal: dict[str, Any] = dict(
        kind="SLURM_TERMINAL",
        job_id=job,
        scheduler_state="COMPLETED",
        exit_code=0,
        signal=0,
        submission_sha256=digest(response),
        terminal_sha256=digest(observation),
    )
    check_export(ack, plan, observation, terminal, clock)
    return terminal


def reopen_export(reader: Any, s: dict[str, Any], plan: dict[str, Any], controller: Any, terminal: dict[str, Any]) -> tuple[Any, Any, Any]:
    root, clock = controller["root"], controller["clock"]
    intent = view(reader, root / "POST.intent")
    obs = view(reader, root / "POST.capture", M)
    entry = intent["entry"]
    check_queries(reader, root, obs)
    ack = post_originals(
        reader, s, plan, controller, entry=bracket(entry[1], clock, 2820)
    )
    command = export_command(s, plan, entry, clock)
    need(
        intent["plan"] == digest(plan)
        and intent["ack"] == digest(ack)
        and intent["units"] == 4
        and intent["argv"] == sha(json.dumps(command["argv"]).encode()),
        "V2_TRANSACTION",
    )
    need(
        obs["uid"] == controller["uid"] == plan["selection_template"]["source_uid"],
        "V2_UID",
    )
    response = view(reader, root / "POST.response", M)
    if timing(s, clock):
        binding = check_seal(reader, controller, ack, plan, response, intent, command)
        need(
            view(reader, root / "POST.return") == return_debit(binding, obs["entry"])
            and binding["closed"][1] <= obs["entry"][1],
            "V2_TRANSACTION",
        )
    expected = export_terminal(ack, plan, obs, response, clock, command, entry)
    need(
        can(expected) == can(terminal) == can(view(reader, root / "POST.closed"))
        and digest(expected) == controller["export"],
        "V2_TRANSACTION",
    )
    return ack, obs, command


def final_outcome(
    reader: Any, plan: dict[str, Any], proof: dict[str, Any], controller: Any, reopened: Any, review: dict[str, Any], report: bytes, manifest: bytes, outcome: dict[str, Any]
) -> Any:
    """Join externally reviewed publications with the original reopen. Never issue one."""
    import stage12_ra_g1_native_post as post

    from stage12_ra_g1_enrollment import publication_pins

    pins = publication_pins(plan, proof, reopened, review, report, manifest, outcome)
    charge(reader)
    n.require_native_release(
        BOUNDED, plan=plan, controller=controller, publication=pins
    )
    need(
        digest(proof) == controller["recovery"]
        and digest(reopened) == controller["inspection"]
        and can(review["reopen"]) == can(reopened)
        and digest(outcome) == controller["outcome"],
        "V2_PUBLICATION",
    )
    post.direct.verify_phase(
        reader,
        controller["root"],
        "inspection",
        plan,
        digest(proof),
        controller["review_output"],
        can(reopened),
    )
    post.check_publications(
        plan,
        proof,
        export_job=proof["export_terminal"]["job_id"],
        source=plan["software"]["source_git_sha"],
        selection_sha256=plan["original_workload"]["selection_sha256"],
        input_sha256=controller["input"],
        report=report,
        manifest=manifest,
        outcome=outcome,
        review=review,
        review_sha256=controller["review"],
    )
    reader.check()
    bracket(time.time_ns(), controller["clock"], 0)
    n.require_native_release(
        BOUNDED, plan=plan, controller=controller, publication=pins
    )
    reader.record(
        controller["root"] / "outcome.checked",
        dict(plan=digest(plan), recovery=digest(proof), outcome=digest(outcome)),
    )
    reader.check()
    bracket(time.time_ns(), controller["clock"], 0)
    n.require_native_release(
        BOUNDED, plan=plan, controller=controller, publication=pins
    )
    return outcome["ap_coverage_status"]


def return_scope(s: dict[str, Any], ack: dict[str, Any], link: Any) -> dict[str, Any]:
    return dict(
        scope="ONE_B_RETURN",
        job=ack["job"],
        ack=digest(ack),
        closure=link,
        selection=digest(s),
        source=s["source_sha"],
        nonce=ack["nonce"],
    )


def _b_return(control: Any, s: dict[str, Any], controller: Any, trigger: Any) -> tuple[Any, Any, Any]:
    """External owner-return binding, checked before the only permitted observation."""
    provisioned()
    charge(control)
    n.require_native_release(
        BOUNDED, selection=s, controller=controller, submitting=True
    )
    a.validate_selection(s)
    root, clock = controller["root"], controller["clock"]
    ack = controller_ack(control, root, s, controller["receipt"])
    verify_intent(control, root, s, clock)
    need(
        view(control, root / ACK, 4096) == ack
        and view(control, root / "confirmed")
        == dict(gate=ack["gate"], job=ack["job"], selection=digest(s), ack=digest(ack)),
        "V2_CAPTURE",
    )
    link = verify_closure(control, root, s, ack, controller)
    need(
        trigger == return_scope(s, ack, link)
        and digest(trigger) == controller["trigger"],
        "V2_TRIGGER",
    )
    entry = [time.monotonic_ns(), time.time_ns()]
    bracket(entry[1], clock, 2840)
    control.record(
        root / "B.intent",
        dict(
            entry=entry, ack=digest(ack), closure=link, trigger=digest(trigger), units=4
        ),
    )
    h = view(control, root / "tail.record", M)["handoff"]
    return entry, ack, h


def close_capture(control: Any, s: dict[str, Any], root: Path, ack: dict[str, Any], accounting: Any, clock: dict[str, Any]) -> Any:
    debit = view(control, root / "B.intent")
    need(
        can(accounting["entry"]) == can(debit["entry"])
        and debit["units"] == 4
        and debit["ack"] == digest(ack)
        and a.h(debit["trigger"]),
        "V2_CAPTURE",
    )
    control.record(root / "B.capture", accounting, maximum=M)
    terminal = capture(s, ack, accounting, clock)
    _, persisted, wall = accounting["operations"][0]
    need(
        time.monotonic_ns() < persisted + 5 * S and time.time_ns() < wall + 5 * S,
        "V2_CAPTURE",
    )
    need(
        accounting["closed"][0] <= time.monotonic_ns() < accounting["entry"][0] + 20 * S
        and accounting["closed"][1] <= time.time_ns() < accounting["entry"][1] + 20 * S,
        "V2_CAPTURE",
    )
    control.check()
    return terminal


def closure(run: Any, order_sha: str, context: dict[str, Any]) -> dict[str, Any]:
    from stage12_ra_g1_environment_launch import epoch_ns

    clock = run.v2_gate
    job = run.v2_ack["job"]
    need(
        context["slurm_job_id"] == job
        and pinned_ack(run, clock["gate_sha256"]) == run.v2_ack,
        "V2_CLOSURE",
    )
    boot = a.parse(run.original(Path(run.s["paths"]["bootstrap"]) / "bootstrap.record"))
    lo = epoch_ns(boot["created_utc"])
    first = bracket(lo, clock, 2840)
    first[1] += 999
    n.interval(first, clock["valid"], 2840)
    return dict(
        job=job,
        uid=context["worker_uid"],
        ack=digest(run.v2_ack),
        order=order_sha,
        origin_ns=run.started,
        first=first,
        last=run.v2_admitted,
    )


def verify_closure(reader: Any, root: Path, s: dict[str, Any], ack: dict[str, Any], controller: Any, account: Any=None) -> str:
    """Small original terminal records obtained on return, rejoined to the full mirror."""
    tail = view(reader, root / "tail.record", M)
    state = view(reader, root / "supervisor_state.record")
    h = tail["handoff"]
    need(
        digest(tail) == controller["tail"]
        and digest(state) == controller["state"]
        and tail["input_sha256"] == controller["input"]
        and a.h(h["order"])
        and tail["source_sha"] == state["source_sha"] == s["source_sha"]
        and tail["selection_sha256"] == state["selection_sha256"] == digest(s)
        and h["job"] == ack["job"]
        and h["ack"] == digest(ack)
        and h["uid"] == controller["uid"]
        and ack["finished"][1]
        <= h["first"][0]
        <= h["first"][1]
        <= h["last"][0]
        <= h["last"][1]
        and (n.queued(s) or h["last"][1] < ack["entered"][0] + 8400 * S)
        and tail["completed_mono_ns"] <= state["observed_mono_ns_lower"] + 9_999_999
        and state["version"] == "stage12_ra_g1_supervisor_terminal_intent_v1"
        and 0 < state["utility_invocations"] < 256
        and state["B_service_authority"] is False
        and state["exit_code"] == 0
        and state["python_invocations"] == 4
        and state["status"] == tail["status"] == "COMPLETE_REPRESENTATIVE_NO_SERVICE"
        and h["origin_ns"]
        <= tail["completed_mono_ns"]
        < tail["deadline_mono_ns"]
        <= state["deadline_mono_ns"]
        == h["origin_ns"] + 8160 * S
        and state["observed_mono_ns_lower"] + 10_000_000 < state["deadline_mono_ns"]
        and tail["workload_complete"] is True
        and type(tail["ap_coverage_complete"]) is bool
        and tail["administrative_monitor_coverage_complete"] is True
        and len(tail["administrative_terminal_records"]) == 3
        and len(tail["resource_terminal_records"]) == 5,
        "V2_CLOSURE",
    )
    if account is not None:
        need(
            all(account[k] == h[k] for k in ("job", "uid", "first", "last")),
            "V2_CLOSURE",
        )
    return digest([digest(tail), digest(state)])


def export_clocks(ack: dict[str, Any], observation: dict[str, Any], exported: Any, clock: dict[str, Any]) -> None:
    from stage12_ra_g1_native_post import check_observations

    # Slurm reports whole seconds. Use actual interior workload observations
    # for the batch-step join, and the entire export for the 900 s stop.
    start, end = exported["workload_interval_ns"]
    first = bracket(start, clock, 1020)
    last = bracket(end, clock, 1020)
    outer_start = bracket(
        exported["entry_epoch_ns"], clock, 2820 if allocated(clock) else 1020
    )
    outer_end = bracket(
        exported["completed_epoch_ns"], clock, 1040 if allocated(clock) else 1020
    )
    need(outer_start[1] <= first[0] <= last[1] <= outer_end[0], "V2_EXPORT")
    need(
        exported["export_job_id"] == observation["job"]
        and outer_end[1] < exported["export_end_epoch_ns"]
        and outer_end[1] - outer_start[0] < 900 * S,
        "V2_EXPORT",
    )
    check_observations(b_job=ack["job"], **dict(observation, first=first, last=last))


def check_queries(reader: Any, root: Path, obs: Any) -> None:
    need(
        obs["role"] in ("B", "POST_B", "POST_RETURN")
        and 0
        < len(obs["operations"])
        == len(obs["charges"])
        <= (15 if obs["role"] == "POST_B" else 1),
        "V2_CAPTURE",
    )
    for i, (operation, _, _) in enumerate(obs["operations"]):
        label = f"TERMINAL_QUERY_{i + 1:02d}"
        base = obs["role"] + "." + label
        need(
            view(reader, root / (base + ".spent"))
            == dict(
                job=obs["job"],
                nonce=obs["nonce"],
                entry=list(obs["entry"]),
                label=label,
                units=4,
            )
            and can(view(reader, root / (base + ".record"), n.wire.QUERY_RECORD_BYTES))
            == can(operation),
            "V2_CAPTURE",
        )


@contextmanager
def query_window(control: Any, entry: Sequence[Any], role: Any) -> Iterator[Any]:
    """Nested query stop. The original controller and all its charges survive."""
    need(role in ("B", "POST_B", "POST_RETURN"), "V2_CAPTURE")
    end, epoch_end = control.end, control.epoch_end
    if role in ("B", "POST_RETURN"):
        control.end = min(end, entry[0] + 15 * S)
        control.epoch_end = min(epoch_end, entry[1] + 15 * S)
    try:
        # Check before reserving, after the exclusive debit and during I/O.
        control.check()
        yield
        control.check()
    finally:
        control.end, control.epoch_end = end, epoch_end


def start_capture(control: Any, s: dict[str, Any], controller: Any, trigger: Any) -> Any:
    return _capture_once(control, s, controller, trigger, None)


def start_post_capture(control: Any, s: dict[str, Any], plan: dict[str, Any], controller: Any, trigger: Any) -> Any:
    need(plan is not None, "V2_EXPORT")
    assert plan is not None
    return _capture_once(control, s, controller, trigger, plan)


def _capture_once(control: Any, selection: dict[str, Any], controller: Any, trigger: Any, plan: dict[str, Any] | None) -> Any:
    """No query API takes a caller-selected job, nonce, clock or budget."""
    charges: list[Any]
    root, clock, uid = controller["root"], controller["clock"], controller["uid"]
    if plan is None:
        entry, ack, handoff = _b_return(control, selection, controller, trigger)
        role, job, nonce = "B", ack["job"], ack["nonce"]
        earliest, joined_by = ack["submitted"][0], ack["finished"][1]
        first, last = handoff["first"], handoff["last"]
    else:
        entry, ack, response, command, intent = _post_return(
            control, selection, plan, controller, trigger
        )
        role, job, nonce = "POST_RETURN", response["job"], plan["nonce"]
        earliest, joined_by = response["earliest"], response["joined_by"]
        first = last = None
    bank = n.wire.new_query_bank(normal_slots=16, cancellation_slots=0)
    charges, operations = [], []
    origin, epoch = entry
    horizon = 20 * S
    pid = os.getpid()
    control.end = min(control.end, origin + horizon)
    control.epoch_end = min(control.epoch_end, epoch + horizon)

    def guard() -> None:
        n.require_native_release(
            BOUNDED, plan=plan, controller=controller, selection=selection
        )
        bracket(time.time_ns(), clock, 2820 if plan is None else 1020)
        control.check()
        need(os.getpid() == pid, "V2_TRANSACTION")

    label = "TERMINAL_QUERY_01"
    base = role + "." + label

    def debit_query(name: str, units: Any) -> None:
        guard()
        need((name, units) == (label, 4) and not charges, "V2_CAPTURE")
        control.record(
            root / (base + ".spent"),
            dict(job=job, nonce=nonce, entry=list(entry), label=label, units=units),
        )
        charges.append([label, units])
        guard()

    def retain_query(name: str, record: dict[str, Any]) -> None:
        need(name == label + ".record" and len(charges) == 1, "V2_CAPTURE")
        control.record(root / (base + ".record"), record)

    guard()
    with query_window(control, entry, role):
        result = n.wire.run_query(
            n.wire.query_argv(job, nonce),
            n.wire.QueryParser(job, nonce, uid),
            control,
            retain_query,
            label,
            debit_query,
            bank=bank,
        )
    wall = time.time_ns()
    op = view(control, root / (base + ".record"), n.wire.QUERY_RECORD_BYTES)
    operations.append([op, result["query_persistence_return_mono_ns"], wall])
    guard()
    need(
        result["status"] == "AUTHORITATIVE_TERMINAL"
        and result["all_completed_zero"] is True,
        "V2_TERMINAL",
    )
    obs: dict[str, Any] = dict(
        operations=operations,
        charges=charges,
        role=role,
        entry=list(entry),
        closed=[time.monotonic_ns(), time.time_ns()],
        job=job,
        nonce=nonce,
        uid=uid,
        earliest=earliest,
        joined_by=joined_by,
        first=first,
        last=last,
    )
    control.end = min(control.end, operations[0][1] + 5 * S)
    control.epoch_end = min(control.epoch_end, wall + 5 * S)
    if plan is None:
        terminal = close_capture(control, selection, root, ack, obs, clock)
    else:
        control.record(root / "POST.capture", obs, maximum=M)
        terminal = export_terminal(
            ack, plan, obs, response, clock, command, intent["entry"]
        )
        control.record(root / "POST.closed", terminal)
    guard()
    return terminal
