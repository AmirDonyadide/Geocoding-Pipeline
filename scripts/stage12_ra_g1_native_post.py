"""Native POST_B joins. Inspection only, without transport, grant or outcome writer."""
from __future__ import annotations

import hashlib
import base64
from pathlib import Path
import stage12_ra_g1_direct_recovery as _direct
from stage12_ra_g1_native import BOUNDED, check_terms
from stage12_ra_g1_native import M, NATIVE, S, allocation, can, digest, interval, joined, need, wire


from typing import Any
from collections.abc import Sequence

direct = _direct
def terminal_rows(stream: Any, *, job: int, uid: int, nonce: str, observed: Any, earliest: Any, first: Any, last: Any, scheduler_s: Any) -> Any:
    """Require the actual job, batch and extern originals. Preserve one-second cells."""
    parser = wire.QueryParser(job, nonce, uid)
    parser.feed(joined(stream))
    result = parser.finish(stream["exit"])
    need(
        result["status"] == "AUTHORITATIVE_TERMINAL" and result["all_completed_zero"] is True,
        "NATIVE_ACCOUNTING",
    )
    at = result["native_query_start_epoch_ns"]
    start = result["terminal"]["start_epoch_ns"]
    end = result["terminal"]["end_epoch_ns"]
    need(
        all(type(v) is int and v >= 0 for v in (earliest, *first, *last, *observed))
        and scheduler_s in (8400, 1800)
        and earliest <= start
        and end + S - start <= scheduler_s * S
        and end + S <= at
        and observed[0] <= at
        and at + 999 <= observed[1],
        "NATIVE_ACCOUNTING_TIME",
    )
    for row in result["rows"]:
        need(start <= row["start_epoch_ns"] <= row["end_epoch_ns"] <= end, "NATIVE_STEP_TIME")
        if row["job_id_raw"] == str(job) + ".batch":
            need(
                row["start_epoch_ns"] + S
                <= first[0]
                <= first[1]
                <= last[0]
                <= last[1]
                <= row["end_epoch_ns"],
                "NATIVE_STEP_TIME",
            )
    return result["rows"]


def observation_due(origin: Any, previous: Any, start: int, persisted: Any, index: int) -> None:
    """Absolute watch. No fresh 1,800 s horizon at submit, export or return."""
    need(
        all(type(n) is int and n >= 0 for n in (origin, start, persisted, index))
        and 0 <= index < 15
        and (
            (previous is None and index == 0)
            or (type(previous) is int and index > 0 and origin + 120 * (index - 1) * S <= previous)
        ),
        "POST_BANK",
    )
    due = origin if previous is None else previous + 120 * S
    need(
        due <= start
        and start + 15 * S < origin + 1800 * S
        and start <= persisted < start + 15 * S
        and persisted < origin + 1800 * S,
        "POST_WATCH",
    )


def watch_offsets(first: Any) -> list[Any]:
    """Earliest possible starts under exact cadence. Does not schedule reads."""
    need(type(first) is int and first >= 0, "POST_WATCH")
    return [t for i in range(16) if (t := first + i * 120 * S) + 15 * S < 1800 * S]


def post_join(plan: dict[str, Any], selected: Any, *, source: Any, job: int, terminal_sha256: str, validity: Any, now: Any) -> None:
    """Shared constructor and transaction veto. Caller must separately reopen custody.

    Bind a proposed plan to exact B and all seven direct readers. No plan is issued.
    """
    interval(now, validity, 2820)
    cohort(plan, selected, source=source, job=job, terminal_sha256=terminal_sha256, validity=validity)


def cohort(plan: dict[str, Any], selected: Any, *, source: Any, job: int, terminal_sha256: str, validity: Any) -> None:
    """Repeat the same immutable join at actual export, without a new transaction clock."""
    check_terms(selected, validity)
    need(
        selected["version"] == allocation.REP_COVERAGE_VERSION
        and selected["scope"] == allocation.SCOPE
        and selected["rep_admin_budget_adoption"]["schema_version"] in (NATIVE, BOUNDED)
        and selected["source_sha"] == source
        and allocation.h(source, 40)
        and allocation.h(terminal_sha256)
        and type(job) is int
        and job > 0
        and plan["purpose"] == "POST_B"
        and plan["test_only"] is False
        and plan["window_end_epoch_ns"] == validity[1],
        "NATIVE_POST",
    )
    direct.validate_plan(plan)
    paths = selected["paths"]
    from stage12_ra_g1_task_assets.b_nonwaiting_commands import selected_native_layout

    selected_native_layout(paths)
    catalog = Path(paths["records"]).parent.parent / ("stage12_direct_catalog_" + plan["nonce"])
    need(
        all(
            not a.is_relative_to(b) and not b.is_relative_to(a)
            for a in (catalog,)
            for b in (Path(paths["allocation_root"]), Path(paths["records"]).parent)
        )
        and plan["export_logs"]
        == [
            dict(label="export_" + k, path=str(catalog / "logs" / ("export." + k)))
            for k in ("stdout", "stderr")
        ],
        "NATIVE_EXPORT_PATH",
    )
    original: dict[str, Any] = dict(
        role="B",
        job_id=job,
        source_git_sha=source,
        identity_kind="ALLOCATION_SELECTION",
        identity_sha256=digest(selected),
        terminal_sha256=terminal_sha256,
    )
    inventory = [r for r in selected["source_files"] if r["path"] in direct.DIRECT_CONSUMER_PATHS]
    template = plan["selection_template"]
    fifo = ["allocation/supervisor_wait.fifo"]
    need(
        plan["originals"] == [original]
        and plan["software"]
        == dict(
            source_git_sha=source,
            consumer_inventory=inventory,
            inventory_sha256=direct.consumer_digest(inventory),
        )
        and template["roots"]
        == [
            dict(label="allocation", path=paths["allocation_root"]),
            dict(label="records", path=paths["records"]),
        ]
        and template["external_files"] == []
        and template["required_logs"] == ["records/slurm.log", "records/slurm.err"]
        and plan["required_inert_fifos"] == plan["allowed_inert_fifos"] == fifo
        and plan["original_workload"]["selection_path"]
        == str(Path(paths["records"]) / "FINAL_SELECTION.record")
        and 0 < len(can(plan)) <= 65536,
        "NATIVE_COHORT",
    )


def _direct_prefixes(proof: dict[str, Any], review: dict[str, Any], files: Any, cap: Any, summary: dict[str, Any]) -> Any:
    """Reconcile the direct writers up to their immutable counter snapshots."""
    members = summary["members"]
    manifest = summary["manifest_bytes"]
    archive = files["archive"]
    runs = (members + cap["sort_records"] - 1) // cap["sort_records"]
    fan = cap["merge_fan_in"]
    need(fan > 1, "NATIVE_POST_SORT")
    spills, levels = runs, 1
    while runs > 1:
        runs = (runs + fan - 1) // fan
        spills += runs
        levels += 1

    # Each sorted generation carries exactly the same rows. The verified mirror
    # and independent opener both sort the shorter content-only projection.
    inert = proof["selection"]["inert_fifos"]
    fifo_bytes = sum(
        len(direct.tc.canonical(dict(**row, kind="FIFO_INERT", size=0, sha256=None)))
        for row in inert
    )
    v2 = proof["selection"]["scope"] != "TEST_ONLY_INVENTED" and len(proof["originals"]) == 1
    debit = direct.ledger_bytes() if v2 else 0
    published = review["reopen"]["counters"]["write_bytes"] - debit
    need(
        type(published) is int and 0 < published <= levels * manifest and published % levels == 0,
        "NATIVE_POST_SPILLS",
    )
    # Discovery and log transfers precharge four 64 KiB maxima. Other originals
    # have exact precharges. receive also creates a fresh archive and both lists.
    control = files["selection"] + files["workload"]
    export_bytes = archive + (3 * levels + 2) * manifest + control
    recovery_bytes = (
        4 * 65536
        + control
        + files["export"]
        + 2 * archive
        + 4 * manifest
        + summary["payload_bytes"]
        + fifo_bytes
        + published
    )
    labels = len(proof["selection"]["roots"]) + len(proof["selection"]["external_files"])
    expected = (
        (3 * spills + 6, export_bytes, archive, 3 * (members - labels)),
        (members + spills + 19 + int(bool(inert)) + 2 * v2, recovery_bytes + debit, archive, members),
        (spills + 1 + 2 * v2, published + debit, 0, members),
    )
    transferred = proof["transport_wire_bytes"]
    need(
        type(transferred) is int
        and sum(files.values()) + files["selection"] + files["export"]
        < transferred
        <= cap["wire_bytes"],
        "NATIVE_POST_TRANSFER",
    )
    return expected


def publication_costs(proof: dict[str, Any], review: dict[str, Any]) -> Any:
    """Necessary costs only. Prefix counters cannot attest actual final closure.

    The direct writers serialize their counters BEFORE _write and read_original.
    All three use ordinary Budget.claim, never the paired status_write allowance.
    Keep the final two entries and 32 KiB unavailable in each role.
    """
    cap = proof["selection"]["limits"]
    need(
        set(cap) == set(direct.parent.PRACTICAL)
        and all(type(v) is int and 0 < v <= direct.parent.PRACTICAL[k] for k, v in cap.items()),
        "NATIVE_POST_LIMITS",
    )
    opened = proof["archive_open"]
    summary = opened["summary"]
    files = {f["label"]: f["bytes"] for f in proof["transport"]["complete"]["files"]}
    need(all(type(v) is int and v >= 0 for v in files.values()), "NATIVE_POST_SIZE")
    archive = files["archive"]
    manifest = summary["manifest_bytes"]
    payload = summary["payload_bytes"]
    for key in ("members", "payload_bytes", "manifest_bytes"):
        value = summary[key]
        need(type(value) is int and 0 < value <= cap[key], "NATIVE_POST_SIZE")
    need(type(archive) is int and payload <= archive <= cap["wire_bytes"], "NATIVE_POST_SIZE")

    # open_retained_archive has four distinct buffered readers, each with EOF.
    # It reads before twice and after once. The mirror then rehashes its files
    # and compares against another before.original. No credit for buffering.
    def reads(size: int) -> Any:
        return (size + 65535) // 65536 + 1

    archive_calls = reads(archive) + 3 * reads(manifest)
    archive_bytes = archive + 3 * manifest
    need(
        type(proof["role_counters"]["read_bytes"]) is int
        and type(opened["actual_read_bytes"]) is int
        and archive_bytes <= opened["actual_read_bytes"] == proof["role_counters"]["read_bytes"],
        "NATIVE_POST_READS",
    )
    rows = (
        (proof["export"], "counters", proof["export"]["read_calls"], None, 65536),
        (proof, "role_counters", opened["actual_read_calls"], 262144, M),
        (review["reopen"], "counters", review["reopen"]["read_calls"], 131072, 65536),
    )
    prefixes = _direct_prefixes(proof, review, files, cap, summary)
    source_sizes = [r["bytes"] for r in proof["recovery_consumer_inventory"]]
    source_calls = sum(map(reads, source_sizes))
    source_size = sum(source_sizes)
    costs = []
    for index, (record, key, calls, call_cap, maximum) in enumerate(rows):
        counts = record[key]
        size = len(direct.tc.canonical(record))
        need(
            0 < size <= maximum
            and type(calls) is int
            and calls > 0
            and type(counts) is dict
            and set(counts)
            == {
                "read_bytes",
                "write_bytes",
                "operations",
                "scanned_entries",
                "creations",
                "wire_bytes",
            }
            and all(type(value) is int and 0 <= value <= cap[k] for k, value in counts.items()),
            "NATIVE_POST_COUNTERS",
        )
        need(
            (
                counts["creations"],
                counts["write_bytes"],
                counts["wire_bytes"],
                counts["scanned_entries"],
            )
            == prefixes[index],
            "NATIVE_POST_PREFIX",
        )
        if call_cap is not None:
            need(
                source_calls + archive_calls <= calls and calls + reads(size) <= call_cap,
                "NATIVE_POST_READS",
            )
        else:
            need(
                calls >= source_calls + sum(reads(files[k]) for k, _, _ in direct.ARTIFACTS)
                and counts["read_bytes"]
                >= source_size + sum(files[k] for k, _, _ in direct.ARTIFACTS) + 4 * payload,
                "NATIVE_POST_EXPORT",
            )
        if index == 1:
            # FreshReader and WireIn both debit decode. The archive is then
            # hashed and independently reopened. Preserve all those charges.
            need(
                counts["read_bytes"]
                >= source_size
                + archive_bytes
                + 3 * archive
                + proof["transport_wire_bytes"]
                + payload,
                "NATIVE_POST_TRANSFER",
            )
        if index == 2:
            need(
                counts["read_bytes"]
                >= source_size + archive_bytes + payload + manifest + counts["write_bytes"]
                and calls >= source_calls + archive_calls + reads(payload) + reads(manifest),
                "NATIVE_POST_MIRROR",
            )
        # At minimum two claims, one write iteration, one post-write check,
        # two checks per read and one final check. Export checks once more.
        read_cap = min(4 * 2**30, cap["read_bytes"]) if index == 2 else cap["read_bytes"]
        extra = int(index == 0)
        sealed = index > 0 and proof["selection"]["scope"] != "TEST_ONLY_INVENTED" and len(proof["originals"]) == 1
        marker = direct.ledger_bytes() if sealed else 0
        if sealed:
            need(calls + reads(size) + reads(marker) <= call_cap, "NATIVE_POST_SUFFIX")
        need(
            counts["creations"] + 1 + 2*sealed <= cap["creations"] - 2
            and counts["write_bytes"] + size + marker <= cap["write_bytes"] - 32768
            and counts["operations"] + 5 + extra + 2 * reads(size) <= cap["operations"]
            and counts["read_bytes"] + size + marker + 1 <= read_cap,
            "NATIVE_POST_SUFFIX",
        )
        costs.append(
            dict(
                record_bytes=size,
                minimum_reads=reads(size),
                maximum_success_reads=size + 1,
                maximum_success_operations=4 + extra + size + 2 * (size + 1),
                substituted_read_ceiling=maximum + 1,
            )
        )
    return costs


def check_publications(
    plan: dict[str, Any],
    proof: dict[str, Any],
    *,
    export_job: Any,
    source: Any,
    selection_sha256: str,
    input_sha256: str,
    report: Any,
    manifest: bytes,
    outcome: dict[str, Any],
    review: dict[str, Any],
    review_sha256: str,
) -> None:
    """Necessary final joins, not a substitute for direct.reopen_recovery or review."""
    need(
        all(type(blob) is bytes and 0 < len(blob) <= 4 * M for blob in (report, manifest)),
        "NATIVE_PUBLICATION_SIZE",
    )
    need(
        plan.get("test_only") is False
        and plan.get("purpose") == "POST_B"
        and type(export_job) is int
        and export_job > 0
        and export_job != plan["originals"][0]["job_id"]
        and allocation.h(input_sha256)
        and allocation.h(selection_sha256)
        and allocation.h(source, 40),
        "NATIVE_EXPORT",
    )
    direct.validate_plan(plan)
    direct.validate_recovery_proof(
        proof,
        review=review,
        expected_plan_sha256=digest(plan),
        expected_software_source_sha=source,
        expected_software_inventory_sha256=plan["software"]["inventory_sha256"],
        expected_review_sha256=review_sha256,
    )
    direct._selected_cohort(plan, proof["selection"], offline=False, test_root=None)
    publication_costs(proof, review)
    work = proof["workload_verification"]
    need(
        proof["plan_sha256"] == digest(plan)
        and proof["originals"] == plan["originals"]
        and proof["export_terminal"]["job_id"] == export_job
        and proof["software_source_sha"] == source == plan["software"]["source_git_sha"]
        and proof["recovery_consumer_inventory"] == plan["software"]["consumer_inventory"]
        and work["version"] == direct.WORKLOAD_COVERAGE_VERSION
        and work["complete"] is True
        and work["required_for_B_acceptance"] is True
        and work["first_failure"] is None,
        "NATIVE_PROOF",
    )
    actual = work["proof"]
    direct._coverage_workload_shape(actual)
    check_phase_evidence(actual)
    need(
        actual["complete"] is True
        and actual["status"] == "FRESH_ORIGINAL_CONTENT_AND_TIMED_RECORDS_VERIFIED"
        and actual["source_sha"] == source
        and actual["allocation_selection_sha256"] == selection_sha256
        and actual["input_sha256"] == input_sha256,
        "NATIVE_WORKLOAD",
    )
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_assurance as assurance

    assurance.validate_rep_coverage_outcome(outcome)
    need(
        outcome["independent_report_sha256"] == hashlib.sha256(report).hexdigest()
        and outcome["artifact_manifest_sha256"] == hashlib.sha256(manifest).hexdigest()
        and outcome["source_git_sha"] == source
        and outcome["selection_sha256"] == selection_sha256
        and outcome["input_sha256"] == input_sha256
        and outcome["ap_coverage_status"]
        == ("COMPLETE" if actual["ap_coverage_complete"] else "INCOMPLETE"),
        "NATIVE_OUTCOME",
    )


def check_observations(operations: Any, **params: Any) -> None:
    """Complete join requires independent, in-step producer anchors."""
    need(params["first"] is not None and params["last"] is not None,"NATIVE_STEP_TIME")
    _observations(operations, **params)


def check_export_accounting(operations: Any, **params: Any) -> None:
    """Transaction only. Exporter observations arrive with the original at discovery."""
    need(params["role"] in ("POST_B","POST_RETURN") and params["first"] is params["last"] is None, "NATIVE_JOB")
    _observations(operations, **params)


def _observations(
    operations: Any,
    *,
    job: int,
    nonce: str,
    uid: int,
    entry: Sequence[int],
    closed: Any,
    b_job: Any,
    charges: Any,
    role: Any,
    earliest: Any,
    joined_by: Any,
    first: Any,
    last: Any,
) -> None:
    """Replay the existing run_query originals and separately recorded persistence.

    Entry and closure are independent ledger anchors in (monotonic, UTC) ns.
    This checks the connected controller's record, never creates a new bank.
    """
    origin, epoch = entry
    close_m, close_e = closed
    capture = role == "B"
    returned = role == "POST_RETURN"
    once = capture or returned
    need(
        role in ("B", "POST_B", "POST_RETURN")
        and capture == (job == b_job)
        and (last[1] <= epoch if capture else joined_by <= epoch if returned else epoch <= earliest),
        "NATIVE_JOB",
    )
    horizon = (20 if once else 1800) * S
    need(
        all(type(v) is int and v > 0 for v in (origin, epoch, close_m, close_e, job, b_job, uid))
        and origin <= close_m < origin + horizon
        and epoch <= close_e < epoch + horizon
        and 1 <= len(operations) == len(charges) <= (1 if once else 15),
        "NATIVE_CLOSURE",
    )
    schedule: dict[str, Any] = dict(
        entry_mono_ns=origin,
        entry_epoch_ns=epoch,
        deadline_mono_ns=origin + horizon,
        deadline_epoch_ns=epoch + horizon,
    )
    previous = previous_wall = None
    need(
        type(joined_by) is int
        and type(earliest) is int
        and earliest <= joined_by
        and (joined_by <= first[0] if capture else joined_by < epoch + 1800 * S),
        "NATIVE_JOIN",
    )
    last_m, last_e = origin, max(epoch, joined_by)
    for i, ((op, persisted, wall), debit) in enumerate(zip(operations, charges, strict=True)):
        label = f"TERMINAL_QUERY_{i + 1:02d}"
        need(
            can(debit) == can([label, wire.QUERY_PROCESS_UNITS])
            and op["operation"] == label
            and 0 < len(can(op)) <= wire.QUERY_RECORD_BYTES,
            "NATIVE_DEBIT",
        )
        final = i == len(operations) - 1
        wire._check_query_record(op, schedule, job_id=job, nonce=nonce, uid=uid, prefix=not final)
        start = op["entered_mono_ns"]
        now = op["entered_epoch_ns"]
        need(
            type(persisted) is int
            and type(wall) is int
            and last_m <= start
            and last_e <= now
            and op["completed_mono_ns"] <= persisted < op["deadline_mono_ns"]
            and persisted <= close_m
            and op["completed_epoch_ns"] <= wall <= close_e
            and wall < now + 15 * S
            and op["stderr_bytes"] == 0,
            "NATIVE_PERSISTENCE",
        )
        facts = op["facts"]
        at = facts["native_query_start_epoch_ns"]
        need(
            type(op["local_pid"]) is int
            and op["local_pid"] > 0
            and op["read_calls"] >= 3
            and op["cleanup_deadline_mono_ns"]
            == min(op["deadline_mono_ns"], op["cleanup_entry_mono_ns"] + wire.QUERY_CLEANUP_NS)
            and op["spawn_entered_mono_ns"] < op["deadline_mono_ns"] - wire.QUERY_CLEANUP_NS
            and op["spawn_returned_mono_ns"] <= facts["query_completed_mono_ns"]
            and now <= at
            and at + 999 <= facts["observed_epoch_ns"]
            and (previous_wall is None or now >= previous_wall + 120 * S),
            "NATIVE_QUERY_CLOCK",
        )
        if final:
            need(
                facts["all_completed_zero"] is True and facts["status"] == "AUTHORITATIVE_TERMINAL",
                "NATIVE_ACCOUNTING",
            )
            if not capture and first is last is None:
                # The shared parser has checked every byte and step. Do not
                # attest an in-step clock before receiving the exporter record.
                need(facts["terminal"]["end_epoch_ns"]+S <= at
                     and earliest <= facts["terminal"]["start_epoch_ns"],"NATIVE_ACCOUNTING_TIME")
                if returned:
                    _one_shot(origin,epoch,persisted,wall,close_m,close_e)
                else:
                    observation_due(origin,previous,start,persisted,i)
                    need(now+15*S < epoch+1800*S,"POST_WATCH")
                continue
            # Reuse exactly the charged stream. No substitute terminal summary.
            raw = base64.b64decode(op["stdout_b64"], validate=True)
            terminal_rows(
                dict(
                    exit=op["actual_client_exit"],
                    joined=op["joined"],
                    stdout_eof=op["stdout_eof"],
                    stderr_eof=op["stderr_eof"],
                    stderr="",
                    truncated=False,
                    cleanup_uncertain=op["cleanup_uncertain"],
                    stdout=raw.decode("ascii"),
                ),
                job=job,
                nonce=nonce,
                uid=uid,
                observed=(now, facts["observed_epoch_ns"]),
                earliest=earliest,
                first=first,
                last=last,
                scheduler_s=8400 if capture else 1800,
            )
        else:
            need(
                facts["status"] in ("ACCOUNTING_PENDING", "NONTERMINAL")
                and all(
                    r["state"] in wire.ACTIVE
                    or (r["state"] == "COMPLETED" and r["exit_code"] == "0:0")
                    for r in facts["rows"]
                ),
                "POST_FIRST_TERMINAL",
            )
        if once:
            _one_shot(origin,epoch,persisted,wall,close_m,close_e)
        else:
            observation_due(origin, previous, start, persisted, i)
            need(now + 15 * S < epoch + 1800 * S, "POST_WATCH")
        previous, previous_wall = start, now
        last_m, last_e = persisted, wall


def _one_shot(origin: Any, epoch: int, persisted: Any, wall: int, close_m: Any, close_e: Any) -> None:
    need(persisted + wire.QUERY_CLEANUP_NS < origin + 15 * S
         and wall + wire.QUERY_CLEANUP_NS < epoch + 15 * S
         and close_m - persisted < 5 * S and close_e - wall < 5 * S, "NATIVE_CAPTURE")


def check_phase_evidence(actual: Any) -> None:
    """Check the native terminal verifier's own row grammar, never offline rows."""
    import stage12_ra_g1_diagnostic as diagnostic

    phases = actual["data_phases"]
    resources = actual["resource_phases"]
    expected = [p[0] for p in diagnostic.phases_for(diagnostic.REP_COVERAGE_VERSION)]
    need(
        actual["scope"] == allocation.SCOPE
        and actual["original_timed_acceptance_repaired"] is False
        and actual["current_environment_or_old_clock_equivalence_asserted"] is False
        and actual["administrative_monitor_coverage_complete"] is True
        and [row["label"] for row in phases] == expected
        and all(
            set(row) == {"label", "original_data_reopened", "report_sha256"}
            and row["original_data_reopened"] is True
            and (
                row["report_sha256"] is None
                if row["label"] == "malformed"
                else allocation.h(row["report_sha256"])
            )
            for row in phases
        )
        and can([row["phase_id"] for row in resources]) == can(list(range(1, 9)))
        and all(
            set(r)
            == {
                "phase_id",
                "rows",
                "head_sha256",
                "maximum_gap_ns",
                "current_content_revalidated",
                "historical_identity_not_a_current_environment_claim",
            }
            and r["current_content_revalidated"] is True
            and r["historical_identity_not_a_current_environment_claim"] is True
            and type(r["rows"]) is int
            and r["rows"] >= 2
            and allocation.h(r["head_sha256"])
            and type(r["maximum_gap_ns"]) is int
            and 0 <= r["maximum_gap_ns"] <= S
            for r in resources
        )
        and sum(r["rows"] for r in resources) <= 16342,
        "NATIVE_PHASES",
    )
