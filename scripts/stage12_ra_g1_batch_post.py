"""Offline POST_B. There is deliberately no resume or live dispatch API."""
from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager
from pathlib import Path

import stage12_ra_g1_direct_recovery as direct
from stage12_ra_g1_terminal_parent import PRACTICAL
from stage12_ra_g1_batch import (
    M,
    S,
    VERSION,
    accounting,
    digest,
    get,
    need,
    ordered,
    read,
    same,
    sha,
    submitted,
    uint,
)

from typing import Any

INSPECTION_PROFILE = "stage12_post_b_aggregate_inspection_v2"
INSPECTION_SECONDS = PRACTICAL["seconds"]
INSPECTION_READS = PRACTICAL["operations"] // 2


def construct(batch: Any, when: Any) -> Any:
    """The constructor independently reopens the prior job and current scope."""
    batch.active(when, 2820)
    terminal = batch.terminal()
    ordered(terminal["finished"], when)
    plan = make_plan(batch, terminal)
    batch.spend("constructor", dict(plan=digest(plan), when=when))
    return plan


def make_plan(batch: Any, terminal: dict[str, Any]) -> Any:
    root = batch.root
    base = root.parent
    consumers = batch.p["compatibility"]["consumers"]
    original: dict[str, Any] = dict(
        role="B",
        job_id=terminal["job"],
        source_git_sha=terminal["source"],
        identity_kind="ALLOCATION_SELECTION",
        identity_sha256=batch.p["selection"],
        terminal_sha256=digest(terminal),
    )
    # Preserve the codec's tighter offline caps. No versioned live grant.
    limits: dict[str, Any] = dict(
        direct.parent.PRACTICAL,
        members=4096,
        payload_bytes=4 * M,
        manifest_bytes=4 * M,
        wire_bytes=16 * M,
    )
    template: dict[str, Any] = dict(
        version=direct.tc.FIFO_VERSION,
        scope="TEST_ONLY_INVENTED",
        state="TEMPLATE",
        approval_sha256=None,
        source_uid=os.geteuid(),
        source_gid=os.getegid(),
        job_id=terminal["job"],
        source_git_sha=terminal["source"],
        roots=[dict(label="allocation", path=str(root))],
        external_files=[],
        required_logs=["allocation/receipt", "allocation/closure"],
        limits=limits,
        valid_until_epoch_ns=batch.window.end,
        inert_fifos=[],
    )
    plan: dict[str, Any] = dict(
        version=direct.PLAN_VERSION,
        scope=direct.SCOPE,
        nonce=digest(["POST_B", original])[:32],
        approval_sha256=batch.review.package,
        purpose="POST_B",
        originals=[original],
        software=dict(
            source_git_sha=terminal["source"],
            inventory_sha256=direct.consumer_digest(consumers),
            consumer_inventory=consumers,
        ),
        selection_template=template,
        allowed_inert_fifos=[],
        required_inert_fifos=[],
        window_end_epoch_ns=batch.window.end,
        test_only=True,
        export_logs=[
            dict(label="export_" + ext, path=str(base / ("export." + ext)))
            for ext in ("stdout", "stderr")
        ],
        original_workload=dict(
            selection_path=str(root / "selection"),
            selection_sha256=batch.p["selection"],
            verifier_sha256=next(
                r["sha256"]
                for r in consumers
                if r["path"] == "scripts/stage12_ra_g1_terminal_verify.py"
            ),
            required_for_B_acceptance=True,
        ),
    )
    direct.validate_plan(plan, offline=True, test_root=base)
    return plan


def watch(entry: Sequence[Any], start: Any, previous: Any=None) -> None:
    ordered(entry if previous is None else previous, start)
    need(previous is None or start[0] - previous[1] >= 120 * S, "SPACING")
    need(start[1] + 15 * S < entry[0] + 1800 * S, "WATCH")


def observation(batch: Any, plan: dict[str, Any], header: dict[str, Any], index: int, previous: Any, row: dict[str, Any]) -> Any:
    start, finish = row["start"], row["finish"]
    watch(header["entry"], start, previous)
    ordered(header["joined"], start, finish)
    batch.active(start)
    batch.active(finish)
    need(finish[1] - start[0] < 15 * S and finish[1] < header["entry"][0] + 1800 * S, "CAPTURE")
    same(batch.spent("read" + str(index)), dict(start=start, units=4, job=header["job"]), "CHARGE")
    return accounting(
        row["stream"],
        header["job"],
        batch.p["uid"],
        plan["nonce"],
        header["submitted"][1],
        [start[0], finish[1]],
        1800,
    )


def authorization(batch: Any, plan: dict[str, Any], entry: Sequence[int]) -> str:
    """External fictional inputs. Recovery of B never implies permission to export."""
    base = batch.root.parent
    rights = batch.spent("post_scope")
    same(
        rights,
        dict(
            scope=VERSION,
            plan=digest(plan),
            nonce=plan["nonce"],
            validity=batch.p["window"],
            jobs=1,
            transactions=1,
            observations=16,
            units_per_read=4,
            spacing=120,
            principal="TEST_EXPORT_CONTROLLER",
            continuous=True,
            service=False,
            protected=False,
        ),
        "POST_SCOPE",
    )
    native = batch.spent("preflight")
    approval = batch.spent("activation")
    observed = native["observed"]
    reviewed = approval["reviewed"]
    ordered(batch.spent("constructor")["when"], observed, reviewed, entry)
    batch.active(observed)
    batch.active(reviewed)
    plan_path = base / "plan"
    same(get(plan_path), plan, "PLAN_READBACK")
    same(
        native,
        dict(
            scope=VERSION,
            observed=observed,
            plan=sha(read(plan_path)),
            source=batch.selected["source_sha"],
            inventory=batch.p["compatibility"]["inventory"],
            root=batch.review.root,
            private_plan=str(plan_path),
            export=str(base / "export"),
            logs=plan["export_logs"],
            previous_members=[],
            issuer="TEST_PREFLIGHT",
        ),
        "POST_PREFLIGHT",
    )
    same(
        approval,
        dict(
            scope=VERSION,
            principal=batch.review.principal,
            reviewed=reviewed,
            request=digest([plan, rights, native, batch.review.package]),
            no_live_authority=True,
        ),
        "ACTIVATION",
    )
    return digest([rights, native, approval])


def vacant(batch: Any, plan: dict[str, Any]) -> None:
    paths = [batch.root.parent / "export", *(Path(row["path"]) for row in plan["export_logs"])]
    need(all(not os.path.lexists(p) for p in paths), "PREEXISTING_EXPORT")


def preflight(batch: Any, plan: dict[str, Any], entry: Sequence[int]) -> Any:
    batch.active(entry, 2820)
    terminal = batch.terminal()
    same(plan, make_plan(batch, terminal), "CONSTRUCTOR")
    creation = batch.spent("constructor")
    need(creation["plan"] == digest(plan), "PLAN")
    ordered(terminal["finished"], creation["when"], entry)
    batch.active(creation["when"], 2820)
    return authorization(batch, plan, entry)


def bind_export(batch: Any, plan: dict[str, Any], job: int, start: Any, finish: Any) -> Any:
    """The direct offline codec uses zero. Join the separate fixture job externally."""
    batch.active(start)
    batch.active(finish)
    ordered(start, finish)
    expected = submitted(batch.spent("post_response"), plan["nonce"], batch.window.end, 2820)
    need(job == expected != plan["originals"][0]["job_id"], "EXPORT_ID")
    record = get(batch.root.parent / "export/DIRECT_EXPORT.record")
    need(
        record["plan_sha256"] == digest(plan)
        and record["export_job_id"] == 0
        and record["status"] == "EXPORT_COMPLETE_NOT_LOCAL_RECOVERY"
        and record["completed_mono_ns"] - record["entry_mono_ns"] < 900 * S
        and finish[1] - start[0] < 900 * S,
        "EXPORT_BINDING",
    )
    return batch.spend(
        "export_job",
        dict(
            plan=digest(plan),
            nonce=plan["nonce"],
            job=job,
            started=start,
            completed=finish,
            original=digest(record),
        ),
    )


def export_original(batch: Any, plan: dict[str, Any], job: int, account: Any) -> str:
    bound = batch.spent("export_job")
    start, end = bound["started"], bound["completed"]
    batch.active(start)
    batch.active(end)
    ordered(start, end)
    native = get(batch.root.parent / "export/DIRECT_EXPORT.record")
    same(
        bound,
        dict(
            plan=digest(plan),
            nonce=plan["nonce"],
            job=job,
            started=start,
            completed=end,
            original=digest(native),
        ),
        "EXPORT_JOB",
    )
    need(
        start[0] >= account["start_epoch_ns"] + S
        and end[1] <= account["end_epoch_ns"]
        and end[1] - start[0] < 900 * S
        and native["plan_sha256"] == digest(plan)
        and native["export_job_id"] == 0
        and native["status"] == "EXPORT_COMPLETE_NOT_LOCAL_RECOVERY"
        and 0 <= native["completed_mono_ns"] - native["entry_mono_ns"] < 900 * S,
        "EXPORT_ORDER",
    )
    return digest(bound)


def transaction(batch: Any, plan: dict[str, Any], entry: Sequence[int], start: Any, client: Callable[..., Any], observations: Any) -> Any:
    """One stack owns the prelude, joined submit, observations and closure."""
    origin = time.monotonic_ns()
    pid = os.getpid()

    def running() -> None:
        need(os.getpid() == pid and 0 <= time.monotonic_ns() - origin < 1800 * S, "CLIENT_LOST")

    batch.spend("post", dict(plan=digest(plan), entry=entry, pid=pid, origin=origin))
    grant = preflight(batch, plan, entry)
    vacant(batch, plan)
    ordered(entry, start)
    batch.active(start, 2820)
    running()
    watch(entry, start)
    batch.spend(
        "post_submit", dict(start=start, nonce=plan["nonce"], shape=[1, 1, 2, 4, 1800, False])
    )
    batch.active(start, 2820)
    same(authorization(batch, plan, entry), grant, "ACTIVATION")
    vacant(batch, plan)
    running()
    stream, joined = client()
    batch.spend("post_response", stream)
    job = submitted(stream, plan["nonce"], batch.window.end, 2820)
    ordered(start, joined)
    batch.active(joined)
    need(job != plan["originals"][0]["job_id"] and joined[1] - start[0] < 15 * S, "SUBMIT")
    running()
    header: dict[str, Any] = dict(entry=entry, submitted=start, joined=joined, job=job, activation=grant)
    previous = None
    finished = joined
    for i, (at, query) in enumerate(observations):
        running()
        need(i < 16, "BANK")
        watch(entry, at, previous)
        ordered(joined if previous is None else finished, at)
        # A debit is irrevocable, but it never authorizes a read by itself.
        batch.active(at)
        same(authorization(batch, plan, entry), grant, "ACTIVATION")
        batch.spend("read" + str(i), dict(start=at, units=4, job=job))
        same(authorization(batch, plan, entry), grant, "ACTIVATION")
        batch.active(at)
        running()
        raw, finished = query()
        running()
        row: dict[str, Any] = dict(stream=raw, start=at, finish=finished)
        batch.spend("observed" + str(i), row)
        same(authorization(batch, plan, entry), grant, "ACTIVATION")
        step = observation(batch, plan, header, i, previous, row)
        if step:
            binding = export_original(batch, plan, job, step)
            same(authorization(batch, plan, entry), grant, "ACTIVATION")
            batch.active(finished)
            result: dict[str, Any] = dict(
                binding=binding,
                header=header,
                reads=i + 1,
                finished=finished,
                pid=pid,
                origin=origin,
                end=time.monotonic_ns(),
            )
            running()
            batch.spend("post_closed", result)
            return result
        previous = at
    raise ValueError("BATCH_NO_TERMINAL")


def verify_transaction(batch: Any, plan: dict[str, Any]) -> Any:
    closed = batch.spent("post_closed")
    h = closed["header"]
    same(preflight(batch, plan, h["entry"]), h["activation"], "ACTIVATION")
    watch(h["entry"], h["submitted"])
    same(
        batch.spent("post"),
        dict(plan=digest(plan), entry=h["entry"], pid=closed["pid"], origin=closed["origin"]),
        "TRANSACTION",
    )
    same(
        batch.spent("post_submit"),
        dict(start=h["submitted"], nonce=plan["nonce"], shape=[1, 1, 2, 4, 1800, False]),
        "SUBMISSION",
    )
    ordered(h["entry"], h["submitted"], h["joined"])
    batch.active(h["submitted"], 2820)
    batch.active(h["joined"])
    job = submitted(batch.spent("post_response"), plan["nonce"], batch.window.end, 2820)
    uint(closed["reads"], closed["origin"], closed["end"], closed["pid"])
    need(
        1 <= closed["reads"] <= 16
        and 0 <= closed["end"] - closed["origin"] < 1800 * S
        and h["joined"][1] - h["submitted"][0] < 15 * S
        and job == h["job"] != plan["originals"][0]["job_id"],
        "POST",
    )
    previous = None
    finished = h["joined"]
    for i in range(closed["reads"]):
        row = batch.spent("observed" + str(i))
        ordered(finished, row["start"])
        step = observation(batch, plan, h, i, previous, row)
        finished = row["finish"]
        need(
            bool(step) == (i == closed["reads"] - 1),
            "FIRST_TERMINAL",
        )
        previous = row["start"]
    same(closed["binding"], export_original(batch, plan, job, step), "EXPORT_REPLAY")
    same(closed["finished"], row["finish"], "CLOSURE")
    return closed


def retained_authorization(batch: Any, plan: dict[str, Any], closed: Any, when: Any, reserve: int=0) -> None:
    h = closed["header"]
    same(authorization(batch, plan, h["entry"]), h["activation"], "ACTIVATION")
    batch.active(when, reserve)


def transfer(batch: Any, plan: dict[str, Any], start: Any, finish: Any, offline_endpoints: Any) -> Any:
    origin = time.monotonic_ns()
    need(callable(offline_endpoints), "OFFLINE_ONLY")
    batch.active(start, 1020)
    closed = verify_transaction(batch, plan)
    ordered(closed["finished"], start, finish)
    batch.spend("transfer", dict(start=start, closed=digest(closed)))
    base = batch.root.parent
    retained_authorization(batch, plan, closed, start, 1020)
    proof = direct.recover_archive(
        plan,
        base / "export",
        base / "local",
        offline=True,
        test_root=base,
        export_terminal=dict(kind="TEST_ONLY_ACTUAL_LOCAL_CHILD", exit_code=0),
        testing_batch_factory=offline_endpoints,
    )
    retained_authorization(batch, plan, closed, finish)
    need(finish[1] - start[0] < 900 * S and time.monotonic_ns() - origin < 900 * S, "TRANSFER")
    need(
        digest(proof["export"]) == batch.spent("export_job")["original"]
        and proof["workload_verification"]["complete"] is True
        and proof["export"]["completed_mono_ns"] - proof["export"]["entry_mono_ns"] < 900 * S,
        "INTEGRITY_ONLY",
    )
    batch.spend("transferred", dict(proof=digest(proof), finish=finish))
    return proof


def custody(batch: Any, closed: Any, after: bool=False) -> dict[str, Any]:
    """No reconstruction of a missing debit or incomplete custody prefix."""
    keys = set(
        "scope submit response delivered binder supervisor reserve worker workload joins closure capture capture_stream terminal constructor post_scope preflight activation post post_submit post_response post_closed export_job transfer transferred inspect".split()
    )
    need(1 <= closed["reads"] <= 16, "BANK")
    for i in range(closed["reads"]):
        keys.update(("read" + str(i), "observed" + str(i)))
    need(set(os.listdir(batch.ledger)) == keys | ({"inspected"} if after else set()), "CUSTODY")
    return {name: sha(read(batch.ledger / name)) for name in sorted(keys)}


def inspection_reads(
    usage: dict[str, int], check: Callable[[], None], *, aggregate: bool = False
) -> AbstractContextManager[dict[str, int]]:
    """Continue the same read budget after archive publication and readback."""
    from contextlib import contextmanager
    from stage12_ra_g1_terminal_verify import metered_reads

    need(type(aggregate) is bool, "READ_BUDGET")
    maximum_reads = INSPECTION_READS if aggregate else 131072
    need(
        type(usage) is dict
        and set(usage) == {"read_calls", "read_bytes"}
        and all(type(value) is int and value >= 0 for value in usage.values())
        and usage["read_calls"] <= maximum_reads
        and usage["read_bytes"] <= 4 * 2**30,
        "READ_BUDGET",
    )

    @contextmanager
    def remaining() -> Iterator[Any]:
        def before_read(requested: Any) -> None:
            need(
                usage["read_calls"] + counts["read_calls"] <= maximum_reads
                and usage["read_bytes"] + counts["returned_bytes"] + requested <= 4 * 2**30,
                "READ_BUDGET",
            )

        counts: dict[str, Any] = dict(read_calls=0, returned_bytes=0)
        with metered_reads(counts, check, lambda n: None, before_read, maximum_reads=maximum_reads):
            yield counts

    return remaining()


def independent(batch: Any, plan: dict[str, Any], proof: dict[str, Any], start: Any, finish: Any) -> Any:
    """Read-only originals, independent archive + mirror, no outcome issuance."""
    origin = time.monotonic_ns()

    def check() -> None:
        need(time.monotonic_ns() - origin < INSPECTION_SECONDS * S, "INSPECT")

    with inspection_reads(dict(read_calls=0, read_bytes=0), check, aggregate=True) as counts:
        result = _inspect(batch, plan, proof, start, finish, counts, check)
        check()
        return result


def _inspect(batch: Any, plan: dict[str, Any], proof: dict[str, Any], start: Any, finish: Any, counts: dict[str, Any], check: Callable[..., Any]) -> tuple[Any, Any]:
    from stage12_ra_g1_batch_evidence import inspect
    from stage12_ra_g1_terminal_verify import bounded_reads

    batch.active(start, INSPECTION_SECONDS)
    closed = verify_transaction(batch, plan)
    same(digest(proof["export"]), batch.spent("export_job")["original"], "EXPORT_REPLAY")
    transfer = batch.spent("transfer")
    retained = batch.spent("transferred")
    need(transfer["closed"] == digest(closed) and retained["proof"] == digest(proof), "RETENTION")
    ordered(closed["finished"], transfer["start"], retained["finish"], start, finish)
    batch.active(transfer["start"], 1020)
    batch.active(retained["finish"])
    need(retained["finish"][1] - transfer["start"][0] < 900 * S, "TRANSFER")
    batch.spend("inspect", dict(proof=digest(proof), start=start))
    base = batch.root.parent
    retained_authorization(batch, plan, closed, start, INSPECTION_SECONDS)
    need(finish[1] < closed["header"]["entry"][0] + 1800 * S, "INSPECT_TRANSACTION")
    reopened = direct.reopen_recovery(
        plan, proof, base / "local", base / "independent", offline=True, test_root=base, aggregate=True
    )
    need(reopened["complete_mirror_rehashed"] is True, "MIRROR")
    folder = base / "local/mirror/originals/allocation"

    with bounded_reads(check, lambda n: None, maximum_reads=INSPECTION_READS):
        actual = inspect(folder)
        same(actual, batch.spent("workload"), "WORKLOAD")
        same(get(folder / "work/release"), actual, "RELEASE")
        same(get(folder / "closure"), batch.spent("closure"), "ORIGINAL")
        same(get(folder / "package"), batch.p, "PACKAGE")
        same(get(folder / "selection"), batch.selected, "SELECTION")
        for key in ("receipt", "collector", "factual", "exact", "handoff"):
            same(get(folder / key), get(batch.root / key), "VETO")
        for name, identity in get(folder / "exact")["inventory"].items():
            need(sha(read(folder / "prepared" / name)) == identity, "EVIDENCE")
        manifest = read(base / "local/artifacts/before.original")
        workload = proof["workload_verification"]
        need(
            workload["complete"] is True
            and workload["proof"]["counts"]["evidence_scope"] == VERSION
            and workload["proof"]["summary_sha256"] == digest(actual)
            and workload["proof"]["input_sha256"] == actual["input"]
            and workload["proof"]["ap_coverage_complete"] is (actual["ap"] == "COMPLETE")
            and sha(manifest) == reopened["summary"]["manifest_sha256"]
            and 0 < len(manifest) <= 4 * M,
            "ORIGINAL",
        )
        retained_authorization(batch, plan, closed, finish)
        check()
        need(finish[1] - start[0] < INSPECTION_SECONDS * S, "INSPECT")
        summary: dict[str, Any] = dict(
            offline=VERSION,
            inspection_profile=INSPECTION_PROFILE,
            evidence_scope="SYNTHETIC_DIAGNOSTIC_ONLY",
            unanchored_logs="INTEGRITY_FROM_FIRST_CAPTURE",
            content=actual,
            manifest=sha(manifest),
            archive=reopened["archive_sha256"],
            receipt=batch.spent("delivered"),
            closure=digest(closed),
            custody=custody(batch, closed),
            finished=finish,
            # Snapshot before the final ledger marker. Its readback is metered too.
            review_reads=counts["read_calls"],
            review_bytes=counts["returned_bytes"],
        )
    publish_inspection(batch, summary, counts, aggregate=True)
    return summary, manifest


def publish_inspection(batch: Any, summary: dict[str, Any], counts: dict[str, Any], *, aggregate: bool=False) -> None:
    """Allow every positive short read and EOF for the small final marker."""
    from stage12_ra_g1_batch import CAN

    pin = digest(summary)
    size = len(CAN(dict(package=batch.review.package, role="inspected", value=pin)))
    need(
        counts["read_calls"] + size + 1 <= (INSPECTION_READS if aggregate else 131072)
        and counts["returned_bytes"] + size + 4096 <= 4 * 2**30,
        "READ_BUDGET",
    )
    batch.spend("inspected", pin)


def verify_outcome(batch: Any, outcome: dict[str, Any], report: Any, manifest: bytes, observed: Any) -> Any:
    """Only compare supplied originals. A recovery digest alone has no standing."""
    import stage12_prepare_ra_g1_public as prep
    from stage12_ra_g1_batch import parse
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_assurance as a

    need(0 < len(report) <= 4 * M and 0 < len(manifest) <= 4 * M, "EVIDENCE_SIZE")
    summary = parse(report)
    batch.validate()
    batch.active(observed)
    same(batch.spent("inspected"), digest(summary), "INSPECTION")
    ordered(summary["finished"], observed)
    aggregate = "inspection_profile" in summary
    if aggregate:
        same(summary["inspection_profile"], INSPECTION_PROFILE, "INSPECTION_PROFILE")
    seconds = INSPECTION_SECONDS if aggregate else 120
    need(observed[1] - batch.spent("inspect")["start"][0] < seconds * S, "INSPECTION_CLOCK")
    if aggregate:
        need(observed[1] < batch.spent("post_closed")["header"]["entry"][0] + 1800 * S, "INSPECT_TRANSACTION")
    same(summary["custody"], custody(batch, batch.spent("post_closed"), True), "CUSTODY_PREFIX")
    result = summary["content"]
    same(result, batch.spent("workload"), "RESULT")
    need(
        summary["offline"] == VERSION
        and summary["evidence_scope"] == "SYNTHETIC_DIAGNOSTIC_ONLY"
        and summary["unanchored_logs"] == "INTEGRITY_FROM_FIRST_CAPTURE"
        and summary["receipt"] == batch.spent("delivered")
        and summary["manifest"] == sha(manifest)
        and summary["closure"] == digest(batch.spent("post_closed"))
        and result["selection"]
        == outcome["selection_sha256"]
        == sha(read(batch.root / "selection"))
        and result["input"]
        == outcome["input_sha256"]
        == sha(read(batch.root / "prepared/input.json"))
        and result["source"] == batch.selected["source_sha"]
        and result["ap"] == outcome["ap_coverage_status"]
        and 106 <= result["attempts"] <= 107,
        "INDEPENDENT_BINDING",
    )
    a.validate_rep_coverage_outcome(outcome)
    prep.verify_representative(outcome, report, manifest, result["source"])
    return batch.spend(
        "outcome_hash",
        dict(
            scope=VERSION,
            hash=digest(outcome),
            report=sha(report),
            manifest=sha(manifest),
            verified=observed,
        ),
    )
