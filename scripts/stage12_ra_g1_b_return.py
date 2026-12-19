"""Inactive B06. The selected root and independent evidence come from outside
the observation directory. No scheduler, trigger source or issuer lives here.
"""
from __future__ import annotations

from pathlib import Path
import json
import os
import stat
from types import SimpleNamespace

import stage12_ra_g1_b_window_draft as window

from typing import Any
from collections.abc import Callable

NS = window.NS
VERSION = "B06_MANUAL_FINAL_ORIGINAL_v1"
PAUSE = "UNRESOLVED_AFTER_15"
STOP = window.END_NS - 2840 * NS
ROLE = "QUALIFYING_AUTHORITATIVE_TERMINAL_OBSERVATION"
canonical = window.windows.canonical
digest = window.windows.digest
need = window.need


def same(a: Any, b: Any) -> None:
    need(canonical(a) == canonical(b), "B06_BINDING")


def tick(origin: Any, point: Any) -> Any:
    # Require independent continuity across processes. No estimation from a
    # calendar reading, process age, or a rebooted/suspended monotonic clock.
    fields = {"domain", "mono", "continuous", "utc"}
    for sample in (origin, point):
        need(
            type(sample) is dict
            and set(sample) == fields
            and window.windows.is_hash(sample["domain"])
            and all(type(sample[k]) is int and sample[k] > 0 for k in fields - {"domain"}),
            "B06_CLOCK",
        )
    delta = point["mono"] - origin["mono"]
    need(
        point["domain"] == origin["domain"]
        and delta >= 0
        and point["continuous"] - origin["continuous"] == delta == point["utc"] - origin["utc"],
        "B06_DISCONTINUITY",
    )
    return point["mono"]


def room(utc: Any, overhead: int, *, phase: str) -> None:
    need(type(overhead) is int and overhead >= 0, "B06_OVERHEAD")
    if phase == "RETURN":
        need(type(utc) is int and window.START_NS <= utc < STOP - overhead, "B06_RETURN_DEADLINE")
    else:
        window.check_clock(window.descriptor(), utc, phase=phase, overhead_ns=overhead)


def epoch(s: str) -> Any:
    return window.windows.epoch_ns(s)


# Successful arm path in the pinned prearmed_handoff driver. Plus means
# an OK checkpoint following ENTER. Equals means only an OK checkpoint.
EVENTS = """CONFIG_READ STATIC_VALIDATION+ ARM WATCH COLLECTOR_READY= COLLECTOR_FETCH
COLLECTOR_EXTRACT+ CHECKER_REQUEST+ WAIT_FACTUAL_DECISION FACTUAL_SEAL FACTUAL_PUBLISH
WAIT_BINDER EXACT_PLAN+ EXACT_FETCH EXACT_EXTRACT EXACT_REQUEST+ WAIT_EXACT_DECISION
EXACT_SEAL EXACT_PUBLICATION_PLAN+ EXACT_PUBLISH WATCH_STOP+ DRIVER_EXIT=""".split()


def driver_events(session: Any, bound: Any, timeline: Any, run: Any) -> Any:
    job = session.job
    a = session.anchor
    h = session.helper
    cfg = bound.cfg
    get = session.value
    p = bound.state
    stdout = session.raw(job / "handoff-driver.stdout.raw")
    stderr = session.raw(job / "handoff-driver.stderr.raw")
    need(
        stdout
        and not stderr
        and h.sha(stdout) == timeline["stdout_sha256"]
        and h.sha(stderr) == timeline["stderr_sha256"],
        "B06_STREAM",
    )
    rows = stdout.splitlines(keepends=True)
    parsed = [json.loads(line) for line in rows]
    need(all(canonical(row) == line and len(line) <= 8192 for line, row in zip(rows, parsed)), "B06_STREAM")
    expected = []
    for item in EVENTS:
        name = item.rstrip("+=")
        if not item.endswith("="):
            expected.append((name, "ENTER"))
        if item != name:
            expected.append((name, "OK"))
    statuses = {
        "WAIT_FACTUAL_DECISION": "FETCH_INVENTORY_READY_REQUEST_INDEPENDENT_CHECKER_AND_REVIEW",
        "EXACT_REQUEST": "ACTUAL_EXACT_INPUT_FETCH_READY_FOR_INDEPENDENT_EXPECTED_B_REVIEW",
    }
    # Both progress results precede the next named checkpoint.
    pos = 0
    times = {}
    last = get(session.root / "INVOCATION_0002.record")["observed_mono_ns"]
    for seq, (event, status) in enumerate(expected, 1):
        if event in ("WAIT_FACTUAL_DECISION", "EXACT_REQUEST") and status == "ENTER":
            msg = parsed[pos]
            pos += 1
            need(msg["job_id"] == cfg["job_id"] and msg["status"] == statuses[event], "B06_STREAM")
        row = parsed[pos]
        pos += 1
        mono = row["actual_mono_ns"]
        utc = epoch(row["actual_utc"])
        need(
            row["schema_version"] == "stage12_task_driver_checkpoint_v1"
            and row["seq"] == seq
            and row["event"] == row["operation"] == event
            and row["status"] == status
            and row["job_id"] == (None if seq < 3 else cfg["job_id"])
            and row["source_sha"] == a["source_sha"]
            and row["diagnostics_uncertain"] is False
            and all(
                row[k] is None
                for k in ("safe_error", "first_failure", "cleanup_failure", "first_diagnostic_failure")
            )
            and last <= mono <= run["observed_mono_ns"]
            and session.utc(mono) // 1000 == utc // 1000,
            "B06_DRIVER_EVENT",
        )
        times[event] = utc
        last = mono
    need(pos + 1 == len(parsed), "B06_STREAM")
    same(
        parsed[pos],
        dict(
            status="CONTROL_HANDOFFS_PUBLISHED_NATIVE_B_PENDING",
            source_sha=h.SOURCE,
            job_id=cfg["job_id"],
            native_acceptance="REQUIRES_ACTUAL_BINDER_HANDOFF_AND_B_TERMINAL_VALIDATION",
        ),
    )
    same(
        get(p / "ARMED.record"),
        dict(
            config_sha256=digest(cfg),
            voucher_sha256=cfg["vouchers"]["sha256"],
            source_sha=h.SOURCE,
            job_id=cfg["job_id"],
            status="PREARMED_NOT_APPROVAL",
        ),
    )
    for role, following in (
        ("WATCH", "COLLECTOR_READY"),
        ("COLLECTOR_FETCH", "CHECKER_REQUEST"),
        ("FACTUAL_PUBLISH", "WAIT_BINDER"),
        ("EXACT_FETCH", "EXACT_EXTRACT"),
        ("EXACT_PUBLISH", "WATCH_STOP"),
    ):
        spent = get(p / (role + ".SPENT.record"))
        plan = a["watch_plan"] if role == "WATCH" else get(p / (role + ".plan.record"), 262144)
        need(
            plan["role"] == role and plan["execution"] == h.DRIVER_EXECUTION and plan["units"] == h.ROLES[role],
            "B06_PLAN",
        )
        same(
            spent,
            dict(
                schema_version="stage12_handoff_voucher_spent_v1",
                role=role,
                units=h.ROLES[role],
                voucher_sha256=cfg["vouchers"]["sha256"],
                configuration_sha256=digest(cfg),
                plan_sha256=digest(plan),
                launch_attempt_utc=spent["launch_attempt_utc"],
                no_refund=True,
                execution=h.DRIVER_EXECUTION,
                driver_pid=a["driver_pid"],
            ),
        )
        launch = epoch(spent["launch_attempt_utc"])
        need(times[role] <= launch <= times[following], "B06_DRIVER_ORDER")
        if role.endswith("_FETCH"):
            limit = h.LIMITS["collector_tar_bytes" if role == "COLLECTOR_FETCH" else "exact_tar_bytes"]
            out = session.raw(p / (role + ".stdout"), limit)
            err = session.raw(p / (role + ".stderr"), 65536)
            same(
                get(p / (role + ".result.record")),
                dict(returncode=0, stdout_sha256=h.sha(out), stderr_sha256=h.sha(err), uncertain=None),
            )
            need(
                out
                and plan["timeout"] == 60
                and launch <= timeline[role] <= min(times[following], launch + 60 * NS),
                "B06_FETCH",
            )
        elif role.endswith("_PUBLISH"):
            phase = timeline[role.split("_")[0]]
            need(
                phase["start"] <= times[role] <= launch <= phase["end"] <= times[following], "B06_PUBLISH_CLOCK"
            )
    return times


def release_bytes(bound: Any, ready: dict[str, Any], decision: Any, report: Any, exact: bool) -> Any:
    fields: dict[str, Any] = dict(
        disposition="PASS",
        selection_sha256=bound.sha,
        source_sha=bound.cfg["source_sha"],
        resource_selection_sha256=bound.resource_sha,
    )
    if exact:
        return canonical(
            dict(
                fields,
                schema_version="stage12_ra_g1_exact_input_release_v1",
                input_sha256=report["input_sha256"],
                review_binding_sha256=report["review_binding_sha256"],
                bootstrap_review_sha256=report["factual_review_sha256"],
            )
        )
    pins = ready["raw_sha256"]
    return canonical(
        dict(
            fields,
            schema_version="stage12_ra_g1_independent_bootstrap_review_v1",
            job_id=int(bound.cfg["job_id"]),
            bootstrap_sha256=pins["bootstrap"],
            bootstrap_manifest_sha256=pins["manifest"],
            collector_wait_sha256=pins["wait"],
            collector_handoff_sha256=pins["handoff"],
            originals_archive_sha256=report["originals_tar_sha256"],
            originals_inventory_sha256=report["originals_inventory_sha256"],
            independent_report_sha256=digest(report),
            independent_decision_sha256=digest(decision),
            exact_B_input_release="NOT_ISSUED",
            native_physical_maximum="NOT_PROVEN",
            review_scope="INDEPENDENT_FACTUAL_ORIGINALS_NOT_HARD_CONTAINMENT",
        )
    )


def query_time(op: Any, facts: dict[str, Any], origin: Any, *, previous: Any=None, review: int | None=None, published: Any=None) -> None:
    observed = facts["native_query_start_epoch_ns"]
    need(
        op["entered_epoch_ns"] // 1000 <= observed // 1000 <= op["completed_epoch_ns"] // 1000,
        "B06_QUERY_ORIGIN",
    )
    for row in facts["rows"]:
        start, end = row["start_epoch_ns"], row["end_epoch_ns"]
        for t in (start, end):
            need(t is None or origin // NS <= t // NS <= op["completed_epoch_ns"] // NS, "B06_JOB_CLOCK")
        if previous is not None:
            need(
                start is not None and end is not None and start <= review and end // NS >= published // NS,
                "B06_JOB_CLOCK",
            )
            assert start is not None and end is not None
            old = next((x for x in previous["rows"] if x["job_id_raw"] == row["job_id_raw"]), None)
            if old:
                need(
                    old["start_epoch_ns"] in (None, start) and old["end_epoch_ns"] in (None, end),
                    "B06_CHANGED_JOB",
                )
                if old["state"] == "RUNNING":
                    need(end // NS >= previous["native_query_start_epoch_ns"] // NS, "B06_STALE_JOB")


def validate_handoffs(session: Any, cleanup: Any) -> None:
    """Reopen same-job checker inputs, decisions, seals, streams and publications."""
    a = session.anchor
    job = session.job
    state = job / "prearmed"
    review = session.root / "reviews" / job.name
    get = session.value
    raw = session.raw
    h = session.helper
    cfg = get(state / "ORCHESTRATION_CONFIG.record")
    need(
        cfg["state_dir"] == str(state)
        and cfg["review_dir"] == str(review)
        and cfg["job_id"] == str(a["job_id"])
        and cfg["source_sha"] == a["source_sha"] == h.SOURCE
        and cfg["selection"]["sha256"] == a["selection_sha256"]
        and cfg["resource_selection"]["sha256"] == a["resource_sha256"]
        and digest(cfg) == a["config_sha256"],
        "B06_CONFIG",
    )
    bound = SimpleNamespace(
        state=state,
        review_dir=review,
        cfg=cfg,
        raw=canonical(cfg),
        sha=a["selection_sha256"],
        resource_sha=a["resource_sha256"],
    )
    run = get(job / "ROOT_DRIVER_TERMINAL.record")
    need(
        run["job_id"] == a["job_id"]
        and run["joined"] is run["stdout_eof"] is run["stderr_eof"] is True
        and type(run["actual_exit"]) is int
        and run["actual_exit"] == 0
        and run["no_native_acceptance"] is True,
        "B06_DRIVER",
    )
    need(
        cleanup["local_child_created"] is cleanup["joined"] is cleanup["within_original_deadline"] is True
        and type(cleanup["actual_exit"]) is int
        and cleanup["actual_exit"] == 0
        and cleanup["eof"] == ["stderr", "stdout"]
        and cleanup["signals"] == []
        and cleanup["cleanup_uncertain"] is False
        and cleanup["first_safe_error"] is None
        and cleanup["local_pid"] == a["driver_pid"]
        and type(a["driver_pid"]) is int
        and a["driver_pid"] > 0,
        "B06_CLEANUP",
    )
    start = a["entry"]
    end = start["mono"] + window.WATCH * NS
    need(
        start["mono"]
        < run["observed_mono_ns"]
        <= cleanup["observed_mono_ns"]
        <= cleanup["cleanup_end_mono_ns"]
        <= end
        and cleanup["observed_mono_ns"] < end
        and 0 <= cleanup["observed_mono_ns"] - cleanup["cleanup_entry_mono_ns"] <= 250_000_000
        and run["observed_epoch_ns"] == session.utc(run["observed_mono_ns"]),
        "B06_DRIVER_TIME",
    )
    timeline = get(job / "B06_HANDOFF_CLOCKS.record")
    need(digest(timeline) == a["handoff_sha256"], "B06_CLOCK_BINDING")
    events = driver_events(session, bound, timeline, run)
    watch = get(state / "WATCH.result.record")
    need(
        type(watch["local_returncode"]) is int
        and watch["local_returncode"] in (0, -15)
        and watch["unused_capacity_refund"] is False
        and 0 <= watch["observed_stream_bytes"] <= h.LIMITS["watch_total_bytes"],
        "B06_WATCH",
    )
    need(
        timeline["open_children"] == []
        and timeline["failures"] == []
        and timeline["watch_joined"] is True
        and timeline["reviewer"] == a["reviewer"]
        and a["reviewer"] != a["operator"],
        "B06_OWNERSHIP",
    )
    ready = get(state / "COLLECTOR_READY.record")
    need(
        ready["schema_version"] == "stage12_task_collector_ready_v1"
        and ready["status"] == "SAME_JOB_PARENT_WAIT_AND_CLOSED_COLLECTOR_READY_TO_FETCH"
        and ready["job_id"] == cfg["job_id"]
        and ready["source_sha"] == h.SOURCE
        and ready["selection_sha256"] == bound.sha
        and ready["resource_selection_sha256"] == bound.resource_sha,
        "B06_READY",
    )
    review_start = epoch(ready["review_origin_utc_earliest"])
    review_end = epoch(ready["review_deadline_utc_earliest"])
    need(
        review_start
        <= events["COLLECTOR_READY"]
        <= events["COLLECTOR_FETCH"]
        <= epoch(get(state / "COLLECTOR_FETCH.SPENT.record")["launch_attempt_utc"])
        < review_end - 60 * NS,
        "B06_REVIEW_CLOCK",
    )
    last = review_start
    need(start["utc"] <= last < review_end <= last + 480 * NS, "B06_REVIEW_CLOCK")
    factual = None
    for part, role, ckey, file in (
        ("FACTUAL", "CHECKER", "checker_script", "BOOTSTRAP_REVIEW.record"),
        ("EXACT", "EXACT_CHECKER", "exact_checker_script", "EXACT_INPUT_RELEASE.record"),
    ):
        exact = part == "EXACT"
        request = get(state / (role + "_REQUEST.record"))
        same(request, h.independent_request(cfg, bound.raw, role))
        need(request["script_sha256"] == a[ckey] and request["execution"] == "INDEPENDENT_REVIEWER")
        spent = get(state / (role + ".SPENT.record"))
        report = get(review / (part + "_CHECKER_FINDINGS.record"), 2**20)
        complete = get(state / (role + ".completed.record"))
        decision = get(review / (part + "_REVIEW_DECISION.record"))
        need(
            spent["schema_version"] == "stage12_handoff_voucher_spent_v1"
            and complete["schema_version"] == "stage12_independent_checker_completed_v1"
            and complete["approval"] == "NONE_FINDINGS_ONLY_INDEPENDENT_REVIEWER_DECISION_REQUIRED"
            and spent["role"] == role
            and spent["plan_sha256"] == digest(request)
            and spent["configuration_sha256"] == digest(cfg)
            and spent["voucher_sha256"] == cfg["vouchers"]["sha256"]
            and spent["no_refund"] is True
            and spent["units"] == 2
            and complete["role"] == role
            and type(complete["returncode"]) is int
            and complete["returncode"] == 0
            and complete["request_sha256"] == digest(request)
            and complete["report_sha256"] == digest(report)
            and complete["spent_sha256"] == digest(spent)
            and complete["report_bytes"] == len(canonical(report))
            and report["checker_sha256"] == request["script_sha256"]
            and report["checker_input_sha256"]
            == complete["checker_input_sha256"]
            == request["checker_input_sha256"]
            and str(report["job_id"]) == cfg["job_id"]
            and report["source_sha"] == h.SOURCE
            and report["selection_sha256"] == bound.sha
            and report["resource_selection_sha256"] == bound.resource_sha,
            "B06_CHECKER",
        )
        seal = part + "_SEAL"
        plan = get(state / (seal + ".plan.record"))
        same(plan, h.mechanical_plan(bound, seal))
        same(
            get(state / (seal + ".DRIVER_CLAIM.record")),
            dict(
                role=seal,
                execution=h.DRIVER_EXECUTION,
                external_units=0,
                plan_sha256=digest(plan),
                pid=a["driver_pid"],
                configuration_sha256=digest(cfg),
            ),
        )
        marker = get(review / ("EXACT_INPUT_RELEASE.ready.record" if exact else "FACTUAL_REVIEW.ready.record"))
        release = raw(review / file, 8192)
        need(release == release_bytes(bound, ready, decision, report, exact), "B06_RELEASE")
        original = get(state / (role + "_INPUT.record"), 2**20)
        fetch = "EXACT_FETCH" if exact else "COLLECTOR_FETCH"
        archive = state / (fetch + ".stdout")
        same(
            original["input_archive" if exact else "originals_tar"],
            dict(path=str(archive), sha256=session.inputs[str(archive.relative_to(session.root))]),
        )
        need(
            marker["substantive_checks"] == "PASS_ALL_REQUIRED"
            and marker["source_sha"] == h.SOURCE
            and marker["selection_sha256"] == bound.sha
        )
        pub = part + "_PUBLISH"
        command = get(state / (pub + ".plan.record"), 262144)
        stdout = raw(state / (pub + ".stdout"), 8192)
        stderr = raw(state / (pub + ".stderr"), 8192)
        same(
            get(state / (pub + ".result.record")),
            dict(returncode=0, stdout_sha256=h.sha(stdout), stderr_sha256=h.sha(stderr), uncertain=None),
        )
        need(
            command["role"] == pub
            and command["execution"] == h.DRIVER_EXECUTION
            and command["source_sha"] == h.SOURCE
            and command["selection_sha256"] == bound.sha
            and str(command["job_id"]) == cfg["job_id"]
            and command["timeout"] == 45
            and stdout == h.sha(release).encode() + b"  " + a[pub].encode() + b"\n",
            "B06_PUBLICATION",
        )
        proof = get(state / (part + "_PUBLISHED.record"))
        phase = timeline[part]
        launched = epoch(spent["launch_attempt_utc"])
        checked = epoch(complete["observed_utc"])
        published = phase["end"]
        if exact:
            inventory = state / "EXACT_INPUT_INVENTORY.record"
            same(original["input_inventory"], dict(path=str(inventory), sha256=h.sha(raw(inventory, 2**20))))
            same(original["factual_review"], session.ref(review / "BOOTSTRAP_REVIEW.record"))
            same(original["factual_publication_result"], session.ref(state / "FACTUAL_PUBLISH.result.record"))
            need(
                report["input_inventory_sha256"] == original["input_inventory"]["sha256"]
                and report["input_archive_sha256"] == original["input_archive"]["sha256"]
                and report["expected_B_derived_after_actual_factual_publication"] is True,
                "B06_EXACT_INPUT",
            )
            p8 = timeline["binding_start"]
            p8_end = timeline["binding_end"]
            need(last <= p8 < p8_end <= min(p8 + 240 * NS, review_start + 720 * NS), "B06_BIND_CLOCK")
            need(p8 <= events["EXACT_FETCH"] < p8_end, "B06_BIND_CLOCK")
            last = p8
            limit = min(window.END_NS, p8_end, timeline["FACTUAL"]["start"] + 260 * NS)
            need(
                set(marker)
                == {
                    "schema_version",
                    "source_sha",
                    "selection_sha256",
                    "input_sha256",
                    "release_sha256",
                    "release_bytes",
                    "substantive_checks",
                    "sealed_utc",
                }
                and marker["schema_version"] == "stage12_local_exact_review_ready_v1"
                and marker["release_sha256"] == command["raw_sha256"] == h.sha(release)
                and marker["release_bytes"] == len(release)
                and marker["input_sha256"] == decision["input_sha256"]
                and decision["factual_review_sha256"] == report["factual_review_sha256"] == factual
                and decision["review_binding_sha256"] == report["review_binding_sha256"]
                and decision["input_sha256"] == report["input_sha256"],
                "B06_EXACT",
            )
            same(proof, session.publication.validate_publication_result(command, returncode=0, stdout=stdout))
        else:
            same(original["originals_inventory"], session.ref(state / "COLLECTOR_INVENTORY.record", 2**20))
            for key, field in (
                ("bootstrap", "bootstrap"),
                ("manifest", "bootstrap_manifest"),
                ("wait", "collector_wait"),
                ("handoff", "collector_handoff"),
            ):
                need(report[field + "_sha256"] == ready["raw_sha256"][key], "B06_COLLECTOR")
            limit = review_end
            factual = h.sha(release)
            need(
                set(marker) == h.FACT_READY_KEYS
                and marker["schema_version"] == h.READY
                and marker["job_id"] == cfg["job_id"]
                and marker["resource_selection_sha256"] == bound.resource_sha
                and marker["checker_report_sha256"] == digest(report)
                and marker["factual_review_bytes"] == len(release)
                and marker["factual_review_sha256"] == factual
                and all(
                    marker[key] == decision[key]
                    for key in ("collector_ready_sha256", "originals_tar_sha256", "originals_inventory_sha256")
                )
                and marker["reviewer_decision_sha256"] == digest(decision)
                and decision["collector_ready_sha256"] == digest(ready)
                and decision["originals_tar_sha256"]
                == report["originals_tar_sha256"]
                == original["originals_tar"]["sha256"]
                and h.sha(raw(state / "COLLECTOR_INVENTORY.record", 2**20))
                == report["originals_inventory_sha256"]
                and decision["originals_inventory_sha256"] == report["originals_inventory_sha256"]
                and stdout == bytes.fromhex(command["expected_stdout"])
                and stdout.startswith(factual.encode() + b"  ")
                and proof["source_sha"] == h.SOURCE
                and proof["job_id"] == cfg["job_id"]
                and proof["factual_review_sha256"] == factual
                and epoch(proof["local_completed_utc"]) == published,
                "B06_FACTUAL",
            )
        cutoff = (limit - 45 * NS) // NS * NS
        request_event = "WAIT_EXACT_DECISION" if exact else "CHECKER_REQUEST"
        need(
            last
            <= events[request_event]
            <= launched
            <= checked
            <= epoch(decision["reviewed_utc"])
            <= events[seal]
            <= epoch(marker["sealed_utc"])
            <= phase["start"]
            < cutoff
            and phase["start"] <= published < limit - 5 * NS
            and published - phase["start"] <= 45 * NS
            and checked - launched <= 120 * NS,
            "B06_HANDOFF_TIME",
        )
        last = published
    need(last <= run["observed_epoch_ns"], "B06_DRIVER_ORDER")
    session.review_start = review_start
    session.published = last
    session.cleanup_mono = cleanup["observed_mono_ns"]


class Session:
    inputs: dict[str, Any]
    cleanup_mono: int
    review_start: int
    published: int
    """Selected private B modules and an independently retained root identity.

    No ambient paths, default clocks, role assignments or dispatch transport.
    """

    def __init__(self, anchor: Any, *, controller: Any, commands: Any, transaction: Any, shared: Any, helper: Any, publication: Any, clock: Callable[[], dict[str, Any]]) -> None:
        self.anchor = anchor
        self.controller = controller
        self.b = commands
        self.tx = transaction
        self.shared = shared
        self.helper = helper
        self.publication = publication
        self.clock = clock
        self.root = Path(anchor["root"])
        self.job = self.root / "jobs" / ("job_" + str(anchor["job_id"]))
        self.directory = self.job / "terminal_observations"
        self.io = controller.LocalIO(self.root)
        self.origin = anchor["entry"]
        self.last = self.origin["mono"]
        tick(self.origin, self.origin)
        room(self.origin["utc"], anchor["overhead_ns"], phase="B")
        self.schedule = commands.terminal_schedule(
            entry_mono_ns=self.last,
            entry_epoch_ns=self.origin["utc"],
            absolute_window_end_epoch_ns=window.END_NS,
        )
        self.identity = {k: anchor[k] for k in ("job_id", "nonce", "source_sha", "selection_sha256", "uid")}
        self.inputs = {}
        self.check_root()

    def check_root(self) -> None:
        a = self.anchor
        need(
            a["version"] == VERSION
            and self.root.is_absolute()
            and self.root.resolve() == self.root
            and self.root.name == "B-execution"
            and self.root.parent == self.tx.GRANTS_PATH.parent
            and self.root.parent == self.controller.T
            and a["uid"] == 60099
            and type(a["job_id"]) is int
            and a["job_id"] > 0
            and window.windows.is_hash(a["nonce"], 32)
            and window.windows.is_hash(a["source_sha"], 40)
            and window.windows.is_hash(a["selection_sha256"])
            and a["source_sha"] == self.helper.SOURCE,
            "B06_ANCHOR",
        )
        for p, key in ((self.root, "root_id"), (self.directory, "bank_id")):
            s = p.lstat()
            need(
                p.resolve() == p
                and stat.S_ISDIR(s.st_mode)
                and stat.S_IMODE(s.st_mode) == 0o700
                and s.st_uid == os.geteuid()
                and a[key] == [s.st_dev, s.st_ino],
                "B06_ROOT_CHANGED",
            )

    def utc(self, mono: Any) -> Any:
        return self.origin["utc"] + mono - self.origin["mono"]

    def now(self) -> Any:
        t = self.clock()
        mono = tick(self.origin, t)
        need(mono >= self.last, "B06_REVERSED")
        self.last = mono
        return t

    def raw(self, path: Any, maximum: int=65536) -> Any:
        data = self.controller.original_bytes(path, maximum)
        key = str(path.relative_to(self.root))
        pin = self.b.sha(data)
        need(self.inputs.setdefault(key, pin) == pin, "B06_CHANGED")
        return data

    def value(self, path: Path, maximum: int=65536) -> Any:
        raw = self.raw(path, maximum)
        value = json.loads(raw)
        need(canonical(value) == raw, "B06_CANONICAL")
        return value

    def ref(self, p: Any, maximum: int=65536) -> dict[str, Any]:
        return dict(path=str(p), sha256=self.b.sha(self.controller.original_bytes(p, maximum)))

    def binding(self) -> Any:
        return self.value(self.directory / "OBSERVER_BINDING.record")

    def execution(self) -> Any:
        a = self.anchor
        self.check_root()
        same(
            self.value(self.root / "ORIGINAL_B_ENTRY.record"),
            dict(
                entry_mono_ns=self.origin["mono"],
                entry_epoch_ns=self.origin["utc"],
                source_sha=a["source_sha"],
                nonce=a["nonce"],
                no_clock_reset=True,
            ),
        )
        observer = self.binding()
        same(observer["schedule"], self.schedule)
        for key in ("record_count", "record_bytes", "read_calls", "read_bytes", "write_bytes"):
            expected = getattr(
                self.b.ObservationOwner, "MAX_" + ("RECORDS" if key == "record_count" else key.upper())
            )
            same(observer["maximum_" + key], expected)
        for key in ("job_id", "nonce", "source_sha", "selection_sha256"):
            same(observer[key], a[key])
        request = a["request"]
        same(request["B_observer_binding_ref"], self.ref(self.directory / "OBSERVER_BINDING.record"))
        same(request["B_execution_binding_ref"], self.ref(self.root / "B_GRANT_JOB_BINDING.record"))
        need(
            request["transaction_id"] == self.tx.TRANSACTIONS[0]
            and request["B_commands_helper_ref"]["sha256"] == self.b.sha(Path(self.b.__file__).read_bytes()),
            "B06_HELPER",
        )
        original: dict[str, Any] = dict(
            job_id=a["job_id"], source_git_sha=a["source_sha"], identity_sha256=a["selection_sha256"]
        )
        binding = self.tx.validate_B_execution_binding(
            request, dict(originals=[original]), a["parent"], self.shared
        )
        need(binding["nonce"] == a["nonce"] and binding["B_slot"] == 1, "B06_SLOT")
        marker = self.tx.value_ref(binding["consumed_marker_ref"])
        receipt = self.tx.value_ref(binding["submission_ref"])
        op = self.tx.value_ref(receipt["original_operation"])
        need(
            self.last >= self.origin["mono"]
            and self.origin["mono"]
            <= marker["consumed_mono_ns"]
            <= op["entry_mono_ns"]
            <= op["complete_mono_ns"]
            <= receipt["observed_mono_ns"]
            < op["deadline_mono_ns"]
            <= op["entry_mono_ns"] + 15 * NS
            and marker["consumed_epoch_ns"] == self.utc(marker["consumed_mono_ns"])
            and receipt["observed_epoch_ns"] == self.utc(receipt["observed_mono_ns"]),
            "B06_SUBMIT",
        )
        room(self.utc(op["entry_mono_ns"]), a["overhead_ns"], phase="B")
        for i, label, units in (
            (1, "NEW_B_SOLE_ORDINARY_SUBMISSION", 4),
            (2, "NEW_B_ONLINE_HANDOFF_DRIVER", 1),
        ):
            log = self.value(self.root / f"INVOCATION_{i:04d}.record")
            need(
                log["label"] == label
                and log["declared_process_invocations"] == units
                and log["observed_epoch_ns"] == self.utc(log["observed_mono_ns"]),
                "B06_INVOCATION",
            )
        state = self.tx.value_ref(binding["execution_state_ref"])
        first = self.value(self.root / "INVOCATION_0001.record")
        need(
            marker["consumed_mono_ns"] <= first["observed_mono_ns"] <= op["complete_mono_ns"]
            and receipt["observed_mono_ns"] <= state["observed_mono_ns"] <= log["observed_mono_ns"]
            and state["observed_epoch_ns"] == self.utc(state["observed_mono_ns"]),
            "B06_STATE",
        )
        return log["observed_mono_ns"]

    def prefix(self, returns: Any, snapshot: dict[str, Any]) -> Any:
        """Reparse every original and derive the bank instead of trusting counters."""
        earliest = self.execution()
        need(len(returns) == 15, "B06_PREFIX")
        bound = self.binding()
        bank = self.shared.new_query_bank(normal_slots=16, cancellation_slots=0)
        read_calls = read_bytes = 0
        written = len(canonical(bound))
        for index, stored in enumerate(returns):
            name = f"TERMINAL_QUERY_{index + 1:02d}"
            op = self.value(self.directory / (name + ".record"), 16384)
            facts = self.shared._validate_query_original(op, bound, **self.identity, prefix=True)
            query_time(op, facts, self.origin["utc"])
            self.previous = facts
            need(facts["status"] in ("ACCOUNTING_PENDING", "NONTERMINAL"), "B06_PRIOR_TERMINAL")
            lower, upper = self.b.slot_bounds(self.schedule, index)
            entered = op["entered_mono_ns"]
            need(
                op["operation"] == name
                and max(earliest, lower) <= entered < upper
                and op["entered_epoch_ns"] == self.utc(entered)
                and op["completed_epoch_ns"] == self.utc(op["completed_mono_ns"])
                and type(stored) is int
                and op["completed_mono_ns"] <= stored < op["deadline_mono_ns"]
                and stored < self.schedule["deadline_mono_ns"],
                "B06_ORDER",
            )
            log = self.value(self.root / f"INVOCATION_{index + 3:04d}.record")
            need(
                log["version"] == "stage12_operating_invocation_observation_v1"
                and log["label"] == name
                and log["declared_process_invocations"] == 4
                and log["administrative_funding_gate"] is False
                and entered <= log["observed_mono_ns"] <= op["spawn_entered_mono_ns"]
                and log["observed_epoch_ns"] == self.utc(log["observed_mono_ns"]),
                "B06_BANK",
            )
            earliest = entered + 120 * NS
            bank.update(used=index + 1, normal_used=index + 1, last_started_mono_ns=entered)
            read_calls += op["read_calls"]
            read_bytes += op["stdout_bytes"] + op["stderr_bytes"]
            written += len(canonical(op))
        same(snapshot["query_bank"], bank)
        o = self.b.ObservationOwner
        need(
            snapshot["first_record_failure"] is None
            and snapshot["records"] == 16
            and snapshot["creations"] == 17
            and snapshot["entered_mono_ns"] == self.origin["mono"]
            and snapshot["end_mono_ns"] == self.schedule["deadline_mono_ns"]
            and snapshot["end_epoch_ns"] == self.schedule["deadline_epoch_ns"]
            and written == snapshot["write_bytes"] <= o.MAX_WRITE_BYTES
            and read_bytes + written == snapshot["read_bytes"] <= o.MAX_READ_BYTES
            and read_calls + 32 <= snapshot["read_calls"] <= o.MAX_READ_CALLS,
            "B06_ACCOUNTING",
        )
        validate_handoffs(self, self.value(self.root / "ROOT_LOCAL_DRIVER_CLEANUP.record"))
        for name in ("FIRST_ROOT_FAILURE.record",):
            need(not os.path.lexists(self.root / name), "B06_FAILURE")
        return digest(self.inputs)

    def untouched(self) -> Any:
        allowed = {"OBSERVER_BINDING.record", *(f"TERMINAL_QUERY_{i:02d}.record" for i in range(1, 16))}
        need(
            set(os.listdir(self.directory)) == allowed
            and not os.path.lexists(self.root / "QUALIFYING_TERMINAL_OBSERVATION.record")
            and not os.path.lexists(self.root / "INVOCATION_0018.record"),
            "B06_SPENT",
        )
        return self.directory.stat().st_ctime_ns

    def pause(self, owner: Any, returns: Any) -> dict[str, Any]:
        snapshot = owner.snapshot()
        evidence = self.prefix(returns, snapshot)
        owner.check()
        t = self.now()
        need(
            self.anchor["controller_pid"] == os.getpid()
            and self.cleanup_mono <= t["mono"]
            and returns[-1] <= t["mono"] < self.schedule["deadline_mono_ns"]
            and self.io.failed is False,
            "B06_LATE",
        )
        row: dict[str, Any] = dict(
            version=VERSION,
            status=PAUSE,
            anchor=digest(self.anchor),
            originals=evidence,
            returns=returns,
            observer=snapshot,
            bank_ctime=self.untouched(),
            entered=t,
            reads=15,
            spent_units=60,
            unused=1,
            workload_acceptance=False,
        )
        pin = self.io.rec(self.root / "B06_PAUSE.record", row)
        # Only the returned post-fsync pin is eligible for independent custody.
        finish = self.now()
        need(finish["mono"] < self.schedule["deadline_mono_ns"], "B06_LATE")
        return dict(pause=pin, closed=finish)

    def reopen(self, custody: Any, *, charged: bool=False) -> Any:
        self.check_root()
        path = self.root / "B06_PAUSE.record"
        same(custody["pause"], self.ref(path))
        row = self.controller.value_ref(custody["pause"], 65536)
        self.inputs.clear()
        evidence = self.prefix(row["returns"], row["observer"])
        expected: dict[str, Any] = dict(
            version=VERSION,
            status=PAUSE,
            anchor=digest(self.anchor),
            originals=evidence,
            returns=row["returns"],
            observer=row["observer"],
            bank_ctime=row["bank_ctime"],
            entered=row["entered"],
            reads=15,
            spent_units=60,
            unused=1,
            workload_acceptance=False,
        )
        same(row, expected)
        exit_record = custody.get("controller_exit")
        pid = self.anchor["controller_pid"]
        need(
            type(exit_record) is dict and type(pid) is int and pid > 0 and pid != os.getpid(), "B06_CONTROLLER"
        )
        same(
            exit_record,
            dict(
                pid=pid,
                pause_sha256=custody["pause"]["sha256"],
                joined=True,
                stdout_eof=True,
                stderr_eof=True,
                exit_code=0,
                observed=exit_record["observed"],
            ),
        )
        need(
            max(row["returns"][-1], self.cleanup_mono)
            <= tick(self.origin, row["entered"])
            <= tick(self.origin, custody["closed"])
            <= tick(self.origin, exit_record["observed"])
            < self.schedule["deadline_mono_ns"],
            "B06_CLOSURE",
        )
        if not charged:
            need(row["bank_ctime"] == self.untouched(), "B06_REPLAY")
        return row

    def readback(self, custody: Any, trigger: Any, examiner: Any) -> Any:
        """Independent operator-side verification. Does not spend an observation."""
        row = self.reopen(custody)
        proof: dict[str, Any] = dict(
            version=VERSION,
            trigger=digest(trigger),
            custody=digest(custody),
            originals=row["originals"],
            examiner=examiner,
            checked=self.now(),
        )
        self.check_return(row, custody, trigger, proof, proof["checked"])
        return proof

    def check_return(self, row: dict[str, Any], custody: Any, trigger: Any, proof: dict[str, Any], now: Any) -> None:
        a = self.anchor
        need(
            type(trigger) is dict and trigger.get("kind") in ("OWNER_RETURN", "OWNER_NOTIFICATION"),
            "B06_TRIGGER",
        )
        same(
            trigger,
            dict(
                kind=trigger["kind"],
                custody=digest(custody),
                identity=self.identity,
                owner=a["owner"],
                at=trigger["at"],
            ),
        )
        same(
            proof,
            dict(
                version=VERSION,
                trigger=digest(trigger),
                custody=digest(custody),
                originals=row["originals"],
                examiner=a["examiner"],
                checked=proof["checked"],
            ),
        )
        need(
            a["examiner"] != a["operator"]
            and a["examiner"]
            and a["owner"]
            and a["operator"]
            and tick(self.origin, custody["controller_exit"]["observed"])
            < tick(self.origin, trigger["at"])
            <= tick(self.origin, proof["checked"])
            <= tick(self.origin, now),
            "B06_RETURN_ORDER",
        )
        need(now["mono"] >= row["observer"]["query_bank"]["last_started_mono_ns"] + 120 * NS, "B06_SPACING")
        room(now["utc"], a["overhead_ns"], phase="RETURN")

    def qualifier(self, facts: dict[str, Any], ordinal: int, extra: Any=None) -> Any:
        label = f"TERMINAL_QUERY_{ordinal:02d}"
        value: dict[str, Any] = dict(
            version="stage12_qualifying_terminal_original_binding_v1",
            semantic_role=ROLE,
            policy=self.shared.FIRST_TERMINAL_POLICY,
            query_operation=self.ref(self.directory / (label + ".record")),
            observer_binding=self.ref(self.directory / "OBSERVER_BINDING.record"),
            operation=label,
            persistence_return_mono_ns=facts["query_persistence_return_mono_ns"],
            driver_closure="SEPARATELY_REQUIRED",
            scientific_acceptance=False,
        )
        if extra is not None:
            value.update(version=VERSION, continuation=extra)
        return self.io.rec(self.root / "QUALIFYING_TERMINAL_OBSERVATION.record", value)

    def deferred(self, custody: Any, trigger: Any, proof: dict[str, Any], frame: Any) -> dict[str, Any]:
        """One process, one contender. No automatic, diagnostic or cleanup query."""
        import fcntl

        fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            need(self.anchor["bank_id"] == [os.fstat(fd).st_dev, os.fstat(fd).st_ino], "B06_BANK")
            row = self.reopen(custody)
            start = self.now()
            self.check_return(row, custody, trigger, proof, start)
            owner = self.b.deferred_owner(self.directory, row["observer"], start, self.schedule)

            def charge(label: str, units: Any) -> None:
                need(label == "TERMINAL_QUERY_16" and units == 4 and owner.bank["used"] == 16, "B06_CHARGE")
                self.check_root()
                need(self.untouched() == row["bank_ctime"], "B06_REPLAY")
                instant = self.now()
                self.check_return(row, custody, trigger, proof, instant)
                entry = owner.bank["last_started_mono_ns"]
                need(start["mono"] <= entry <= instant["mono"], "B06_QUERY_CLOCK")
                owner.record(
                    "B06_SPENT.record", self.charge_record(custody, trigger, proof, start, instant, owner.bank)
                )
                # Both the O_EXCL claim and original invocation ledger precede Popen.
                log = self.controller.InvocationLog(self.io)
                log.sequence = 17
                log(label, units)
                self.check_return(row, custody, trigger, proof, self.now())
                self.check_root()

            facts = self.shared.run_query(
                fictional_argv(frame),
                self.shared.QueryParser(self.identity["job_id"], self.identity["nonce"], self.identity["uid"]),
                owner,
                owner.record,
                "TERMINAL_QUERY_16",
                charge,
                bank=owner.bank,
            )
            need(
                facts["status"] == "AUTHORITATIVE_TERMINAL" and facts["all_completed_zero"] is True,
                "B06_INCOMPLETE_SPENT",
            )
            extra: dict[str, Any] = dict(
                custody=custody,
                trigger=trigger,
                proof=proof,
                charge=self.ref(self.directory / "B06_SPENT.record"),
                snapshot=owner.snapshot(),
            )
            # Reopen the same originals after the read and before qualification.
            self.reopen(custody, charged=True)
            op = self.value(self.directory / "TERMINAL_QUERY_16.record", 16384)
            self.final_query(op, start)
            pin = self.qualifier(facts, 16, extra)
            finish = self.now()
            need(
                finish["mono"] < start["mono"] + 20 * NS
                and finish["mono"] < facts["query_persistence_return_mono_ns"] + 5 * NS,
                "B06_FINALIZATION",
            )
            room(finish["utc"], self.anchor["overhead_ns"], phase="POST_B")
            return dict(binding=pin, closed=finish)
        finally:
            os.close(fd)

    def charge_record(self, custody: Any, trigger: Any, proof: dict[str, Any], start: Any, instant: Any, bank: Any) -> dict[str, Any]:
        return dict(
            version=VERSION,
            identity=self.identity,
            custody=digest(custody),
            trigger=digest(trigger),
            proof=digest(proof),
            start=start,
            charge=instant,
            bank=bank,
            units=4,
            total_units=64,
            no_refund=True,
        )

    def verify_deferred(self, request: dict[str, Any], plan: dict[str, Any], qualification: Any, *, external: Any) -> Any:
        """Consumer also needs the separate retained return and closure pins."""
        final = external["final"]
        same(final["binding"], request["B_terminal_binding_ref"])
        same(final["binding"], self.ref(self.root / "QUALIFYING_TERMINAL_OBSERVATION.record"))
        same(qualification, self.controller.value_ref(final["binding"]))
        extra = qualification["continuation"]
        for key in ("trigger", "proof", "custody"):
            same(extra[key], external[key])
        trigger, proof, custody = extra["trigger"], extra["proof"], extra["custody"]
        row = self.reopen(custody, charged=True)
        a = self.anchor
        original = plan["originals"][0]
        same(
            original,
            dict(
                role="B",
                job_id=a["job_id"],
                source_git_sha=a["source_sha"],
                identity_kind="ALLOCATION_SELECTION",
                identity_sha256=a["selection_sha256"],
                terminal_sha256=request["B_terminal_ref"]["sha256"],
            ),
        )
        for key in (
            "B_observer_binding_ref",
            "B_execution_binding_ref",
            "B_commands_helper_ref",
            "transaction_id",
        ):
            same(request[key], a["request"][key])
        same(request["B_driver_closure_ref"], self.ref(self.job / "ROOT_DRIVER_TERMINAL.record"))
        same(request["B_terminal_ref"], self.ref(self.directory / "TERMINAL_QUERY_16.record"))
        same(extra["charge"], self.ref(self.directory / "B06_SPENT.record"))
        op = self.controller.value_ref(request["B_terminal_ref"], 16384)
        charge = self.controller.value_ref(extra["charge"])
        started, spent = charge["start"], charge["charge"]
        for point in (started, spent):
            self.check_return(row, custody, trigger, proof, point)
        entry = op["entered_mono_ns"]
        bank = row["observer"]["query_bank"] | dict(used=16, normal_used=16, last_started_mono_ns=entry)
        same(charge, self.charge_record(custody, trigger, proof, started, spent, bank))
        snapshot = extra["snapshot"]
        same(snapshot["query_bank"], bank)
        for key, limit in (
            ("read_calls", self.b.ObservationOwner.MAX_READ_CALLS),
            ("read_bytes", self.b.ObservationOwner.MAX_READ_BYTES),
            ("write_bytes", self.b.ObservationOwner.MAX_WRITE_BYTES),
        ):
            need(row["observer"][key] < snapshot[key] <= limit, "B06_LIMIT")
        prior = row["observer"]
        size = len(canonical(op)) + len(canonical(charge))
        need(
            snapshot["write_bytes"] == prior["write_bytes"] + size
            and snapshot["read_bytes"] == prior["read_bytes"] + size + op["stdout_bytes"] + op["stderr_bytes"]
            and snapshot["read_calls"] >= prior["read_calls"] + op["read_calls"] + 4
            and snapshot["end_mono_ns"] == started["mono"] + 15 * NS
            and snapshot["end_epoch_ns"] == started["utc"] + 15 * NS
            and snapshot["entered_mono_ns"] == self.origin["mono"],
            "B06_COUNTERS",
        )
        need(
            snapshot["records"] == 18
            and snapshot["creations"] == 19
            and snapshot["first_record_failure"] is None,
            "B06_COUNTERS",
        )
        log = self.value(self.root / "INVOCATION_0018.record")
        need(
            log["label"] == "TERMINAL_QUERY_16"
            and log["declared_process_invocations"] == 4
            and log["observed_epoch_ns"] == self.utc(log["observed_mono_ns"])
            and started["mono"]
            <= entry
            <= spent["mono"]
            <= log["observed_mono_ns"]
            <= op["spawn_entered_mono_ns"]
            and op["entered_epoch_ns"] == self.utc(entry)
            and op["completed_epoch_ns"] == self.utc(op["completed_mono_ns"]),
            "B06_SPENT_ORDER",
        )
        room(self.utc(op["spawn_entered_mono_ns"]), a["overhead_ns"], phase="RETURN")
        persisted = qualification["persistence_return_mono_ns"]
        finish = tick(self.origin, final["closed"])
        need(
            op["completed_mono_ns"] <= persisted < op["deadline_mono_ns"] <= started["mono"] + 15 * NS
            and persisted <= finish < persisted + 5 * NS
            and finish <= self.now()["mono"],
            "B06_LATE",
        )
        room(self.utc(finish), a["overhead_ns"], phase="POST_B")
        room(self.now()["utc"], a["overhead_ns"], phase="POST_B")
        same(
            qualification,
            dict(
                version=VERSION,
                semantic_role=ROLE,
                policy=self.shared.FIRST_TERMINAL_POLICY,
                query_operation=request["B_terminal_ref"],
                observer_binding=request["B_observer_binding_ref"],
                operation="TERMINAL_QUERY_16",
                persistence_return_mono_ns=persisted,
                driver_closure="SEPARATELY_REQUIRED",
                scientific_acceptance=False,
                continuation=extra,
            ),
        )
        return self.final_query(op, started)

    def final_query(self, op: Any, started: Any) -> Any:
        verified = self.shared._validate_query_original(
            op,
            self.binding(),
            **self.identity,
            deferred_limits=(started["mono"] + 15 * NS, started["utc"] + 15 * NS),
        )
        query_time(
            op,
            verified["facts"],
            self.origin["utc"],
            previous=self.previous,
            review=self.review_start,
            published=self.published,
        )
        need(verified["facts"]["all_completed_zero"] is True, "B06_NOT_SUCCESS")
        return verified


def fictional_argv(raw: bytes) -> list[Any]:
    """The inactive transport can only emit bounded invented bytes locally."""
    import sys

    need(type(raw) is bytes and len(raw) <= 4096 and raw.startswith(b"S12TERM1|BEGIN|"), "B06_FIXTURE")
    return [sys.executable, "-I", "-B", "-c", "import os;os.write(1," + repr(raw) + ")"]


def observe(session: Any, owner: Any, charge: Callable[[int], None], frame_at: Callable[..., Any], service: Any) -> tuple[Any, Any] | tuple[None, Any]:
    """Automatic branch of the inactive controller. Never request slot 16."""
    session.execution()
    returns = []
    for i in range(15):
        frame = frame_at(i)
        wire = SimpleNamespace(
            run_query=session.shared.run_query,
            QueryParser=session.shared.QueryParser,
            query_argv=lambda job, nonce: fictional_argv(frame),
        )
        facts = session.b.run_observation(
            shared=wire,
            schedule=session.schedule,
            index=i,
            job_id=session.identity["job_id"],
            nonce=session.identity["nonce"],
            owner=owner,
            record=owner.record,
            charge=charge,
            service=service,
            bank=owner.bank,
        )
        returns.append(facts["query_persistence_return_mono_ns"])
        if facts["status"] == "AUTHORITATIVE_TERMINAL":
            op = session.value(session.directory / f"TERMINAL_QUERY_{i + 1:02d}.record", 16384)
            session.shared.validate_first_terminal_original(op, session.binding(), **session.identity)
            need(
                session.b.first_terminal_disposition(
                    facts, job_id=session.identity["job_id"], nonce=session.identity["nonce"]
                )
                != "INCOMPLETE",
                "B06_NORMAL",
            )
            return session.qualifier(facts, i + 1), returns
    return None, returns
