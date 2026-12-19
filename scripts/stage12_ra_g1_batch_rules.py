"""The two fixed offline vetoes. No callback may supply a verdict."""
from __future__ import annotations

from pathlib import Path
from stage12_ra_g1_environment_launch import epoch_ns
import os

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_ra_g1_assurance as assurance,
    s12_ra_g1_execution as execution,
    s12_ra_g1_rep_coverage_contract as coverage,
)
import stage12_prepare_ra_g1 as builder
import stage12_ra_g1_diagnostic as diagnostic
from stage12_ra_g1_batch import (
    CAN,
    M,
    S,
    allocation,
    digest,
    get,
    need,
    read,
    same,
    sha,
    uint,
)


from typing import Any
from collections.abc import Iterator
def factual(batch: Any) -> dict[str, Any]:
    raw = batch.admitted()
    s = batch.selected
    p = batch.p
    job = raw["job"]
    uint(job)
    need(
        set(raw)
        == set(
            "job receipt times context wait bootstrap second kernel2 roster start_ack step".split()
        )
        and raw["step"] == "batch",
        "COLLECTOR",
    )
    b = raw["bootstrap"]
    need(
        set(b)
        == set(
            "source_sha scope facts manifest_sha256 job_id created_utc runtime_inventory capacity kernel_originals capacity_originals capacity_method capacity_restrictions resource_execution".split()
        ),
        "BOOTSTRAP",
    )
    need(
        b["job_id"] == str(job)
        and b["source_sha"] == s["source_sha"]
        and b["scope"] == allocation.SCOPE
        and s["valid_from"] <= b["created_utc"] < s["valid_until"],
        "ASSOCIATION",
    )
    need(
        raw["times"]["start"]["utc"][1]
        <= epoch_ns(b["created_utc"])
        <= raw["times"]["review"]["utc"][0],
        "BOOTSTRAP_TIME",
    )
    need(
        digest({k: v for k, v in b.items() if k != "manifest_sha256"}) == b["manifest_sha256"],
        "MANIFEST",
    )
    context = raw["context"]
    execution.validate_supervisor_context(context)
    uid = p["uid"]
    same(
        context["private_paths"],
        dict(
            allocation_root=s["paths"]["allocation_root"],
            resource_evidence_root=s["paths"]["output"],
            scratch_root=s["paths"]["allocation_root"],
        ),
        "PATHS",
    )
    need(
        context["source_git_sha"] == s["source_sha"]
        and context["slurm_job_id"] == job
        and context["run_nonce"] == s["intent_id"]
        and context["worker_uid"] == uid
        and context["boot_id"] == p["boot"]
        and context["selection_sha256"] == s["resource_selection_sha256"]
        and context["protected_paths"] is None,
        "CONTEXT",
    )
    same(
        b["resource_execution"],
        dict(
            schema_version=execution.EXECUTION_REQUEST,
            supervisor_context_sha256=digest(context),
            supervisor_context_path=s["paths"]["context"],
        ),
        "CONTEXT",
    )
    roster = raw["roster"]
    need(
        set(roster) == {"supervisor", "collector", "binder", "worker"}
        and len(set(roster.values())) == 4
        and min(roster.values()) > 0
        and roster["supervisor"] == context["supervisor"]["pid"]
        and context["supervisor"]["uid"] == uid,
        "ROSTER",
    )
    uint(*roster.values())
    wait = raw["wait"]
    allocation.validate_wait_record(
        wait,
        source_sha=s["source_sha"],
        allocation_selection_sha256=digest(s),
        supervisor_pid=roster["supervisor"],
        process_pid=roster["collector"],
    )
    uint(wait["exit_code"], wait["wait_status"], wait["acquired_mono_ns"])
    t = raw["times"]
    need(
        t["start"]["ns"]
        <= context["created_mono_ns"]
        <= raw["start_ack"][0]
        <= wait["acquired_mono_ns"]
        <= t["review"]["ns"],
        "WAIT",
    )
    for role, ack in zip(("start", "review", "bind", "worker"), raw["start_ack"], strict=True):
        uint(ack)
        need(0 <= ack - t[role]["ns"] <= 30 * S, "START_ACK")
    need(
        raw["start_ack"][0] <= wait["acquired_mono_ns"]
        and raw["start_ack"][1] <= t["fetch"]["ns"]
        and raw["start_ack"][2] <= t["exact_from"]["ns"]
        and raw["start_ack"][3] < t["final"]["ns"],
        "START_ACK",
    )
    for facts, kernel in [(b["facts"], b["kernel_originals"]), (raw["second"], raw["kernel2"])]:
        assurance.shape(facts, assurance.FACTS)
        for reading in facts.values():
            if isinstance(reading, dict) and reading.get("status") == "KNOWN":
                need(
                    raw["start_ack"][0] <= reading["acquired_mono_ns"] <= wait["acquired_mono_ns"],
                    "KERNEL_TIME",
                )
        need(
            facts["origin"] == "SYNTHETIC_TEST_ONLY"
            and facts["observation_inventory_sha256"] == digest(kernel)
            and all(
                context[key] == facts[key]
                for key in ("boot_id", "cgroup_namespace_inode", "mount_namespace_inode")
            ),
            "KERNEL",
        )
        same(
            kernel,
            dict(
                origin="FICTIONAL",
                uid=uid,
                job=job,
                boot=p["boot"],
                roster=roster,
                mount=context["mount_namespace_inode"],
                cgroup=context["cgroup_namespace_inode"],
                memory=6 * 2**30,
                cpus=2,
                identity=facts["visible_identity_inventory_sha256"],
            ),
            "ORIGINALS",
        )
        need(
            facts["memory_high_bytes"]["value"] == kernel["memory"]
            and facts["memory_max_bytes"]["value"] >= kernel["memory"],
            "MEMORY",
        )
    same(raw["second"], b["facts"], "DRIFT")
    same(
        b["runtime_inventory"],
        dict(
            job_id=str(job),
            backends=s["accounting_inventory"]["backends"],
            environment=digest(b["facts"]),
            service=False,
            protected=False,
        ),
        "RUNTIME",
    )
    cap = b["capacity"]
    assurance.validate_capacity(
        cap, selection_sha256=s["resource_selection_sha256"], scope=s["scope"]
    )
    need(cap["owner_reported_approval_sha256"] == s["records"]["project_approval"], "OWNER")
    same(
        b["capacity_originals"],
        dict(
            root=[s["paths"]["allocation_root"]],
            statvfs={k: cap[k]["value"] for k in ("bavail_bytes", "favail")},
        ),
        "CAPACITY",
    )
    same(
        [b["capacity_method"], b["capacity_restrictions"]],
        [{"SYNTHETIC": True}] * 2,
        "CAPACITY_METHOD",
    )
    need(
        raw["start_ack"][0]
        <= cap["bavail_bytes"]["acquired_mono_ns"]
        == cap["favail"]["acquired_mono_ns"]
        <= wait["acquired_mono_ns"],
        "CAPACITY_TIME",
    )
    assurance.check_capacity(
        cap, next_write_bytes=240 * M, next_creations=1544, now_mono_ns=wait["acquired_mono_ns"]
    )
    return dict(
        schema_version="stage12_b_delegated_factual_v1",
        decision="ALLOW_OFFLINE_BUILD",
        package=batch.review.package,
        selection=digest(s),
        bootstrap=digest(b),
        collector=digest(raw),
        rules=batch.review.rules,
        job=job,
        at=t["factual_publish"],
    )


def rebuild(batch: Any) -> Any:
    proof = factual(batch)
    same(get(batch.root / "factual"), proof, "FACTUAL")
    s = batch.selected
    inputs = batch.p["inputs"]
    need(
        set(inputs) == {"adoption", "project_approval", "resource_review", "implementation_report"},
        "ROLES",
    )
    for name in ("adoption", "project_approval", "resource_review"):
        need(digest(inputs[name]) == s["records"][name], "INPUT_RECORD")
    return builder.build(
        s,
        get(batch.root / "collector")["bootstrap"],
        source_files=s["source_files"],
        independent_bootstrap_review=proof,
        issued=False,
        **dict(inputs, implementation_report=inputs["implementation_report"].encode()),
    )


def members(data: dict[str, Any], objects: dict[str, Any]) -> Iterator[Any]:
    yield "input.json", CAN(data)
    for name, obj in objects["role_records"].items():
        yield "binding/" + name + ".record", CAN(obj)
    for name in ("diagnostic_selection", "diagnostic_resources"):
        yield "binding/" + name + ".record", CAN(objects[name])
    yield "binding/integration_review.binding.json", CAN(objects["integration_review"])
    yield "binding/integration_review.md", objects["integration_report_utf8"].encode()
    for values in objects["resource_evidence"].values():
        for key, obj in values.items():
            need(key == digest(obj), "EVIDENCE_HASH")
            yield "binding/resource_evidence/" + key + ".record", CAN(obj)


def exact(batch: Any) -> dict[str, Any]:
    """Regenerate from preimages, then apply separate semantic and membership checks."""
    data, objects = rebuild(batch)
    root = batch.root / "prepared"
    expected = dict(members(data, objects))
    need(0 < len(expected) <= 128 and sum(map(len, expected.values())) <= 16 * M, "BUNDLE_CAP")
    for parent in (root, root / "binding", root / "binding/resource_evidence"):
        allocation.private(parent)
        need(not parent.is_symlink(), "LINK")
        children = {
            Path(name).relative_to(parent).parts[0]
            for name in (root / path for path in expected)
            if name.is_relative_to(parent)
        }
        need(set(os.listdir(parent)) == children, "MEMBERSHIP")
    for path, raw in expected.items():
        need(read(root / path) == raw, "MATERIALIZATION")
    actual = get(root / "input.json")
    s = batch.selected
    diagnostic.validate_envelope(actual, s["source_sha"], for_execution=False)
    need(
        actual["version"] == diagnostic.REP_COVERAGE_VERSION
        and actual["selection"]["status"] == "UNISSUED",
        "SELECTION",
    )
    diagnostic.validate_workloads(actual)
    diagnostic.validate_grants(actual, root / "binding")
    resource = objects["resource_selection"]
    assurance.validate_selection(resource)
    diagnostic.validate_resource_family(actual["version"], resource)
    config = actual["configuration"]
    collector = get(batch.root / "collector")
    need(
        digest(resource) == s["resource_selection_sha256"]
        and resource["adoption_sha256"] == collector["context"]["adoption_sha256"],
        "RESOURCE",
    )
    same(
        config["command_paths"],
        dict(
            source=s["paths"]["source"],
            input=s["paths"]["input"],
            output=s["paths"]["output"],
            evidence_bundle=s["paths"]["binding"],
        ),
        "COMMAND",
    )
    same(config["resource_execution"], collector["bootstrap"]["resource_execution"], "EXECUTION")
    review = get(root / "binding/integration_review.binding.json")
    need(
        review["configuration_sha256"] == digest(config)
        and review["source_files"] == s["source_files"]
        and review["report_sha256"] == sha(read(root / "binding/integration_review.md")),
        "REVIEW",
    )
    for item, phase in zip(config["campaigns"], actual["phases"], strict=True):
        start = phase["start"]
        need(
            start["client_git_sha"] == s["source_sha"]
            and start["implementation_review_sha256"] == digest(review)
            and start["profile_sha256"] == digest(item["profile"])
            and start["plan_sha256"] == digest(item["plan"])
            and start["sampling_policy_sha256"] == coverage.POLICY_SHA,
            "CAMPAIGN",
        )
    need(
        str(root / "input.json") == s["paths"]["input"]
        and str(root / "binding") == s["paths"]["binding"]
        and str(batch.root / "work") == s["paths"]["output"]
        and str(batch.root / "factual") == s["paths"]["review"]
        and str(batch.root / "exact") == s["paths"]["release"],
        "LAYOUT",
    )
    return dict(
        schema_version="stage12_b_delegated_exact_v1",
        decision="ALLOW_OFFLINE_REPLAY",
        factual=digest(get(batch.root / "factual")),
        inventory={k: sha(v) for k, v in expected.items()},
        input=digest(actual),
        rules=batch.review.rules,
        at=collector["times"]["exact_publish"],
    )


def replay(batch: Any) -> dict[str, Any]:
    value = exact(batch)
    same(get(batch.root / "exact"), value, "EXACT")
    return dict(
        package=batch.review.package,
        exact=digest(value),
        job=batch.receipt()[0],
        handoff=get(batch.root / "collector")["times"]["handoff"],
    )


def dispatch_input(batch: Any) -> tuple[Any, Any]:
    """Controller only. Bind the exact admitted bytes before the one-shot handoff."""
    verified = replay(batch)
    same(get(batch.root / "handoff"), verified, "HANDOFF")
    same(batch.spent("supervisor"), verified, "SUPERVISOR")
    exact_record = get(batch.root / "exact")
    same(digest(exact_record), verified["exact"], "EXACT")
    raw = read(batch.root / "prepared/input.json")
    same(sha(raw), exact_record["input"], "INPUT")
    resource_id = batch.selected["resource_selection_sha256"]
    resource = get(batch.root / "prepared/binding/resource_evidence" / (resource_id + ".record"))
    same(digest(resource), resource_id, "RESOURCE")
    order: dict[str, Any] = dict(
        scope="SYNTHETIC_OFFLINE_ONLY",
        job=verified["job"],
        handoff=digest(verified),
        source=batch.selected["source_sha"],
        input=exact_record["input"],
    )
    batch.spend("reserve", reserve(allocation.parse(raw), resource))
    batch.spend("worker", verified)
    return order, raw


def reserve(data: dict[str, Any], resource: dict[str, Any]) -> dict[str, Any]:
    """Charge the full selected campaign budgets once, before the first attempt."""
    from safe_geocoding_pipeline.preprocessing.stages.s12_ra_g1_public import ApplicationControls

    controls = ApplicationControls(resource, check=lambda: assurance.validate_selection(resource))
    limits = resource["limits"]
    # Each stage already includes telemetry and monitor creations. Stage 5
    # owns the residual. Keep the parallel sublimits, never add them twice.
    total = sum(stage["creations"] for stage in limits["stages"])
    need(total == limits["creations"] and limits["stages"][4]["creations"] >= 4096, "CREATIONS")
    controls.reserve_components(240 * M, total)
    controls.reserve_components(limits["monitor_bytes"] + limits["closure_reserve_bytes"], 0)
    controls.reserve_components(2 * 1500 * 32768 + data["limits"]["native_helper_bytes_reserve"], 0)
    events = attempts = 0
    for phase, stage in zip(data["configuration"]["campaigns"], limits["stages"][:4], strict=True):
        budget = phase["plan"]["budgets"]
        count = budget["data_attempts"] + budget["control_http_attempts"]
        same(
            [budget["event_count"], budget["storage_bytes"], count],
            [stage["events"], stage["logical_write_bytes"], stage["attempts"]],
            "STAGE_CAP",
        )
        controls.reserve_components(budget["storage_bytes"], 0)
        events += stage["events"]
        attempts += count
    need(
        events == limits["application_counters"]["EVENT_FILE"] == 57237 and attempts == 535,
        "LIABILITY",
    )
    return dict(
        usage=controls.snapshot(),
        events=events,
        liability=attempts,
        attempt_stop=107,
        input_bytes=len(CAN(data)),
        native=0,
        monitor_rows=limits["monitor_rows"],
    )


def verify_counters(batch: Any, data: dict[str, Any]) -> Any:
    resource = get(
        batch.root
        / "prepared/binding/resource_evidence"
        / (batch.selected["resource_selection_sha256"] + ".record")
    )
    value = reserve(data, resource)
    same(batch.spent("reserve"), value, "COUNTERS")
    return value
