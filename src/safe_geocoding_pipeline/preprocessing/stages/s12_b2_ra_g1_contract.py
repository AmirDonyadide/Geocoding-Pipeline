"""WF-AP2 protected composition: AP acquisition and strict SP-B-r2 science.

This family is selected by exact versions. Public corpus exceptions and public
monitoring relations are never imported. Descriptors confer no authority.
"""

from __future__ import annotations

from copy import deepcopy
import json

from typing import Any, Callable, Iterable, Iterator, Protocol, TYPE_CHECKING
from types import ModuleType
from pathlib import Path

if TYPE_CHECKING:
    from typing import Any, Callable, Iterable, Iterator
    from pathlib import Path

from . import s12_b2_contract as b
from . import s12_b2_operations as old
from . import s12_public_sampling_contract as ap1
from . import s12_retrieval_contract as c

class SnapshotObserver(Protocol):
    def snapshot(self) -> dict[str, Any]:
        """Return the checked timing observation."""


AP_ENABLED = True
M2_ENABLED = False
RA_ENABLED = True
LOGICAL_SCRATCH = True
PAGED_HISTORY = True
POST_SAMPLING_EVENT_KINDS = ("POSTFLIGHT_OBSERVED", "SEGMENT_REVIEWED")
SCOPE = old.SCOPE
PROFILE = "stage12_development_operations_b2_ap_ra_g1_v1"
PLAN = "stage12_development_workload_plan_b2_ap_ra_g1_v1"
START = "stage12_development_operations_campaign_b2_ap_ra_g1_v1"
EVENT = "stage12_development_controller_event_b2_ap_ra_g1_v1"
REPORT = "stage12_development_operations_report_b2_ap_ra_g1_v1"
SNAPSHOT = "stage12_development_recovery_snapshot_b2_ap_ra_g1_v1"
MEASUREMENT = "stage12_development_measurement_report_b2_ap_ra_g1_v1"
POLICY_VERSION = "stage12_development_sampling_policy_b2_ap_ra_g1_v1"
SEED = "stage12_development_sampling_seed_b2_ap_ra_g1_v1"
OBSERVATION = "stage12_development_resource_observation_b2_ap_ra_g1_v1"
BOUND = "stage12_resource_assurance_binding_ra_g1_v1"
TIMING = "stage12_public_path_timing_ra_g1_v1"
TIMING_WIRE = True
ASSURANCE_METHOD = "LOGICAL_LIMITS_AND_SCOPED_MONITORING"
CONFIG = "stage12_development_sampling_configuration_b2_ap_ra_g1_v1"
SCHEMA_BUNDLE = "stage12_development_sampling_schemas_b2_ap_ra_g1_v1"
RULE_BUNDLE = b.digest(
    {"composition": "WF-AP2-T3-RA-G1-P1a", "science": b.DESIGN_SHA256}
)
CONTROL_BEGIN, CONTROL_FINISH = old.CONTROL_BEGIN, old.CONTROL_FINISH
RESERVATION, MEMORY, COUNT_KEYS, FAILURES = (
    old.RESERVATION,
    old.MEMORY,
    old.COUNT_KEYS,
    old.FAILURES,
)
require, uint, checked, digest = old.require, old.uint, old.checked, old.digest
interval, rate_le, manifest_digest = old.interval, old.rate_le, old.manifest_digest
ASYNC_FIELDS = ap1.ASYNC_FIELDS


def _successor() -> ModuleType:
    from . import s12_ra_g1_contract

    return s12_ra_g1_contract


POLICY = deepcopy(_successor().POLICY)
POLICY.update(
    supplementary_chunk_files=1500,
    schema_version=POLICY_VERSION,
    scope=SCOPE,
    monitoring_mode="OBSERVED_PREPOST_WINDOW",
)
BUNDLE = {
    "bundle_version": "stage12_development_sampling_rule_bundle_b2_ap_ra_g1_v1",
    "acquisition_parent_sha256": _successor().RULE_BUNDLE,
    "science_sha256": b.DESIGN_SHA256,
    "strict_response_validation": "UNCHANGED_SP_B_R2",
    "history": "P1a_BOUNDED_FRESH_ORIGINALS",
    "service_state": "OBSERVED_PREPOST_WINDOW_NOT_VERIFIED",
}
RULE_BUNDLE = digest(BUNDLE)
POLICY_SHA = digest(POLICY)
TYPES: dict[str, Any] = deepcopy(old.TYPES)
TYPES["Resources"] = deepcopy(_successor().TYPES["Resources"])
for name in (
    "HardState",
    "QuiescentCut",
    "ResourceObservation",
    "Role",
    "SamplingFailure",
    "SamplingBudget",
    "SamplingSummary",
):
    TYPES[name] = deepcopy(ap1.TYPES[name])
TYPES["ResourceObservation"]["schema_version"] = "=" + OBSERVATION
TYPES["HistoryLimits"] = ap1.fields(
    "maximum_entries:P maximum_name_bytes:P maximum_total_name_bytes:P page_entries:P maximum_depth:P maximum_file_bytes:P"
)
TYPES["ProtectedTimingBinding"] = ap1.fields(
    "policy_sha256:D source_sha256:D task_sha256:D"
)
TYPES["ProtectedTimingCheckpoint"] = {
    **ap1.fields(
        "observed_rows:U persisted_watermark:U persisted_files:U reserved_files:U persisted_bytes:U reserved_bytes:U last_sha256:D timing_binding:ProtectedTimingBinding timing_policy_version:="
        + POLICY_VERSION
        + " uncertainty_count:U"
    ),
    "closed": {"const": True},
    "failure_code": {"const": None},
    "persistence_uncertain": {"const": False},
    "final_coverage_complete": {"const": True},
}
TYPES["ProtectedTimingEvidence"] = {
    "binding": "ProtectedTimingBinding",
    "checkpoint": "ProtectedTimingCheckpoint",
}
SCHEMAS: dict[str, Any] = {}
for new, prior in (
    (PROFILE, old.PROFILE),
    (PLAN, old.PLAN),
    (START, old.START),
    (EVENT, old.EVENT),
    (REPORT, old.REPORT),
    (SNAPSHOT, old.SNAPSHOT),
    (MEASUREMENT, "stage12_development_measurement_report_b2_v1"),
):
    SCHEMAS[new] = deepcopy(b.SCHEMAS[prior])
    if new != EVENT:
        SCHEMAS[new]["schema_version"] = "=" + new
SCHEMAS[PROFILE].pop("resource_sample_period_ms")
SCHEMAS[PROFILE].update(
    ap1.fields("sampling_policy_sha256:D sampling_runtime_bound_sha256:D")
)
# A complete immutable resource graph is mandatory; its own selected version
# determines the exact closed schema, never an untyped permissive object.
SCHEMAS[PROFILE]["resource_retention_model"] = "ProtectedResourceModel"
SCHEMAS[PLAN].update(
    sampling_budget="SamplingBudget",
    history_limits="HistoryLimits",
    resource_retention_model_sha256="D",
    resource_workload_sha256="D",
)
SCHEMAS[START]["sampling_policy_sha256"] = "D"
for _version in (PROFILE, START, REPORT, SNAPSHOT, MEASUREMENT):
    SCHEMAS[_version]["sampling_assurance_method"] = "=" + ASSURANCE_METHOD
for version in (REPORT, MEASUREMENT):
    SCHEMAS[version]["sampling_segments"] = "SamplingSummary[]"
    SCHEMAS[version]["timing_evidence"] = "ProtectedTimingEvidence"
SCHEMAS[SNAPSHOT].update(
    sampling_policy_sha256="D",
    sampling_close_event_sha256="D?",
    sampling="SamplingSummary",
)
SCHEMAS[SNAPSHOT]["timing_evidence"] = "ProtectedTimingEvidence"
variants = SCHEMAS[EVENT]["variants"]
for spec in variants.values():
    spec["schema_version"] = "=" + EVENT
resource = variants["RESOURCE"]["body"]
resource["cause"]["enum"].remove("PERIODIC")
resource.update(
    ap1.fields("state_revision:U mutation:B mutation_mono_ns:U? selected_state_id:ID")
)
header = {k: v for k, v in variants["RESOURCE"].items() if k not in ("kind", "body")}
for kind in (
    "SAMPLING_OPEN",
    "RESOURCE_SAMPLE",
    "SAMPLE_ACK",
    "SAMPLING_FAULT",
    "SAMPLING_CLOSE",
):
    variants[kind] = {**header, "kind": "=" + kind, "body": deepcopy(ap1.BODIES[kind])}
SCHEMAS[OBSERVATION] = TYPES["ResourceObservation"]
SCHEMAS[SEED] = {**deepcopy(ap1.SCHEMAS[ap1.SEED]), "schema_version": "=" + SEED}
SCHEMAS[POLICY_VERSION] = {
    k: "=" + v if type(v) is str else {"const": v} for k, v in POLICY.items()
}


def validate_type(value: Any, spec: Any) -> None:
    if spec == "ProtectedResourceModel":
        from . import s12_b2_ra_g1_resources as resources

        resources.validate_model(value)
    elif spec == "Resources":
        validate_type(value, TYPES["Resources"])
    elif isinstance(spec, str) and spec.endswith("?"):
        if value is not None:
            validate_type(value, spec[:-1])
    elif isinstance(spec, str) and spec.endswith("[]"):
        require(type(value) is list)
        for row in value:
            validate_type(row, spec[:-2])
    elif isinstance(spec, str) and spec in b.TYPES:
        b.validate_type(value, spec)
    elif isinstance(spec, str) and spec in TYPES:
        validate_type(value, TYPES[spec])
    elif isinstance(spec, str) and spec in SCHEMAS:
        validate_type(value, SCHEMAS[spec])
    elif isinstance(spec, dict) and "tag" in spec:
        require(type(value) is dict and value.get(spec["tag"]) in spec["variants"])
        validate_type(value, spec["variants"][value[spec["tag"]]])
    elif isinstance(spec, dict) and not ({"enum", "const", "primitive"} & set(spec)):
        require(type(value) is dict and set(value) == set(spec))
        for key, child in spec.items():
            validate_type(value[key], child)
    else:
        b.validate_type(value, spec)


def validate(value: dict[str, Any], version: str | None = None) -> Any:
    version = version or value.get("schema_version")
    if version == BOUND:
        from . import s12_ra_g1_assurance as assurance

        assurance.shape(value, assurance.SCHEMA)
        return
    if version in (CONTROL_BEGIN, CONTROL_FINISH):
        return old.validate(value, version)
    require(version in SCHEMAS)
    assert SCHEMAS is not None
    assert version is not None
    validate_type(value, SCHEMAS[version])
    if version == OBSERVATION:
        times = [
            value[k]
            for k in (
                "acquire_enter_ns",
                "free_query_start_ns",
                "free_query_end_ns",
                "observed_mono_ns",
                "acquire_exit_ns",
            )
        ]
        require(times == sorted(times) and len(c.canonical(value)) <= 2048)
        require(
            1 <= value["occupied_count_after_reserve"] <= 16
            and value["occupied_bytes_after_reserve"]
            == value["occupied_count_after_reserve"] * 4096
        )
        require((value["role"] == "FINAL") == (value["cut"] is not None))
    if version == EVENT:
        require(len(c.canonical(value)) <= 4096)


def parse(raw: bytes, version: str | None = None) -> dict[str, Any]:
    from . import s12_storage as io

    value: dict[str, Any] = json.loads(raw, object_pairs_hook=io.pairs)
    require(c.canonical(value) == raw)
    validate(value, version)
    return value


def resources_view(profile: dict[str, Any]) -> dict[str, Any]:
    validated_result: dict[str, Any] = (_successor().resources_view(profile))
    return validated_result


def validate_profile(profile: dict[str, Any]) -> None:
    from . import s12_assets as assets, s12_operations as v1, s12_response as response

    validate(profile, PROFILE)
    require(
        profile["rule_bundle_sha256"] == RULE_BUNDLE
        and profile["sampling_policy_sha256"] == POLICY_SHA,
        "B2_RA_POLICY",
    )
    require(
        profile["monitoring"]["mode"] == "OBSERVED_PREPOST_WINDOW", "B2_RA_MONITORING"
    )
    baseline = assets.hashes()
    require(
        profile["preserved"]
        == {
            "operations_v1_sha256": baseline[v1.VERSION].hex(),
            "materialization_sha256": baseline[c.MATERIALIZATION].hex(),
            "response_validation_sha256": baseline[response.VALIDATION].hex(),
            "public_audit_source_sha256": "b43134525b99b60767d9661d334ccf743d101f06e85be42350483048a1c9d8f4",
        },
        "B2_BASELINE_MISMATCH",
    )
    r, a = profile["resources"], profile["operator_allowance"]
    require(
        r["writer_guard_ms"] == 5000
        and r["requested_memory_bytes"] == 6 * 2**30
        and r["application_admission_memory_bytes"] == 4 * 2**30
        and r["logical_process_overhead_bytes"] >= 16777216
        and r["application_admission_memory_bytes"]
        + r["logical_pending_request_bytes"]
        + r["logical_process_overhead_bytes"]
        <= r["requested_memory_bytes"],
        "B2_RA_MEMORY_SELECTION",
    )
    require(
        a["connections"] <= 4
        and rate_le(a["rate_ceiling"], {"num": 60, "den": 1})
        and a["valid_from"] < a["valid_until"],
        "B2_ALLOWANCE_INVALID",
    )
    require(bool(profile["states"]), "B2_RATE_INVALID")
    previous = None
    for i, state in enumerate(profile["states"], 1):
        require(
            state["state_id"] == i
            and 1 <= state["admitted_operations"] <= 2
            and state["admitted_operations"]
            <= state["connections"]
            <= min(2, a["connections"])
            and state["admitted_operations"] * RESERVATION
            <= r["application_admission_memory_bytes"]
            and rate_le(state["rate"], a["rate_ceiling"]),
            "B2_ADMISSION_INVALID",
        )
        if previous is not None:
            require(
                rate_le(previous, state["rate"]) and previous != state["rate"],
                "B2_RATE_INVALID",
            )
        previous = state["rate"]
    admin = profile["administrative"]
    require(
        admin["max_record_bytes"] <= b.MAX_METADATA
        and admin["max_record_bytes"]
        <= admin["max_total_bytes"]
        <= r["task_logical_write_ceiling_bytes"],
        "B2_ADMIN_BOUND",
    )


def validate_plan(plan: dict[str, Any], profile: dict[str, Any]) -> None:
    from . import s12_b2_ra_g1_resources as resources
    from . import s12_b2_ra_g1_graph as graph
    from . import s12_paged_history as history

    validate_profile(profile)
    validate(plan, PLAN)
    require(graph.is_model(profile["resource_retention_model"]), "B2_RA_GRAPH_FAMILY")
    require(
        plan["operations_profile_sha256"] == digest(profile)
        and plan["resource_retention_model_sha256"]
        == digest(profile["resource_retention_model"])
        and plan["resource_workload_sha256"] == resources.workload_binding(plan),
        "B2_RA_PLAN_BINDING",
    )
    resources.validate_plan_model(profile["resource_retention_model"], plan)
    require(
        plan["window_plan_sha256"] == profile["monitoring"]["window_plan_sha256"],
        "B2_WINDOW_BINDING",
    )
    a, r = profile["operator_allowance"], profile["resources"]
    require(
        a["valid_from"]
        <= plan["window_start"]
        < plan["window_end"]
        <= a["valid_until"],
        "B2_PLAN_TIME",
    )
    require(
        1 <= plan["result_limit"] <= 40 and len(plan["blocks"]) == 1,
        "B2_WORKLOAD_INVALID",
    )
    old.budget(plan["budgets"])
    amounts = plan["budgets"]
    require(
        60000 + r["scheduler_guard_ms"] + r["writer_guard_ms"]
        <= plan["shutdown_reserve_ms"]
        < amounts["active_duration_ms"],
        "B2_SHUTDOWN_BOUND",
    )
    require(
        amounts["storage_bytes"] <= r["task_logical_write_ceiling_bytes"],
        "B2_RA_WRITE_CEILING",
    )
    block = plan["blocks"][0]
    require(
        block["block_id"] == 1
        and block["transition_from"] is None
        and block["first_work_id"] == 1
        and block["last_work_id"]
        == amounts["data_observations"] + amounts["required_control_observations"]
        and block["budget"] == amounts,
        "B2_BLOCK_INVALID",
    )
    require(1 <= block["state_id"] <= len(profile["states"]), "B2_RATE_INVALID")
    previous = profile["states"][block["state_id"] - 1]
    require(
        block["fallback_state_ids"]
        == sorted(set(block["fallback_state_ids"]), reverse=True),
        "B2_RATE_INVALID",
    )
    for sid in block["fallback_state_ids"]:
        require(1 <= sid < previous["state_id"], "B2_RATE_INVALID")
        lower = profile["states"][sid - 1]
        require(
            lower["connections"] <= previous["connections"]
            and lower["admitted_operations"] <= previous["admitted_operations"],
            "B2_ADMISSION_INVALID",
        )
        previous = lower
    require(
        [x["recipe_id"] for x in plan["control_recipes"]]
        == sorted({x["recipe_id"] for x in plan["control_recipes"]}),
        "B2_CONTROL_INVALID",
    )
    for recipe in plan["control_recipes"]:
        require(
            recipe["max_http_attempts_per_invocation"] <= 5
            and recipe["max_duration_ms"] <= 60000
            and recipe["transport_profile_sha256"]
            == profile["transport_profile_sha256"],
            "B2_CONTROL_INVALID",
        )
    history.validate_limits(plan["history_limits"])
    sampling = plan["sampling_budget"]
    segments = sampling["maximum_segments"]
    require(segments <= 110, "S12_PUBLIC_HISTORY_LIMIT")
    observations = (amounts["active_duration_ms"] + 49) // 50 + 2 * segments
    files = 4 * observations + 8 * segments
    require(
        sampling["maximum_inventory_versions_per_segment"] <= 8
        and sampling["maximum_observations"] >= observations
    )
    require(
        sampling["additional_event_tokens"] >= 2 * observations + 4 * segments
        and sampling["additional_event_tokens"] < amounts["event_count"]
    )
    require(sampling["additional_file_entries"] >= files + 8 * segments + 1502)
    require(
        sampling["additional_file_data_bytes"]
        >= 4096 * files + 8 * segments * (512 * files + 4096) + 50200576
        and sampling["additional_file_data_bytes"] < amounts["storage_bytes"]
    )
    require(plan["history_limits"]["maximum_entries"] >= amounts["event_count"])


def work_rows(rows: Iterable[dict[str, Any]], plan: dict[str, Any]) -> Iterator[dict[str, Any]]:
    yield from old.work_rows(rows, plan)


def verify_work_manifest(factory: Callable[[], Iterable[dict[str, Any]]], plan: dict[str, Any]) -> None:
    require(manifest_digest(work_rows(factory(), plan)) == plan["work_manifest_sha256"])


def validate_bound(record: dict[str, Any], profile: dict[str, Any], start: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
    from . import s12_ra_g1_assurance as assurance
    import sys

    assurance.validate_record(
        record, profile, start, contract=sys.modules[__name__], **kwargs
    )
    # The separately retained invocation DAG is required by genuine technical
    # authority. The complete root graph is independently profile/plan/slot
    # bound; equating its hash to a per-allocation binding would create a cycle
    # through the root's assurance-selection pointer.
    return record


def verify_authorities(profile: dict[str, Any], plan: dict[str, Any], start: dict[str, Any], authority: old.Authority) -> None:
    validate_plan(plan, profile)
    validate(start, START)
    b.verify_executable_science(start)
    require(
        start["sampling_policy_sha256"] == POLICY_SHA
        and start["profile_sha256"] == digest(profile)
        and start["plan_sha256"] == digest(plan)
        and start["rule_bundle_sha256"] == RULE_BUNDLE
    )
    require(
        start["retrieval_policy_id"]
        == c.policy(plan["result_limit"])["retrieval_policy_id"].hex()
    )
    for key in (
        "population_scope",
        "window_plan_sha256",
        "stage11_input_binding_sha256",
    ):
        require(start[key] == plan[key])
    require(
        start["policy_freeze_record_sha256"] == profile["policy_freeze_record_sha256"]
    )
    for key in (
        "window_plan_sha256",
        "privacy_permission_sha256",
        "scientific_decision_sha256",
    ):
        require(start[key] == profile["monitoring"][key])
    bound_authority = getattr(authority, "authority", authority)
    require(
        bound_authority is not None
        and callable(getattr(bound_authority, "sampling_bound", None))
    )
    assert bound_authority is not None
    read_bound: Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]] = getattr(bound_authority, "sampling_bound")
    record = read_bound(profile, start)
    validate_bound(record, profile, start)
    from . import s12_ra_g1_assurance as assurance

    assurance.verify_runtime(
        record, bound_authority, {"profile": profile, "plan": plan, "start": start}
    )
    context = {"profile": profile, "plan": plan, "start": start}
    for key in (
        "policy_freeze_record_sha256",
        "implementation_authorization_sha256",
        "implementation_review_sha256",
        "initial_workload_authority_sha256",
        "scientific_campaign_start_sha256",
    ):
        authority.require(key, start[key], context)
    authority.require(
        "sampling_runtime_bound", profile["sampling_runtime_bound_sha256"], context
    )
    authority.require(
        "resource_technical_review", record["technical_review_sha256"], record
    )
    for key, value in (
        ("operator_allowance", profile["operator_allowance"]["record_sha256"]),
        ("transport_profile", profile["transport_profile_sha256"]),
        ("plan_selection", plan["selection_basis_sha256"]),
        ("demonstrated_ceiling", profile["demonstrated_ceiling_sha256"]),
        ("resources", profile["resources"]["resource_review_sha256"]),
        (
            "administrative_acquisition",
            profile["administrative"]["acquisition_contract_sha256"],
        ),
    ):
        authority.require(key, value, context)
    for row in profile["states"]:
        authority.require("rate_state", row["evidence_sha256"], row)
    for row in plan["control_recipes"]:
        authority.require("control_recipe", row["implementation_contract_sha256"], row)


def extra_binding_fields() -> dict[str, str]:
    return {"sampling_assurance_method": ASSURANCE_METHOD}


def validate_timing(value: dict[str, Any]) -> Any:
    ap1.validate_timing(value)
    return None


def timing_evidence(observer: SnapshotObserver) -> dict[str, Any]:
    summary = observer.snapshot()
    require(
        summary["observer_failure_count"]
        == summary["partial_timing_rows"]
        == summary["outstanding_traces"]
        == 0,
        "B2_TIMING_INCOMPLETE",
    )
    snapshot = summary["checkpoint"]
    require(type(snapshot) is dict)
    value = {
        "binding": snapshot["timing_binding"],
        "checkpoint": {
            key: snapshot[key] for key in TYPES["ProtectedTimingCheckpoint"]
        },
    }
    validate_type(value, "ProtectedTimingEvidence")
    return value


def verify_timing(root: Path, value: dict[str, Any]) -> dict[str, Any]:
    from . import s12_public_checkpoints as checkpoints
    from . import s12_public_timing as timing
    from . import s12_paged_history as history
    from . import s12_storage as io

    validate_type(value, "ProtectedTimingEvidence")
    require(value["binding"]["policy_sha256"] == POLICY_SHA)
    last = {"HARD_SYNC": 0, "PERIODIC_ASYNC": 0}
    counts = dict.fromkeys(last, 0)

    def original(seq: int) -> dict[str, Any]:
        uint(seq, True)
        return parse(io.read(root / "events" / f"{seq:020d}.json", limit=4096), EVENT)

    def joined(_ordinal: int, row: Any) -> None:
        kind = row["row_kind"]
        if kind == "HARD_SYNC":
            require(row["legacy_row"][2] == "COMPLETE", "B2_TIMING_INCOMPLETE")
            seq = row["legacy_row"][checkpoints.PUBLIC_FIELDS.index("event_seq")]
        else:
            require(row["outcome"] == "COMPLETE", "B2_TIMING_INCOMPLETE")
            seq = row["sample_event_seq"]
        require(seq > last[kind], "B2_TIMING_ASSOCIATION")
        last[kind] = seq
        counts[kind] += 1
        event = original(seq)
        ack = original(row["ack_event_seq"]) if kind == "PERIODIC_ASYNC" else None
        timing.verify_sampling_association(
            row,
            event,
            phase_id=1,
            ack_event=ack,
            contract=__import__(__name__, fromlist=["*"]),
        )

    result = checkpoints.read_prefix(
        root.parent / (root.name + "_telemetry"),
        expected_binding=value["binding"],
        expected_snapshot=value["checkpoint"],
        timing_schema=TIMING,
        record_consumer=joined,
    )
    require(result["incomplete"] is False, "B2_TIMING_INCOMPLETE")
    expected = dict.fromkeys(last, 0)
    require(history.current() is not None, "S12_PUBLIC_HISTORY_LIMIT")
    history_limits = history.current()
    assert history_limits is not None
    for path in history.event_paths(root / "events", history_limits):
        event = parse(io.read(path, limit=4096), EVENT)
        expected["PERIODIC_ASYNC"] += event["kind"] == "RESOURCE_SAMPLE"
        expected["HARD_SYNC"] += (
            event["kind"] == "RESOURCE" and event["body"]["cause"] == "START_RESERVE"
        )
    require(expected == counts, "B2_TIMING_ASSOCIATION")
    return result


def descriptors() -> dict[str, dict[str, Any]]:
    from . import s12_b2_ra_g1_graph as graph
    from . import s12_b2_ra_g1_resources as resources

    types = deepcopy(TYPES)
    types["ProtectedResourceModel"] = {
        "tag": "schema_version",
        "variants": {graph.MODEL: graph.MODEL_SCHEMA},
    }
    types["ProtectedPhasePending"] = deepcopy(resources.PENDING_SCHEMA)
    types["ProtectedPhaseSuccess"] = deepcopy(resources.SUCCESS_SCHEMA)
    types["ProtectedSetupCounterPrefix"] = deepcopy(
        resources.SETUP_COUNTER_PREFIX_SCHEMA
    )
    return {
        SCHEMA_BUNDLE: {
            "descriptor_version": SCHEMA_BUNDLE,
            "scope": SCOPE,
            "closed": True,
            "schemas": SCHEMAS,
            "named_types": types,
            "rule_bundle_sha256": RULE_BUNDLE,
            "live_instance": False,
            "configuration_version": CONFIG,
            "configuration_fields": sorted(CONFIG_FIELDS),
            "resource_execution_schema": RESOURCE_EXECUTION_SCHEMA,
            "resource_paths_schema": RESOURCE_PATHS_SCHEMA,
            "response_validation": "STRICT_SP_B_R2_NO_PUBLIC_EXCEPTION",
            "continuous_service_state": "NOT_VERIFIED",
        },
        POLICY_VERSION: deepcopy(POLICY),
        BUNDLE["bundle_version"]: deepcopy(BUNDLE),
    }


def verify_descriptors(repository: Path | None = None) -> None:
    from pathlib import Path

    root = (
        Path(repository)
        if repository is not None
        else Path(__file__).resolve().parents[4]
    )
    for name, descriptor in descriptors().items():
        raw = (root / "docs" / "scientific_assets" / (name + ".json")).read_bytes()
        require(raw == c.canonical(descriptor), "B2_AP_DESCRIPTOR_MISMATCH")


PUBLICATION_MANIFEST = "stage12_pelias_retrieval_manifest_b2_ra_g1_v1"
PUBLICATION_RESOURCE_SCHEMA = {
    "method": "=LOGICAL_LIMITS_AND_SCOPED_MONITORING",
    "binding_sha256": "D",
    "selection_sha256": "D",
    "initial_capacity_observation_sha256": "D",
    "native_risk_inventory_sha256": "D",
    "native_maximum": "=NOT_PROVEN",
    "physical_maximum": "=NOT_PROVEN",
}


def publication_resource_summary(profile: dict[str, Any]) -> dict[str, Any]:
    validate_profile(profile)
    return {
        "method": ASSURANCE_METHOD,
        "binding_sha256": profile["sampling_runtime_bound_sha256"],
        "selection_sha256": profile["resources"]["resource_selection_sha256"],
        "initial_capacity_observation_sha256": profile["resources"][
            "initial_capacity_observation_sha256"
        ],
        "native_risk_inventory_sha256": profile["resource_retention_model"][
            "native_risk_inventory_sha256"
        ],
        "native_maximum": "NOT_PROVEN",
        "physical_maximum": "NOT_PROVEN",
    }


CONFIG_FIELDS = frozenset(
    """
schema_version resource_execution resource_paths C N_decision_sha256 T bootstrap bootstrap_work_file
calibration_inventory calibration_plan_sha256 calibration_publications campaign_closure_sha256
capability_evidence_sha256 catalog_file_sha256 catalog_path command_paths depth_decision_sha256
external_sort_memory_bytes input_binding_sha256 lineage_binding_sha256 local_accepted_roots
local_dispatch_layouts local_workload_sha256 manifest_sha256 ordered_campaign_closure_hashes
phase_output_max_bytes phase_output_max_rows phase_writer_guard_ms publication_path runtime
runtime_port_sha256 selection_sha256 stage06_root stage08_root stage09_root stage11_root
window_closure_sha256 window_plan_sha256 witness_interpretation witness_interpretation_sha256
writer_release_authority_sha256
""".split()
)
RESOURCE_EXECUTION_SCHEMA = {
    "schema_version": "=stage12_resource_execution_request_ra_g1_v1",
    "supervisor_context_path": {"primitive": "absolute_path"},
    "supervisor_context_sha256": "D",
}
RESOURCE_PATHS_SCHEMA = {
    "bindings_path": {"primitive": "absolute_path"},
    "registered_paths_record_sha256": "D",
    "resource_evidence_root": {"primitive": "absolute_path"},
    "setup_counter_prefix_sha256": "D?",
}


FIXTURE_HANDOFF_CONFIG = "synthetic_stage12_ra_g1_handoff_configuration_proposed_v1"


def validate_runtime_configuration(config: dict[str, Any]) -> None:
    from . import s12a_handoff_v1 as handoff

    from . import s12b_verify_contract as verify

    from . import s12b_integrated_plan as integrated
    if integrated.selected(config):
        integrated.configuration(config)
        return
    if verify.selected(config):
        verify.configuration(config)
        return
    if config.get("schema_version") == handoff.CONFIG:
        handoff.config_shape(config)
        approved_shape = {
            k: v for k, v in config.items() if k not in {"catalog_source", "handoff"}
        }
        validate_configuration(approved_shape | {"schema_version": CONFIG})
    elif config.get("schema_version") == FIXTURE_HANDOFF_CONFIG:
        require(config["runtime"]["population_scope"] == "SYNTHETIC_TEST_ONLY"
                and "catalog_source" in config, "B2_RA_CONFIGURATION_FIELDS")
        approved_shape = {k: v for k, v in config.items() if k != "catalog_source"}
        validate_configuration(approved_shape | {"schema_version": CONFIG})
    else:
        validate_configuration(config)


def validate_configuration(config: dict[str, Any]) -> dict[str, Any]:
    from pathlib import Path

    require(
        type(config) is dict
        and config.get("schema_version") == CONFIG
        and set(config) <= CONFIG_FIELDS
        and {"runtime", "resource_execution", "resource_paths"} <= set(config),
        "B2_RA_CONFIGURATION_FIELDS",
    )
    value = config["resource_execution"]
    validate_type(value, RESOURCE_EXECUTION_SCHEMA)
    validate_type(config["resource_paths"], RESOURCE_PATHS_SCHEMA)
    paths = {
        "supervisor_context_path": value["supervisor_context_path"],
        **{
            key: config["resource_paths"][key]
            for key in ("bindings_path", "resource_evidence_root")
        },
    }
    for key in paths:
        path = Path(paths[key])
        require(
            path.is_absolute()
            and str(path) == paths[key]
            and ".." not in path.parts
            and len(paths[key].encode("utf8")) <= 4096,
            "B2_RA_CONFIGURATION_PATH",
        )
    return config
