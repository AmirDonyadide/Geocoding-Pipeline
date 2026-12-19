"""One isolated catalogue verification slot. No service or release authority."""

from copy import deepcopy
import os
import tempfile

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any
    from pathlib import Path

from . import s12_b2_contract as b
from . import s12a_handoff_v1 as handoff

PHASE = "verify-catalog"
PHASES = {PHASE: "VERIFY_CATALOG_V1"}
MODEL = "stage12b_catalog_resource_roster_ra_g1_v1"
PREDICATE = "STAGE12B_VERIFY_CATALOG_V1"
AUTHORITY = "stage12b_verify_catalog_authority_ra_g1_v1"
WORKLOAD = "stage12b_verify_catalog_workload_ra_g1_v1"
CURRENT = "stage12b_verify_catalog_current_ra_g1_v1"
FIELDS = frozenset(
    """
schema_version runtime runtime_port_sha256 resource_execution resource_paths command_paths
input_binding_sha256 catalog_path catalog_file_sha256 catalog_source handoff lineage_binding_sha256
local_accepted_roots local_workload_sha256 stage06_root stage08_root stage09_root stage11_root
temporary_identity
""".split()
)


def require_release() -> None:
    from ...execution_policy import require_goethe_nhr_slurm

    require_goethe_nhr_slurm("Stage 12B verify-catalog")
    b.require(False, "S12B_SUPERVISOR_RELEASE_UNISSUED")


def selected(config: 'dict[str, Any]') -> 'bool':
    if not isinstance(config, dict):
        return False
    version = config.get("schema_version") == handoff.CATALOG_CONFIG
    phase = (config.get("runtime") or {}).get("phase") == PHASE
    b.require(version == phase, "S12B_CATALOG_CONFIGURATION")
    return version


def asset() -> 'dict[str, Any]':
    from . import s12_b2_ra_g1_local as local

    result = deepcopy(local.ASSET)
    result["phases"] = PHASES
    result["descriptor_version"] = AUTHORITY
    result["parent_descriptor_sha256"] = local.DESCRIPTOR_SHA256
    for name, version in (("authority", AUTHORITY), ("workload", WORKLOAD), ("current", CURRENT)):
        schema = result[name + "_schema"]
        schema["schema_version"] = "=" + version
        if name != "current":
            schema["phase"] = "=" + PHASES[PHASE]
    validated_result: 'dict[str, Any]' = (result)
    return validated_result


def configuration(config: 'dict[str, Any]') -> None:
    from . import s12_b2_ra_g1_contract as contract
    from . import s12_b2_ra_g1_local as local

    b.require(selected(config) and set(config) == FIELDS, "S12B_CATALOG_CONFIGURATION")
    b.require(
        type(config["catalog_source"]) is dict
        and type(config["runtime"].get("resource_retention")) is dict,
        "S12B_CATALOG_CONFIGURATION",
    )
    r = config["runtime"]
    b.require(
        r["version"] == local.RUNTIME_VERSION
        and r["mode"] == "OFFLINE_ONLY"
        and all(r[k] is None for k in local.SERVICE_FIELDS)
        and r["resource_retention"]["command_id"] == 1
        and config["resource_paths"]["setup_counter_prefix_sha256"] is None
        and config["catalog_source"]["family"] == "STAGE12A",
        "S12B_CATALOG_CONFIGURATION",
    )
    handoff.config_shape(config)
    for name in (
        "runtime_port",
        "input_binding",
        "catalog_file",
        "lineage_binding",
        "local_workload",
    ):
        b.validate_type(config[name + "_sha256"], "D")
    b.validate_type(config["temporary_identity"], "U[]")
    b.require(len(config["temporary_identity"]) == 4, "S12B_TEMP_IDENTITY")
    projection = {
        k: v
        for k, v in config.items()
        if k not in {"handoff", "catalog_source", "temporary_identity"}
    }
    contract.validate_configuration(projection | {"schema_version": contract.CONFIG})
    b.validate_type(
        config["command_paths"],
        {
            "output_path": {"primitive": "absolute_path"},
            "scratch_path": {"primitive": "absolute_path"},
        },
    )


def check_temp(config: 'dict[str, Any]', *, db: 'Any'=None) -> 'Path':
    """The registered root itself is the entire spill namespace. No named spills."""
    from .s12_ra_g1_assurance import private_root_identity

    root = handoff.private_path(config["runtime"]["temporary_root"])
    before = private_root_identity(root)
    with os.scandir(root) as items:
        b.require(
            list(before[0][1:]) == config["temporary_identity"]
            and next(items, None) is None
            and private_root_identity(root) == before,
            "S12B_TEMP_IDENTITY",
        )
    if db is not None:
        b.require(
            tempfile.tempdir == str(root)
            and db.execute("pragma temp_store_directory").fetchone() == (str(root),)
            and db.execute("pragma temp_store").fetchone() == (1,)
            and not any(
                opt in ("TEMP_STORE=3", "OMIT_TEMPDB")
                for (opt,) in db.execute("pragma compile_options")
            ),
            "S12B_TEMP_ROUTING",
        )
    return root


def deadline(entry_ns: 'int', stage: 'dict[str, Any]') -> 'int':
    """Keep the selected shutdown margin untouched on the normal success path."""
    validated_result: 'int' = (entry_ns + (stage["deadline_ms"] - stage["reserve_ms"]) * 1_000_000)
    return validated_result


def phase_usage(previous: 'dict[str, Any]', current: 'dict[str, Any]', stage: 'dict[str, Any]') -> None:
    for key, limit in (
        ("source_read_calls", "source_read_calls"),
        ("source_read_bytes", "source_read_bytes"),
        ("application_write_reserved_bytes", "logical_write_bytes"),
        ("application_creations_charged", "creations"),
        ("identity_checks", "check_calls"),
    ):
        b.require(0 <= current[key] - previous.get(key, 0) <= stage[limit], "S12B_PHASE_BUDGET")


def resource_selection(config: 'dict[str, Any]', selection: 'dict[str, Any]') -> None:
    charges = 7 if config.get("schema_version") in handoff.PLAN_CONFIGS else 3
    limits = selection["limits"]
    stages = limits["stages"]
    b.require(
        selection["scope"] == "DEVELOPMENT_LOCAL_PREPARATION"
        and limits["attempts"] == 0
        and limits["native_invocations"] == charges
        and limits["application_counters"]["SQLITE"] == charges
        and limits["application_counters"]["DUCKDB"] == 0
        and [x["phase"] for x in stages] == [1, 2, 3]
        and all(x["attempts"] == x["events"] == 0 for x in stages)
        and sum(x["deadline_ms"] for x in stages)
        <= limits["processing_ms"]
        == config["runtime"]["phase_duration_ms"]
        <= 7_200_000
        and limits["scheduler_s"] <= 7440,
        "S12B_CATALOG_SELECTION",
    )


def roster_schema() -> 'dict[str, Any]':
    from . import s12_b2_ra_g1_graph as graph

    schema = deepcopy(graph.MODEL_SCHEMA)
    schema["schema_version"] = "=" + MODEL
    schema["slots"][0].update(phase="=" + PHASE, predicate_version="=" + PREDICATE)
    # No result-limit policy or service workload is applicable to this input.
    schema["limits"].update(max_candidates_per_work="U", max_response_bytes="U")
    return schema


def roster(model: 'dict[str, Any]') -> None:
    from . import s12_b2_ra_g1_graph as graph

    graph.shape(model, roster_schema())
    limits = model["limits"]
    b.require(
        model["parent_descriptor_sha256"] == graph.strict_resources.DESCRIPTOR_SHA256
        and model["successor_descriptor_sha256"] == graph.DESCRIPTOR_SHA256
        and model["adopted_clauses_sha256"] == graph.strict_resources.ASSET["adopted_source_sha256"]
        and model["valid_from"] < model["valid_until"]
        and model["workload_sha256"] == graph.envelope_workload_hash(model)
        and not model["member_envelopes"]
        and len(model["slots"]) == limits["commands"] == 1
        and all(
            limits[name] == 0
            for name in (
                *graph.COUNTS,
                "publication_invocations",
                "selection_rows",
                "duckdb_invocations",
                "max_candidates_per_work",
                "max_response_bytes",
            )
        )
        and limits["sqlite_invocations"] == 3,
        "S12B_CATALOG_ROSTER",
    )
    slot = model["slots"][0]
    b.require(
        slot["slot_id"] == 1
        and slot["max_memory_bytes"] <= 5 * 2**30
        and slot["predecessor_slot_id"] == 0
        and slot["member_role"] == "NONE"
        and slot["member_id"] is None
        and slot["condition"] == "REQUIRED",
        "S12B_CATALOG_ROSTER",
    )
