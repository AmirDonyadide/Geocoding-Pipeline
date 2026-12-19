"""Inactive DEVELOPMENT adapter for the accepted 12A planning slot.

The controller owns the invocation clock. A site binder must observe a parked
worker under the two waiting ancestors before granting this configuration.
All functions that inspect only supplied metadata confer zero input authority.
The runtime, catalogue reader and parent finalizer retain their own gates.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from . import s12_b2_contract as b
from . import s12_ra_g1_execution as execution
from . import s12a_handoff_v1 as handoff

OWNER = "61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3"
COMPLETION = "2cb6c1a2302a6598b8f0f8f1ee753fd0e10b2f72881e983b135cf43c7971a910"
CATALOG = "e582693e78bca02df5091d1bbf7ec3e8abcf6db7c2c4247ad099ae17567bca11"
CATALOG_BYTES = 48_462_938_112
VERSION = handoff.NATIVE_PLAN_CONFIG
ROSTER = "REGISTERED_PLAN_PROCESS_ROSTER_V2"
WORKER_PATH = "src/safe_geocoding_pipeline/preprocessing/stages/s12b_verify_catalog.py"
Record = dict[str, Any]


def selected(cfg: Record) -> bool:
    return cfg.get("schema_version") == VERSION


def validate_entry(cfg: Record) -> None:
    """Validate metadata before any catalogue, loader or control file is opened."""
    runtime = cfg["runtime"]
    b.require(
        selected(cfg)
        and runtime["population_scope"] == b.DEVELOPMENT
        and cfg["catalog_file_sha256"] == CATALOG
        and 0 < b.uint(runtime["phase_duration_ms"]) <= 7_200_000,
        "S12B_NATIVE_SCOPE",
    )
    b.validate_type(
        cfg["native_entry"],
        {
            "invocation_ns": "P",
            "worker_pid": "P",
            "worker_start_ticks": "P",
            "owner_acceptance_sha256": "=" + OWNER,
            "completion_sha256": "=" + COMPLETION,
        },
    )
    execution.validate_execution_request(cfg["resource_execution"])
    # This process entry is launched by the controller, so the LP-1 import
    # graph for the ordinary CLI alone cannot discover it. The existing
    # inventory verifier checks its original bytes along with the loader.
    workers = [row for row in runtime["source_files"] if row["path"] == WORKER_PATH]
    b.require(len(workers) == 1, "LP1_EXECUTABLE_BINDING")
    b.validate_type(workers[0]["sha256"], "D")


def check_original(
    cfg: Record, grant: Record, registration: Record, binding: Record
) -> None:
    """Pin the independently replayed result and its separate owner decision."""
    from .s12_b2_catalog import ACCEPTED

    validate_entry(cfg)
    entry = cfg["native_entry"]
    b.require(
        grant["acceptance_sha256"] == entry["owner_acceptance_sha256"]
        and registration["completion_sha256"] == entry["completion_sha256"]
        and registration["identity"][2] == CATALOG_BYTES
        and binding["population_scope"] == b.DEVELOPMENT
        and all(
            binding[k] == ACCEPTED[k]
            for k in ("source_count", "semantic_count", "map_count")
        ),
        "S12B_NATIVE_ACCEPTANCE",
    )


def roster(cfg: Record, original: Record) -> Record:
    """Project the original RA-G1 context without using the fictional roster.

    RA-G1 enumerates worker, outer supervisor, timeout. The planner calls
    those same processes worker, waiting parent, supervising child. The
    original observation order must remain intact for independent replay.
    """
    validate_entry(cfg)
    execution.validate_supervisor_context(original)
    entry, paths = cfg["native_entry"], cfg["resource_paths"]
    parent, supervisor = original["supervisor"], original["timeout"]
    domain = Path(original["visible_cgroup_path"])
    root = Path("/sys/fs/cgroup")
    b.require(
        original["scope"] == "DEVELOPMENT_LOCAL_PREPARATION"
        and b.digest(original) == cfg["resource_execution"]["supervisor_context_sha256"]
        and original["selection_sha256"]
        == cfg["runtime"]["phase_monitor_selection_sha256"]
        and original["private_paths"]["resource_evidence_root"]
        == paths["resource_evidence_root"]
        and original["protected_paths"]
        == {k: paths[k] for k in ("bindings_path", "registered_paths_record_sha256")}
        and domain.is_relative_to(root)
        and ".." not in domain.parts
        and supervisor is not None
        and len({entry["worker_pid"], supervisor["pid"], parent["pid"]}) == 3
        and 0
        < parent["start_ticks"]
        <= supervisor["start_ticks"]
        <= entry["worker_start_ticks"]
        and 0
        <= original["created_mono_ns"] - entry["invocation_ns"]
        < cfg["runtime"]["phase_duration_ms"] * 1_000_000,
        "S12B_NATIVE_CONTEXT",
    )
    return {
        "version": ROSTER,
        "worker": entry["worker_pid"],
        "parent": parent["pid"],
        "supervisor": supervisor["pid"],
        "starts": [
            entry["worker_start_ticks"],
            supervisor["start_ticks"],
            parent["start_ticks"],
        ],
        "uid": original["worker_uid"],
        "domain": "0::" + str(domain)[len(str(root)) :] if domain != root else "0::/",
    }


def check_worker(ctx: Record, entry_ns: int, cfg: Record) -> None:
    """Require the actual released worker, before the existing Linux recheck."""
    b.require(
        ctx["version"] == ROSTER
        and ctx["worker"] == os.getpid()
        and ctx["supervisor"] == os.getppid()
        and ctx["uid"] == os.getuid() == os.geteuid()
        and cfg["native_entry"]["invocation_ns"] <= entry_ns,
        "S12B_NATIVE_WORKER",
    )
