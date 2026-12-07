"""Finite cost-only successor; original catalog stays read-only and unaccepted."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

from ...execution_policy import require_goethe_nhr_slurm
from . import s12_b2_catalog as catalog
from . import s12_b2_contract as b
from . import s12_retrieval_contract as c
from . import s12_storage as io
from . import s12a_retained_state as prior
from .s12_b2_runtime import OfflineGuard

VERSION = "stage12a_retained_cost_inspection_v1"
OPERATION = "INSPECT_UNACCEPTED_DEVELOPMENT_CATALOG_COST_ONLY"
PRIOR_RESULT_SHA = "18fdd7a48271aaecf08f088776c51fd1707cd7918427d671befcdabbf38ff400"
ORIGINAL_SOURCE, ORIGINAL_CONFIG = prior.ORIGINAL_SOURCE, prior.ORIGINAL_CONFIG
EXPECTED, CATALOG_PATH, CONFIG_PATH = (
    prior.EXPECTED,
    prior.CATALOG_PATH,
    prior.CONFIG_PATH,
)
ROOT, MAX_JOURNAL, MAX_RESULT = prior.ROOT, prior.MAX_JOURNAL, prior.MAX_RESULT
VALIDATION_VM_PER_PAGE = 2048


def validation_vm_limit():
    return max(prior.MAX_VM, (prior.EXPECTED["bytes"] // 8192) * VALIDATION_VM_PER_PAGE)


PHASES = (
    "OPEN",
    "SCHEMA",
    "PRAGMAS",
    "PRESENCE",
    "PLANS",
    "COUNT_CORE",
    "COUNT_CONTEXT",
    "ANTI_OLD",
    "ANTI_NEW",
    "FULL_HASH",
    "COUNT_DERIVED",
    "VALIDATE_RELATIONS",
    "CLOSE",
)
TABLE_LIMITS = dict(
    source_lineage=35000,
    semantic=105805,
    hypothesis=142677,
    family=418482,
    mapping=142677,
    context=69747,
    membership=11 * 142677,
    stratum=105805,
    occurrence_tuple=6 * 142677,
)
ORDER = dict(
    source_lineage="source",
    semantic="q",
    hypothesis="h",
    family="u,name",
    mapping="h",
    context="u",
    membership="q,cell,source",
    stratum="q",
    occurrence_tuple="q,body",
)
SQL_KINDS = (
    "METADATA",
    "TRAVERSE",
    "ANTI_OLD",
    "ANTI_NEW",
    "INTEGRITY",
    "FOREIGN_KEYS",
    "RELATIONS",
    "MAPBACK",
    "EXPECTED_INSERT",
    "EXPECTED_SELECT",
    "TEMP_SETUP",
)
LIMIT_CODES = {
    "RUN": "S12A_COST_RUN_LIMIT",
    "PHASE": "S12A_COST_PHASE_LIMIT",
    "VM": "S12A_COST_VM_LIMIT",
}


def validate_config(value):
    b.require(
        type(value) is dict
        and value.get("schema_version") == VERSION
        and value.get("operation") == OPERATION
        and value.get("prior_inspection_result_sha256") == PRIOR_RESULT_SHA,
        "S12A_COST_CONFIG",
    )
    converted = {
        k: v for k, v in value.items() if k != "prior_inspection_result_sha256"
    }
    converted.update(schema_version=prior.VERSION, operation=prior.OPERATION)
    prior.validate_config(converted)
    return value


def failure(error):
    value = prior.safe_failure(error)
    code = error.args[0] if error.args and type(error.args[0]) is str else None
    if code in set(LIMIT_CODES.values()) | {
        "S12A_COST_CONFIG",
        "S12A_COST_OUTPUT",
        "S12A_COST_STATE",
        "COST_ONLY_VERIFIED_OWNER_VIEW",
        "LP1_DENIAL_NOT_ACTIVE",
    }:
        value["code"] = code
    return value


def _uint(value):
    b.require(type(value) is int and 0 <= value < 2**64, "S12A_COST_OUTPUT")


def _sha(value):
    b.require(
        type(value) is str
        and len(value) == 64
        and all(c in "0123456789abcdef" for c in value),
        "S12A_COST_OUTPUT",
    )


def _failure(value):
    b.require(
        type(value) is dict
        and set(value) == {"code", "exception_class", "sqlite_errorcode"},
        "S12A_COST_OUTPUT",
    )
    b.require(
        type(value["code"]) is str
        and failure(ValueError(value["code"]))["code"] == value["code"],
        "S12A_COST_OUTPUT",
    )
    prior.safe_failure_from_fields(
        {**value, "code": "UPSTREAM_OR_UNCLASSIFIED_FAILURE"}
    )


OPERANDS = {
    "run_elapsed_ms",
    "run_limit_ms",
    "phase_elapsed_ms",
    "phase_limit_ms",
    "run_remaining_ms",
    "phase_remaining_ms",
    "run_remaining_ns",
    "phase_remaining_ns",
    "vm_steps_approx",
    "vm_limit",
}


def _operands(value, phase=None):
    b.require(
        type(value) is dict
        and set(value) == OPERANDS
        and all(type(n) is int and -(2**63) < n < 2**63 for n in value.values())
        and value["run_limit_ms"] == 1800000
        and value["vm_limit"] in (prior.MAX_VM, validation_vm_limit())
        and value["vm_steps_approx"] >= 0,
        "S12A_COST_OUTPUT",
    )
    if phase is not None:
        b.require(
            value["vm_limit"]
            == (
                validation_vm_limit() if phase == "VALIDATE_RELATIONS" else prior.MAX_VM
            ),
            "S12A_COST_OUTPUT",
        )


def _limit(value, phase=None):
    if value is None:
        return
    b.require(
        type(value) is dict
        and set(value) == OPERANDS | {"reason"}
        and value["reason"] in LIMIT_CODES,
        "S12A_COST_OUTPUT",
    )
    _operands({k: v for k, v in value.items() if k != "reason"}, phase)
    reason = (
        "RUN"
        if value["run_remaining_ns"] <= 0
        else "PHASE"
        if value["phase_remaining_ns"] <= 0
        else "VM"
        if value["vm_steps_approx"] > value["vm_limit"]
        else None
    )
    b.require(value["reason"] == reason, "S12A_COST_OUTPUT")


def _pre_sql(value, *, global_value=False, phase=None):
    if value is None:
        return
    b.require(
        type(value) is dict
        and set(value)
        == {"kind", "entered", "before_guard", "before_call"}
        | ({"phase"} if global_value else set())
        and value["kind"] in SQL_KINDS
        and type(value["entered"]) is bool,
        "S12A_COST_OUTPUT",
    )
    if global_value:
        b.require(value["phase"] in PHASES, "S12A_COST_OUTPUT")
        phase = value["phase"]
    _operands(value["before_guard"], phase)
    if value["before_call"] is not None:
        _operands(value["before_call"], phase)
    b.require(
        not value["entered"] or value["before_call"] is not None, "S12A_COST_OUTPUT"
    )


def _observation(table, value):
    b.require(
        type(value) is dict
        and set(value) == {"rows", "eof", "upper_bound", "extra_row"}
        and type(value["eof"]) is bool
        and type(value["extra_row"]) is bool
        and value["upper_bound"] == TABLE_LIMITS[table]
        and type(value["upper_bound"]) is int
        and type(value["rows"]) is int
        and 0 <= value["rows"] <= value["upper_bound"] + 1
        and value["extra_row"] == (value["rows"] > value["upper_bound"])
        and not (value["eof"] and value["extra_row"]),
        "S12A_COST_OUTPUT",
    )


def _plans(value):
    b.require(
        type(value) is dict
        and set(value)
        == {"SOURCE_CONTEXT", "REQUEST_CONTEXT", "TRAVERSE_CONTEXT", "ANTI_NEW"},
        "S12A_COST_OUTPUT",
    )
    labels = {
        "SCAN_SOURCE",
        "SCAN_CONTEXT",
        "SEARCH_MAPPING_QUERY",
        "SEARCH_HYPOTHESIS_PK",
        "SEARCH_CONTEXT_PK",
        "TEMP_DISTINCT",
        "TEMP_ORDER",
        "CORRELATED_SUBQUERY",
        "OTHER",
        "LIST_SUBQUERY",
        "CREATE_BLOOM_FILTER",
    }
    for plan in value.values():
        b.require(
            type(plan) is dict
            and set(plan) == {"nodes", "exact_plan_sha256"}
            and type(plan["nodes"]) is list
            and len(plan["nodes"]) <= 32,
            "S12A_COST_OUTPUT",
        )
        _sha(plan["exact_plan_sha256"])
        for node in plan["nodes"]:
            b.require(
                type(node) is list and len(node) == 3 and node[2] in labels,
                "S12A_COST_OUTPUT",
            )
            _uint(node[0])
            _uint(node[1])


def _value(phase, value):
    if phase == "OPEN":
        b.require(
            type(value) is dict
            and set(value) == {"identity", "read_only"}
            and value["read_only"] is True,
            "S12A_COST_OUTPUT",
        )
        info = value["identity"]
        b.require(
            type(info) is dict
            and set(info)
            == {
                "device",
                "inode",
                "uid",
                "gid",
                "mode",
                "nlink",
                "bytes",
                "mtime_ns",
                "ctime_ns",
            },
            "S12A_COST_OUTPUT",
        )
        for n in info.values():
            _uint(n)
        b.require(
            all(
                info[k] == prior.EXPECTED[k]
                for k in ("bytes", "uid", "gid", "mode", "nlink")
            )
            and info["mtime_ns"] // 10**9 == prior.EXPECTED["mtime_seconds"]
            and info["ctime_ns"] // 10**9 == prior.EXPECTED["ctime_seconds"],
            "S12A_COST_OUTPUT",
        )
    elif phase == "SCHEMA":
        b.require(value == {"exact_schema": True}, "S12A_COST_OUTPUT")
    elif phase == "PRAGMAS":
        b.require(
            type(value) is dict
            and set(value) == {"page_size", "page_count", "freelist_count"},
            "S12A_COST_OUTPUT",
        )
        for n in value.values():
            _uint(n)
    elif phase == "PRESENCE":
        b.require(
            type(value) is dict
            and set(value) == set(prior.TABLES) | {"channel"}
            and all(type(v) is bool for v in value.values()),
            "S12A_COST_OUTPUT",
        )
    elif phase == "PLANS":
        _plans(value)
    elif phase in ("COUNT_CORE", "COUNT_DERIVED"):
        tables = (
            ("source_lineage", "semantic", "hypothesis", "family", "mapping")
            if phase == "COUNT_CORE"
            else ("membership", "stratum", "occurrence_tuple")
        )
        b.require(type(value) is dict and set(value) == set(tables), "S12A_COST_OUTPUT")
        for k, v in value.items():
            _observation(k, v)
    elif phase == "COUNT_CONTEXT":
        _observation("context", value)
    elif phase in ("ANTI_OLD", "ANTI_NEW"):
        _uint(value)
    elif phase == "FULL_HASH":
        _sha(value)
    elif phase == "VALIDATE_RELATIONS":
        names = {
            "sources",
            "contexts",
            "semantic_requests",
            "hypothesis_links",
            "mapping_links",
            "family_decisions",
            "memberships",
            "standard_contexts",
            "native_contexts",
            "zero_query_contexts",
            "sources_without_context",
            "eligible_family_links",
            "mapback_rows",
            "shared_requests_multiple_contexts",
            "shared_requests_multiple_sources",
            "max_hypothesis_multiplicity",
            "sum_hypothesis_multiplicity",
            "population_mapback_rows",
        }
        b.require(type(value) is dict and set(value) == names, "S12A_COST_OUTPUT")
        for n in value.values():
            _uint(n)
    elif phase == "CLOSE":
        b.require(value == {"source_closed": True}, "S12A_COST_OUTPUT")


def validate_result(value, config):
    """Pure closed safe-cost report; no scientific acceptance or recovery proof."""
    validate_config(config)
    base = {
        "schema_version",
        "operation",
        "status",
        "scientific_completion",
        "source_git_sha",
        "original_job_id",
        "original_source_git_sha",
        "original_configuration_sha256",
        "prior_inspection_result_sha256",
        "prior_metadata_record_sha256",
        "catalog_path",
        "phase",
        "catalog_sha256",
        "hash_bytes_read",
        "observations",
        "presences",
        "plans",
        "outcomes",
        "input_after_verified",
        "closure_complete",
        "limit",
        "metrics",
        "sql_metrics",
        "pre_sql",
        "timing",
        "instrumentation_residual",
    }
    optional = {
        "input_identity_before",
        "input_identity_after",
        "failure",
        "cleanup_failure",
        "publication_failure",
        "journal",
        "temp_page_cap_bytes",
        "view_scope",
    }
    b.require(
        type(value) is dict
        and base <= set(value) <= base | optional
        and value["schema_version"] == VERSION
        and value["operation"] == OPERATION
        and value["scientific_completion"] is False
        and value["status"]
        in ("COST_INSPECTION_INCOMPLETE", "COST_MEASUREMENTS_CLOSED")
        and value["phase"] in PHASES
        and type(value["input_after_verified"]) is bool
        and type(value["closure_complete"]) is bool
        and value["timing"] == "INCLUSIVE_FUNCTION_SQL_GUARD_FSYNC_SUBSETS_DO_NOT_ADD",
        "S12A_COST_OUTPUT",
    )
    b.require(
        value["instrumentation_residual"] == "SQL_WRAPPER_BOOKKEEPING_NOT_FULLY_TIMED",
        "S12A_COST_OUTPUT",
    )
    old_config = {
        k: v for k, v in config.items() if k != "prior_inspection_result_sha256"
    }
    old_config.update(schema_version=prior.VERSION, operation=prior.OPERATION)
    projected = {
        k: value[k]
        for k in (
            "source_git_sha",
            "original_job_id",
            "original_source_git_sha",
            "original_configuration_sha256",
            "prior_metadata_record_sha256",
            "catalog_path",
            "hash_bytes_read",
            "catalog_sha256",
            "closure_complete",
        )
    }
    projected.update(
        schema_version=prior.VERSION,
        operation=prior.OPERATION,
        status="INSPECTION_INCOMPLETE",
        scientific_completion=False,
        phase="OPEN",
        counts={},
    )
    for a, z in (
        ("input_identity_before", "catalog_identity"),
        ("input_identity_after", "catalog_identity_after"),
    ):
        if a in value:
            projected[z] = value[a]
    prior.validate_result(projected, old_config)
    if "journal" in value:
        j = value["journal"]
        b.require(
            type(j) is dict
            and set(j) == {"bytes", "records", "sha256", "readback_complete"}
            and j["readback_complete"] is True
            and type(j["records"]) is int
            and 0 <= j["records"] <= 64
            and type(j["bytes"]) is int
            and 0 <= j["bytes"] <= MAX_JOURNAL,
            "S12A_COST_OUTPUT",
        )
        _sha(j["sha256"])
    b.require(
        value["prior_inspection_result_sha256"] == PRIOR_RESULT_SHA, "S12A_COST_OUTPUT"
    )
    b.require(
        type(value["observations"]) is dict
        and set(value["observations"]) <= set(TABLE_LIMITS),
        "S12A_COST_OUTPUT",
    )
    for table, observation in value["observations"].items():
        _observation(table, observation)
    b.require(
        type(value["presences"]) is dict
        and set(value["presences"]) <= set(prior.TABLES) | {"channel"}
        and all(type(v) is bool for v in value["presences"].values()),
        "S12A_COST_OUTPUT",
    )
    if value["plans"]:
        _plans(value["plans"])
    _limit(value["limit"], value["phase"])
    _pre_sql(value["pre_sql"], global_value=True)
    b.require(
        type(value["metrics"]) is dict and set(value["metrics"]) == set(PHASES),
        "S12A_COST_OUTPUT",
    )
    for phase, m in value["metrics"].items():
        b.require(
            type(m) is dict
            and set(m)
            == {
                "function",
                "vm_steps_approx",
                "guard",
                "callback_guard",
                "diagnostic",
                "identity",
                "recorder",
                "fsync",
            },
            "S12A_COST_OUTPUT",
        )
        fn = m["function"]
        b.require(
            type(fn) is dict
            and set(fn) == {"entered", "returned", "wall_ns", "cpu_ns"}
            and type(fn["entered"]) is bool
            and type(fn["returned"]) is bool
            and (not fn["returned"] or fn["entered"]),
            "S12A_COST_OUTPUT",
        )
        _uint(fn["wall_ns"])
        _uint(fn["cpu_ns"])
        _uint(m["vm_steps_approx"])
        for group in (
            "guard",
            "callback_guard",
            "diagnostic",
            "identity",
            "recorder",
            "fsync",
        ):
            b.require(
                type(m[group]) is dict
                and set(m[group]) == {"calls", "wall_ns", "cpu_ns"},
                "S12A_COST_OUTPUT",
            )
            for n in m[group].values():
                _uint(n)
    b.require(
        type(value["sql_metrics"]) is dict
        and set(value["sql_metrics"]) == set(SQL_KINDS),
        "S12A_COST_OUTPUT",
    )
    for m in value["sql_metrics"].values():
        b.require(
            type(m) is dict and set(m) == {"calls", "wall_ns", "cpu_ns"},
            "S12A_COST_OUTPUT",
        )
        for n in m.values():
            _uint(n)
    b.require(
        type(value["outcomes"]) is dict and set(value["outcomes"]) <= set(PHASES),
        "S12A_COST_OUTPUT",
    )
    for phase, outcome in value["outcomes"].items():
        b.require(
            type(outcome) is dict
            and outcome.get("status") in ("COMPLETE", "FAILED", "CAPPED", "REJECTED"),
            "S12A_COST_OUTPUT",
        )
        if outcome["status"] == "COMPLETE":
            if phase == "PLANS":
                b.require(
                    set(outcome) == {"status", "value_sha256"}
                    and outcome["value_sha256"] == b.digest(value["plans"]),
                    "S12A_COST_OUTPUT",
                )
            else:
                b.require(set(outcome) == {"status", "value"}, "S12A_COST_OUTPUT")
                _value(phase, outcome["value"])
            if phase == "OPEN":
                b.require(
                    outcome["value"]["identity"] == value["input_identity_before"],
                    "S12A_COST_OUTPUT",
                )
        else:
            b.require(
                {"status", "failure", "limit"}
                <= set(outcome)
                <= {"status", "failure", "limit", "observed_return"},
                "S12A_COST_OUTPUT",
            )
            _failure(outcome["failure"])
            _limit(outcome["limit"], phase)
            if "observed_return" in outcome:
                _value(phase, outcome["observed_return"])
                if phase == "OPEN":
                    b.require(
                        outcome["observed_return"]["identity"]
                        == value["input_identity_before"],
                        "S12A_COST_OUTPUT",
                    )
    for key in ("failure", "cleanup_failure", "publication_failure"):
        if key in value:
            _failure(value[key])
    if "temp_page_cap_bytes" in value:
        b.require(value["temp_page_cap_bytes"] == 2**30, "S12A_COST_OUTPUT")
    if "view_scope" in value:
        b.require(
            value["view_scope"] == "COST_ONLY_VERIFIED_OWNER_VIEW", "S12A_COST_OUTPUT"
        )
    if value["status"] == "COST_MEASUREMENTS_CLOSED":
        for phase, outcome in value["outcomes"].items():
            b.require(
                outcome["status"] == "COMPLETE"
                or phase == "ANTI_OLD"
                and outcome["status"] == "CAPPED"
                or phase == "VALIDATE_RELATIONS"
                and outcome["status"] in ("CAPPED", "REJECTED"),
                "S12A_COST_OUTPUT",
            )
        b.require(
            value["closure_complete"] is True
            and value["input_after_verified"] is True
            and value["catalog_sha256"] is not None
            and value["journal"]["readback_complete"] is True
            and value["journal"]["records"] <= 64
            and value["input_identity_before"] == value["input_identity_after"]
            and set(value["outcomes"]) == set(PHASES)
            and not any(
                k in value
                for k in ("failure", "cleanup_failure", "publication_failure")
            ),
            "S12A_COST_OUTPUT",
        )
    return value


def metric():
    return dict(
        function_entered=False,
        function_returned=False,
        function_wall_ns=0,
        function_cpu_ns=0,
        guard_wall_ns=0,
        guard_cpu_ns=0,
        guard_calls=0,
        diagnostic_wall_ns=0,
        diagnostic_cpu_ns=0,
        diagnostic_calls=0,
        callback_guard_wall_ns=0,
        callback_guard_cpu_ns=0,
        callback_guard_calls=0,
        identity_wall_ns=0,
        identity_cpu_ns=0,
        identity_calls=0,
        recorder_wall_ns=0,
        recorder_cpu_ns=0,
        recorder_calls=0,
        fsync_wall_ns=0,
        fsync_cpu_ns=0,
        fsync_calls=0,
        vm_steps_approx=0,
        pre_sql=None,
    )


def export_metrics(values):
    """Compact named groups, with the one latest SQL snapshot stored separately."""
    result = {}
    for phase, m in values.items():
        row = {
            "function": {
                "entered": m["function_entered"],
                "returned": m["function_returned"],
                "wall_ns": m["function_wall_ns"],
                "cpu_ns": m["function_cpu_ns"],
            },
            "vm_steps_approx": m["vm_steps_approx"],
        }
        for group in (
            "guard",
            "callback_guard",
            "diagnostic",
            "identity",
            "recorder",
            "fsync",
        ):
            row[group] = {
                key: m[group + "_" + key] for key in ("calls", "wall_ns", "cpu_ns")
            }
        result[phase] = row
    return result


class Journal(prior.Journal):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.fsync_wall_ns = self.fsync_cpu_ns = self.fsync_calls = 0

    def emit(self, phase, event, details):
        b.require(
            phase in PHASES
            and event
            in ("BEGIN", "PRE_FUNCTION", "FUNCTION_ENTER", "RETURN", "END", "FAILED")
            and self.count < 64,
            "S12A_COST_OUTPUT",
        )
        current = prior.identity(os.fstat(self.fd))
        b.require(
            current == prior.identity(self.path.lstat())
            and all(
                current[k] == self.initial[k]
                for k in ("device", "inode", "uid", "gid", "mode", "nlink")
            )
            and current["bytes"] == self.size,
            "S12A_COST_OUTPUT",
        )
        raw = b.canonical(
            dict(
                schema_version=VERSION,
                sequence=self.count + 1,
                phase=phase,
                event=event,
                elapsed_ms=int((time.monotonic() - self.started) * 1000),
                details=details,
            )
        )
        b.require(
            len(raw) <= 4096 and self.size + len(raw) <= prior.MAX_JOURNAL,
            "S12A_COST_OUTPUT",
        )
        view = memoryview(raw)
        while view:
            size = os.write(self.fd, view)
            b.require(size > 0, "S12A_COST_OUTPUT")
            view = view[size:]
        wall, cpu = time.monotonic_ns(), time.process_time_ns()
        try:
            os.fsync(self.fd)
        finally:
            self.fsync_wall_ns += time.monotonic_ns() - wall
            self.fsync_cpu_ns += time.process_time_ns() - cpu
            self.fsync_calls += 1
        self.digest.update(raw)
        self.size += len(raw)
        self.count += 1


class Cursor:
    def __init__(self, owner, raw, kind):
        self.owner, self.raw, self.kind = owner, raw, kind

    def fetchone(self):
        return self.owner.sql_call(self.kind, self.raw.fetchone)

    def fetchall(self):
        return self.owner.sql_call(self.kind, self.raw.fetchall)

    def fetchmany(self, n):
        return self.owner.sql_call(self.kind, self.raw.fetchmany, n)

    def __iter__(self):
        return self

    def __next__(self):
        value = self.fetchone()
        if value is None:
            raise StopIteration
        return value

    def __getattr__(self, name):
        return getattr(self.raw, name)


class Database:
    def __init__(self, owner, raw):
        self.owner, self.raw = owner, raw

    def execute(self, sql, parameters=()):
        kind = self.owner.kind(sql)
        return Cursor(
            self.owner,
            self.owner.sql_call(kind, self.raw.execute, sql, parameters),
            kind,
        )

    def executescript(self, sql):
        return self.owner.sql_call("TEMP_SETUP", self.raw.executescript, sql)

    def __getattr__(self, name):
        return getattr(self.raw, name)


class CostView(catalog.Catalog):
    """Explicit constructor-equivalent checked owner; COST_ONLY, no artifact API."""

    def __init__(self, owner):
        require_goethe_nhr_slurm("scientific12A cost-only verified owner view")
        b.require(
            type(owner) is Owner and owner.hash_verified and owner.db is not None,
            "COST_ONLY_VERIFIED_OWNER_VIEW",
        )
        b.require(
            owner.state["outcomes"].get("FULL_HASH", {}).get("status") == "COMPLETE"
            and owner.state["outcomes"].get("SCHEMA", {}).get("status") == "COMPLETE"
            and owner.state["hash_bytes_read"] == prior.EXPECTED["bytes"],
            "COST_ONLY_VERIFIED_OWNER_VIEW",
        )
        owner.identity_check()
        databases = owner.db.execute("pragma database_list").fetchall()
        b.require(
            [(name, path) for _, name, path in databases if name != "temp"]
            == [("main", str(prior.CATALOG_PATH))]
            and owner.db.execute("pragma page_size").fetchone() == (8192,),
            "COST_ONLY_VERIFIED_OWNER_VIEW",
        )
        b.validate(
            owner.original["input_binding"], "stage12_stage11_input_binding_b2_v1"
        )
        self.path, self.binding = prior.CATALOG_PATH, owner.original["input_binding"]
        self.file_sha256, self.db = (
            owner.state["catalog_sha256"],
            Database(owner, owner.db),
        )
        b.require(
            owner.db.execute("pragma query_only").fetchone() == (1,), "S12A_COST_STATE"
        )
        owner.db.execute("pragma query_only=OFF")
        page = owner.db.execute("pragma temp.page_size").fetchone()[0]
        b.require(type(page) is int and 512 <= page <= 65536, "S12A_COST_STATE")
        limit = (2**30) // page
        b.require(
            owner.db.execute("pragma temp.max_page_count=" + str(limit)).fetchone()[0]
            <= limit,
            "S12A_COST_STATE",
        )
        owner.state["temp_page_cap_bytes"] = page * limit
        owner.db.set_authorizer(_authorize)

    def seal(self):
        b.require(False, "COST_ONLY_VERIFIED_OWNER_VIEW")

    def verify(self):
        b.require(False, "COST_ONLY_VERIFIED_OWNER_VIEW")

    def close(self):
        b.require(False, "COST_ONLY_VERIFIED_OWNER_VIEW")


def _authorize(action, arg1, arg2, database, source):
    if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
        return sqlite3.SQLITE_DENY
    if (
        action
        in (
            sqlite3.SQLITE_INSERT,
            sqlite3.SQLITE_UPDATE,
            sqlite3.SQLITE_DELETE,
            sqlite3.SQLITE_CREATE_TABLE,
            sqlite3.SQLITE_CREATE_INDEX,
            sqlite3.SQLITE_DROP_TABLE,
            sqlite3.SQLITE_DROP_INDEX,
            sqlite3.SQLITE_ALTER_TABLE,
        )
        and database == "main"
    ):
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_PRAGMA and str(arg1).lower() in (
        "writable_schema",
        "journal_mode",
    ):
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


class Owner:
    def __init__(self, config, started):
        self.config, self.started, self.phase_started = config, started, started
        self.phase, self.deadline, self.vm = "OPEN", started + 1800, 0
        self.bound = self.db = self.journal = None
        self.original, self.hash_verified, self.last_disk = None, False, 0.0
        self.cleanup_error = None
        self.guard, self.first = OfflineGuard(), []
        self.metrics = {p: metric() for p in PHASES}
        self.sql_metrics = {k: dict(calls=0, wall_ns=0, cpu_ns=0) for k in SQL_KINDS}
        self.write_parents = []
        self.state = dict(
            schema_version=VERSION,
            operation=OPERATION,
            status="COST_INSPECTION_INCOMPLETE",
            scientific_completion=False,
            source_git_sha=config["source_git_sha"],
            original_job_id=1825006,
            original_source_git_sha=prior.ORIGINAL_SOURCE,
            original_configuration_sha256=prior.ORIGINAL_CONFIG,
            prior_inspection_result_sha256=PRIOR_RESULT_SHA,
            prior_metadata_record_sha256=config["prior_metadata_record_sha256"],
            catalog_path=str(prior.CATALOG_PATH),
            phase="OPEN",
            catalog_sha256=None,
            hash_bytes_read=0,
            observations={},
            presences={},
            plans={},
            outcomes={},
            input_after_verified=False,
            closure_complete=False,
            limit=None,
            metrics=self.metrics,
            sql_metrics=self.sql_metrics,
            pre_sql=None,
            timing="INCLUSIVE_FUNCTION_SQL_GUARD_FSYNC_SUBSETS_DO_NOT_ADD",
            instrumentation_residual="SQL_WRAPPER_BOOKKEEPING_NOT_FULLY_TIMED",
        )

    def timed(self, kind, fn, *args):
        wall, cpu = time.monotonic_ns(), time.process_time_ns()
        try:
            return fn(*args)
        finally:
            m = self.metrics[self.phase]
            m[kind + "_wall_ns"] += time.monotonic_ns() - wall
            m[kind + "_cpu_ns"] += time.process_time_ns() - cpu
            m[kind + "_calls"] += 1

    def operands(self):
        now = time.monotonic()
        return dict(
            run_elapsed_ms=int((now - self.started) * 1000),
            run_limit_ms=1800000,
            phase_elapsed_ms=int((now - self.phase_started) * 1000),
            phase_limit_ms=int((self.deadline - self.phase_started) * 1000),
            run_remaining_ms=int((self.started + 1800 - now) * 1000),
            phase_remaining_ms=int((self.deadline - now) * 1000),
            run_remaining_ns=int((self.started + 1800 - now) * 10**9),
            phase_remaining_ns=int((self.deadline - now) * 10**9),
            vm_steps_approx=self.vm,
            vm_limit=validation_vm_limit()
            if self.phase == "VALIDATE_RELATIONS"
            else prior.MAX_VM,
        )

    def limit_only(self, *, run_only=False):
        values = self.operands()
        reason = (
            "RUN"
            if values["run_remaining_ns"] <= 0
            else "PHASE"
            if not run_only and values["phase_remaining_ns"] <= 0
            else "VM"
            if not run_only and self.vm > values["vm_limit"]
            else None
        )
        if reason:
            if not self.first:
                self.state["limit"] = {"reason": reason, **values}
                self.first.append(c.Stage12Error(LIMIT_CODES[reason]))
            raise self.first[0]

    def check(self, *, run_only=False):
        self.limit_only(run_only=run_only)
        self.guard.assert_active()
        if time.monotonic() - self.last_disk >= 10:
            self.last_disk = time.monotonic()
            for path, expected in self.write_parents:
                actual = prior.identity(path.lstat())
                b.require(
                    path.resolve(strict=True) == path
                    and all(
                        actual[k] == expected[k]
                        for k in ("device", "inode", "uid", "gid", "mode")
                    ),
                    "S12A_COST_STATE",
                )
            b.require(
                prior.local._tree_bytes(Path(self.config["output_path"])) <= 65536
                and prior.local._tree_bytes(Path(self.config["scratch_path"])) <= 2**30,
                "S12A_COST_OUTPUT",
            )
        self.limit_only(run_only=run_only)

    def guarded(self):
        try:
            return self.timed("guard", self.check)
        except BaseException as error:
            if not self.first:
                self.first.append(error.with_traceback(None))
            raise

    def callback(self):
        self.vm += 1000
        self.metrics[self.phase]["vm_steps_approx"] = self.vm
        return (self.timed("callback_guard", self.guarded), 0)[1]

    def identity_check(self):
        def checked():
            if self.bound is not None:
                self.bound.check()
                prior.no_sidecars(self.bound.path)

        return self.timed("identity", checked)

    def emit(self, event, details):
        before = (
            self.journal.fsync_wall_ns,
            self.journal.fsync_cpu_ns,
            self.journal.fsync_calls,
        )
        try:
            return self.timed("recorder", self.journal.emit, self.phase, event, details)
        finally:
            m = self.metrics[self.phase]
            for key, old in zip(
                ("fsync_wall_ns", "fsync_cpu_ns", "fsync_calls"), before, strict=True
            ):
                m[key] += getattr(self.journal, key) - old

    def kind(self, sql):
        text = sql.lower()
        if sql == prior.QUERIES["SOURCE_CONTEXT"]:
            return "ANTI_OLD"
        if sql == catalog.SOURCE_WITHOUT_CONTEXT_SQL:
            return "ANTI_NEW"
        if text.startswith("pragma integrity_check"):
            return "INTEGRITY"
        if text.startswith("pragma foreign_key_check"):
            return "FOREIGN_KEYS"
        if text.startswith("select 1 from "):
            return "TRAVERSE"
        if "insert" in text and "expected_" in text:
            return "EXPECTED_INSERT"
        if "expected_" in text:
            return "EXPECTED_SELECT"
        if "left join" in text:
            return "MAPBACK"
        return "METADATA" if self.phase in PHASES[:5] else "RELATIONS"

    def sql_call(self, kind, fn, *args):
        before = self.operands()
        self.metrics[self.phase]["pre_sql"] = {
            "kind": kind,
            "entered": False,
            "before_guard": before,
            "before_call": None,
        }
        self.state["pre_sql"] = {
            "phase": self.phase,
            **self.metrics[self.phase]["pre_sql"],
        }
        try:
            self.timed("diagnostic", self.limit_only)
        finally:
            self.metrics[self.phase]["pre_sql"]["before_call"] = self.operands()
            self.state["pre_sql"] = {
                "phase": self.phase,
                **self.metrics[self.phase]["pre_sql"],
            }
        self.limit_only()
        self.metrics[self.phase]["pre_sql"]["entered"] = True
        self.state["pre_sql"] = {
            "phase": self.phase,
            **self.metrics[self.phase]["pre_sql"],
        }
        wall, cpu = time.monotonic_ns(), time.process_time_ns()
        try:
            return fn(*args)
        except sqlite3.OperationalError as error:
            prior.local.restore_sqlite_guard(error, self.first)
        finally:
            m = self.sql_metrics[kind]
            m["calls"] += 1
            m["wall_ns"] += time.monotonic_ns() - wall
            m["cpu_ns"] += time.process_time_ns() - cpu

    def invoke(self, name, seconds, fn, *, capped=False, rejection=False):
        self.phase, self.state["phase"], self.phase_started = (
            name,
            name,
            time.monotonic(),
        )
        self.deadline = min(self.started + 1800, self.phase_started + seconds)
        self.vm = 0
        self.first.clear()
        self.state["limit"] = None
        self.emit("BEGIN", None)
        try:
            self.guarded()
            self.identity_check()
            if name != "CLOSE":
                self.emit("PRE_FUNCTION", self.operands())
            self.guarded()
            self.emit(
                "FUNCTION_ENTER",
                {"scope": "CALL_SITE_BEFORE_FUNCTION", "deadline": self.operands()},
            )
            self.limit_only()
            m = self.metrics[name]
            m["function_entered"] = True
            wall, cpu = time.monotonic_ns(), time.process_time_ns()
            try:
                value = fn()
            finally:
                m["function_wall_ns"] = time.monotonic_ns() - wall
                m["function_cpu_ns"] = time.process_time_ns() - cpu
            m["function_returned"] = True
            # Observed return is persisted before any deadline/identity postcheck.
            self.emit(
                "RETURN",
                dict(value=value, deadline=self.operands(), pre_sql=m["pre_sql"]),
            )
            self.guarded()
            self.identity_check()
            self.state["outcomes"][name] = {"status": "COMPLETE", "value": value}
            if name == "PLANS":
                self.state["outcomes"][name] = {
                    "status": "COMPLETE",
                    "value_sha256": b.digest(value),
                }
            self.emit("END", {"status": "COMPLETE"})
            m["pre_sql"] = None
            return value
        except BaseException as error:
            safe = failure(error)
            expected_cap = (
                capped
                and self.state["limit"] is not None
                and self.state["limit"]["reason"] in ("PHASE", "VM")
                and safe["code"] == LIMIT_CODES[self.state["limit"]["reason"]]
            )
            expected_reject = rejection and safe["code"] in {
                "B2_CATALOG_MEMBERSHIP",
                "B2_CATALOG_TOTALITY",
                "B2_CATALOG_RELATIONS",
                "B2_CATALOG_HASH",
                "B2_CATALOG_INTEGRITY",
            }
            self.state["outcomes"][name] = {
                "status": "CAPPED"
                if expected_cap
                else "REJECTED"
                if expected_reject
                else "FAILED",
                "failure": safe,
                "limit": self.state["limit"],
            }
            if self.metrics[name]["function_returned"]:
                self.state["outcomes"][name]["observed_return"] = value
            try:
                self.emit(
                    "FAILED",
                    {
                        **self.state["outcomes"][name],
                        "pre_sql": self.metrics[name]["pre_sql"],
                    },
                )
            except BaseException:
                pass
            if expected_cap or expected_reject:
                self.first.clear()
                self.timed("guard", lambda: self.check(run_only=True))
                self.identity_check()
                self.metrics[name]["pre_sql"] = None
                return None
            raise

    def open(self):
        require_goethe_nhr_slurm("scientific12A readonly cost owner")
        self.original = prior.local.validate_config(
            prior.read_record(prior.CONFIG_PATH, prior.ORIGINAL_CONFIG)
        )
        b.require(
            self.original["source_git_sha"] == prior.ORIGINAL_SOURCE
            and Path(self.original["output_path"]) / "building/catalog.sqlite"
            == prior.CATALOG_PATH,
            "S12A_COST_CONFIG",
        )
        prior.read_bytes(
            Path(self.original["owner_instruction_record_path"]),
            prior.local.OWNER_INSTRUCTION_SHA256,
        )
        self.bound = prior.BoundFile(prior.CATALOG_PATH)
        info = self.bound.expected
        b.require(
            all(
                info[k] == prior.EXPECTED[k]
                for k in ("bytes", "uid", "gid", "mode", "nlink")
            )
            and info["mtime_ns"] // 10**9 == prior.EXPECTED["mtime_seconds"]
            and info["ctime_ns"] // 10**9 == prior.EXPECTED["ctime_seconds"],
            "S12A_COST_STATE",
        )
        prior.no_sidecars(self.bound.path)
        self.db = catalog.connect(self.bound.path, read_only=True)
        self.db.execute("pragma query_only=ON")
        self.db.set_progress_handler(self.callback, 1000)
        self.state["input_identity_before"] = info
        return dict(identity=info, read_only=True)

    def schema(self):
        value = self.sql_call(
            "METADATA",
            self.db.execute,
            "select type,name,tbl_name,sql from sqlite_master order by type,name",
        ).fetchall()
        b.require(value == prior.schema_expected(), "S12A_COST_STATE")
        return {"exact_schema": True}

    def plans(self):
        result = prior.plans(Database(self, self.db))
        for name, sql in (
            ("TRAVERSE_CONTEXT", "select 1 from context order by u"),
            ("ANTI_NEW", catalog.SOURCE_WITHOUT_CONTEXT_SQL),
        ):
            rows = self.sql_call(
                "METADATA", self.db.execute, "explain query plan " + sql
            ).fetchall()
            nodes = []
            for a, parent, _, detail in rows:
                label = (
                    "SCAN_CONTEXT"
                    if detail in ("SCAN context", "SCAN c")
                    else "SCAN_SOURCE"
                    if detail == "SCAN s"
                    else "CREATE_BLOOM_FILTER"
                    if detail == "CREATE BLOOM FILTER"
                    else "LIST_SUBQUERY"
                    if detail.startswith("LIST SUBQUERY ")
                    and detail.rsplit(" ", 1)[-1].isdigit()
                    else "OTHER"
                )
                nodes.append([a, parent, label])
            result[name] = {"nodes": nodes, "exact_plan_sha256": b.digest(rows)}
        return result

    def count(self, table):
        observation = dict(
            rows=0, eof=False, upper_bound=TABLE_LIMITS[table], extra_row=False
        )
        self.state["observations"][table] = observation
        cursor = self.sql_call(
            "TRAVERSE",
            self.db.execute,
            "select 1 from " + table + " order by " + ORDER[table],
        )
        primary = None
        try:
            while observation["rows"] <= observation["upper_bound"]:
                self.guarded()
                rows = self.sql_call(
                    "TRAVERSE",
                    cursor.fetchmany,
                    min(128, observation["upper_bound"] + 1 - observation["rows"]),
                )
                if not rows:
                    observation["eof"] = True
                    break
                b.require(all(row == (1,) for row in rows), "S12A_COST_STATE")
                observation["rows"] += len(rows)
                if observation["rows"] > observation["upper_bound"]:
                    observation["extra_row"] = True
                    break
                self.guarded()
        except BaseException as error:
            primary = error
            raise
        finally:
            try:
                cursor.close()
            except BaseException:
                if primary is None:
                    raise
        return dict(observation)

    def full_hash(self):
        digest = hashlib.sha256()
        os.lseek(self.bound.fd, 0, os.SEEK_SET)
        while self.state["hash_bytes_read"] < prior.EXPECTED["bytes"]:
            raw = os.read(
                self.bound.fd,
                min(8 * 2**20, prior.EXPECTED["bytes"] - self.state["hash_bytes_read"]),
            )
            b.require(bool(raw), "S12A_COST_STATE")
            digest.update(raw)
            self.state["hash_bytes_read"] += len(raw)
            self.guarded()
        b.require(os.read(self.bound.fd, 1) == b"", "S12A_COST_STATE")
        return digest.hexdigest()

    def cleanup(self):
        failed = False
        if self.db is not None:
            try:
                self.db.close()
            except BaseException as error:
                self.state.setdefault("cleanup_failure", failure(error))
                if self.cleanup_error is None:
                    self.cleanup_error = error
                failed = True
            self.db = None
        if self.bound is not None:
            try:
                self.identity_check()
                self.state["input_identity_after"] = prior.identity(
                    os.fstat(self.bound.fd)
                )
                self.state["input_after_verified"] = True
            except BaseException as error:
                self.state.setdefault("cleanup_failure", failure(error))
                if self.cleanup_error is None:
                    self.cleanup_error = error
                failed = True
            try:
                self.bound.close()
            except BaseException as error:
                self.state.setdefault("cleanup_failure", failure(error))
                if self.cleanup_error is None:
                    self.cleanup_error = error
                failed = True
            self.bound = None
        return not failed


def run(config, *, repository, started=None):
    started = time.monotonic() if started is None else started
    require_goethe_nhr_slurm("scientific12A finite readonly cost inspection")
    config = validate_config(config)
    b.require(
        started <= time.monotonic() and os.geteuid() == prior.EXPECTED["uid"],
        "S12A_COST_STATE",
    )
    sha = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=repository, text=True
    ).strip()
    dirty = subprocess.check_output(
        ["git", "status", "--porcelain"], cwd=repository, text=True
    )
    b.require(
        sha == config["source_git_sha"] == os.environ.get("STAGE12A_SOURCE_SHA")
        and not dirty,
        "S12A_COST_STATE",
    )
    out, scratch = Path(config["output_path"]), Path(config["scratch_path"])
    b.require(
        not out.exists()
        and not out.is_symlink()
        and not scratch.exists()
        and not scratch.is_symlink(),
        "S12A_COST_STATE",
    )
    for p in (out.parent, scratch.parent):
        prior.parents(p / "not_created")
    owner = Owner(config, started)
    primary = None
    try:
        io.reserve(out)
        io.reserve(scratch)
        io.reserve(scratch / "sqlite_spill")
        b.require(
            os.environ.get("SQLITE_TMPDIR") == str(scratch / "sqlite_spill"),
            "S12A_COST_CONFIG",
        )
        owner.write_parents = prior.parents(out / "state.jsonl") + prior.parents(
            scratch / "sqlite_spill/not_created"
        )
        owner.journal = Journal(out / "state.jsonl", started, anchor=prior.ROOT)
        with io.cooperative_io(owner.guarded):
            owner.invoke("OPEN", 60, owner.open)
            owner.invoke("SCHEMA", 30, owner.schema)
            owner.invoke(
                "PRAGMAS",
                30,
                lambda: {
                    p: owner.sql_call(
                        "METADATA", owner.db.execute, "pragma " + p
                    ).fetchone()[0]
                    for p in ("page_size", "page_count", "freelist_count")
                },
            )

            def presence():
                for table in (*prior.TABLES, "channel"):
                    owner.state["presences"][table] = (
                        owner.sql_call(
                            "METADATA",
                            owner.db.execute,
                            "select 1 from " + table + " limit 1",
                        ).fetchone()
                        is not None
                    )
                return dict(owner.state["presences"])

            owner.invoke("PRESENCE", 30, presence)
            owner.state["plans"] = owner.invoke("PLANS", 30, owner.plans)
            owner.invoke(
                "COUNT_CORE",
                180,
                lambda: {
                    t: owner.count(t)
                    for t in (
                        "source_lineage",
                        "semantic",
                        "hypothesis",
                        "family",
                        "mapping",
                    )
                },
            )
            owner.invoke("COUNT_CONTEXT", 240, lambda: owner.count("context"))
            owner.invoke(
                "ANTI_OLD",
                30,
                lambda: owner.sql_call(
                    "ANTI_OLD", owner.db.execute, prior.QUERIES["SOURCE_CONTEXT"]
                ).fetchone()[0],
                capped=True,
            )
            owner.invoke(
                "ANTI_NEW",
                240,
                lambda: owner.sql_call(
                    "ANTI_NEW", owner.db.execute, catalog.SOURCE_WITHOUT_CONTEXT_SQL
                ).fetchone()[0],
            )
            owner.state["catalog_sha256"] = owner.invoke(
                "FULL_HASH", 900, owner.full_hash
            )
            owner.hash_verified = True
            owner.invoke(
                "COUNT_DERIVED",
                180,
                lambda: {
                    t: owner.count(t)
                    for t in ("membership", "stratum", "occurrence_tuple")
                },
            )
            owner.invoke(
                "VALIDATE_RELATIONS",
                max(1, started + 1740 - time.monotonic()),
                lambda: CostView(owner).validate_relations(),
                capped=True,
                rejection=True,
            )
            owner.state["view_scope"] = "COST_ONLY_VERIFIED_OWNER_VIEW"

            def close():
                closed = owner.cleanup()
                if owner.cleanup_error is not None:
                    raise owner.cleanup_error
                b.require(closed, "S12A_COST_STATE")
                return {"source_closed": True}

            owner.invoke("CLOSE", 60, close)
            owner.state["status"] = "COST_MEASUREMENTS_CLOSED"
    except BaseException as error:
        primary = error
        owner.state["failure"] = failure(error)
    finally:
        closed = owner.cleanup()
        if owner.journal is not None:
            try:
                owner.state["journal"] = owner.journal.snapshot()
            except BaseException as error:
                owner.state.setdefault("cleanup_failure", failure(error))
                closed = False
            try:
                owner.journal.close()
            except BaseException as error:
                owner.state.setdefault("cleanup_failure", failure(error))
                closed = False
        try:
            owner.guard.close()
        except BaseException as error:
            owner.state.setdefault("cleanup_failure", failure(error))
            closed = False
        owner.state["closure_complete"] = (
            closed and "cleanup_failure" not in owner.state
        )
        if not owner.state["closure_complete"]:
            owner.state["status"] = "COST_INSPECTION_INCOMPLETE"
    owner.state["metrics"] = export_metrics(owner.metrics)
    try:
        validate_result(owner.state, config)
        raw = b.canonical(owner.state)
        b.require(len(raw) <= MAX_RESULT, "S12A_COST_OUTPUT")
        for path, expected in owner.write_parents:
            actual = prior.identity(path.lstat())
            b.require(
                path.resolve(strict=True) == path
                and all(
                    actual[k] == expected[k]
                    for k in ("device", "inode", "uid", "gid", "mode")
                ),
                "S12A_COST_STATE",
            )
        io.write(out / "result.json", raw)
    except BaseException as error:
        owner.state["status"] = "COST_INSPECTION_INCOMPLETE"
        owner.state["publication_failure"] = failure(error)
        if primary is None:
            owner.state["failure"] = failure(error)
    return owner.state


def main(argv=None):
    started = time.monotonic()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        require_goethe_nhr_slurm("scientific12A cost entry")
        b.require(
            args.configuration.parent.parent == prior.ROOT / "controls",
            "S12A_COST_CONFIG",
        )
        config = prior.read_record(
            args.configuration, os.environ.get("STAGE12A_CONFIGURATION_SHA")
        )
        b.require(
            args.configuration.parent.name == Path(config["output_path"]).name,
            "S12A_COST_CONFIG",
        )
        result = run(
            config, repository=Path(__file__).resolve().parents[4], started=started
        )
        print(
            json.dumps(
                {
                    k: result[k]
                    for k in (
                        "schema_version",
                        "status",
                        "scientific_completion",
                        "phase",
                        "limit",
                        "pre_sql",
                        "publication_failure",
                        "failure",
                    )
                    if k in result
                },
                sort_keys=True,
            )
        )
        return 0 if result["status"] == "COST_MEASUREMENTS_CLOSED" else 1
    except BaseException as error:
        print(
            json.dumps(
                dict(
                    schema_version=VERSION,
                    status="COST_INSPECTION_INCOMPLETE",
                    scientific_completion=False,
                    failure=failure(error),
                ),
                sort_keys=True,
            )
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
