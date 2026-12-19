"""Successor 12A resource authority and invocation scope."""

import os
import stat
from pathlib import Path

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable, Iterable
    from . import s12_b2_runtime as runtime

from . import s12_b2_contract as b
from . import s12_storage as io

CONFIG = "stage12_development_handoff_ra_g1_configuration_v1"
CATALOG_CONFIG = "stage12b_verify_catalog_ra_g1_configuration_v1"
PLAN_CONFIG = "stage12b_registered_plan_configuration_v1"
NATIVE_PLAN_CONFIG = "stage12b_registered_native_plan_configuration_v2"
PLAN_CONFIGS = (PLAN_CONFIG, NATIVE_PLAN_CONFIG)
SUCCESSORS = (CONFIG, CATALOG_CONFIG, *PLAN_CONFIGS)
POLICY = "1b31384d5f440bd4eb06eaf934b061c4ca33ef99db8484a8fe6e678255235a80"
DECISION = "adfdaf6e335274518733767325d668cd651d0b9c0151ca6b61edc4b1552dd16a"
PATCH = "8a69e4900a1755147c6bb7fe45d3c5ba80a4d2725201385bd745c5017eca8089"
ADOPTION = "92216057a862eee88b3796c0dada035171b945a8496a66a76f9c4e85b39f43a7"
REFERENCE_SCHEMA = dict(
    policy_sha256="=" + POLICY, release_sha256="D", monitor_role_sha256="D",
    budget_sha256="D",
)
RELEASE_SCHEMA = {
    "schema_version": "=stage12a_handoff_release_v1",
    "scope": "T", "policy_sha256": "=" + POLICY, "decision_sha256": "=" + DECISION,
    "adoption_sha256": "D", "reviewed_patch_sha256": "=" + PATCH,
    "source_git_sha": "G", "source_inventory_sha256": "D",
    "runtime_inventory_sha256": "D", "monitor_source_sha256": "D",
    "observation_codec": "=stage12a_original_role_observation_ra_g1_v1",
}
ROLE_SCHEMA = {
    "schema_version": "=stage12a_monitor_role_ra_g1_v1",
    "scope": "T", "policy_sha256": "=" + POLICY, "release_sha256": "D",
    "registration_sha256": "D", "registration_path": "T", "identity": "U[]",
    "filesystem_root": "T", "filesystem_identity": "U[]", "generated_roots": "T[]",
    "generated_paths": "T[]",
}
METERS = ("hashes", "metadata_calls", "metadata_bytes", "opens")
METER_SCHEMA = dict.fromkeys(METERS, "U")
PLAN_SCHEMA = {
    "schema_version": "=stage12a_invocation_budget_ra_g1_v1",
    "scope": "T", "monitor_role_sha256": "D", "output_parent": "T",
    "limits": METER_SCHEMA, "slots": [METER_SCHEMA],
}


def config_shape(value: 'Any') -> None:
    b.validate_type(value["catalog_source"], {
        "family": {"enum": ["STAGE12A", "HISTORICAL_B2"]}, "grant_sha256": "D",
    })
    if value["catalog_source"]["family"] == "STAGE12A":
        b.validate_type(value.get("handoff"), REFERENCE_SCHEMA)
    else:
        b.require("handoff" not in value, "S12A_SOURCE_FAMILY")


def private_path(value: 'Any') -> 'Path':
    result = Path(value)
    b.require(result.is_absolute() and ".." not in result.parts and str(result) == value,
              "S12A_ORIGINAL_NAMESPACE")
    return result


class MonitorRole:
    temporary_identity: list[int]
    native_identities: dict[Path, list[int]]
    def __init__(self, digest: 'str', record: 'dict[str, Any]') -> None:
        b.validate_type(record, ROLE_SCHEMA)
        b.require(b.digest(record) == digest, "S12A_MONITOR_ROLE_BINDING")
        self.digest, self.record = digest, record
        self.path = private_path(record["registration_path"])
        self.identity = record["identity"]
        self.root = private_path(record["filesystem_root"])
        self.roots = tuple(map(private_path, record["generated_roots"]))
        self.paths = tuple(map(private_path, record["generated_paths"]))
        b.require(
            len(self.identity) == 9 and stat.S_ISREG(self.identity[3])
            and stat.S_IMODE(self.identity[3]) == 0o600 and self.identity[5] == 1
            and self.identity[2] > 0 and len(record["filesystem_identity"]) == 4
            and record["filesystem_identity"][0] == self.identity[0]
            and self.path.is_relative_to(self.root)
            and 1 <= len(self.roots) <= 16 and len(self.roots) + len(self.paths) < 64
            and len(set(self.roots)) == len(self.roots)
            and len(set(self.paths)) == len(self.paths)
            and all(not self.path.is_relative_to(root) for root in self.roots)
            and all(path.parent in self.roots for path in self.paths),
            "S12A_ORIGINAL_NAMESPACE",
        )

    def observe_identity(self) -> 'Any':
        from .s12a_registered_original import file_identity
        from .s12_ra_g1_assurance import private_root_identity

        before = private_root_identity(self.root)
        parent = private_root_identity(self.path.parent)
        before_file = file_identity(self.path.lstat())
        b.require(
            list(before[0][1:]) == self.record["filesystem_identity"]
            and before_file == self.identity
            and not any(os.path.lexists(str(self.path) + suffix)
                        for suffix in ("-wal", "-shm", "-journal"))
            and file_identity(self.path.lstat()) == before_file
            and private_root_identity(self.root) == before
            and private_root_identity(self.path.parent) == parent,
            "S12A_MONITOR_ORIGINAL_CHANGED",
        )
        return before_file

    def observe_namespace(self, check: 'Callable[[], None]') -> None:
        """Check the selected flat native namespaces without reading file contents."""
        from .s12_ra_g1_assurance import private_root_identity

        for root in self.roots:
            before = private_root_identity(root)
            if hasattr(self, "native_identities"):
                b.require(list(before[0][1:]) == self.native_identities[root], "S12B_PLAN_NAMESPACE")
            if hasattr(self, "temporary_identity"):
                b.require(list(before[0][1:]) == self.temporary_identity, "S12B_TEMP_IDENTITY")
            with os.scandir(root) as entries:
                for entry in entries:
                    check()
                    b.require(Path(entry.path) in self.paths
                              and entry.is_file(follow_symlinks=False),
                              "S12A_MONITOR_UNASSIGNED_NATIVE_ROLE")
            b.require(private_root_identity(root) == before, "S12A_MONITOR_ORIGINAL_CHANGED")


def plan_shape(plan: 'dict[str, Any]') -> None:
    from .s12_b2_ra_g1_graph import MAX_SLOTS, shape

    shape(plan, PLAN_SCHEMA)
    b.require(1 <= len(plan["slots"]) <= MAX_SLOTS, "S12A_ORIGINAL_BUDGET_SCOPE")


class Invocation:
    """Fixed slot budgets, permanently claimed before reading an original."""

    def __init__(self, port: 'runtime.RuntimePort', role: 'MonitorRole', digest: 'str', plan: 'dict[str, Any]') -> None:
        plan_shape(plan)
        pointer = port.resource_binding
        self.role, self.digest = role, digest
        self.slot = pointer["command_id"]
        self.root = private_path(plan["output_parent"]) / ("ra_g1_original_" + digest)
        self.model = pointer["model_sha256"]
        self.claimed = False
        self.limits = plan["limits"]
        self.usage = dict.fromkeys(METERS, 0)
        b.require(
            plan["scope"] == port.population_scope
            and plan["monitor_role_sha256"] == role.digest
            and plan["output_parent"] == port.settings["output_parent"]
            and 1 <= self.slot <= len(plan["slots"])
            and all(sum(slot[key] for slot in plan["slots"]) <= plan["limits"][key]
                    for key in METERS),
            "S12A_ORIGINAL_BUDGET_SCOPE",
        )
        self.reserved = plan["slots"][self.slot - 1]
        from .s12a_registered_original import RA_HASH_BLOCK

        size = role.identity[2]
        calls = (size + RA_HASH_BLOCK - 1) // RA_HASH_BLOCK + 1
        stage = port.ra_selection["limits"]["stages"][1]
        b.require(
            self.reserved["opens"] > 0 and self.reserved["hashes"] > 0
            and size <= port.ra_selection["limits"]["input_bytes"]
            and self.reserved["hashes"] * (size + 1) + self.reserved["metadata_bytes"]
            <= min(port.ra_binding["maximum_original_read_bytes"], stage["source_read_bytes"])
            and self.reserved["hashes"] * calls + self.reserved["metadata_calls"]
            <= min(port.ra_binding["maximum_original_read_calls"], stage["source_read_calls"]),
            "S12A_ORIGINAL_BUDGET_SCOPE",
        )

    def marker(self, slot: 'int') -> 'Any':
        return self.root / f"{slot:06d}.record"

    def claim(self, charge: 'Callable[..., Any]', charge_read: 'Callable[[int, int], None]') -> None:
        stamp = {"schema_version": "stage12a_original_budget_scope_v1",
                 "budget_sha256": self.digest, "model_sha256": self.model}
        if not self.root.exists():
            charge(0, 1)
            io.reserve(self.root)
            charge(4096, 1)
            io.write(self.root / "scope.record", b.canonical(stamp))
        io.private_directory(self.root)
        charge_read(1, 4097)
        b.require(io.metadata(io.read(self.root / "scope.record", limit=4096)) == stamp,
                  "S12A_ORIGINAL_BUDGET_SCOPE")
        record = {"schema_version": "stage12a_original_precharge_v1",
                  "budget_sha256": self.digest, "model_sha256": self.model,
                  "monitor_role_sha256": self.role.digest, "slot": self.slot,
                  "reserved": self.reserved}
        charge(4096, 1)
        io.write(self.marker(self.slot), b.canonical(record))
        charge_read(1, 4097)
        b.require(io.metadata(io.read(self.marker(self.slot), limit=4096)) == record,
                  "S12A_ORIGINAL_BUDGET_SCOPE")
        self.claimed = True

    def debit(self, **meters: 'Any') -> None:
        b.require(self.claimed, "S12A_ORIGINAL_PRECHARGE_REQUIRED")
        for key, amount in meters.items():
            total = self.usage[key] + amount
            b.require(total <= self.reserved[key], "S12A_ORIGINAL_BUDGET_EXHAUSTED")
            self.usage[key] = total


def bind_runtime(port: 'runtime.RuntimePort', reference: 'dict[str, Any]', roots: 'Iterable[Path]', paths: 'Iterable[Any]') -> 'Any':
    from .s12a_catalog_admission import granted_record

    def read(key: 'Any', shape: 'dict[str, Any]') -> 'Any':
        return granted_record(port.records, port.authority, reference[key], shape)

    binding = port.ra_binding
    scope = port.population_scope
    release = read("release_sha256", RELEASE_SCHEMA)
    from . import s12_ra_g1_monitor as monitor

    monitor_digest = None
    if scope == b.DEVELOPMENT:
        from .s12_b2_ra_g1_local import validate_source_closure
        from .s12_b2_ra_g1_resources import bounded_source_digest

        b.require(Path(port.settings["source_root"]) == Path(__file__).resolve().parents[4],
                  "S12A_HANDOFF_RELEASE_BINDING")
        validate_source_closure(port.settings["source_files"])
        if port.config.get("schema_version") in PLAN_CONFIGS:
            from .s12b_integrated_plan import loader
            relative = str(loader().relative_to(Path(port.settings["source_root"])))
            b.require(any(item["path"] == relative and item["sha256"] == port.config["runtime_port_sha256"]
                          for item in port.settings["source_files"]), "S12B_PLAN_LOADER")
        port._source_check()
        b.require(release["adoption_sha256"] == ADOPTION, "S12A_HANDOFF_ADOPTION")
        monitor_digest = bounded_source_digest(port, Path(monitor.__file__), port.check_resource_deadline)
    else:
        b.require(port.test_only and scope == b.SYNTHETIC, "S12A_HANDOFF_SCOPE")
    b.require(
        release["scope"] == scope
        and release["source_git_sha"] == binding["source_git_sha"]
        and release["source_inventory_sha256"] == binding["source_inventory_sha256"]
        and release["runtime_inventory_sha256"] == binding["runtime_inventory_sha256"]
        and (monitor_digest is None or release["monitor_source_sha256"] == monitor_digest),
        "S12A_HANDOFF_RELEASE_BINDING",
    )
    granted_record(port.records, port.authority, release["adoption_sha256"], {
        "schema_version": "=stage12a_handoff_design_adoption_v1",
        "scope": "=" + scope, "policy_sha256": "=" + POLICY,
        "decision_sha256": "=" + DECISION, "reviewed_patch_sha256": "=" + PATCH,
        "november_mandate_sha256": "=dfffb63972a5015eb5d4fc71fccf353a9e4c3e9e7f07fb2bc848df69de56b19c",
        "effect": "=PROSPECTIVE_DESIGN_ONLY",
    })
    role = MonitorRole(reference["monitor_role_sha256"], read("monitor_role_sha256", ROLE_SCHEMA))
    b.require(
        role.record["scope"] == scope and role.record["release_sha256"] == reference["release_sha256"]
        and roots == role.roots and paths == role.paths and port.config["catalog_path"] == str(role.path),
        "S12A_MONITOR_ROLE_BINDING",
    )
    from .s12_ra_g1_assurance import private_root_identity

    if port.config.get("schema_version") == CATALOG_CONFIG:
        role.temporary_identity = port.config["temporary_identity"]
        b.require(role.temporary_identity[0] == role.identity[0], "RA_G1_NATIVE_FILESYSTEM_SCOPE")
    if port.config.get("schema_version") in PLAN_CONFIGS:
        role.native_identities = dict(zip(roots, (*port.config["native_identities"],
                                                 port.config["temporary_identity"]), strict=True))
        b.require(all(item[0] == role.identity[0] for item in role.native_identities.values()),
                  "RA_G1_NATIVE_FILESYSTEM_SCOPE")
    capacity_root = private_root_identity(Path(port.settings["output_parent"]))
    b.require(capacity_root[0][1] == role.identity[0], "RA_G1_NATIVE_FILESYSTEM_SCOPE")
    raw = port.records.raw(reference["budget_sha256"])
    plan = io.metadata(raw)
    plan_shape(plan)
    b.require(raw == b.canonical(plan), "S12A_ADMISSION_RECORD")
    port.authority.require("protected_input", reference["budget_sha256"], plan)
    from .s12_b2_ra_g1_graph import runtime_model

    model = runtime_model(port)
    if port.config.get("schema_version") in PLAN_CONFIGS:
        from .s12b_integrated_plan import check_slot
        check_slot(model, port.resource_binding["command_id"], plan, role, port.config)
    if port.config.get("schema_version") == CATALOG_CONFIG:
        b.require(plan["slots"][0]["hashes"] == 4 and plan["slots"][0]["opens"] == 2,
                  "S12B_CATALOG_RESERVATION")
    b.require(len(model["slots"]) == len(plan["slots"]), "S12A_ORIGINAL_BUDGET_SCOPE")
    return Invocation(port, role, reference["budget_sha256"], plan)


def check_precharge(output_parent: 'Path', pending: 'dict[str, Any]', read_record: 'Callable[..., Any]', charge_read: 'Callable[[int, int], None]') -> 'Any':
    """Match the permanent slot claim to its independently bound reservations."""
    digest = pending["budget_sha256"]
    slot = pending["slot_id"]
    raw = read_record(digest)
    plan = io.metadata(raw)
    plan_shape(plan)
    b.require(b.digest(plan) == digest and raw == b.canonical(plan)
              and 1 <= slot <= len(plan["slots"])
              and plan["output_parent"] == str(output_parent)
              and plan["monitor_role_sha256"] == pending["monitor_role_sha256"]
              and all(sum(item[key] for item in plan["slots"]) <= plan["limits"][key]
                      for key in METERS), "S12A_ORIGINAL_BUDGET_SCOPE")
    root = private_path(plan["output_parent"]) / ("ra_g1_original_" + digest)
    charge_read(2, 8194)
    scope = io.metadata(io.read(root / "scope.record", limit=4096))
    b.require(scope == {"schema_version": "stage12a_original_budget_scope_v1",
                        "budget_sha256": digest, "model_sha256": pending["model_sha256"]},
              "S12A_ORIGINAL_BUDGET_SCOPE")
    marker = io.metadata(io.read(root / f"{slot:06d}.record", limit=4096))
    b.require(marker == {
        "schema_version": "stage12a_original_precharge_v1",
        "budget_sha256": digest, "model_sha256": pending["model_sha256"],
        "monitor_role_sha256": pending["monitor_role_sha256"],
        "slot": slot, "reserved": plan["slots"][slot - 1],
    }, "S12A_ORIGINAL_BUDGET_SCOPE")
    return plan
