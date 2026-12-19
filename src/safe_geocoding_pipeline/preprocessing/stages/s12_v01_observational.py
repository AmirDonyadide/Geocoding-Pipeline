"""Read-only planning for the approved v0.1 observational pilot."""

from __future__ import annotations

from pathlib import Path
from dataclasses import asdict, dataclass

from ...delivery_v01 import response_capture, response_snapshot, responses, run
from . import s11_semantic_contract as semantic
from . import s12_b2_contract as b
from . import s12_b2_evidence as evidence
from . import s12_b2_runtime as runtime
from . import s12_operations as ops
from . import s12_retrieval_contract as contract
from . import s12_storage as storage
from . import s12_transport as transport
from . import s12_v01_runner as immutable
from typing import Any, NoReturn

PREFLIGHT = "preflight-v01-observational-responses"
RUN = "run-v01-observational-responses"
SCOPE = "V01_SOURCE_FILE_OBSERVATIONAL_PILOT"
VERSION = "stage12_v01_observational_preflight_v1"
PROFILE = "stage12_v01_observational_profile_v1"
WORKLOAD = "stage12_v01_observational_workload_v1"
DESIGN_SHA256 = "fbdd38f24c431f027ea52be054845b67d0daba33f84fcc0774b52c87a4967ae9"
LABELS = {
    "provenance_model": "MAINTAINED_SERVICE_OBSERVATIONS",
    "data_generation_status": "UNVERIFIED",
    "continuous_service_state": "NOT_VERIFIED",
}
SIZE = 3
OPERATIONS = ops.Operations(max_attempts=1)


@dataclass(frozen=True)
class Profile:
    routing: transport.TransportProfile
    layers: frozenset[str]
    sources: frozenset[str]
    echo_countries: tuple[tuple[str, tuple[str, ...]], ...]
    service_view: str
    interpretation: str
    result_limit: int = SIZE
    operations: ops.Operations = OPERATIONS

    def binding(self) -> dict[str, Any]:
        routing = asdict(self.routing)
        routing["configuration_evidence_sha256"] = (
            self.routing.configuration_evidence_sha256.hex()
        )
        contracts = response_capture._contracts()
        return {
            "schema_version": PROFILE,
            "population_scope": SCOPE,
            **LABELS,
            "service_view_record_sha256": self.service_view,
            "response_interpretation_sha256": self.interpretation,
            "routing": routing,
            "result_limit": self.result_limit,
            "retrieval_policy_id": contract.policy(self.result_limit)[
                "retrieval_policy_id"
            ].hex(),
            "layers": sorted(self.layers),
            "sources": sorted(self.sources),
            "echo_countries": dict(self.echo_countries),
            "operations": asdict(self.operations),
            "operations_policy_sha256": self.operations.fingerprint().hex(),
            **contracts,
            "response_extraction_contract_sha256": b.digest(b.assets()[b.EXTRACTION]),
            "candidate_schema_sha256": b.digest(b.descriptor("request_candidate")),
        }

    def route_evidence(self) -> dict[str, Any]:
        routing = self.binding()["routing"]
        del routing["configuration_evidence_sha256"]
        return {
            "schema_version": "stage12_v01_observational_route_v1",
            "service_view_record_sha256": self.service_view,
            **routing,
        }

    def vocabulary_evidence(self) -> dict[str, Any]:
        binding = self.binding()
        return {
            "schema_version": "stage12_v01_observational_vocabulary_v1",
            **{
                name: binding[name]
                for name in (
                    "service_view_record_sha256",
                    "result_limit",
                    "layers",
                    "sources",
                    "echo_countries",
                    "response_validation_contract_sha256",
                )
            },
        }


def load_profile(records: evidence.Records, digest: str, authority: runtime.Authority) -> Profile:
    raw = records.raw(digest)
    values = storage.metadata(raw)
    routing = dict(values["routing"])
    route_digest = routing["configuration_evidence_sha256"]
    b.validate_type(route_digest, "D")
    routing["configuration_evidence_sha256"] = bytes.fromhex(route_digest)
    for key in ("layers", "sources"):
        b.validate_type(values[key], "T[]")
        b.require(values[key], "V01_OBS_RESPONSE_VOCABULARY")
    b.require(type(values["echo_countries"]) is dict, "V01_OBS_ECHO_POLICY")
    for country, codes in values["echo_countries"].items():
        b.require(
            len(country) == 2
            and country.isascii()
            and country.isalpha()
            and country.isupper(),
            "V01_OBS_ECHO_POLICY",
        )
        b.validate_type(codes, "T[]")
        b.require(
            codes
            and all(
                len(code) == 3 and code.isascii() and code.isalpha() and code.isupper()
                for code in codes
            ),
            "V01_OBS_ECHO_POLICY",
        )
    profile = Profile(
        transport.TransportProfile(**routing),
        frozenset(values["layers"]),
        frozenset(values["sources"]),
        tuple(
            (country, tuple(codes))
            for country, codes in values["echo_countries"].items()
        ),
        values["service_view_record_sha256"],
        values["response_interpretation_sha256"],
    )
    profile.routing.validate()
    b.require(
        profile.routing.origin == "https://geocode.safe-frankfurt.de"
        and b.canonical(profile.binding()) == raw,
        "V01_OBS_PROFILE_MISMATCH",
    )
    view = storage.metadata(records.raw(profile.service_view))
    b.validate_type(
        view,
        {
            "schema_version": "=stage12_v01_observational_service_view_v1",
            "service_view": "T",
            "correspondence_sha256": "D",
            "authority_review_sha256": "D",
        },
    )
    evidence.attribution(
        records,
        view["correspondence_sha256"],
        view["authority_review_sha256"],
        authority,
    )
    interpretation = records.get(profile.interpretation, "response_interpretation")
    vocabulary = interpretation["vocabulary_echo_evidence_sha256"]
    binding = profile.binding()
    b.require(
        interpretation["service_view_record_sha256"] == profile.service_view
        and interpretation["approved_origin_record_sha256"] == route_digest
        and interpretation["materialization_sha256"]
        == binding["materialization_contract_sha256"]
        and interpretation["validation_sha256"]
        == binding["response_validation_contract_sha256"]
        and records.raw(route_digest) == b.canonical(profile.route_evidence())
        and records.raw(vocabulary) == b.canonical(profile.vocabulary_evidence()),
        "V01_OBS_RESPONSE_INTERPRETATION",
    )
    for key, value in interpretation.items():
        if key != "schema_version":
            records.raw(value)
    authority.require("response_interpretation", profile.interpretation, interpretation)
    return profile


@dataclass(frozen=True)
class Target:
    request: bytes
    digest: bytes
    echo: dict[str, Any]


@dataclass(frozen=True)
class Plan:
    snapshot: response_snapshot.Snapshot
    profile: Profile
    workload: dict[str, Any]
    targets: dict[bytes, Target]

    @property
    def digest(self) -> str:
        return b.digest(self.workload)


class Planner:
    def __init__(self, config: dict[str, Any], output: Path, scratch: Path, phase_authorization: str) -> None:
        responses._require_protected_runtime()
        self.config = config
        self.settings = settings = config["runtime"]
        b.require(
            set(config) == {"runtime_port_sha256", "runtime"}
            and set(settings)
            == {
                "version",
                "phase",
                "population_scope",
                "authority_sha256",
                "records_root",
                "output",
                "scratch",
                "snapshot_path",
                "snapshot_manifest_sha256",
                "pilot_receipt_path",
                "pilot_receipt_sha256",
                "input_authority_sha256",
                "local_permission_sha256",
                "local_permission_current_path",
                "profile_sha256",
                "request_budget",
                "runtime_inventory_sha256",
                "executable_sha",
                "adoption_sha256",
            }
            and settings["version"] == VERSION
            and settings["phase"] == PREFLIGHT
            and settings["population_scope"] == SCOPE,
            "V01_OBS_PHASE_SCOPE",
        )
        self.output = immutable._private_path(settings["output"])
        self.snapshot = immutable._private_path(settings["snapshot_path"])
        self.receipt = immutable._private_path(settings["pilot_receipt_path"])
        self.current_path = immutable._private_path(
            settings["local_permission_current_path"]
        )
        records_path = immutable._private_path(settings["records_root"])
        b.require(
            output == self.output
            and scratch == immutable._private_path(settings["scratch"])
            and not self.output.is_relative_to(self.snapshot)
            and not self.snapshot.is_relative_to(self.output)
            and all(
                not path.is_relative_to(output)
                for path in (self.receipt, self.current_path, records_path)
            )
            and not output.is_relative_to(records_path)
            and all(
                not path.is_relative_to(self.snapshot)
                for path in (self.current_path, records_path)
            )
            and settings["snapshot_manifest_sha256"] == immutable.PILOT.manifest_sha256
            and type(settings["request_budget"]) is int
            and 1 <= settings["request_budget"] <= 4,
            "V01_OBS_PATH_OR_POPULATION",
        )
        storage.private_directory(output.parent)
        storage.private_directory(scratch.parent)
        self.clock = runtime.Clock()
        self.records = evidence.Records(records_path)
        self.authority = runtime.Authority(
            self.records, settings["authority_sha256"], config, self.clock
        )
        b.require(
            not self.authority._root()["dynamic_purposes"], "V01_OBS_EXACT_GRANTS_ONLY"
        )
        self.phase_authorization = phase_authorization
        self.require_phase()
        adoption = storage.metadata(self.records.raw(settings["adoption_sha256"]))
        b.validate_type(
            adoption,
            {
                "schema_version": "=stage12_v01_observational_adoption_v1",
                "population_scope": "=" + SCOPE,
                "amendment_sha256": "=" + DESIGN_SHA256,
                "offline_manifest_sha256": "=" + immutable.PILOT.manifest_sha256,
                "owner_delegation_sha256": "D",
                "decision": "=ADOPT_LOCAL_ONLY",
                "decided_utc": "Z",
            },
        )
        b.require(
            adoption["decided_utc"] <= self.clock.utc(), "V01_OBS_ADOPTION_TIMING"
        )
        self.records.raw(adoption["owner_delegation_sha256"])
        self.authority.require(
            "v01_observational_adoption", settings["adoption_sha256"], adoption
        )
        inventory = settings["runtime_inventory_sha256"]
        b.validate_type(settings["executable_sha"], "G")
        b.require(
            self.records.raw(inventory) == b.canonical(immutable._inventory()),
            "V01_OBS_RUNTIME_MISMATCH",
        )
        self.authority.require(
            "v01_runtime_inventory",
            inventory,
            {
                "executable_sha": settings["executable_sha"],
                "design_sha256": DESIGN_SHA256,
            },
        )
        profile = self.profile = load_profile(
            self.records, settings["profile_sha256"], self.authority
        )
        self.authority.require(
            "v01_observational_profile",
            settings["profile_sha256"],
            {
                "population_scope": SCOPE,
                "design_sha256": DESIGN_SHA256,
                "service_view_record_sha256": profile.service_view,
                "response_interpretation_sha256": profile.interpretation,
                "runtime_inventory_sha256": inventory,
            },
        )

    def require_phase(self) -> None:
        self.authority.require(
            "phase_" + PREFLIGHT,
            self.phase_authorization,
            {
                "configuration_sha256": b.digest(self.config),
                "population_scope": SCOPE,
            },
        )

    def require_local_input(self) -> None:
        self.require_phase()
        s = self.settings
        grant = s["input_authority_sha256"]
        permission_sha = s["local_permission_sha256"]
        permission = storage.metadata(self.records.raw(permission_sha))
        b.validate_type(
            permission,
            {
                "schema_version": "=stage12_v01_observational_local_permission_v1",
                "scope": "=" + SCOPE,
                "input_binding_sha256": "=" + grant,
                "decision": "=PERMITTED_LOCAL_ONLY",
                "custodian_decision_sha256": "D",
                "source_licence_review_sha256": "D",
                "institutional_review_sha256": "D",
                "valid_from": "Z",
                "valid_until": "Z",
            },
        )
        now = self.clock.utc()
        b.require(
            permission["valid_from"] <= now < permission["valid_until"],
            "V01_OBS_LOCAL_PERMISSION_EXPIRED",
        )
        for key in (
            "custodian_decision_sha256",
            "source_licence_review_sha256",
            "institutional_review_sha256",
        ):
            self.records.raw(permission[key])
            self.authority.require(key, permission[key], permission)
        self.authority.require(
            "v01_observational_local_permission", permission_sha, permission
        )
        current = runtime.permission_current(self.current_path, permission_sha, now)
        self.records.raw(current)
        self.authority.require(
            "v01_observational_local_current",
            current,
            {
                "local_permission_sha256": permission_sha,
                "population_scope": SCOPE,
            },
        )
        binding = {
            "version": "stage12_v01_observational_input_v1",
            "population_scope": SCOPE,
            "snapshot_path": str(self.snapshot),
            "snapshot_manifest_sha256": s["snapshot_manifest_sha256"],
            "pilot_receipt_path": str(self.receipt),
            "pilot_receipt_sha256": s["pilot_receipt_sha256"],
            "output": str(self.output),
        }
        b.require(
            self.records.raw(grant) == b.canonical(binding), "V01_OBS_INPUT_BINDING"
        )
        self.authority.require(
            "protected_input",
            grant,
            binding | {"local_permission_sha256": permission_sha},
        )

    def plan(self) -> Plan:
        s = self.settings
        self.require_local_input()
        manifest = s["snapshot_manifest_sha256"]
        immutable.verify_pilot_receipt(
            self.receipt, s["pilot_receipt_sha256"], manifest, immutable.PILOT
        )
        self.require_local_input()
        snapshot = response_snapshot.open_snapshot(
            self.snapshot, manifest, immutable.PILOT.scope
        )
        immutable.verify_pilot_sources(snapshot, immutable.PILOT)
        budget = s["request_budget"]
        b.require(len(snapshot.requests) >= budget, "V01_OBS_ELIGIBILITY")
        targets = {}
        policy = contract.policy(SIZE)
        for key in sorted(snapshot.requests)[:budget]:
            core = semantic.decode_core(snapshot.requests[key])
            b.require(
                core["search_mode"] == "FULL_TEXT" and core["boundary_country"],
                "V01_OBS_ELIGIBILITY",
            )
            target, digest = contract.materialize(
                core, key, policy, target_limit=self.profile.routing.target_limit
            )
            echo = response_capture.expected_full_text_echo(
                core, SIZE, dict(self.profile.echo_countries)
            )
            targets[key] = Target(target, digest, echo)
        workload = {
            "schema_version": WORKLOAD,
            "population_scope": SCOPE,
            **LABELS,
            "offline_manifest_sha256": manifest,
            "offline_snapshot_sha256": snapshot.binding_sha256,
            "profile_sha256": s["profile_sha256"],
            "runner_git_sha": s["executable_sha"],
            "runtime_inventory_sha256": s["runtime_inventory_sha256"],
            "work": [[key.hex(), item.digest.hex()] for key, item in targets.items()],
        }
        return Plan(snapshot, self.profile, workload, targets)

    def execute(self) -> dict[str, Any]:
        plan = self.plan()
        self.require_local_input()
        run._directory(self.output)
        run._publish_once(self.output / "workload.json", plan.workload)
        return {
            **LABELS,
            "population_scope": SCOPE,
            "workload_sha256": plan.digest,
            "offline_snapshot_sha256": plan.snapshot.binding_sha256,
            "profile_sha256": self.settings["profile_sha256"],
            "selected_semantic_requests": len(plan.targets),
            "service_calls": 0,
        }


def run_phase(_args: object) -> NoReturn:
    """The installed dispatch entry has no activation or fixture option."""
    raise contract.Stage12Error("V01_OBSERVATIONAL_DISPATCH_CLOSED")
