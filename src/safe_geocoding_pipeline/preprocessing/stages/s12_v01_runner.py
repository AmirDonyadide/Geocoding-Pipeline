"""Exact-workload Stage 12 phase for the completed v0.1 source-file delivery."""

from __future__ import annotations

from typing import Any, Callable, cast
from ...delivery_v01 import response_snapshot
from dataclasses import dataclass, replace
from importlib.metadata import version
import json
from pathlib import Path
import sys
import unicodedata

from ...delivery_v01 import inputs, response_capture as capture, responses
from ...delivery_v01 import run as delivery
from ...delivery_v01.model import ResponseMode, json_text
from . import s12_b2_contract as b
from . import s12_b2_evidence as evidence
from . import s12_b2_runtime as runtime
from . import s12_campaign as campaign
from . import s12_deployment as deployment
from . import s12_operations as ops
from . import s12_storage as storage
from . import s12_transport as transport

PREFLIGHT = "preflight-v01-responses"
RUN = "run-v01-responses"
PHASES = (PREFLIGHT, RUN)
VERSION = "stage12_v01_source_file_runtime_v1"
DESIGN_SHA256 = "6b2a54911239ee952a53ab8ceeee13f39797acefff95c2ff3c2e74958e9b845a"


@dataclass(frozen=True)
class PilotSnapshot:
    job_id: str
    implementation_git_sha: str
    manifest_sha256: str
    row_counts: tuple[int, int]
    scope: str


PILOT = PilotSnapshot(
    "1829317",
    "d01a65ef6598dce27641f0dccb77391228b66019",
    "a795d18219d4fad820159d6d050ac62a1834e25b55aa6453abeb3e95440d9603",
    (48582, 100000),
    inputs.STAGE1_SCOPE,
)


def _scoped_schema(stem: str, **changes: Any) -> dict[str, Any]:
    schema = dict(b.SCHEMAS[evidence.version(stem)])
    return schema | changes | {"schema_version": "=stage12_v01_" + stem + "_v1"}


PERMISSION_SCHEMA = _scoped_schema(
    "privacy_permission",
    permitted_workload_class="=" + evidence.V01_SCOPE,
)
WINDOW_SCHEMA = _scoped_schema("window_plan", workload_sha256="D")
del (
    WINDOW_SCHEMA["calibration_plan_sha256"],
    WINDOW_SCHEMA["planned_segment_plan_sha256"],
)


class Records(evidence.Records):
    """Use v0.1's permission and window records with the same evidence checks."""

    def get(self, digest: str, stem: str | None = None) -> dict[str, Any]:
        if stem == "privacy_permission":
            schema = PERMISSION_SCHEMA
        elif stem == "window_plan":
            schema = WINDOW_SCHEMA
        else:
            record: dict[str, Any] = super().get(digest, stem)
            return record
        raw = self.raw(digest)
        value = storage.metadata(raw)
        b.validate_type(value, schema)
        return value


def _private_path(value: str) -> Path:
    path = runtime.absolute(value)
    inputs.reject_holdout(path)
    b.require(path.resolve() == path, "V01_PATH_NOT_CANONICAL")
    return path


def guard_invocation(configuration: Path, port: Path) -> None:
    responses._require_protected_runtime()
    _private_path(str(configuration))
    _private_path(str(port))


def _inventory() -> dict[str, Any]:
    root = Path(__file__).resolve().parents[2]
    sources = {
        str(path.relative_to(root)): delivery._sha(path)
        for path in sorted(root.rglob("*.py"))
    }
    return {
        "python": sys.version.split()[0],
        "unicode": unicodedata.unidata_version,
        "ftfy": version("ftfy"),
        "pyarrow": version("pyarrow"),
        "source_sha256": sources,
    }


def verify_pilot_receipt(receipt_path: Path, receipt_sha256: str, manifest: str, pilot: PilotSnapshot) -> None:
    raw = storage.read(receipt_path, limit=b.MAX_METADATA)
    b.require(
        b.sha(raw).hex() == receipt_sha256,
        "V01_PILOT_RECEIPT_HASH",
    )
    receipt = json.loads(raw, object_pairs_hook=storage.pairs)
    b.require(
        type(receipt) is dict
        and (json_text(receipt) + "\n").encode() == raw
        and receipt["pilot_outcome"] == "PILOT_VERIFIED"
        and receipt["job_id"] == pilot.job_id
        and receipt["implementation_git_sha"] == pilot.implementation_git_sha
        and receipt["stage1_manifest_sha256"] == inputs.PRODUCTION_MANIFEST
        and receipt["commit_manifest_sha256"] == manifest
        and receipt["verified_originals_links_and_resume"] is True
        and receipt["verified_file_row_counts"] == list(pilot.row_counts)
        and receipt["checkpointed_rows"] == sum(pilot.row_counts)
        and receipt["published_source_files"] == 2
        and receipt["uncheckpointed_source_rows"] == 0
        and receipt["service_calls"] == receipt["unique_request_executions"] == 0,
        "V01_PILOT_RECEIPT_BINDING",
    )


def verify_pilot_sources(snapshot: response_snapshot.Snapshot, pilot: PilotSnapshot) -> None:
    b.require(
        sorted(m["expected_source_rows"] for m in snapshot.manifests)
        == list(pilot.row_counts)
        and len({m["source_file_sha256"] for m in snapshot.manifests}) == 2,
        "V01_INADMISSIBLE_WORKLOAD",
    )


def profile_from_records(records: evidence.Records, profile_sha256: str, deployment_sha256: str) -> capture.Profile:
    values = storage.metadata(records.raw(profile_sha256))
    cores = storage.metadata(records.raw(deployment_sha256))
    b.require(set(cores) == {"index", "effective", "deployment"}, "V01_DEPLOYMENT")
    routing = dict(values["routing"])
    routing["configuration_evidence_sha256"] = bytes.fromhex(
        routing["configuration_evidence_sha256"]
    )
    profile = capture.Profile(
        deployment.content_identity(**cores),
        transport.TransportProfile(**routing),
        values["result_limit"],
        frozenset(values["layers"]),
        frozenset(values["sources"]),
        tuple(
            (country, tuple(codes))
            for country, codes in values["echo_countries"].items()
        ),
        ops.Operations(**values["operations"]),
    )
    b.require(
        b.canonical(profile.binding()) == records.raw(profile_sha256)
        and profile.routing.origin == "https://geocode.safe-frankfurt.de"
        and profile.operations.max_attempts == 1,
        "V01_PROFILE_MISMATCH",
    )
    records.raw(profile.routing.configuration_evidence_sha256.hex())
    return profile


class Emission:
    """Recheck the retained work row and current authority at the socket write."""

    def __init__(self, check: Callable[[], None], emitted: Callable[[], None], clock: runtime.Clock, deadline: int) -> None:
        self.check, self.emitted, self.clock, self.deadline = (
            check,
            emitted,
            clock,
            deadline,
        )
        self.sent = False

    def attempt_deadline_ns(self, started: int, maximum: int) -> int:
        return min(maximum, self.deadline)

    def started(self, mono_ns: int) -> None:
        pass

    def signal(self, *_: Any) -> None:
        pass

    def completed(self, capture: transport.Capture) -> None:
        pass

    def emit(self, write: Callable[[], None], deadline: Callable[[], None]) -> None:
        b.require(
            not self.sent and self.clock.now_ns() < self.deadline, "V01_EMISSION_LIMIT"
        )
        self.check()
        deadline()
        self.sent = True
        write()
        self.emitted()


class Runner:
    def __init__(self, phase: str, config: dict[str, Any], output: Path, scratch: Path, phase_authorization: str) -> None:
        responses._require_protected_runtime()
        self.config, self.phase = config, phase
        self.settings = settings = config["runtime"]
        expected = {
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
            "profile_sha256",
            "deployment_sha256",
            "request_budget",
            "runtime_inventory_sha256",
            "executable_sha",
            "campaign",
        }
        b.require(
            set(config) == {"runtime_port_sha256", "runtime"}
            and set(settings) == expected
            and settings["version"] == VERSION
            and phase in PHASES
            and phase == settings["phase"]
            and settings["population_scope"] == evidence.V01_SCOPE,
            "V01_PHASE_SCOPE",
        )
        self.output = _private_path(settings["output"])
        self.snapshot = _private_path(settings["snapshot_path"])
        self.receipt = _private_path(settings["pilot_receipt_path"])
        b.require(
            output == self.output
            and scratch == _private_path(settings["scratch"])
            and not self.output.is_relative_to(self.snapshot)
            and not self.snapshot.is_relative_to(self.output)
            and not self.receipt.is_relative_to(self.output),
            "V01_OUTPUT_SCOPE",
        )
        storage.private_directory(self.output.parent)
        storage.private_directory(scratch.parent)
        self.clock = runtime.Clock()
        self.records = Records(_private_path(settings["records_root"]))
        self.authority = runtime.Authority(
            self.records, settings["authority_sha256"], config, self.clock
        )
        b.require(
            not self.authority._root()["dynamic_purposes"], "V01_EXACT_GRANTS_ONLY"
        )
        self.require_phase(phase_authorization)
        self.phase_authorization = phase_authorization
        inventory_sha = settings["runtime_inventory_sha256"]
        b.validate_type(settings["executable_sha"], "G")
        b.require(
            self.records.raw(inventory_sha) == b.canonical(_inventory()),
            "V01_RUNTIME_MISMATCH",
        )
        self.authority.require(
            "v01_runtime_inventory",
            inventory_sha,
            {
                "executable_sha": settings["executable_sha"],
                "design_sha256": DESIGN_SHA256,
            },
        )
        self.profile = profile_from_records(
            self.records, settings["profile_sha256"], settings["deployment_sha256"]
        )
        self.authority.require(
            "v01_profile",
            settings["profile_sha256"],
            {
                "deployment_sha256": settings["deployment_sha256"],
                "runtime_inventory_sha256": inventory_sha,
            },
        )
        self.campaign = settings["campaign"]
        self.grant: dict[str, Any] | None = None
        self.gate: evidence.Gate | None = None
        if phase == PREFLIGHT:
            b.require(self.campaign is None, "V01_PREFLIGHT_NO_DISPATCH")
        else:
            self._bind_gate()

    def require_phase(self, phase_authorization: str) -> None:
        self.authority.require(
            "phase_" + self.phase,
            phase_authorization,
            {
                "configuration_sha256": b.digest(self.config),
                "population_scope": evidence.V01_SCOPE,
            },
        )

    def _bind_gate(self) -> None:
        s = self.campaign
        b.require(
            type(s) is dict
            and set(s)
            == {
                "workload_authority_sha256",
                "window_sha256",
                "permission_sha256",
                "scientific_decision_sha256",
                "interpretation_sha256",
                "observation_binding_sha256",
                "preflight_sha256",
                "segment_nonce",
                "current_permission_path",
                "window_state_path",
                "closure_pointer_path",
                "identity_sha256",
            },
            "V01_CAMPAIGN_CONFIG",
        )
        for name in (
            "current_permission_path",
            "window_state_path",
            "closure_pointer_path",
        ):
            path = _private_path(s[name])
            b.require(
                not path.is_relative_to(self.output), "V01_AUTHORITY_PATH_OVERLAP"
            )
        b.validate_type(s["segment_nonce"], "N32")
        window = self.records.get(s["window_sha256"], "window_plan")
        binding = self.records.get(
            s["observation_binding_sha256"], "observation_binding"
        )
        b.require(
            binding["window_plan_sha256"] == s["window_sha256"]
            and binding["response_interpretation_sha256"] == s["interpretation_sha256"],
            "V01_OBSERVATION_BINDING",
        )
        self.gate = evidence.Gate(
            self.records,
            self.authority,
            population_scope=evidence.V01_SCOPE,
            clock=self.clock,
            window_hash=s["window_sha256"],
            permission_hash=s["permission_sha256"],
            scientific_hash=s["scientific_decision_sha256"],
            interpretation_hash=s["interpretation_sha256"],
            revocation=lambda permission, now: runtime.permission_current(
                s["current_permission_path"], permission, now
            ),
            window_state=lambda digest: runtime.read_window_state(
                s["window_state_path"], digest, self.records
            ),
            binding_hash=s["observation_binding_sha256"],
            selection_hash=window["workload_sha256"],
        )
        self.gate.check()

    def _plan(self, root: Path, manifest: str, profile: capture.Profile, budget: int) -> tuple[responses.Planned, dict[str, Any]]:
        b.require(
            root == self.snapshot
            and manifest
            == self.settings["snapshot_manifest_sha256"]
            == PILOT.manifest_sha256
            and type(budget) is int
            and 1 <= budget <= 4
            and budget == self.settings["request_budget"]
            and profile.binding() == self.profile.binding(),
            "V01_SELECTION_BINDING",
        )
        self.require_phase(self.phase_authorization)
        if self.gate is not None:
            self.gate.check()
        binding = {
            "version": "stage12_v01_input_binding_v1",
            "snapshot_path": str(root),
            "snapshot_manifest_sha256": manifest,
            "pilot_receipt_path": str(self.receipt),
            "pilot_receipt_sha256": self.settings["pilot_receipt_sha256"],
        }
        digest = self.settings["input_authority_sha256"]
        b.require(self.records.raw(digest) == b.canonical(binding), "V01_INPUT_BINDING")
        self.authority.require("protected_input", digest, binding)
        verify_pilot_receipt(
            self.receipt, binding["pilot_receipt_sha256"], manifest, PILOT
        )
        planned = responses._plan(root, manifest, profile, budget, PILOT.scope)
        verify_pilot_sources(planned.snapshot, PILOT)
        b.require(
            len(planned.work) == budget
            and len({w.execution_id for w in planned.work.values()}) == budget
            and all(
                w.target is not None and w.target_sha is not None
                for w in planned.work.values()
            ),
            "V01_INADMISSIBLE_WORKLOAD",
        )
        workload = {
            "version": "stage12_v01_workload_v1",
            "scope": evidence.V01_SCOPE,
            "offline_manifest_sha256": manifest,
            "offline_snapshot_sha256": planned.snapshot.binding_sha256,
            "profile_sha256": planned.profile_sha256,
            "work": [
                [key.hex(), w.execution_id.hex(), cast(bytes, w.target_sha).hex()]
                for key, w in planned.work.items()
            ],
        }
        return replace(planned, workload_sha256=b.sha(b.canonical(workload))), workload

    def describe(self, root: Path, manifest: str, profile: capture.Profile, budget: int) -> dict[str, Any]:
        b.require(self.phase == PREFLIGHT, "V01_PHASE_SCOPE")
        planned, workload = self._plan(root, manifest, profile, budget)
        delivery._directory(self.output)
        delivery._publish_once(self.output / "workload.json", workload)
        return {
            "workload_sha256": planned.workload_sha256.hex(),
            "offline_snapshot_sha256": planned.snapshot.binding_sha256,
            "profile_sha256": planned.profile_sha256,
            "eligible_for_dispatch": len(planned.work),
            "attempts_per_request_ceiling": 1,
        }

    def execute(self, root: Path, manifest: str, output: Path, profile: capture.Profile, budget: int) -> dict[str, Any]:
        b.require(
            self.phase == RUN and self.gate is not None and output == self.output,
            "V01_PHASE_SCOPE",
        )
        planned, workload = self._plan(root, manifest, profile, budget)
        s = self.campaign
        assert self.gate is not None
        window = self.gate.check()
        b.require(
            window["workload_sha256"] == planned.workload_sha256.hex(),
            "V01_WINDOW_WORKLOAD",
        )
        self.grant = {
            "workload": workload,
            "workload_sha256": planned.workload_sha256.hex(),
            "design_sha256": DESIGN_SHA256,
            "window_sha256": s["window_sha256"],
            "permission_sha256": s["permission_sha256"],
            "interpretation_sha256": s["interpretation_sha256"],
            "scientific_decision_sha256": s["scientific_decision_sha256"],
            "deployment_sha256": self.settings["deployment_sha256"],
            "executable_sha": self.settings["executable_sha"],
            "runtime_inventory_sha256": self.settings["runtime_inventory_sha256"],
            "output": str(output),
            "attempt_limit": 1,
            "dispatch_limit": budget,
        }
        self._require_workload()
        return responses._execute(
            planned, output, ResponseMode.FRESH_SERVICE_CALL, runner=self
        )

    def _require_workload(self) -> None:
        self.require_phase(self.phase_authorization)
        digest = self.campaign["workload_authority_sha256"]
        b.require(
            self.grant is not None
            and self.records.raw(digest) == b.canonical(self.grant),
            "V01_WORKLOAD_AUTHORITY",
        )
        assert self.grant is not None
        self.authority.require("v01_exact_workload", digest, self.grant)

    def _identity(self) -> bytes:
        assert self.gate is not None
        plan = self.gate.check()
        digest = self.campaign["identity_sha256"]
        record = {
            "version": "stage12_v01_deployment_attestation_v1",
            "deployment_sha256": self.settings["deployment_sha256"],
            "profile_sha256": self.settings["profile_sha256"],
            "window_sha256": self.campaign["window_sha256"],
            "preflight_sha256": self.campaign["preflight_sha256"],
            "attested_until": plan["dispatch_until"],
        }
        b.require(
            self.clock.utc() < record["attested_until"]
            and self.records.raw(digest) == b.canonical(record),
            "V01_IDENTITY_UNVERIFIABLE",
        )
        self.authority.require("v01_deployment_attestation", digest, record)
        return bytes.fromhex(digest)

    def _attempt_identity(self) -> bytes:
        try:
            return self._identity()
        except Exception:
            delivery._publish_once(
                self.output / "campaign/identity-quarantine.json",
                {"reason": "DEPLOYMENT_IDENTITY_UNVERIFIABLE"},
            )
            raise

    def _dispatch(self, work: capture.Work, target: bytes) -> transport.Capture:
        assert self.gate is not None and work.target_sha is not None
        digest = self.campaign["workload_authority_sha256"]
        row = [
            work.execution["query_semantic_id"].hex(),
            work.execution_id.hex(),
            work.target_sha.hex(),
        ]

        def check() -> None:
            self._require_workload()
            assert self.gate is not None and self.grant is not None
            self.gate.before_dispatch()
            b.require(
                row in self.grant["workload"]["work"]
                and target == work.target
                and b.sha(b"GET\0" + target) == work.target_sha,
                "V01_UNAUTHORIZED_ATTEMPT",
            )
            self.authority.require("v01_attempt", digest, {"work": row, "ordinal": 1})
            self._attempt_identity()

        check()
        secret = runtime.runtime_secret()
        check()
        remaining = b.stamp(self.gate.check()["dispatch_until"]) - b.stamp(
            self.clock.utc()
        )
        deadline = self.clock.now_ns() + int(remaining.total_seconds() * 1_000_000_000)
        hooks = Emission(check, self.gate.emitted, self.clock, deadline)
        return transport.send(
            target, self.profile.routing, secret, self.profile.operations, hooks=hooks
        )

    def capture(self, root: Path, planned: responses.Planned) -> tuple[dict[bytes, capture.Outcome], str | None]:
        """One exclusive reservation. Subsequent invocations only reconcile it."""
        self._require_workload()
        assert self.grant is not None and self.gate is not None
        b.require(
            root == self.output
            and planned.workload_sha256.hex() == self.grant["workload_sha256"],
            "V01_CAPTURE_BINDING",
        )
        s = self.campaign
        provenance = {
            key: planned.profile_binding[key]
            for key in campaign.V01_START_KEYS
            if key in planned.profile_binding
        }
        provenance.update(
            {
                storage.V01_SNAPSHOT_KEY: planned.snapshot.binding_sha256,
                "executable_sha": self.settings["executable_sha"],
                "runtime_inventory_sha256": self.settings["runtime_inventory_sha256"],
                "workload_sha256": planned.workload_sha256.hex(),
                "authorization_sha256": s["workload_authority_sha256"],
            }
        )
        session, attempts = root / "campaign", root / "attempts"
        if not session.exists():
            self.gate.admit(s["preflight_sha256"], s["segment_nonce"])
            assert self.gate is not None and self.grant is not None
            self.gate.before_dispatch()
            self._identity()
            # Missing per-attempt authority for any selected row blocks the entire initial dispatch.
            for row in self.grant["workload"]["work"]:
                self.authority.require(
                    "v01_attempt",
                    provenance["authorization_sha256"],
                    {"work": row, "ordinal": 1},
                )
            start = campaign.create(session, provenance, version=campaign.V01_VERSION)
            storage.reserve(attempts)
            capture.run_attempts(
                attempts,
                planned.work,
                self.profile,
                start,
                dispatch=self._dispatch,
                verify_identity=self._attempt_identity,
                clock_ms=lambda: self.clock.now_ns() // 1_000_000,
                wait_ms=lambda ms: self.clock.wait_until(
                    self.clock.now_ns() + ms * 1_000_000
                ),
                now_utc=lambda: b.stamp(self.clock.utc()),
            )
        else:
            start = storage.metadata(storage.read(session / "start.json"))
            b.require(
                start
                == provenance
                | {
                    "campaign_id": start["campaign_id"],
                    "campaign_version": campaign.V01_VERSION,
                },
                "V01_CAMPAIGN_BINDING",
            )
            campaign.reopen(session, start)
            if not attempts.exists():
                storage.reserve(attempts)
        # Nothing past the reservation branch can send. Record a conservative
        # bound on the last possible response before seeking reviewed closure.
        inventory = capture._inventory(attempts, planned.work, 1)
        stop = session / "dispatch-stopped.json"
        expected = {
            "attempt_inventory_sha256": b.digest(inventory),
            "campaign_start_sha256": b.digest(start),
        }
        if not stop.exists():
            delivery._publish_once(stop, expected | {"stopped_utc": self.clock.utc()})
        stopped = storage.metadata(storage.read(stop))
        b.validate_type(stopped["stopped_utc"], "Z")
        b.require(
            stopped == expected | {"stopped_utc": stopped["stopped_utc"]},
            "V01_ATTEMPT_INVENTORY_CHANGED",
        )
        b.require(
            not (session / "identity-quarantine.json").exists(),
            "V01_IDENTITY_QUARANTINE",
        )
        closure = self._closure(stopped)
        if closure is None:
            return {}, None
        outcomes = {
            key: capture._review_attempts(attempts, work, self.profile, start, True)
            for key, work in planned.work.items()
        }
        b.require(
            all(
                result.reason != "DEPLOYMENT_IDENTITY_FAILURE"
                for result in outcomes.values()
            ),
            "V01_IDENTITY_QUARANTINE",
        )
        return outcomes, closure

    def _closure(self, stopped: dict[str, Any]) -> str | None:
        assert self.gate is not None
        s = self.campaign
        pointer = _private_path(s["closure_pointer_path"])
        if not pointer.exists():
            return None
        link = runtime.object_at(pointer)
        b.require(set(link) == {"closure_sha256"}, "V01_CLOSURE_POINTER")
        digest: str = link["closure_sha256"]
        record = self.records.get(digest, "segment_closure")
        post = self.records.get(record["postflight_sha256"], "window_observation")
        b.require(
            stopped["stopped_utc"]
            <= post["observed_from"]
            <= post["acquired_utc"]
            <= record["reviewed_utc"]
            <= self.clock.utc(),
            "V01_POSTFLIGHT_TIMING",
        )
        self.authority.require("v01_postflight_closure", digest, stopped)
        for purpose in ("controller_reconciliation", "resource_report"):
            evidence_hash = record[purpose + "_sha256"]
            self.records.raw(evidence_hash)
            self.authority.require("v01_" + purpose, evidence_hash, stopped)
        self.gate.preflight_hash, self.gate.segment_nonce = (
            s["preflight_sha256"],
            s["segment_nonce"],
        )
        self.gate.segment_closure(
            digest,
            start_hash=stopped["campaign_start_sha256"],
            attempt_inventory=stopped["attempt_inventory_sha256"],
            controller_reconciliation=record["controller_reconciliation_sha256"],
            resource_report=record["resource_report_sha256"],
            last_response_utc=stopped["stopped_utc"],
        )
        return digest


def execute(phase: str, config: dict[str, Any], output: Path, scratch: Path, phase_authorization: str) -> dict[str, Any]:
    runner = Runner(phase, config, output, scratch, phase_authorization)
    args = (runner.snapshot, runner.settings["snapshot_manifest_sha256"])
    budget = runner.settings["request_budget"]
    if phase == PREFLIGHT:
        return responses.describe_workload(*args, runner.profile, budget, runner)
    return responses.execute_fresh(*args, output, runner.profile, budget, runner)
