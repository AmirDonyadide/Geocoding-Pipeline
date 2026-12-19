"""Exercise the v0.1 observation gates and lifecycle on synthetic snapshots only."""

from __future__ import annotations

from typing import Any, Callable, cast
from pathlib import Path
from . import s12_b2_evidence as evidence, s12_transport as transport
from datetime import timedelta

from ...delivery_v01 import inputs, response_capture as capture, responses, run
from ...delivery_v01.model import Status
from . import s12_b2_contract as b
from . import s12_operations as ops
from . import s12_retrieval_contract as contract
from . import s12_storage as storage
from . import s12_v01_observational as observation
from . import s12_v01_runner as immutable

ORIGIN = "SYNTHETIC_V01_OBSERVATIONAL_FIXTURE"
VERSION = "stage12_v01_observational_fixture_campaign_v1"


class FixtureRun:
    """The only dispatch seam takes a fixture recorder and has no credential path."""

    def __init__(self, planner: observation.Planner, root: Path, gate: evidence.Gate, context: dict[str, Any], authorize: Callable[..., None], record_transport: Callable[[bytes], transport.Capture]) -> None:
        self.planner, self.root, self.gate = planner, root, gate
        self.context, self.authorize, self.record_transport = (
            context,
            authorize,
            record_transport,
        )

    def execute(self, closure_sha256: str | None = None) -> dict[str, Any]:
        b.require(
            immutable.PILOT.scope == inputs.SYNTHETIC_SCOPE
            and self.gate.scope == b.SYNTHETIC,
            "V01_OBS_FIXTURE_SCOPE",
        )
        path = immutable._private_path(str(self.root))
        for private in (
            self.planner.output,
            self.planner.snapshot,
            self.planner.records.root,
        ):
            b.require(
                not path.is_relative_to(private) and not private.is_relative_to(path),
                "V01_OBS_FIXTURE_OUTPUT",
            )
        self.gate.check()
        plan = self.planner.plan()
        self.planner.require_local_input()
        stored = storage.read(
            self.planner.output / "workload.json", limit=b.MAX_METADATA
        )
        b.require(stored == b.canonical(plan.workload), "V01_OBS_FIXTURE_PLAN_CHANGED")
        b.require(
            all(m["scope"] == inputs.SYNTHETIC_SCOPE for m in plan.snapshot.manifests),
            "V01_OBS_FIXTURE_SCOPE",
        )
        context = self.context
        b.validate_type(
            context,
            {
                "campaign_id": "N32",
                "segment_nonce": "N32",
                "window_sha256": "D",
                "preflight_sha256": "D",
                "observation_binding_sha256": "D",
                "workload_authority_sha256": "D",
            },
        )
        b.require(
            context["window_sha256"] == self.gate.window_hash
            and context["observation_binding_sha256"] == self.gate.binding_hash,
            "V01_OBS_FIXTURE_WINDOW",
        )
        binding = self.gate.records.get(
            context["observation_binding_sha256"], "observation_binding"
        )
        preflight = self.gate.records.get(
            context["preflight_sha256"], "window_observation"
        )
        b.require(
            binding["window_plan_sha256"] == context["window_sha256"]
            and binding["response_interpretation_sha256"] == plan.profile.interpretation
            and binding["initial_evidence_inventory_sha256"]
            == preflight["inventory_sha256"]
            and preflight["window_plan_sha256"] == context["window_sha256"]
            and preflight["segment_nonce"] == context["segment_nonce"]
            and preflight["phase"] == "PREFLIGHT",
            "V01_OBS_FIXTURE_BINDING",
        )
        binding_id = b.binding_id(binding)
        campaign = bytes.fromhex(context["campaign_id"])
        materialization = bytes.fromhex(
            plan.profile.binding()["materialization_contract_sha256"]
        )
        work = {}
        for key, target in plan.targets.items():
            execution = b.execution_id(
                key,
                contract.policy(observation.SIZE)["retrieval_policy_id"],
                materialization,
                binding_id,
                campaign,
            )
            work[key] = capture.Work(
                {"query_semantic_id": key},
                execution,
                target.request,
                target.digest,
                target.echo,
            )
        start = {
            "schema_version": VERSION,
            "population_scope": observation.SCOPE,
            "response_origin": ORIGIN,
            **observation.LABELS,
            **context,
            "observation_binding_id": binding_id.hex(),
            "workload_sha256": plan.digest,
            "profile_sha256": plan.workload["profile_sha256"],
            "campaign_root": str(path),
            "attempt_ceiling": 1,
            "work": [
                [key.hex(), item.execution_id.hex(), cast(bytes, item.target_sha).hex()]
                for key, item in work.items()
            ],
        }
        grant = context["workload_authority_sha256"]
        # The authority's subject excludes its own digest and precedes the sealed start.
        self.authorize(
            "fixture_observational_workload",
            grant,
            {
                key: value
                for key, value in start.items()
                if key != "workload_authority_sha256"
            },
        )
        self.planner.require_local_input()
        with run._registry(path, start, status_only=False):
            return self._run(path, plan, work, start, closure_sha256)

    def _require_attempt(self, start: dict[str, Any], row: list[str]) -> None:
        self.planner.require_local_input()
        self.gate.before_dispatch()
        window = self.gate.check()
        b.require(
            b.stamp(self.gate.clock.utc())
            + timedelta(milliseconds=observation.OPERATIONS.attempt_timeout_ms)
            <= b.stamp(window["dispatch_until"]),
            "V01_OBS_FIXTURE_ATTEMPT_WINDOW",
        )
        self.authorize(
            "fixture_observational_attempt",
            start["workload_authority_sha256"],
            {
                "campaign_id": start["campaign_id"],
                "workload_sha256": start["workload_sha256"],
                "work": row,
                "ordinal": 1,
            },
        )

    def _run(self, root: Path, plan: observation.Plan, work: dict[bytes, capture.Work], start: dict[str, Any], closure_sha256: str | None) -> dict[str, Any]:
        session, attempts = root / "campaign", root / "attempts"
        self.planner.require_local_input()
        if not session.exists():
            b.require(closure_sha256 is None, "V01_OBS_FIXTURE_PREMATURE_CLOSURE")
            self.gate.admit(start["preflight_sha256"], start["segment_nonce"])
            for row in start["work"]:
                self._require_attempt(start, row)
            storage.reserve(session)
            storage.write(session / "start.json", b.canonical(start))
            storage.reserve(attempts)
            admission = ops.Admission(plan.profile.operations)
            for row, item in zip(start["work"], work.values(), strict=True):
                self.gate.clock.wait_until(admission.next_admission_ms * 1_000_000)
                self._require_attempt(start, row)
                if not self._attempt(attempts, plan, start, row, item, admission):
                    break
        else:
            b.require(
                storage.read(session / "start.json") == b.canonical(start),
                "V01_OBS_FIXTURE_START_CHANGED",
            )
            if not attempts.exists():
                storage.reserve(attempts)
        self.planner.require_local_input()
        self.gate.check()
        inventory = capture._inventory(attempts, work, 1)
        stop = session / "stop.json"
        stopped = {
            "attempt_inventory_sha256": b.digest(inventory),
            "campaign_start_sha256": b.digest(start),
        }
        if not stop.exists():
            run._publish_once(stop, stopped | {"stopped_utc": self.gate.clock.utc()})
        observed_stop = storage.metadata(storage.read(stop))
        b.validate_type(observed_stop["stopped_utc"], "Z")
        b.require(
            observed_stop == stopped | {"stopped_utc": observed_stop["stopped_utc"]},
            "V01_OBS_FIXTURE_INVENTORY_CHANGED",
        )
        outcomes = {
            key: self._outcome(attempts, item, start, plan, observed_stop)
            for key, item in work.items()
        }
        statuses = {
            "NOT_YET_PROCESSED": sum(
                result.status == Status.NOT_YET_PROCESSED
                for result in outcomes.values()
            ),
            "UNKNOWN_DELIVERY": sum(
                result.status == Status.UNKNOWN_DELIVERY for result in outcomes.values()
            ),
            "PROCESSING_FAILURE": sum(
                result.status == Status.PROCESSING_FAILURE
                for result in outcomes.values()
            ),
        }
        summary = {
            "response_origin": ORIGIN,
            **observation.LABELS,
            "workload_sha256": plan.digest,
            "request_statuses": statuses,
            "response_publication": "AWAITING_REVIEWED_CLOSURE",
        }
        if any(statuses.values()):
            run._publish_once(
                session / "quarantine.json",
                {
                    **observation.LABELS,
                    "workload_sha256": plan.digest,
                    "request_statuses": [
                        [key.hex(), str(result.status), result.attempts]
                        for key, result in outcomes.items()
                    ],
                },
            )
            return summary | {"response_publication": "QUARANTINED"}
        b.require(
            not (session / "quarantine.json").exists(), "V01_OBS_FIXTURE_QUARANTINED"
        )
        if closure_sha256 is None:
            return summary
        self.authorize("fixture_observational_closure", closure_sha256, observed_stop)
        try:
            self._closure(closure_sha256, observed_stop, start)
        except (contract.Stage12Error, OSError):
            self.planner.require_local_input()
            self.gate.check()
            run._publish_once(
                session / "quarantine.json",
                {
                    **observation.LABELS,
                    "workload_sha256": plan.digest,
                    "reason": "FIXTURE_CLOSURE_REJECTED",
                },
            )
            raise
        self.planner.require_local_input()
        self.gate.check()
        return responses._publish(
            root,
            plan.snapshot,
            work,
            start,
            outcomes,
            evidence_root=root,
            interval_closure_sha256=closure_sha256,
            projection_labels=observation.LABELS,
            candidate_schema=b.schema("request_candidate"),
        )

    @staticmethod
    def _begin(start: dict[str, Any], item: capture.Work) -> dict[str, Any]:
        assert item.target_sha is not None
        return {
            "schema_version": "stage12_v01_observational_fixture_attempt_v1",
            "attempt_id": b.attempt_id(
                item.execution_id, bytes.fromhex(start["campaign_id"]), 1
            ).hex(),
            "request_execution_id": item.execution_id.hex(),
            "ordinal": 1,
            "target_sha256": item.target_sha.hex(),
            "campaign_start_sha256": b.digest(start),
            "segment_nonce": start["segment_nonce"],
            "preflight_sha256": start["preflight_sha256"],
            "outcome": "UNKNOWN_DELIVERY",
        }

    def _attempt(self, attempts: Path, plan: observation.Plan, start: dict[str, Any], row: list[str], item: capture.Work, admission: ops.Admission) -> bool:
        assert item.target is not None and item.target_sha is not None
        unit = attempts / (item.execution_id.hex() + "_01")
        storage.reserve(unit)
        storage.write(
            unit / "begin.json",
            b.canonical(
                self._begin(start, item) | {"started_utc": self.gate.clock.utc()}
            ),
        )
        self._require_attempt(start, row)
        b.require(
            b.sha(b"GET\0" + item.target) == item.target_sha, "V01_OBS_FIXTURE_TARGET"
        )
        admission.admit(self.gate.clock.now_ns() // 1_000_000)
        try:
            response = capture._checked_capture(
                self.record_transport(item.target), plan.profile
            )
        except capture.IndeterminateDelivery:
            admission.finish(
                self.gate.clock.now_ns() // 1_000_000, "TECHNICAL_FAILURE_FINAL", 0
            )
            return False
        self.gate.emitted()
        self.planner.require_local_input()
        self.gate.check()
        if response.payload is None:
            admission.finish(
                self.gate.clock.now_ns() // 1_000_000,
                response.outcome,
                response.elapsed_ms,
            )
            run._publish_once(
                unit / "failure.json", {"reason": "FIXTURE_TRANSPORT_FAILURE"}
            )
            return False
        metadata = {
            "request_target_sha256": item.target_sha.hex(),
            "http_status": response.status,
            "content_type": response.content_type,
            "content_encoding": response.content_encoding,
            "response_sha256": b.sha(response.payload).hex(),
        }
        storage.write(unit / "response.json", response.payload)
        try:
            projected = capture.extract(response.payload, metadata, item, plan.profile)
        except contract.Stage12Error:
            admission.finish(
                self.gate.clock.now_ns() // 1_000_000,
                "CONTRACT_FAILURE",
                response.elapsed_ms,
            )
            run._publish_once(
                unit / "failure.json", {"reason": "RESPONSE_CONTRACT_INVALID"}
            )
            return False
        admission.finish(
            self.gate.clock.now_ns() // 1_000_000,
            projected.outcome,
            response.elapsed_ms,
        )
        storage.write(
            unit / "finish.json",
            b.canonical({"capture": metadata, "completed_utc": self.gate.clock.utc()}),
        )
        return True

    def _outcome(self, attempts: Path, item: capture.Work, start: dict[str, Any], plan: observation.Plan, stop: dict[str, Any]) -> capture.Outcome:
        unit = attempts / (item.execution_id.hex() + "_01")
        if not unit.exists():
            return capture.Outcome()
        begin = storage.metadata(storage.read(unit / "begin.json"))
        b.validate_type(begin["started_utc"], "Z")
        b.require(
            begin == self._begin(start, item) | {"started_utc": begin["started_utc"]}
            and begin["started_utc"] <= stop["stopped_utc"],
            "V01_OBS_FIXTURE_BEGIN_CHANGED",
        )
        if (unit / "failure.json").exists():
            return capture.Outcome(
                Status.PROCESSING_FAILURE, "FIXTURE_ATTEMPT_FAILED", attempts=1
            )
        if not (unit / "finish.json").exists():
            return capture.Outcome(
                Status.UNKNOWN_DELIVERY, "UNCERTAIN_DELIVERY", attempts=1
            )
        finish = storage.metadata(storage.read(unit / "finish.json"))
        b.validate_type(finish["completed_utc"], "Z")
        b.require(
            begin["started_utc"] <= finish["completed_utc"] <= stop["stopped_utc"],
            "V01_OBS_FIXTURE_STOP_TIMING",
        )
        raw = storage.read(
            unit / "response.json", limit=plan.profile.operations.response_ceiling_bytes
        )
        metadata = finish["capture"]
        projection = capture.extract(raw, metadata, item, plan.profile)
        return capture.Outcome(
            Status.CANDIDATES_RETURNED
            if projection.candidates
            else Status.NO_RETURNED_RESULT,
            projection.outcome,
            b.sha(raw),
            1,
            {
                "attempt_path": "attempts/" + unit.name,
                "receipt_sha256": b.digest(finish),
            },
            tuple(projection.candidates),
        )

    def _closure(self, digest: str, stop: dict[str, Any], start: dict[str, Any]) -> None:
        self.planner.require_local_input()
        window = self.gate.check()
        record = storage.metadata(self.gate.records.raw(digest))
        b.validate_type(
            record,
            {
                "schema_version": "=stage12_v01_observational_fixture_closure_v1",
                "workload_sha256": "=" + start["workload_sha256"],
                "window_sha256": "=" + start["window_sha256"],
                "campaign_start_sha256": "=" + stop["campaign_start_sha256"],
                "segment_closure_sha256": "D",
                "reviewed_utc": "Z",
                "disposition": "=CLOSED_OBSERVATIONAL",
            },
        )
        segment = self.gate.records.get(
            record["segment_closure_sha256"], "segment_closure"
        )
        post = self.gate.records.get(segment["postflight_sha256"], "window_observation")
        b.require(
            stop["stopped_utc"]
            <= post["observed_from"]
            <= post["observed_until"]
            <= post["acquired_utc"]
            <= segment["reviewed_utc"]
            <= record["reviewed_utc"]
            <= self.gate.clock.utc()
            and record["reviewed_utc"] <= window["closure_deadline"],
            "V01_OBS_FIXTURE_POSTFLIGHT_TIMING",
        )
        self.gate.preflight_hash, self.gate.segment_nonce = (
            start["preflight_sha256"],
            start["segment_nonce"],
        )
        self.gate.segment_closure(
            record["segment_closure_sha256"],
            start_hash=stop["campaign_start_sha256"],
            attempt_inventory=stop["attempt_inventory_sha256"],
            controller_reconciliation=segment["controller_reconciliation_sha256"],
            resource_report=segment["resource_report_sha256"],
            last_response_utc=stop["stopped_utc"],
        )
