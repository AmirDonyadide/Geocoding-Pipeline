"""Exact local observational grants, synthetic operator evidence, and no network."""

from __future__ import annotations
from pathlib import Path
from typing import Any
from dataclasses import replace
import json

import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import (
    response_capture,
    response_snapshot,
    run,
)
from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_runtime as runtime,
    s12_retrieval_contract as contract,
    s12_storage as storage,
    s12_v01_observational as obs,
    s12_v01_observational_fixture as exercise,
)
from stage12_b2_synthetic import H, offline as offline
from stage12_synthetic import body, feature
from test_delivery_v01_response import _outcomes, _reply
from test_delivery_v01_runner import Fixture, PORT
from test_stage12_b2_runtime import Grants


class ObservationalFixture:
    fake_grants: Grants

    def __init__(
        self,
        path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        failure: str | None=None,
    ) -> None:
        self.base = base = Fixture(path, monkeypatch, capsys)
        self.world = w = base.world
        self.records = w.records
        self.clock = w.clock
        self.config_path = path / "obs-config.json"
        self.plan_root = path / "obs-plan"
        self.output = path / "obs-results"
        self.base.output = self.output
        self.gate = base.fixture_gate
        self.gate.scope = b.SYNTHETIC
        self.calls: list[Any] = []
        self.emit_times: list[int] = []
        self.capsys = capsys
        self.closure: str | None = None
        self.uncertain = False
        self.interrupt = False
        profile, profile_record = self._profile(failure)
        s = base.settings
        adoption = {
            "schema_version": "stage12_v01_observational_adoption_v1",
            "population_scope": obs.SCOPE,
            "amendment_sha256": obs.DESIGN_SHA256,
            "offline_manifest_sha256": s["snapshot_manifest_sha256"],
            "owner_delegation_sha256": H,
            "decision": "ADOPT_LOCAL_ONLY",
            "decided_utc": self.clock.utc(),
        }
        adoption_hash = w.put(adoption)
        self.fake_grants.require("v01_observational_adoption", adoption_hash, adoption)
        binding = base.input | {
            "version": "stage12_v01_observational_input_v1",
            "population_scope": obs.SCOPE,
            "output": str(self.plan_root),
        }
        input_hash = w.put(binding)
        permission = {
            "schema_version": "stage12_v01_observational_local_permission_v1",
            "scope": obs.SCOPE,
            "input_binding_sha256": input_hash,
            "decision": "PERMITTED_LOCAL_ONLY",
            "custodian_decision_sha256": H,
            "source_licence_review_sha256": H,
            "institutional_review_sha256": H,
            "valid_from": "2025-01-01T00:00:00.000000Z",
            "valid_until": "2027-01-01T00:00:00.000000Z",
        }
        permission_hash = w.put(permission)
        self.current_path = path / "obs-local-current.json"
        self.current = {
            "version": "stage12_permission_current_v1",
            "permission_sha256": permission_hash,
            "state": "REVOKED" if failure == "revoked" else "CURRENT",
            "valid_from": permission["valid_from"],
            "valid_until": permission["valid_until"],
            "evidence_sha256": H,
        }
        storage.write(self.current_path, b.canonical(self.current))
        for field in (
            "custodian_decision_sha256",
            "source_licence_review_sha256",
            "institutional_review_sha256",
        ):
            self.fake_grants.require(field, permission[field], permission)
        self.fake_grants.require(
            "v01_observational_local_permission", permission_hash, permission
        )
        self.fake_grants.require(
            "v01_observational_local_current",
            H,
            {
                "local_permission_sha256": permission_hash,
                "population_scope": obs.SCOPE,
            },
        )
        if failure != "input_grant":
            self.fake_grants.require(
                "protected_input",
                input_hash,
                binding | {"local_permission_sha256": permission_hash},
            )
        self.fake_grants.require(
            "v01_runtime_inventory",
            s["runtime_inventory_sha256"],
            {
                "executable_sha": s["executable_sha"],
                "design_sha256": obs.DESIGN_SHA256,
            },
        )
        profile_sha = w.put(profile_record)
        self.fake_grants.require(
            "v01_profile"
            if failure == "wrong_mode_grant"
            else "v01_observational_profile",
            profile_sha,
            {
                "population_scope": obs.SCOPE,
                "design_sha256": obs.DESIGN_SHA256,
                "service_view_record_sha256": profile.service_view,
                "response_interpretation_sha256": profile.interpretation,
                "runtime_inventory_sha256": s["runtime_inventory_sha256"],
            },
        )
        settings = {
            "version": obs.VERSION,
            "phase": obs.PREFLIGHT,
            "population_scope": obs.SCOPE,
            "authority_sha256": H,
            "records_root": s["records_root"],
            "output": str(self.plan_root),
            "scratch": s["scratch"],
            "snapshot_path": s["snapshot_path"],
            "snapshot_manifest_sha256": H
            if failure == "snapshot"
            else s["snapshot_manifest_sha256"],
            "pilot_receipt_path": s["pilot_receipt_path"],
            "pilot_receipt_sha256": s["pilot_receipt_sha256"],
            "input_authority_sha256": input_hash,
            "local_permission_sha256": permission_hash,
            "local_permission_current_path": str(self.current_path),
            "profile_sha256": profile_sha,
            "request_budget": 4,
            "runtime_inventory_sha256": s["runtime_inventory_sha256"],
            "executable_sha": s["executable_sha"],
            "adoption_sha256": adoption_hash,
        }
        self.config = config = {
            "runtime_port_sha256": run._sha(PORT),
            "runtime": settings,
        }
        settings["authority_sha256"] = w.put(
            {
                "version": runtime.AUTHORITY_VERSION,
                "scope_sha256": runtime.scope_hash(config),
                "population_scope": obs.SCOPE,
                "owner_decision_sha256": adoption_hash,
                "delegation_sha256": H,
                "review_sha256": H,
                "phase_authority_sha256": H,
                "phase_names": [obs.PREFLIGHT],
                "valid_from": "2025-01-01T00:00:00.000000Z",
                "valid_until": "2027-01-01T00:00:00.000000Z",
                "grants": self.fake_grants.items,
                "grant_directory": str(base.grant_dir),
                "dynamic_purposes": [],
            }
        )
        storage.write(self.config_path, b.canonical(config))
        assert base.receipt.exists()
        self.context = {
            "window_sha256": self.gate.window_hash,
            "preflight_sha256": self.gate.preflight_hash,
            "segment_nonce": self.gate.segment_nonce,
            "observation_binding_sha256": self.gate.binding_hash,
            "campaign_id": w.nonce(),
            "workload_authority_sha256": H,
        }
        self.window_grants = Grants()

    def _profile(self, failure: str | None) -> tuple[Any, Any]:
        w, gate = self.world, self.gate
        assert gate.preflight_hash is not None
        pre = w.records.get(gate.preflight_hash, "window_observation")
        view = w.put(
            {
                "schema_version": "stage12_v01_observational_service_view_v1",
                "service_view": "fixture view",
                "correspondence_sha256": pre["correspondence_sha256"],
                "authority_review_sha256": pre["authority_review_sha256"],
            }
        )
        draft = obs.Profile(
            self.base.profile.routing,
            frozenset({"address"}),
            frozenset({"synthetic"}),
            (),
            view,
            H,
        )
        route = w.put(draft.route_evidence())
        vocab = w.put(draft.vocabulary_evidence())
        interpretation = w.records.get(
            gate.interpretation_hash, "response_interpretation"
        ) | {
            "approved_origin_record_sha256": route,
            "service_view_record_sha256": view,
            "vocabulary_echo_evidence_sha256": vocab,
        }
        gate.interpretation_hash = w.put(interpretation)
        binding = w.records.get(gate.binding_hash, "observation_binding") | {
            "response_interpretation_sha256": gate.interpretation_hash,
        }
        gate.binding_hash = w.put(binding)
        profile = replace(
            draft,
            routing=replace(
                draft.routing, configuration_evidence_sha256=bytes.fromhex(route)
            ),
            interpretation=gate.interpretation_hash,
        )
        self.fake_grants = Grants()
        self.fake_grants.require(
            "response_interpretation", profile.interpretation, interpretation
        )
        evidence = w.records.get(pre["authority_review_sha256"], "authority_review")
        self.fake_grants.require(
            "attribution", pre["authority_review_sha256"], evidence
        )
        record = profile.binding()
        if failure == "immutable":
            record["index_data_identity"] = H
        if failure == "candidate_schema":
            record["candidate_schema_sha256"] = response_capture._contracts()[
                "candidate_schema_sha256"
            ]
        if failure == "echo":
            record["echo_countries"] = {"DE": ["DEU"]}
        if failure == "profile":
            record["result_limit"] = 2
        if failure == "wrong_view":
            record["service_view_record_sha256"] = H
        return profile, record

    def invoke(self, phase: Any) -> tuple[Any, Any]:
        result = cli.main(
            [
                phase,
                "--configuration",
                str(self.config_path),
                "--configuration-sha256",
                run._sha(self.config_path),
                "--runtime-port",
                str(self.base.port),
                "--runtime-port-sha256",
                run._sha(PORT),
                "--authorization-sha256",
                H,
                "--output",
                str(self.plan_root if phase == obs.PREFLIGHT else self.output),
                "--scratch",
                str(self.base.scratch),
            ]
        )
        output = self.capsys.readouterr().out
        return result, json.loads(output) if not result else output

    def _planner(self) -> Any:
        return obs.Planner(self.config, self.plan_root, self.base.scratch, H)

    def prepare_fixture_grants(self) -> Any:
        plan = self._planner().plan()
        binding = b.binding_id(
            self.gate.records.get(self.gate.binding_hash, "observation_binding")
        )
        policy = bytes.fromhex(plan.profile.binding()["retrieval_policy_id"])
        materialization = bytes.fromhex(
            plan.profile.binding()["materialization_contract_sha256"]
        )
        work = [
            [
                key.hex(),
                b.execution_id(
                    key,
                    policy,
                    materialization,
                    binding,
                    bytes.fromhex(self.context["campaign_id"]),
                ).hex(),
                target.digest.hex(),
            ]
            for key, target in plan.targets.items()
        ]
        subject = {
            "schema_version": exercise.VERSION,
            "population_scope": obs.SCOPE,
            "response_origin": exercise.ORIGIN,
            **obs.LABELS,
            **{
                key: val
                for key, val in self.context.items()
                if key != "workload_authority_sha256"
            },
            "observation_binding_id": binding.hex(),
            "workload_sha256": plan.digest,
            "profile_sha256": plan.workload["profile_sha256"],
            "campaign_root": str(self.output),
            "attempt_ceiling": 1,
            "work": work,
        }
        self.window_grants.require("fixture_observational_workload", H, subject)
        for row in work:
            self.window_grants.require(
                "fixture_observational_attempt",
                H,
                {
                    "campaign_id": self.context["campaign_id"],
                    "workload_sha256": plan.digest,
                    "work": row,
                    "ordinal": 1,
                },
            )
        return plan

    def authorize(self, purpose: str, digest: Any, context: Any) -> None:
        exact = {
            "purpose": purpose,
            "evidence_sha256": digest,
            "context_sha256": b.digest(context),
        }
        b.require(
            exact in self.window_grants.items, "FIXTURE_OBSERVATIONAL_GRANT_MISMATCH"
        )

    def record(self, target: Any) -> Any:
        self.calls.append(target)
        self.emit_times.append(self.clock.now_ns())
        if self.interrupt:
            raise RuntimeError("synthetic interruption after emission")
        if self.uncertain:
            return replace(
                _reply(b""),
                payload=None,
                reason="NETWORK_TRANSIENT",
                status=None,
                outcome="TECHNICAL_FAILURE_RETRYABLE",
            )
        return _reply(
            body([] if b"fixture%20no%20result" in target else [feature()] * 3)
        )

    def run_phase(self, args: Any) -> Any:
        assert args.phase == obs.RUN and args.output == self.output
        return exercise.FixtureRun(
            self._planner(),
            self.output,
            self.gate,
            self.context,
            self.authorize,
            self.record,
        ).execute(self.closure)

    def close(self, *, future: bool=False, mismatch: bool=False) -> None:
        digest = self.base.close(
            future=future, mismatch=mismatch, stop_name="stop.json"
        )
        stopped = json.loads((self.output / "campaign/stop.json").read_bytes())
        segment = self.gate.records.get(digest, "segment_closure")
        plan_sha = b.sha(storage.read(self.plan_root / "workload.json")).hex()
        self.closure = self.world.put(
            {
                "schema_version": "stage12_v01_observational_fixture_closure_v1",
                "workload_sha256": plan_sha,
                "window_sha256": self.context["window_sha256"],
                "campaign_start_sha256": stopped["campaign_start_sha256"],
                "segment_closure_sha256": digest,
                "reviewed_utc": segment["reviewed_utc"],
                "disposition": "CLOSED_OBSERVATIONAL",
            }
        )
        self.window_grants.require(
            "fixture_observational_closure", self.closure, stopped
        )


def test_observational_plan_then_fixture_dispatch_and_reviewed_map_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fixture = ObservationalFixture(tmp_path, monkeypatch, capsys)
    code, summary = fixture.invoke(obs.PREFLIGHT)
    assert (
        code == 0
        and summary["selected_semantic_requests"] == 4
        and summary["service_calls"] == 0
    )
    assert all(summary[key] == value for key, value in obs.LABELS.items())
    assert not fixture.calls and not fixture.output.exists()
    plan_hash = run._sha(fixture.plan_root / "workload.json")
    assert summary["workload_sha256"] == plan_hash
    assert fixture.invoke(obs.PREFLIGHT) == (code, summary)
    assert fixture.invoke(obs.RUN)[0] == 2
    assert not fixture.calls
    plan = fixture.prepare_fixture_grants()
    assert all(len(row) == 2 for row in plan.workload["work"])
    assert all(b"size=3" in item.request for item in plan.targets.values())
    monkeypatch.setattr(obs, "run_phase", fixture.run_phase)
    code, pending = fixture.invoke(obs.RUN)
    assert code == 0 and pending["response_publication"] == "AWAITING_REVIEWED_CLOSURE"
    assert fixture.calls == [item.request for item in plan.targets.values()]
    assert all(
        later - earlier == 1_000_000_000
        for earlier, later in zip(fixture.emit_times, fixture.emit_times[1:])
    )
    assert not (fixture.output / "manifest.json").exists()
    fixture.close()
    assert fixture.invoke(obs.RUN)[0] == 0
    rows, links, candidates = _outcomes(fixture.output)
    original_rows = []
    original_links = []
    for _name, _receipt, source_rows, source_links in response_snapshot.chunks(
        plan.snapshot
    ):
        original_rows.extend(source_rows)
        original_links.extend(source_links)
    for old, new in zip(original_rows, rows, strict=True):
        changed = {"processing_status", "reason", "response_mode"}
        assert {k: v for k, v in old.items() if k not in changed} == {
            k: v for k, v in new.items() if k not in changed
        }
    link_key = (
        "source_file",
        "source_logical_record_number",
        "stable_source_row_id_v1",
        "representation",
        "query_semantic_id",
    )
    assert [tuple(link[k] for k in link_key) for link in links] == [
        tuple(link[k] for k in link_key) for link in original_links
    ]
    by_execution: dict[str, Any] = {}
    for candidate in candidates:
        by_execution.setdefault(candidate["request_execution_id"], []).append(
            candidate["rank"]
        )
    shared_key = links[0]["query_semantic_id"]
    shared = [link for link in links if link["query_semantic_id"] == shared_key]
    assert len({link["source_file"] for link in shared}) == 2
    assert all(
        by_execution[link["request_execution_id"]] == [1, 2, 3] for link in shared
    )
    actual_start = json.loads((fixture.output / "campaign/start.json").read_bytes())
    executions = {
        bytes.fromhex(semantic): bytes.fromhex(execution)
        for semantic, execution, _ in actual_start["work"]
    }
    for link in links:
        key = link["query_semantic_id"]
        assert link["request_execution_id"] == executions.get(key)
        if key in plan.targets:
            expected = (
                "NO_RETURNED_RESULT"
                if b"fixture%20no%20result" in plan.targets[key].request
                else "CANDIDATES_RETURNED"
            )
            assert link["processing_status"] == expected
    assert any(
        link["request_execution_id"] is None
        and link["processing_status"] == "NOT_YET_PROCESSED"
        for link in links
    )
    assert [
        row["reason"] for row in rows if row["processing_status"] == "NO_ELIGIBLE_QUERY"
    ] == ["COUNTRY_MISSING"]
    manifest_path = fixture.output / "manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    part = fixture.output / manifest["candidate_artifacts"]["candidates"]["path"]
    assert pq.read_schema(part).equals(
        b.schema("request_candidate"), check_metadata=True
    )
    for section in (manifest["binding"], manifest["summary"]):
        assert all(section[key] == value for key, value in obs.LABELS.items())
        assert not {
            "index_data_identity",
            "pelias_deployment_fingerprint",
            "effective_behavior_id",
        } & set(section)
    before = run._sha(manifest_path)
    assert fixture.invoke(obs.RUN)[0] == 0 and run._sha(manifest_path) == before
    assert len(fixture.calls) == 4


@pytest.mark.parametrize(
    "failure",
    [
        "snapshot",
        "profile",
        "immutable",
        "candidate_schema",
        "wrong_mode_grant",
        "input_grant",
        "revoked",
        "wrong_view",
        "echo",
    ],
)
def test_wrong_binding_never_opens_snapshot(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure: str,
) -> None:
    fixture = ObservationalFixture(tmp_path, monkeypatch, capsys, failure=failure)
    monkeypatch.setattr(
        response_snapshot,
        "open_snapshot",
        lambda *_: pytest.fail("protected snapshot gate was bypassed"),
    )
    assert fixture.invoke(obs.PREFLIGHT)[0] == 2
    assert not fixture.calls and not fixture.plan_root.exists()


def test_installed_dispatch_stops_before_configuration_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fixture = ObservationalFixture(tmp_path, monkeypatch, capsys)
    monkeypatch.setattr(
        storage, "read", lambda *_a, **_kw: pytest.fail("closed entry opened a file")
    )
    assert fixture.invoke(obs.RUN)[0] == 2
    assert not fixture.calls and not fixture.output.exists()


def test_reopen_after_local_revocation_never_reads_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fixture = ObservationalFixture(tmp_path, monkeypatch, capsys)
    assert fixture.invoke(obs.PREFLIGHT)[0] == 0
    workload = fixture.plan_root / "workload.json"
    before = run._sha(workload)
    fixture.current_path.write_bytes(
        b.canonical(fixture.current | {"state": "REVOKED"})
    )
    monkeypatch.setattr(
        response_snapshot,
        "open_snapshot",
        lambda *_: pytest.fail("revoked input re-opened"),
    )
    assert fixture.invoke(obs.PREFLIGHT)[0] == 2
    assert run._sha(workload) == before and not fixture.calls


@pytest.mark.parametrize("interrupt", [False, True])
def test_unknown_first_attempt_cannot_be_resent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], interrupt: bool
) -> None:
    fixture = ObservationalFixture(tmp_path, monkeypatch, capsys)
    assert fixture.invoke(obs.PREFLIGHT)[0] == 0
    fixture.prepare_fixture_grants()
    fixture.uncertain = not interrupt
    fixture.interrupt = interrupt
    monkeypatch.setattr(obs, "run_phase", fixture.run_phase)
    assert fixture.invoke(obs.RUN)[0] == (2 if interrupt else 0)
    for _ in range(2):
        code, result = fixture.invoke(obs.RUN)
        assert code == 0 and result["response_publication"] == "QUARANTINED"
        assert result["request_statuses"]["UNKNOWN_DELIVERY"] == 1
    assert len(fixture.calls) == 1
    assert not (fixture.output / "manifest.json").exists()
    fixture.close()
    assert fixture.invoke(obs.RUN)[1]["response_publication"] == "QUARANTINED"
    assert len(fixture.calls) == 1 and not (fixture.output / "manifest.json").exists()
    fixture.output = tmp_path / "unauthorized-alternate-output"
    assert fixture.invoke(obs.RUN)[0] == 2
    assert not fixture.output.exists() and len(fixture.calls) == 1


@pytest.mark.parametrize("failure", ["future", "mismatch"])
def test_bad_postflight_cannot_publish(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure: str,
) -> None:
    fixture = ObservationalFixture(tmp_path, monkeypatch, capsys)
    assert fixture.invoke(obs.PREFLIGHT)[0] == 0
    fixture.prepare_fixture_grants()
    monkeypatch.setattr(obs, "run_phase", fixture.run_phase)
    assert fixture.invoke(obs.RUN)[0] == 0
    fixture.close(future=failure == "future", mismatch=failure == "mismatch")
    assert fixture.invoke(obs.RUN)[0] == 2
    assert len(fixture.calls) == 4 and not (fixture.output / "manifest.json").exists()
    assert (fixture.output / "campaign/quarantine.json").is_file()
    fixture.base.closure = tmp_path / "replacement-closure-pointer.json"
    fixture.base.grant_dir = tmp_path / "replacement-grants"
    storage.reserve(fixture.base.grant_dir)
    fixture.close()
    assert fixture.invoke(obs.RUN)[0] == 2
    assert len(fixture.calls) == 4 and not (fixture.output / "manifest.json").exists()


def test_immutable_candidate_schema_cannot_be_adopted_on_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fixture = ObservationalFixture(tmp_path, monkeypatch, capsys)
    assert fixture.invoke(obs.PREFLIGHT)[0] == 0
    fixture.prepare_fixture_grants()
    monkeypatch.setattr(obs, "run_phase", fixture.run_phase)
    assert fixture.invoke(obs.RUN)[0] == 0
    fixture.close()
    publish = run._publish_once

    def interrupt_manifest(path: Path, record: Any) -> Any:
        if path == fixture.output / "manifest.json":
            raise RuntimeError("synthetic interruption before manifest publication")
        return publish(path, record)

    with monkeypatch.context() as monkey:
        monkey.setattr(run, "_publish_once", interrupt_manifest)
        assert fixture.invoke(obs.RUN)[0] == 2
    marker = fixture.output / "candidate-index.json"
    receipt = json.loads(marker.read_bytes())
    part = fixture.output / receipt["candidates"]["path"]
    observational = pq.read_table(part)
    immutable = observational.replace_schema_metadata(
        contract.schema("request_candidate").metadata
    )
    assert observational.equals(immutable) and not observational.equals(
        immutable, check_metadata=True
    )
    pq.write_table(immutable, part, write_page_checksum=True)
    receipt["candidates"]["sha256"] = run._sha(part)
    marker.write_text(json.dumps(receipt))
    assert fixture.invoke(obs.RUN)[0] == 2
    assert len(fixture.calls) == 4 and not (fixture.output / "manifest.json").exists()
