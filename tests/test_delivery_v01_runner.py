"""Exercise the normal CLI with invented grants, operator records, and transport."""

from __future__ import annotations
from typing import Any
import csv
import hashlib
import json
from dataclasses import replace
from pathlib import Path
import socket
import sqlite3
import sys

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s12_retrieval_contract
from safe_geocoding_pipeline import execution_policy
from safe_geocoding_pipeline.delivery_v01 import (
    inputs,
    model,
    response_capture,
    response_snapshot,
    responses,
    run,
)
from safe_geocoding_pipeline.delivery_v01.__main__ import example_plan
from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s03_cleaning,
    s12_b2_contract as b,
    s12_b2_evidence as e,
    s12_b2_runtime as runtime,
    s12_deployment as deployment,
    s12_operations as ops,
    s12_storage as storage,
    s12_transport as transport,
    s12_v01_runner as v01,
)
from stage12_b2_synthetic import H, World, offline as offline
from stage12_synthetic import body, cores
from test_delivery_v01_response import FIXTURES, _outcomes, _reply
from test_stage12_b2_evidence import gate_fixture
from test_stage12_b2_runtime import Grants

PORT = Path(cli.__file__).with_name("stage12_development_runtime_port.py")


def _snapshot(root: Path, profile: Any) -> tuple[Any, Any, dict[Any, Any]]:
    plan = replace(example_plan(FIXTURES), response_mode=model.ResponseMode.NONE)
    # Keep the existing shared address, add a distinct native representation
    # whose semantic ID falls after the original four, and exercise missing country.
    source = plan.sources[0]
    with source.path.open(newline="") as handle:
        header = csv.DictReader(handle).fieldnames
        assert header is not None
        fields = list(header)
        handle.seek(0)
        rows = list(csv.DictReader(handle))
    rows[1]["country_iso_code"] = ""
    rows[0]["street_address_line_1_native"] = "Synthetic Native Variant 11"
    path = root.parent / source.source_file
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    digest = run._sha(path)
    run.execute(
        replace(
            plan,
            sources=(
                inputs.Source(path.name, digest, 3, path, digest),
                plan.sources[1],
            ),
        ),
        root,
    )
    manifest_sha = run._sha(root / "manifest.json")
    snap = response_snapshot.open_snapshot(root, manifest_sha, inputs.SYNTHETIC_SCOPE)
    work = {
        key: response_capture.materialize(key, snap.requests[key], profile)
        for key in sorted(snap.requests)
    }
    assert len(work) == 5
    return manifest_sha, snap, work


class Fixture:
    def __init__(
        self,
        path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        *,
        count: int=4,
        failure: str | None=None,
    ) -> None:
        path = path.resolve()
        self.world = w = World(path)
        self.clock = w.clock
        self.capsys = capsys
        self.root = path
        self.calls: list[Any] = []
        self.keys: list[Any] = []
        self.uncertain = False
        self.interrupt = False
        self.revoke_at_emit = False
        self.snapshot = path / "offline"
        self.output = path / "responses"
        self.preflight_output = path / "preflight"
        self.scratch = path / "scratch-unused"
        self.port = path / PORT.name
        storage.write(self.port, PORT.read_bytes())
        self.closure = path / "closure-pointer.json"
        self.receipt = path / "pilot-receipt.json"
        self.permission_path = path / "current-permission.json"
        self.state_path = path / "window-state.json"
        self.grant_dir = path / "exact-grants"
        storage.reserve(self.grant_dir)
        monkeypatch.setattr(runtime, "Clock", lambda: self.clock)
        monkeypatch.setattr(
            execution_policy, "require_goethe_nhr_slurm", lambda _: None
        )
        monkeypatch.setattr(responses, "require_goethe_nhr_slurm", lambda _: None)
        monkeypatch.setattr(
            s03_cleaning, "EXPECTED_PYTHON_VERSION", sys.version_info[:3]
        )
        monkeypatch.setattr(runtime, "runtime_secret", self.key_provider)
        monkeypatch.setattr(transport, "send", self.send)
        # Deny any real socket creation, including paths outside the test transport.
        monkeypatch.setattr(
            socket, "socket", lambda *a, **k: pytest.fail("unexpected socket")
        )

        self.profile = profile = response_capture.Profile(
            deployment.content_identity(*cores()),
            transport.TransportProfile(
                "https://invalid.example"
                if failure == "route"
                else "https://geocode.safe-frankfurt.de",
                "192.0.2.1",
                bytes.fromhex(H),
                8 if failure == "target_limit" else 8192,
                16384,
            ),
            2,
            frozenset({"address"}),
            frozenset({"synthetic"}),
            operations=ops.Operations(
                max_attempts=2 if failure == "attempt_limit" else 1
            ),
        )
        manifest, snapshot, self.work = _snapshot(self.snapshot, profile)
        policy = replace(
            v01.PILOT,
            manifest_sha256=manifest,
            scope=inputs.SYNTHETIC_SCOPE,
            row_counts=(3, 3),
        )
        monkeypatch.setattr(v01, "PILOT", policy)
        run._publish_once(
            self.receipt,
            {
                "pilot_outcome": "PILOT_VERIFIED",
                "job_id": policy.job_id,
                "implementation_git_sha": policy.implementation_git_sha,
                "stage1_manifest_sha256": inputs.PRODUCTION_MANIFEST,
                "commit_manifest_sha256": manifest,
                "verified_originals_links_and_resume": True,
                "verified_file_row_counts": [3, 3],
                "checkpointed_rows": 6,
                "published_source_files": 2,
                "uncheckpointed_source_rows": 0,
                "service_calls": 0,
                "unique_request_executions": 0,
            },
        )
        self.profile_digest = w.put(profile.binding())
        self.deploy = w.put(
            dict(zip(("index", "effective", "deployment"), cores(), strict=True))
        )
        self.inventory = w.put(v01._inventory())
        self.input = {
            "version": "stage12_v01_input_binding_v1",
            "snapshot_path": str(self.snapshot),
            "snapshot_manifest_sha256": manifest,
            "pilot_receipt_path": str(self.receipt),
            "pilot_receipt_sha256": run._sha(self.receipt),
        }
        self.workload = {
            "version": "stage12_v01_workload_v1",
            "scope": e.V01_SCOPE,
            "offline_manifest_sha256": manifest,
            "offline_snapshot_sha256": snapshot.binding_sha256,
            "profile_sha256": self.profile_digest,
            "work": [
                [
                    key.hex(),
                    item.execution_id.hex(),
                    item.target_sha.hex() if item.target_sha else H,
                ]
                for key, item in list(self.work.items())[:count]
            ],
        }
        if failure == "target":
            self.workload["work"][0][2] = H
        if failure == "execution":
            self.workload["work"][0][1] = H
        if failure == "duplicate":
            self.workload["work"][1] = self.workload["work"][0]
        if failure == "profile":
            self.workload["profile_sha256"] = H
        self.grants = Grants()
        self.executable = "c" * 40
        self.grants.require("protected_input", w.put(self.input), self.input)
        self.grants.require(
            "v01_runtime_inventory",
            self.inventory,
            {
                "executable_sha": self.executable,
                "design_sha256": v01.DESIGN_SHA256,
            },
        )
        self.grants.require(
            "v01_profile",
            self.profile_digest,
            {
                "deployment_sha256": self.deploy,
                "runtime_inventory_sha256": self.inventory,
            },
        )
        self.campaign = self._campaign(failure)
        if failure == "observation":
            binding = w.records.get(
                self.campaign["observation_binding_sha256"], "observation_binding"
            )
            self.campaign["observation_binding_sha256"] = w.put(
                binding | {"window_plan_sha256": H}
            )
        if failure == "missing_attempt":
            self.grants.items = [
                item for item in self.grants.items if item["purpose"] != "v01_attempt"
            ]
        if failure == "missing_workload":
            self.grants.items = [
                item
                for item in self.grants.items
                if item["purpose"] != "v01_exact_workload"
            ]
        if failure == "revoked":
            self.revoke()
        if failure == "manifest":
            manifest_path = self.snapshot / "manifest.json"
            manifest_path.write_bytes(manifest_path.read_bytes() + b"\n")
        if failure == "chunk":
            manifest = json.loads((self.snapshot / "manifest.json").read_bytes())
            selected = json.loads(
                (self.snapshot / manifest["source_manifests"][0]).read_bytes()
            )
            chunk = self.snapshot / selected["chunks"][0]["rows"]["path"]
            with chunk.open("ab") as stream:
                stream.write(b"synthetic changes")
        if failure == "core":
            with sqlite3.connect(self.snapshot / "registry.sqlite") as db:
                db.execute("UPDATE semantic_requests SET core=?", (b"{}",))
        self.settings = {
            "version": v01.VERSION,
            "population_scope": b.DEVELOPMENT if failure == "scope" else e.V01_SCOPE,
            "records_root": str(w.records.root),
            "output": str(self.output),
            "scratch": str(self.scratch),
            "request_budget": count,
            "profile_sha256": self.profile_digest,
            "deployment_sha256": self.deploy,
            "snapshot_path": str(self.snapshot),
            "snapshot_manifest_sha256": policy.manifest_sha256,
            "pilot_receipt_path": str(self.receipt),
            "pilot_receipt_sha256": run._sha(self.receipt),
            "input_authority_sha256": w.put(self.input),
            "runtime_inventory_sha256": self.inventory,
            "executable_sha": self.executable,
        }
        self.expired = failure == "expired"

    def _campaign(self, failure: str | None) -> dict[str, Any]:
        w = self.world
        original, pre, nonce, _ = gate_fixture(w)
        permission = w.records.get(original.permission_hash, "privacy_permission")
        permission.update(
            schema_version="stage12_v01_privacy_permission_v1",
            permitted_workload_class=e.V01_SCOPE,
        )
        self.permission = w.put(permission)
        window = w.records.get(original.window_hash, "window_plan")
        del window["calibration_plan_sha256"], window["planned_segment_plan_sha256"]
        window.update(
            schema_version="stage12_v01_window_plan_v1",
            privacy_permission_sha256=self.permission,
            workload_sha256=H if failure == "window" else b.digest(self.workload),
        )
        window_hash = w.put(window)
        binding = w.put(
            w.records.get(original.binding_hash, "observation_binding")
            | {"window_plan_sha256": window_hash}
        )
        preflight = w.put(
            w.records.get(pre, "window_observation")
            | {"window_plan_sha256": window_hash}
        )
        self.current = {
            "version": "stage12_permission_current_v1",
            "permission_sha256": self.permission,
            "state": "CURRENT",
            "valid_from": permission["valid_from"],
            "valid_until": permission["valid_until"],
            "evidence_sha256": H,
        }
        storage.write(self.permission_path, b.canonical(self.current))
        storage.write(
            self.state_path,
            b.canonical(
                {
                    "version": "stage12_window_runtime_state_v1",
                    "window_plan_sha256": window_hash,
                    "state": "OPEN",
                    "evidence_sha256": H,
                }
            ),
        )
        self.fixture_gate = gate = e.Gate(
            v01.Records(w.records.root),
            self.grants,
            population_scope=e.V01_SCOPE,
            clock=w.clock,
            window_hash=window_hash,
            permission_hash=self.permission,
            scientific_hash=original.scientific_hash,
            interpretation_hash=original.interpretation_hash,
            revocation=lambda _p, _t: H,
            window_state=lambda _h: {"state": "OPEN", "evidence_sha256": H},
            binding_hash=binding,
            selection_hash=window["workload_sha256"],
        )
        gate.admit(preflight, nonce)
        gate.before_dispatch()
        identity = {
            "version": "stage12_v01_deployment_attestation_v1",
            "deployment_sha256": self.deploy,
            "profile_sha256": self.profile_digest,
            "window_sha256": window_hash,
            "preflight_sha256": preflight,
            "attested_until": window["dispatch_until"],
        }
        identity_hash = w.put(identity)
        self.grants.require("v01_deployment_attestation", identity_hash, identity)
        grant = {
            "workload": self.workload,
            "workload_sha256": b.digest(self.workload),
            "design_sha256": v01.DESIGN_SHA256,
            "window_sha256": window_hash,
            "permission_sha256": self.permission,
            "interpretation_sha256": original.interpretation_hash,
            "scientific_decision_sha256": original.scientific_hash,
            "deployment_sha256": self.deploy,
            "executable_sha": self.executable,
            "runtime_inventory_sha256": self.inventory,
            "output": str(self.output),
            "attempt_limit": 1,
            "dispatch_limit": len(self.workload["work"]),
        }
        grant_hash = w.put(grant)
        self.grants.require("v01_exact_workload", grant_hash, grant)
        for row in self.workload["work"]:
            self.grants.require("v01_attempt", grant_hash, {"work": row, "ordinal": 1})
        return {
            "workload_authority_sha256": grant_hash,
            "window_sha256": window_hash,
            "permission_sha256": self.permission,
            "scientific_decision_sha256": original.scientific_hash,
            "interpretation_sha256": original.interpretation_hash,
            "observation_binding_sha256": binding,
            "preflight_sha256": preflight,
            "segment_nonce": nonce,
            "current_permission_path": str(self.permission_path),
            "window_state_path": str(self.state_path),
            "closure_pointer_path": str(self.closure),
            "identity_sha256": identity_hash,
        }

    def _configuration(self, phase: Any) -> Any:
        config: dict[str, Any] = {
            "runtime_port_sha256": run._sha(PORT),
            "runtime": self.settings
            | {
                "phase": phase,
                "authority_sha256": H,
                "campaign": self.campaign if phase == v01.RUN else None,
            },
        }
        if phase == v01.PREFLIGHT:
            config["runtime"]["output"] = str(self.preflight_output)
        root = self.world.put(
            {
                "version": runtime.AUTHORITY_VERSION,
                "scope_sha256": runtime.scope_hash(config),
                "population_scope": e.V01_SCOPE,
                "owner_decision_sha256": H,
                "delegation_sha256": H,
                "review_sha256": H,
                "phase_authority_sha256": H,
                "phase_names": [phase],
                "valid_from": "2025-01-01T00:00:00.000000Z",
                "valid_until": "2025-12-31T23:59:59.000000Z"
                if self.expired
                else "2027-01-01T00:00:00.000000Z",
                "grants": self.grants.items,
                "grant_directory": str(self.grant_dir),
                "dynamic_purposes": [],
            }
        )
        config["runtime"]["authority_sha256"] = root
        location = self.root / (phase + ".json")
        storage.write(location, b.canonical(config))
        return location

    def invoke(self, phase: Any=v01.RUN) -> tuple[Any, Any]:
        configuration = self.root / (phase + ".json")
        if not configuration.exists():
            configuration = self._configuration(phase)
        result = cli.main(
            [
                phase,
                "--configuration",
                str(configuration),
                "--configuration-sha256",
                run._sha(configuration),
                "--runtime-port",
                str(self.port),
                "--runtime-port-sha256",
                run._sha(PORT),
                "--authorization-sha256",
                H,
                "--output",
                str(self.preflight_output if phase == v01.PREFLIGHT else self.output),
                "--scratch",
                str(self.scratch),
            ]
        )
        message = self.capsys.readouterr().out
        return result, json.loads(message) if not result else message

    def key_provider(self) -> Any:
        self.keys.append("fixture")
        return transport.Secret.checked(b"fixture-marker-not-a-credential")

    def revoke(self) -> None:
        self.permission_path.write_bytes(
            b.canonical(self.current | {"state": "REVOKED"})
        )

    def send(self, target: Any, profile: Any, key: transport.Secret, operations: Any, *, hooks: Any) -> Any:
        assert profile == self.profile.routing and operations == self.profile.operations
        assert key.value == b"fixture-marker-not-a-credential"
        if self.revoke_at_emit:
            self.revoke()
        hooks.emit(lambda: self.calls.append(target), lambda: None)
        if self.interrupt:
            raise RuntimeError("fixture stopped after emission")
        if self.uncertain:
            return replace(
                _reply(b""),
                payload=None,
                reason="NETWORK_TRANSIENT",
                status=None,
                outcome="TECHNICAL_FAILURE_RETRYABLE",
            )
        return _reply(body([]) if b"fixture%20no%20result" in target else body())

    def close(
        self,
        *,
        mismatch: bool=False,
        future: bool=False,
        stop_name: str="dispatch-stopped.json",
    ) -> Any:
        w = self.world
        gate = self.fixture_gate
        stopped = json.loads((self.output / "campaign" / stop_name).read_bytes())
        self.clock.advance(1_000_000_000)
        now = self.clock.utc()
        assert gate.preflight_hash is not None
        pre = w.records.get(gate.preflight_hash, "window_observation")
        inventory = w.records.get(pre["inventory_sha256"], "evidence_inventory")
        inventory["facts"] = [
            fact | {"as_of_start": now, "as_of_end": now} for fact in inventory["facts"]
        ]
        post = w.put(
            pre
            | {
                "phase": "POSTFLIGHT",
                "observed_from": now,
                "observed_until": now,
                "acquired_utc": now,
                "inventory_sha256": w.put(inventory),
            }
        )
        closure = {
            "schema_version": e.version("segment_closure"),
            "window_plan_sha256": gate.window_hash,
            "segment_nonce": gate.segment_nonce,
            "campaign_start_sha256": stopped["campaign_start_sha256"],
            "preflight_sha256": gate.preflight_hash,
            "predecessor_closure_sha256": None,
            "attempt_inventory_sha256": stopped["attempt_inventory_sha256"],
            "controller_reconciliation_sha256": H,
            "resource_report_sha256": H,
            "postflight_sha256": post,
            "operator_account_sha256": H,
            "account_status": "NO_KNOWN_INTERVENTION",
            "comparison": "REPORTED_FIELDS_AGREE",
            "gap_account_sha256": None,
            "disposition": "CLOSED_OBSERVATIONAL",
            "reviewed_utc": now,
            "review_decision_sha256": H,
        }
        if mismatch:
            closure["attempt_inventory_sha256"] = H
        digest = w.put(closure)
        # Provision exact review records for the computed shutdown inventory. No
        # runtime authority method is replaced during invocation.
        recorded = gate.authority
        late = Grants()
        gate.authority = late
        try:
            gate.segment_closure(
                digest,
                start_hash=stopped["campaign_start_sha256"],
                attempt_inventory=closure["attempt_inventory_sha256"],
                controller_reconciliation=H,
                resource_report=H,
                last_response_utc=stopped["stopped_utc"],
            )
        finally:
            gate.authority = recorded
        late.require("v01_postflight_closure", digest, stopped)
        late.require("v01_controller_reconciliation", H, stopped)
        late.require("v01_resource_report", H, stopped)
        for subject in late.items:
            storage.write(
                self.grant_dir / (b.digest(subject) + ".json"),
                b.canonical(
                    {
                        "version": "stage12_runtime_exact_grant_v1",
                        "decision": "ISSUED",
                        "subject": subject,
                        "delegation_sha256": H,
                        "review_record_sha256": H,
                    }
                ),
            )
        storage.write(self.closure, b.canonical({"closure_sha256": digest}))
        if future:
            self.clock.advance(-1_000_000_000)
        return digest


@pytest.mark.parametrize("count", [1, 4])
def test_normal_entrypoint_and_complete_map_back(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    count: int,
) -> None:
    fixture = Fixture(tmp_path, monkeypatch, capsys, count=count)
    if count == 4:
        open_snapshot = response_snapshot.open_snapshot

        def reversed_requests(*args: Any) -> Any:
            snapshot = open_snapshot(*args)
            return replace(
                snapshot, requests=dict(reversed(tuple(snapshot.requests.items())))
            )

        monkeypatch.setattr(response_snapshot, "open_snapshot", reversed_requests)
    preflight, description = fixture.invoke(v01.PREFLIGHT)
    assert preflight == 0 and description["eligible_for_dispatch"] == count
    assert description["workload_sha256"] == b.digest(fixture.workload)
    assert (
        hashlib.sha256(
            (fixture.preflight_output / "workload.json").read_bytes()
        ).hexdigest()
        == description["workload_sha256"]
    )
    assert not fixture.calls and not fixture.keys and not fixture.output.exists()
    run_status, pending = fixture.invoke()
    assert (
        run_status == 0
        and pending["response_publication"] == "AWAITING_REVIEWED_CLOSURE"
    )
    assert fixture.calls == [
        item.target for item in list(fixture.work.values())[:count]
    ]
    assert not (fixture.output / "manifest.json").exists()
    fixture.close()
    assert fixture.invoke()[0] == 0
    rows, links, candidates = _outcomes(fixture.output)
    assert len(rows) == 6 and len(links) == 6
    original_manifest = json.loads((fixture.snapshot / "manifest.json").read_bytes())
    snap = response_snapshot.open_snapshot(
        fixture.snapshot,
        run._sha(fixture.snapshot / "manifest.json"),
        inputs.SYNTHETIC_SCOPE,
    )
    original_rows = [
        row
        for _name, _receipt, rows, _links in response_snapshot.chunks(snap)
        for row in rows
    ]
    original_links = [
        link
        for _name, _receipt, _rows, links in response_snapshot.chunks(snap)
        for link in links
    ]
    assert len(original_manifest["source_manifests"]) == 2
    for before, after in zip(original_rows, rows, strict=True):
        assert {
            k: v
            for k, v in before.items()
            if k not in {"processing_status", "reason", "response_mode"}
        } == {
            k: v
            for k, v in after.items()
            if k not in {"processing_status", "reason", "response_mode"}
        }
    link_key = (
        "source_file",
        "source_logical_record_number",
        "stable_source_row_id_v1",
        "representation",
        "query_semantic_id",
    )
    assert [tuple(link[k] for k in link_key) for link in original_links] == [
        tuple(link[k] for k in link_key) for link in links
    ]
    assert [
        row["reason"] for row in rows if row["processing_status"] == "NO_ELIGIBLE_QUERY"
    ] == ["COUNTRY_MISSING"]
    assert all(
        link["request_execution_id"] is None
        and link["processing_status"] == "NOT_YET_PROCESSED"
        for link in links
        if link["query_semantic_id"] not in list(fixture.work)[:count]
    )
    if count == 4:
        shared = [
            link
            for link in links
            if link["query_semantic_id"] == links[0]["query_semantic_id"]
        ]
        assert len({link["source_file"] for link in shared}) == 2
        assert shared[0]["request_execution_id"] == shared[1]["request_execution_id"]
        assert [
            row["rank"]
            for row in candidates
            if row["request_execution_id"] == shared[0]["request_execution_id"]
        ] == [1, 2]
        assert rows[0]["processing_status"] == "CANDIDATES_RETURNED"
        assert links[1]["processing_status"] == "NOT_YET_PROCESSED"
    before_sha = run._sha(fixture.output / "manifest.json")
    assert fixture.invoke()[0] == 0
    assert run._sha(fixture.output / "manifest.json") == before_sha
    assert len(fixture.calls) == len(fixture.keys) == count
    start = json.loads((fixture.output / "campaign/start.json").read_bytes())
    assert (
        start[storage.V01_SNAPSHOT_KEY] == fixture.workload["offline_snapshot_sha256"]
    )
    assert "stage11_input_binding_sha256" not in start


@pytest.mark.parametrize(
    "failure",
    [
        "target",
        "target_limit",
        "execution",
        "duplicate",
        "profile",
        "route",
        "attempt_limit",
        "missing_workload",
        "missing_attempt",
        "expired",
        "revoked",
        "observation",
        "window",
        "scope",
        "manifest",
        "chunk",
        "core",
    ],
)
def test_unauthorized_or_mismatched_selection_cannot_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], failure: str
) -> None:
    fixture = Fixture(tmp_path, monkeypatch, capsys, failure=failure)
    assert fixture.invoke()[0] == 2
    assert not fixture.keys and not fixture.calls
    assert not (fixture.output / "campaign").exists()


@pytest.mark.parametrize("count", [0, 5])
def test_selection_ceiling(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    count: int,
) -> None:
    fixture = Fixture(tmp_path, monkeypatch, capsys, count=count)
    assert fixture.invoke(v01.PREFLIGHT)[0] == 2
    assert fixture.invoke()[0] == 2
    assert not fixture.keys and not fixture.calls


def test_revocation_at_emission_stops_socket_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fixture = Fixture(tmp_path, monkeypatch, capsys)
    fixture.revoke_at_emit = True
    assert fixture.invoke()[0] == 2
    assert len(fixture.keys) == 1 and not fixture.calls
    assert fixture.invoke()[0] == 2
    assert len(fixture.keys) == 1 and not fixture.calls


@pytest.mark.parametrize("interrupt", [False, True])
def test_unknown_delivery_and_restart_consume_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], interrupt: bool
) -> None:
    fixture = Fixture(tmp_path, monkeypatch, capsys)
    fixture.interrupt = interrupt
    fixture.uncertain = not interrupt
    assert fixture.invoke()[0] == (2 if interrupt else 0)
    assert fixture.invoke()[0] == 0
    assert len(fixture.calls) == 1
    fixture.close()
    assert fixture.invoke()[0] == 0
    assert len(fixture.calls) == len(fixture.keys) == 1
    _rows, links, candidates = _outcomes(fixture.output)
    assert not candidates
    assert any(link["processing_status"] == "UNKNOWN_DELIVERY" for link in links)
    assert len(list((fixture.output / "attempts").iterdir())) == 1


@pytest.mark.parametrize("failure", ["mismatch", "future"])
def test_invalid_postflight_withholds_all_candidates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], failure: str
) -> None:
    fixture = Fixture(tmp_path, monkeypatch, capsys, count=1)
    assert fixture.invoke()[0] == 0
    fixture.close(mismatch=failure == "mismatch", future=failure == "future")
    assert fixture.invoke()[0] == 2
    assert len(fixture.calls) == 1
    assert not (fixture.output / "manifest.json").exists()


def test_identity_failure_before_next_attempt_quarantines_previous_capture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fixture = Fixture(tmp_path, monkeypatch, capsys)
    original = v01.Runner._identity
    fail = True

    def identity(runner: Any) -> Any:
        if fail and fixture.calls and fixture.clock.now_ns() > 0:
            raise s12_retrieval_contract.Stage12Error("SYNTHETIC_ATTESTATION_WITHDRAWN")
        return original(runner)

    monkeypatch.setattr(v01.Runner, "_identity", identity)
    assert fixture.invoke()[0] == 2
    assert len(fixture.calls) == 1
    assert (fixture.output / "campaign/identity-quarantine.json").is_file()
    fail = False
    assert fixture.invoke()[0] == 2
    fixture.close()
    assert fixture.invoke()[0] == 2
    assert len(fixture.calls) == 1 and not (fixture.output / "manifest.json").exists()
