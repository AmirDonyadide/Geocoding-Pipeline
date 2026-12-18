"""Read-only admission of the v0.1 synthetic Stage 12 capture format."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Mapping, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq

from ..delivery_v01 import response_capture as capture
from ..delivery_v01 import response_snapshot as snapshot
from ..delivery_v01 import responses, run
from ..delivery_v01.inputs import (
    SYNTHETIC_SCOPE,
    DeliveryError,
    Row,
    private_file,
    reject_holdout,
)
from ..delivery_v01.model import ROW_SCHEMA, ResponseMode, Status
from ..preprocessing.stages import s12_campaign as campaign
from ..preprocessing.stages import s12_deployment as deployment
from ..preprocessing.stages import s12_operations as ops
from ..preprocessing.stages import s12_retrieval_contract as c
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages import s12_transport as transport


def directory(path: Path) -> Path:
    reject_holdout(path)
    resolved = path.resolve(strict=True)
    reject_holdout(resolved)
    storage.private_directory(resolved)
    return resolved


def _profile(binding: Row) -> capture.Profile:
    routing = binding["routing"].copy()
    if (
        routing["origin"] != "https://synthetic.invalid"
        or routing["approved_ip"] != "127.0.0.1"
    ):
        raise DeliveryError("STAGE13_REQUIRES_SYNTHETIC_PROFILE")
    routing["configuration_evidence_sha256"] = bytes.fromhex(
        routing["configuration_evidence_sha256"]
    )
    # The committed Stage 12 profile supplies the content IDs used to derive
    # execution IDs. This reader neither installs nor authenticates a service.
    profile = capture.Profile(
        deployment.Deployment(
            b"",
            b"",
            b"",
            bytes.fromhex(binding["index_data_identity"]),
            bytes.fromhex(binding["effective_behavior_id"]),
            bytes.fromhex(binding["pelias_deployment_fingerprint"]),
            b"",
        ),
        transport.TransportProfile(**routing),
        binding["result_limit"],
        frozenset(binding["layers"]),
        frozenset(binding["sources"]),
        tuple((code, tuple(echo)) for code, echo in binding["echo_countries"].items()),
        ops.Operations(**binding["operations"]),
    )
    if c.canonical(profile.binding()) != c.canonical(binding):
        raise DeliveryError("STAGE13_PROFILE_BINDING_INVALID")
    return profile


def _outcomes(
    root: Path, planned: responses.Planned, closure_sha: str
) -> tuple[dict[bytes, capture.Outcome], Row]:
    session = snapshot.inside(root, "campaign")
    attempts = snapshot.inside(root, "attempts")
    storage.private_directory(session)
    storage.private_directory(attempts)
    start = json.loads(snapshot.read_checked(root, "campaign/start.json"))
    start_sha = campaign.reopen(session, start)
    provenance = {
        key: planned.profile_binding[key]
        for key in campaign.START_KEYS
        if key in planned.profile_binding
    }
    provenance.update(
        stage11_input_binding_sha256=planned.snapshot.binding_sha256,
        workload_sha256=planned.workload_sha256.hex(),
    )
    if any(start.get(key) != value for key, value in provenance.items()):
        raise DeliveryError("STAGE13_CAPTURE_BINDING_INVALID")
    closure_raw = snapshot.read_checked(root, "campaign/closure.json", closure_sha)
    closure = json.loads(closure_raw)
    c.digest(bytes.fromhex(closure["verification_sha256"]))
    inventory = capture._inventory(
        attempts, planned.work, planned.profile.operations.max_attempts
    )
    if (
        closure["workload_sha256"] != planned.workload_sha256.hex()
        or snapshot.read_checked(
            root, "campaign/attempt-inventory.json", closure["attempt_inventory_sha256"]
        )
        != c.canonical(inventory)
        or any((unit / "failure.parquet").exists() for unit in attempts.iterdir())
    ):
        raise DeliveryError("STAGE13_CAPTURE_CLOSURE_INVALID")
    return {
        semantic: (
            capture._review_attempts(attempts, work, planned.profile, start, True)
            if work.target is not None
            else capture.Outcome(Status.PROCESSING_FAILURE, "REQUEST_TARGET_TOO_LARGE")
        )
        for semantic, work in planned.work.items()
    }, {
        "campaign_id": start["campaign_id"],
        "start_sha256": start_sha.hex(),
        "closure_sha256": c.sha(closure_raw).hex(),
    }


def _part(root: Path, receipt: Row, expected: list[Row], schema: pa.Schema) -> None:
    responses._part(root, receipt, expected, schema, check_schema_metadata=False)


@dataclass
class Admitted:
    root: Path
    snapshot: snapshot.Snapshot
    projection: Row
    profile: Row
    campaign: Row
    workload_sha256: str
    executions: Mapping[bytes, Row]
    candidates: Mapping[bytes, list[Row]]
    outcomes: Mapping[bytes, capture.Outcome]
    work: Mapping[bytes, capture.Work]
    sources: dict[str, Row]
    summary: Row
    source_manifest_hashes: dict[str, str]


def admit(
    offline: Path,
    offline_sha: str,
    root: Path,
    manifest_sha: str,
    closure_sha: str,
) -> Admitted:
    root = directory(root)
    offline = directory(offline)
    manifest = json.loads(snapshot.read_checked(root, "manifest.json", manifest_sha))
    binding, summary = manifest["binding"], manifest["summary"]
    if (
        binding["version"] != responses.VERSION
        or binding["response_origin"] != capture.FIXTURE_ORIGIN
        or binding["mode"] != ResponseMode.FRESH_SERVICE_CALL
        or summary["response_origin"] != capture.FIXTURE_ORIGIN
        or binding["replay_index_sha256"] is not None
        or binding["replay_authorization_sha256"] is not None
        or manifest["offline_snapshot"] != str(offline)
        or manifest["raw_evidence_root"] != str(root)
    ):
        raise DeliveryError("STAGE13_REQUIRES_BOUND_SYNTHETIC_CAPTURE")
    # Prove the snapshot's declared scope before opening its rows or registry.
    original = json.loads(snapshot.read_checked(offline, "manifest.json", offline_sha))
    if original["binding"]["scope"] != SYNTHETIC_SCOPE:
        raise DeliveryError("STAGE13_REQUIRES_SYNTHETIC_SNAPSHOT")
    profile = _profile(binding["profile"])
    planned = responses._plan(
        offline,
        offline_sha,
        profile,
        summary["selected_semantic_requests"],
        SYNTHETIC_SCOPE,
    )
    if (
        binding["offline_snapshot_sha256"] != planned.snapshot.binding_sha256
        or binding["profile_sha256"] != planned.profile_sha256
        or binding["workload_sha256"] != planned.workload_sha256.hex()
    ):
        raise DeliveryError("STAGE13_WORKLOAD_BINDING_INVALID")
    outcomes, interval = _outcomes(root, planned, closure_sha)

    reported = json.loads(
        snapshot.read_checked(
            root, "request-executions.json", manifest["request_executions_sha256"]
        )
    )["executions"]
    executions: dict[bytes, Row] = {}
    candidates: dict[bytes, list[Row]] = defaultdict(list)
    for record in reported:
        key = bytes.fromhex(record["query_semantic_id"])
        if key not in planned.work or key in executions:
            raise DeliveryError("STAGE13_EXECUTION_MEMBERSHIP_INVALID")
        work, outcome = planned.work[key], outcomes[key]
        expected = {
            "request_execution_id": work.execution_id.hex(),
            "query_semantic_id": key.hex(),
            "target_sha256": responses._hex(work.target_sha),
            "status": outcome.status,
            "reason": outcome.reason,
            "attempts": outcome.attempts,
            "evidence": outcome.evidence,
            "response_sha256": responses._hex(outcome.response_sha),
        }
        if record != expected:
            raise DeliveryError("STAGE13_EXECUTION_EVIDENCE_INVALID")
        executions[key] = record
        candidates[work.execution_id].extend(outcome.candidates)
    if executions.keys() != planned.work.keys():
        raise DeliveryError("STAGE13_EXECUTION_MEMBERSHIP_INVALID")
    candidate_part = manifest["candidate_artifacts"]["candidates"]
    schema = c.schema("request_candidate")
    expected_candidates = [
        feature for execution in candidates.values() for feature in execution
    ]
    if summary["candidate_rows"] != len(expected_candidates):
        raise DeliveryError("STAGE13_CANDIDATE_COVERAGE_INVALID")
    _part(root, candidate_part, expected_candidates, schema)
    schema_sha = binding["profile"]["candidate_schema_sha256"]
    namespace = {
        "version": "STAGE13_V01_PROJECTION_BINDING_V1",
        "response_manifest_sha256": manifest_sha,
        "candidate_part_sha256": candidate_part["sha256"],
        "candidate_schema_sha256": schema_sha,
        "response_origin": capture.FIXTURE_ORIGIN,
    }
    projection = {**namespace, "projection_id": c.sha(c.canonical(namespace)).hex()}
    sources = {}
    source_manifest_hashes = {}
    expected_source = {
        "files/"
        + hashlib.sha256(source["source_file"].encode()).hexdigest()
        + "/manifest.json": source
        for source in planned.snapshot.manifests
    }
    for path in manifest["source_manifests"]:
        original_source = expected_source.pop(path, None)
        if original_source is None:
            raise DeliveryError("STAGE13_SOURCE_MEMBERSHIP_INVALID")
        raw_source = snapshot.read_checked(root, path)
        source = json.loads(raw_source)
        name = original_source["source_file"]
        source_manifest_hashes[name] = c.sha(raw_source).hex()
        if (
            source["source_file"] != name
            or source["scope"] != SYNTHETIC_SCOPE
            or source["response_origin"] != capture.FIXTURE_ORIGIN
            or source["expected_source_rows"] != original_source["expected_source_rows"]
            or len(source["chunks"]) != len(original_source["chunks"])
        ):
            raise DeliveryError("STAGE13_SOURCE_BINDING_INVALID")
        sources[name] = source
    if expected_source:
        raise DeliveryError("STAGE13_SOURCE_MEMBERSHIP_INVALID")
    return Admitted(
        root,
        planned.snapshot,
        projection,
        binding["profile"],
        interval,
        binding["workload_sha256"],
        executions,
        candidates,
        outcomes,
        planned.work,
        sources,
        summary,
        source_manifest_hashes,
    )


def chunks(admitted: Admitted) -> Iterator[tuple[str, Row, list[Row], list[Row], Row]]:
    """Check each overlay against the exact admitted capture and original chunk."""
    row_counts: Counter[str] = Counter()
    link_counts: Counter[str] = Counter()
    for original_source in admitted.snapshot.manifests:
        name = original_source["source_file"]
        source = admitted.sources[name]
        for original, published in zip(
            original_source["chunks"], source["chunks"], strict=True
        ):
            rows, planned_links = snapshot.read_chunk(admitted.snapshot.root, original)
            first, last = original["first_record"], original["last_record"]
            prefix = "files/" + hashlib.sha256(name.encode()).hexdigest() + "/"
            if (published["first_record"], published["last_record"]) != (
                first,
                last,
            ) or any(
                not published[key]["path"].startswith(prefix)
                for key in ("rows", "request_map")
            ):
                raise DeliveryError("STAGE13_CHUNK_MEMBERSHIP_INVALID")
            links = responses._overlay(
                rows,
                planned_links,
                admitted.work,
                admitted.outcomes,
                capture.FIXTURE_ORIGIN,
            )
            _part(admitted.root, published["rows"], rows, ROW_SCHEMA)
            _part(admitted.root, published["request_map"], links, responses.LINKS)
            row_counts.update(row["processing_status"] for row in rows)
            link_counts.update(link["processing_status"] for link in links)
            yield name, original, rows, links, published
    if (
        dict(row_counts) != admitted.summary["row_statuses"]
        or sum(row_counts.values()) != admitted.summary["source_rows"]
        or dict(link_counts) != admitted.summary["request_link_statuses"]
        or sum(link_counts.values()) != admitted.summary["request_links"]
    ):
        raise DeliveryError("STAGE13_RESPONSE_COVERAGE_INVALID")


def read_part(root: Path, receipt: Row, schema: pa.Schema) -> list[Row]:
    path = snapshot.inside(root, receipt["path"])
    private_file(path)
    table = pq.ParquetFile(path, page_checksum_verification=True).read()
    if (
        run._sha(path) != receipt["sha256"]
        or table.num_rows != receipt["records"]
        or not table.schema.equals(schema)
    ):
        raise DeliveryError("STAGE13_OUTPUT_PART_INVALID")
    return cast(list[Row], table.to_pylist())
