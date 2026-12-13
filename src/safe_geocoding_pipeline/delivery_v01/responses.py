"""A separate response publication linked to an immutable offline delivery."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from ..execution_policy import require_goethe_nhr_slurm
from ..preprocessing.stages import s12_retrieval_contract as c
from ..preprocessing.stages.s03_cleaning import validate_stage03_runtime
from . import response_capture as capture
from . import response_snapshot as source
from . import run
from .inputs import (
    STAGE1_SCOPE,
    SYNTHETIC_SCOPE,
    DeliveryError,
    Row,
    private_file,
    reject_holdout,
)
from .model import LINK_SCHEMA, ROW_SCHEMA, ResponseMode, Status, row_status

if TYPE_CHECKING:
    from ..preprocessing.stages.s12_v01_runner import Runner

VERSION = "safe_geocoding_response_delivery_v0.1"
LINKS = pa.schema(
    [
        *[field for field in LINK_SCHEMA if field.name != "geographic_candidates"],
        pa.field("response_sha256", pa.binary(32)),
        pa.field("attempts", pa.uint8(), nullable=False),
    ]
)


@dataclass(frozen=True)
class Planned:
    snapshot: source.Snapshot
    profile: capture.Profile
    profile_binding: Row
    profile_sha256: str
    work: dict[bytes, capture.Work]
    workload_sha256: bytes


def _plan(
    offline_root: Path,
    offline_manifest_sha256: str,
    profile: capture.Profile,
    request_budget: int,
    scope: str,
) -> Planned:
    snapshot = source.open_snapshot(offline_root, offline_manifest_sha256, scope)
    if type(request_budget) is not int or not 1 <= request_budget <= len(
        snapshot.requests
    ):
        raise DeliveryError("EXPLICIT_RESPONSE_REQUEST_BUDGET_REQUIRED")
    profile_binding = profile.binding()
    profile_sha = c.sha(c.canonical(profile_binding)).hex()
    work = {
        key: capture.materialize(key, snapshot.requests[key], profile)
        for key in sorted(snapshot.requests)[:request_budget]
    }
    workload_sha = c.sha(
        c.canonical(
            {
                "offline_snapshot_sha256": snapshot.binding_sha256,
                "profile_sha256": profile_sha,
                "execution_targets": [
                    [
                        key.hex(),
                        item.execution_id.hex(),
                        item.target_sha.hex() if item.target_sha else None,
                    ]
                    for key, item in work.items()
                ],
            }
        )
    )
    return Planned(snapshot, profile, profile_binding, profile_sha, work, workload_sha)


def _require_protected_runtime() -> None:
    require_goethe_nhr_slurm("delivery_v01_protected_response")
    validate_stage03_runtime()


def describe_workload(
    offline_root: Path,
    offline_manifest_sha256: str,
    profile: capture.Profile,
    request_budget: int,
    controls: Runner | None = None,
) -> Row:
    """Read-only preflight for approval of the exact request workload."""
    _require_protected_runtime()
    from ..preprocessing.stages.s12_v01_runner import Runner

    if type(controls) is not Runner:
        raise DeliveryError("RESPONSE_PREFLIGHT_AUTHORIZATION_REQUIRED")
    return controls.describe(
        offline_root, offline_manifest_sha256, profile, request_budget
    )


def _part(
    root: Path,
    receipt: Row,
    records: list[Row],
    schema: Any,
    *,
    check_schema_metadata: bool,
) -> None:
    path = source.inside(root, receipt["path"])
    private_file(path)
    if (
        run._sha(path) != receipt["sha256"]
        or receipt["records"] != len(records)
        or not pq.ParquetFile(path, page_checksum_verification=True)
        .read()
        .equals(
            pa.Table.from_pylist(records, schema=schema),
            check_metadata=check_schema_metadata,
        )
    ):
        raise DeliveryError("RESPONSE_COMMITTED_PART_INVALID")


def _publish_parts(
    root: Path,
    parent: Path,
    key: str,
    tables: Mapping[str, tuple[list[Row], Any]],
    *,
    check_schema_metadata: bool = False,
) -> Row:
    marker = parent / (key + ".json")
    if marker.is_file():
        receipt: Row = json.loads(
            source.read_checked(root, str(marker.relative_to(root)))
        )
        if set(receipt) != set(tables):
            raise DeliveryError("RESPONSE_PART_RECEIPT_INVALID")
        for name, (records, schema) in tables.items():
            _part(
                root,
                receipt[name],
                records,
                schema,
                check_schema_metadata=check_schema_metadata,
            )
        return receipt
    attempt = parent / ("part-" + uuid.uuid4().hex)
    run._directory(attempt)
    receipt = {}
    for name, (records, schema) in tables.items():
        path = attempt / (name + ".parquet")
        receipt[name] = {
            "path": str(path.relative_to(root)),
            "records": len(records),
            "sha256": run._write_parquet(path, records, schema),
        }
    run._fsync_dir(attempt)
    run._publish_once(marker, receipt)
    return receipt


def _overlay(
    rows: list[Row],
    links: list[Row],
    work: Mapping[bytes, capture.Work],
    outcomes: Mapping[bytes, capture.Outcome],
    mode: str,
) -> list[Row]:
    updated = []
    by_row: dict[int, list[Row]] = defaultdict(list)
    for link in links:
        key = link["query_semantic_id"]
        item = work.get(key)
        result = (
            outcomes[key] if item else capture.Outcome(reason="OUTSIDE_RESPONSE_BUDGET")
        )
        response = {name: link[name] for name in LINKS.names if name in link}
        response.update(
            {
                "request_execution_id": item.execution_id if item else None,
                "processing_status": result.status,
                "reason": result.reason,
                "response_sha256": result.response_sha,
                "attempts": result.attempts,
                "response_origin": mode
                if result.response_sha is not None
                else ResponseMode.NONE,
            }
        )
        updated.append(response)
        by_row[link["source_logical_record_number"]].append(response)
    for row in rows:
        row_links = by_row[row["source_logical_record_number"]]
        if row_links:
            status = row_status(row_links)
            row["processing_status"] = status
            row["reason"] = next(
                link["reason"]
                for link in row_links
                if link["processing_status"] == status
            )
        row["response_mode"] = mode
    return updated


def _hex(value: bytes | None) -> str | None:
    return value.hex() if value is not None else None


def _publish(
    root: Path,
    snapshot: source.Snapshot,
    work: Mapping[bytes, capture.Work],
    binding: Row,
    outcomes: Mapping[bytes, capture.Outcome],
    *,
    evidence_root: Path,
    interval_closure_sha256: str | None = None,
    projection_labels: Row | None = None,
    candidate_schema: pa.Schema | None = None,
) -> Row:
    mode = binding["response_origin"]
    files = root / "files"
    run._directory(files)
    source_manifests = []
    statuses: Counter[str] = Counter()
    link_statuses: Counter[str] = Counter()
    receipts: dict[str, list[Row]] = defaultdict(list)
    for name, original, rows, links in source.chunks(snapshot):
        path = files / hashlib.sha256(name.encode()).hexdigest()
        run._directory(path)
        mapped = _overlay(rows, links, work, outcomes, mode)
        new = _publish_parts(
            root,
            path,
            f"chunk-{original['first_record']:016d}",
            {
                "rows": (rows, ROW_SCHEMA),
                "request_map": (mapped, LINKS),
            },
        )
        statuses.update(row["processing_status"] for row in rows)
        link_statuses.update(link["processing_status"] for link in mapped)
        receipts[name].append(
            {
                "first_record": original["first_record"],
                "last_record": original["last_record"],
                **new,
            }
        )
    for offline in snapshot.manifests:
        name = offline["source_file"]
        path = files / hashlib.sha256(name.encode()).hexdigest()
        run._directory(path)
        statement = {
            "source_file": name,
            "expected_source_rows": offline["expected_source_rows"],
            "scope": offline["scope"],
            "response_origin": mode,
            "chunks": receipts[name],
            **(projection_labels or {}),
        }
        run._publish_once(path / "manifest.json", statement)
        source_manifests.append(str((path / "manifest.json").relative_to(root)))
    candidates = [row for result in outcomes.values() for row in result.candidates]
    candidate_part = _publish_parts(
        root,
        root,
        "candidate-index",
        {
            "candidates": (
                candidates,
                candidate_schema
                if candidate_schema is not None
                else c.schema("request_candidate"),
            ),
        },
        check_schema_metadata=candidate_schema is not None,
    )
    executions = [
        {
            "request_execution_id": item.execution_id.hex(),
            "query_semantic_id": key.hex(),
            "target_sha256": item.target_sha.hex()
            if item.target_sha is not None
            else None,
            "status": outcomes[key].status,
            "reason": outcomes[key].reason,
            "attempts": outcomes[key].attempts,
            "evidence": outcomes[key].evidence,
            "response_sha256": _hex(outcomes[key].response_sha),
        }
        for key, item in work.items()
    ]
    run._publish_once(
        root / "request-executions.json",
        {"executions": executions, **(projection_labels or {})},
    )
    summary = {
        "response_origin": mode,
        "source_rows": sum(statuses.values()),
        "request_links": sum(link_statuses.values()),
        "row_statuses": dict(statuses),
        "request_link_statuses": dict(link_statuses),
        "selected_semantic_requests": len(work),
        "candidate_rows": len(candidates),
        "candidate_coordinates": "UNVERIFIED",
        **(projection_labels or {}),
    }
    run._publish_once(
        root / "manifest.json",
        {
            "binding": binding,
            "offline_snapshot": str(snapshot.root),
            "raw_evidence_root": str(evidence_root),
            "source_manifests": source_manifests,
            "request_executions_sha256": run._sha(root / "request-executions.json"),
            "candidate_artifacts": candidate_part,
            "summary": summary,
            **(
                {"interval_closure_sha256": interval_closure_sha256}
                if interval_closure_sha256 is not None
                else {}
            ),
        },
    )
    return summary


def _execute(
    planned: Planned,
    output: Path,
    mode: ResponseMode,
    *,
    fixture: bool = False,
    driver: capture.Driver | None = None,
    replay: capture.Replay | None = None,
    authorize_replay: Callable[[bytes, bytes], bytes] | None = None,
    runner: Runner | None = None,
) -> Row:
    reject_holdout(output)
    if output.is_symlink():
        raise DeliveryError("RESPONSE_OUTPUT_SYMLINK_PROHIBITED")
    root = output.resolve()
    reject_holdout(root)
    evidence_root = replay.root.resolve(strict=True) if replay is not None else root
    for protected in (
        (planned.snapshot.root, evidence_root) if replay else (planned.snapshot.root,)
    ):
        reject_holdout(protected)
        if root.is_relative_to(protected) or protected.is_relative_to(root):
            raise DeliveryError("RESPONSE_REQUIRES_SEPARATE_OUTPUT")
    replay_receipt = None
    if mode == ResponseMode.REPLAYED_REAL and not fixture:
        if authorize_replay is None or replay is None:
            raise DeliveryError("RESPONSE_REPLAY_AUTHORIZATION_REQUIRED")
        replay_receipt = c.digest(
            authorize_replay(
                planned.workload_sha256, bytes.fromhex(replay.index_sha256)
            )
        ).hex()
    origin = capture.FIXTURE_ORIGIN if fixture else str(mode)
    binding: Row = {
        "version": VERSION,
        "mode": mode,
        "response_origin": origin,
        "offline_snapshot_sha256": planned.snapshot.binding_sha256,
        "profile": planned.profile_binding,
        "profile_sha256": planned.profile_sha256,
        "workload_sha256": planned.workload_sha256.hex(),
        "replay_index_sha256": replay.index_sha256 if replay is not None else None,
        "replay_authorization_sha256": replay_receipt,
        "code_sha256": {
            name: run._sha(run.PACKAGE / name)
            for name in (
                "delivery_v01/response_snapshot.py",
                "delivery_v01/response_capture.py",
                "delivery_v01/responses.py",
                *tuple(
                    "preprocessing/stages/s12_" + module + ".py"
                    for module in (
                        "campaign",
                        "deployment",
                        "operations",
                        "response",
                        "retrieval_contract",
                        "runtime",
                        "storage",
                        "transport",
                    )
                ),
            )
        },
    }
    if runner is not None:
        binding["fresh_authority_sha256"] = runner.campaign["workload_authority_sha256"]
        binding["fresh_configuration_sha256"] = c.sha(c.canonical(runner.config)).hex()
    with run._registry(root, binding, status_only=False):
        closure = None
        if mode == ResponseMode.FRESH_SERVICE_CALL and runner is not None:
            outcomes, closure = runner.capture(root, planned)
            if closure is None:
                return {
                    "response_publication": "AWAITING_REVIEWED_CLOSURE",
                    "selected_semantic_requests": len(planned.work),
                }
        elif mode == ResponseMode.FRESH_SERVICE_CALL and fixture and driver is not None:
            outcomes = capture.capture(
                root,
                planned.workload_sha256,
                planned.snapshot.binding_sha256,
                planned.work,
                planned.profile,
                driver,
                origin,
            )
        elif mode == ResponseMode.REPLAYED_REAL and replay is not None:
            replay = capture.Replay(evidence_root, replay.index_sha256)
            index = replay.load(
                planned.profile_sha256,
                capture.FIXTURE_ORIGIN if fixture else ResponseMode.FRESH_SERVICE_CALL,
            )
            outcomes = {}
            for key, item in planned.work.items():
                entry = index.get(item.execution_id.hex())
                if item.target is None:
                    outcomes[key] = capture.Outcome(
                        Status.PROCESSING_FAILURE, "REQUEST_TARGET_TOO_LARGE"
                    )
                elif entry is not None:
                    outcomes[key] = replay.adopt(entry, item, planned.profile)
                else:
                    outcomes[key] = capture.Outcome(
                        reason="NO_COMPATIBLE_RETAINED_CAPTURE"
                    )
        else:
            raise DeliveryError("RESPONSE_MODE_OR_DRIVER_INVALID")
        return _publish(
            root,
            planned.snapshot,
            planned.work,
            binding,
            outcomes,
            evidence_root=evidence_root,
            interval_closure_sha256=closure,
        )


def execute_fresh(
    offline_root: Path,
    offline_manifest_sha256: str,
    output: Path,
    profile: capture.Profile,
    request_budget: int,
    controls: Runner,
) -> Row:
    """Use only the installed scope-specific Stage 12 runner."""
    _require_protected_runtime()
    from ..preprocessing.stages.s12_v01_runner import Runner

    if type(controls) is not Runner:
        raise DeliveryError("AUTHORIZED_LIVE_STAGE12_RUNNER_NOT_CONNECTED")
    return controls.execute(
        offline_root, offline_manifest_sha256, output, profile, request_budget
    )


def execute_replay(
    offline_root: Path,
    offline_manifest_sha256: str,
    output: Path,
    profile: capture.Profile,
    request_budget: int,
    replay: capture.Replay,
    authorize_replay: Callable[[bytes, bytes], bytes],
) -> Row:
    _require_protected_runtime()
    if profile.routing.origin != "https://geocode.safe-frankfurt.de":
        raise DeliveryError("RESPONSE_REPLAY_REQUIRES_SAFE_ORIGIN")
    planned = _plan(
        offline_root, offline_manifest_sha256, profile, request_budget, STAGE1_SCOPE
    )
    return _execute(
        planned,
        output,
        ResponseMode.REPLAYED_REAL,
        replay=replay,
        authorize_replay=authorize_replay,
    )


def execute_fixture(
    offline_root: Path,
    offline_manifest_sha256: str,
    output: Path,
    profile: capture.Profile,
    request_budget: int,
    *,
    driver: capture.Driver | None = None,
    replay: capture.Replay | None = None,
) -> Row:
    """Synthetic snapshots have a separate provenance label in both paths."""
    if (driver is None) == (replay is None):
        raise DeliveryError("EXACTLY_ONE_FIXTURE_RESPONSE_SOURCE_REQUIRED")
    planned = _plan(
        offline_root, offline_manifest_sha256, profile, request_budget, SYNTHETIC_SCOPE
    )
    mode = (
        ResponseMode.FRESH_SERVICE_CALL
        if driver is not None
        else ResponseMode.REPLAYED_REAL
    )
    return _execute(planned, output, mode, fixture=True, driver=driver, replay=replay)
