"""Produce inspectable capture and replay from the two fixed synthetic sources."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import defaultdict
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq

from ..preprocessing.stages import s12_deployment as deployment
from ..preprocessing.stages import s12_operations as ops
from ..preprocessing.stages import s12_retrieval_contract as contract
from ..preprocessing.stages import s12_transport as transport
from . import response_capture as capture
from . import response_snapshot as snapshot
from . import responses, run
from .__main__ import example_plan
from .inputs import SYNTHETIC_SCOPE, DeliveryError, Row, private_file, reject_holdout
from .model import ResponseMode, Status, json_text

FIXTURE_EVIDENCE = contract.sha(b"v0.1 synthetic response demonstration v1")


def _profile() -> capture.Profile:
    cores = {
        kind: {
            **dict.fromkeys(fields, "SYNTHETIC_RESPONSE_DEMO"),
            "schema_version": deployment.VERSIONS[kind],
        }
        for kind, fields in deployment.CORE_KEYS.items()
    }
    return capture.Profile(
        deployment.content_identity(
            cores["index"], cores["effective"], cores["deployment"]
        ),
        transport.TransportProfile(
            "https://synthetic.invalid", "127.0.0.1", FIXTURE_EVIDENCE, 8192, 16384
        ),
        2,
        frozenset({"address"}),
        frozenset({"synthetic"}),
        operations=ops.Operations(max_attempts=1),
    )


def _fixture_driver(
    planned: responses.Planned, dispatches: list[bytes]
) -> capture.Driver:
    targets = {work.target for work in planned.work.values()}
    clock = 0

    def authorize(workload: bytes) -> bytes:
        if workload != planned.workload_sha256:
            raise DeliveryError("SYNTHETIC_DEMO_WORKLOAD_MISMATCH")
        return contract.sha(b"SYNTHETIC_DEMO_AUTHORIZATION\0" + workload)

    def fake_transport(target: bytes) -> transport.Capture:
        if target not in targets:
            raise DeliveryError("SYNTHETIC_DEMO_TARGET_MISMATCH")
        dispatches.append(target)
        features = []
        if b"text=fixture%20no%20result" not in target:
            for rank in (1, 2):
                features.append(
                    {
                        "type": "Feature",
                        "properties": {
                            "layer": "address",
                            "source": "synthetic",
                            "label": f"Synthetic candidate {rank}",
                        },
                        "geometry": {
                            "type": "Point",
                            "coordinates": [0.125 * rank, -0.25],
                        },
                    }
                )
        raw = json_text({"type": "FeatureCollection", "features": features}).encode()
        return transport.Capture(
            "VALIDATION_REQUIRED",
            "OK",
            200,
            "application/json",
            "identity",
            None,
            raw,
            len(raw),
            0,
        )

    def wait(milliseconds: int) -> None:
        nonlocal clock
        clock += milliseconds

    controls = capture.Controls(
        "1" * 40,
        FIXTURE_EVIDENCE,
        authorize,
        lambda: FIXTURE_EVIDENCE,
        lambda workload, attempts: contract.sha(
            b"SYNTHETIC_DEMO_CLOSURE\0" + workload + attempts
        ),
    )
    return capture.Driver(fake_transport, controls, lambda: clock, wait)


def _records(root: Path, receipt: Row, columns: list[str] | None = None) -> list[Row]:
    path = snapshot.inside(root, receipt["path"])
    private_file(path)
    if run._sha(path) != receipt["sha256"]:
        raise DeliveryError("SYNTHETIC_DEMO_ARTIFACT_HASH_MISMATCH")
    table = pq.ParquetFile(path, page_checksum_verification=True).read(columns=columns)
    if table.num_rows != receipt["records"]:
        raise DeliveryError("SYNTHETIC_DEMO_ARTIFACT_COUNT_MISMATCH")
    return list(table.to_pylist())


def _views(root: Path, names: list[str]) -> tuple[dict[str, Row], int]:
    manifest = json.loads(snapshot.read_checked(root, "manifest.json"))
    if manifest["summary"]["response_origin"] != capture.FIXTURE_ORIGIN:
        raise DeliveryError("SYNTHETIC_DEMO_ORIGIN_MISMATCH")
    candidates: dict[bytes, list[Row]] = defaultdict(list)
    for row in _records(root, manifest["candidate_artifacts"]["candidates"]):
        candidates[row["request_execution_id"]].append(
            {
                name: row[name]
                for name in ("rank", "longitude", "latitude", "layer", "label")
            }
        )
    views = {}
    files_by_execution: dict[bytes, set[str]] = defaultdict(set)
    for relative in manifest["source_manifests"]:
        source = json.loads(snapshot.read_checked(root, relative))
        name = source["source_file"]
        if name not in names or name in views:
            raise DeliveryError("SYNTHETIC_DEMO_SOURCE_MISMATCH")
        view_rows = []
        for chunk in source["chunks"]:
            rows = _records(
                root,
                chunk["rows"],
                [
                    "source_file",
                    "source_logical_record_number",
                    "stable_source_row_id_v1",
                    "id",
                    "postcode",
                    "processing_status",
                    "reason",
                ],
            )
            by_row = {row["source_logical_record_number"]: row for row in rows}
            for row in rows:
                row["stable_source_row_id_v1"] = row["stable_source_row_id_v1"].hex()
                row["requests"] = []
            for link in _records(root, chunk["request_map"]):
                row = by_row[link["source_logical_record_number"]]
                if (
                    row["source_file"] != name
                    or row["stable_source_row_id_v1"]
                    != link["stable_source_row_id_v1"].hex()
                ):
                    raise DeliveryError("SYNTHETIC_DEMO_ROW_LINK_MISMATCH")
                execution = link["request_execution_id"]
                if execution is None:
                    raise DeliveryError("SYNTHETIC_DEMO_EXECUTION_MISSING")
                files_by_execution[execution].add(name)
                row["requests"].append(
                    {
                        "representation": link["representation"],
                        "query_semantic_id": link["query_semantic_id"].hex(),
                        "request_execution_id": execution.hex(),
                        "processing_status": link["processing_status"],
                        "candidates": candidates.get(execution, []),
                    }
                )
            view_rows.extend(rows)
        if len(view_rows) != source["expected_source_rows"]:
            raise DeliveryError("SYNTHETIC_DEMO_ROW_COVERAGE_MISMATCH")
        views[name] = {
            "source_file": name,
            "coordinate_origin": capture.FIXTURE_ORIGIN,
            "rows": view_rows,
        }
    if set(views) != set(names):
        raise DeliveryError("SYNTHETIC_DEMO_SOURCE_MISMATCH")
    return views, sum(len(files) > 1 for files in files_by_execution.values())


def example(root: Path) -> Row:
    reject_holdout(root)
    if root.is_symlink():
        raise DeliveryError("SYNTHETIC_DEMO_ROOT_SYMLINK_PROHIBITED")
    root = root.resolve()
    reject_holdout(root)
    run._directory(root)
    marker = root / ".synthetic-response-demo-v1"
    if not marker.is_dir() and any(root.iterdir()):
        raise DeliveryError("SYNTHETIC_DEMO_REQUIRES_OWN_OUTPUT_DIRECTORY")

    fixtures = Path(__file__).resolve().parents[3] / "tests" / "fixtures"
    plan = replace(example_plan(fixtures), response_mode=ResponseMode.NONE)
    if any(source.path.resolve(strict=True) != source.path for source in plan.sources):
        raise DeliveryError("SYNTHETIC_FIXTURE_SYMLINK_PROHIBITED")
    # Reserve the demo root with a single directory creation. A crash
    # during its fsync leaves either an empty root or a complete marker.
    run._directory(marker)
    offline = root / "offline"
    run.execute(plan, offline)
    manifest_sha = run._sha(offline / "manifest.json")
    profile = _profile()
    budget = 4
    planned = responses._plan(offline, manifest_sha, profile, budget, SYNTHETIC_SCOPE)
    if len(planned.snapshot.requests) != budget:
        raise DeliveryError("SYNTHETIC_DEMO_REQUEST_COUNT_MISMATCH")
    dispatches: list[bytes] = []
    captured_root = root / "capture"
    result = responses.execute_fixture(
        offline,
        manifest_sha,
        captured_root,
        profile,
        budget,
        driver=_fixture_driver(planned, dispatches),
    )
    replayed_root = root / "replay"
    replay = capture.Replay(
        captured_root, run._sha(captured_root / "replay-index.json")
    )
    replay_result = responses.execute_fixture(
        offline,
        manifest_sha,
        replayed_root,
        profile,
        budget,
        replay=replay,
    )
    names = [source.source_file for source in plan.sources]
    views, shared = _views(replayed_root, names)
    if result != replay_result or (views, shared) != _views(captured_root, names):
        raise DeliveryError("SYNTHETIC_DEMO_REPLAY_MISMATCH")
    no_query = [
        row
        for view in views.values()
        for row in view["rows"]
        if row["processing_status"] == Status.NO_ELIGIBLE_QUERY and not row["requests"]
    ]
    if shared != 1 or len(no_query) != 1:
        raise DeliveryError("SYNTHETIC_DEMO_EXPECTED_EXAMPLES_MISSING")
    inspection = root / "inspect"
    run._directory(inspection)
    for name, view in views.items():
        run._publish_once(inspection / (name + ".json"), view)
    return {
        **result,
        "cross_file_shared_requests": shared,
        "fixture_dispatches_this_invocation": len(dispatches),
        "service_calls": 0,
        "offline_manifest": str(offline / "manifest.json"),
        "capture_manifest": str(captured_root / "manifest.json"),
        "replay_manifest": str(replayed_root / "manifest.json"),
        "per_file_candidates": [str(inspection / (name + ".json")) for name in names],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        print(json_text(example(args.run_dir)))
    except (DeliveryError, contract.Stage12Error, OSError, ValueError) as error:
        print(
            str(error)
            if isinstance(error, (DeliveryError, contract.Stage12Error))
            else "SYNTHETIC_DEMO_ARTIFACT_ERROR",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
