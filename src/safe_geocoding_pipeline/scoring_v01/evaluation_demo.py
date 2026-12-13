"""Build the hand-checkable paired evaluation fixture with no service access."""

from __future__ import annotations

import csv
import json
from dataclasses import replace
from pathlib import Path

from ..delivery_v01 import demo_responses, response_capture as capture
from ..delivery_v01 import response_snapshot as snapshot
from ..delivery_v01 import responses, run
from ..delivery_v01.inputs import (
    SYNTHETIC_SCOPE,
    DeliveryError,
    Row,
    Source,
    reject_holdout,
)
from ..delivery_v01.model import Plan, ResponseMode, json_text
from ..preprocessing.stages import s11_semantic_contract as semantic
from ..preprocessing.stages import s12_transport as transport
from ..raw_csv import SOURCE_COLUMNS
from . import delivery, evaluation
from .demo import _feature

# Responses contain no relevance labels. The labels are independently authored
# in a separate fixture, keyed by source ID and candidate GID.
REPLIES = {
    "fixture promoted": [
        ("promoted:other-country", {"country_a": "AUT"}),
        (
            "promoted:correct-site",
            {"country_a": "DEU", "locality": "Teststadt", "postalcode": "01234"},
        ),
    ],
    "fixture demoted": [
        ("demoted:correct-site", {"country_a": "DEU"}),
        (
            "demoted:other-building",
            {"country_a": "DEU", "locality": "Teststadt", "postalcode": "01234"},
        ),
    ],
    "fixture adjudicated-none": [
        ("adjudicated-none:other-site", {"country_a": "DEU"}),
        ("adjudicated-none:other-building", {"country_a": "DEU"}),
    ],
    "fixture unresolved": [
        ("unresolved:unknown-site", {"country_a": "DEU"}),
        ("unresolved:ambiguous-site", {"country_a": "DEU"}),
        ("unresolved:unjudged-site", {"country_a": "DEU"}),
    ],
    "fixture zero": [],
    "fixture cross-query": [("cross-query:other-building", {"country_a": "DEU"})],
    "fixture secondary": [
        (
            "cross-query:correct-site",
            {"country_a": "DEU", "locality": "Teststadt", "postalcode": "01234"},
        ),
    ],
}


def _driver(planned: responses.Planned) -> capture.Driver:
    by_target = {
        work.target: REPLIES[
            semantic.decode_core(planned.snapshot.requests[key])["text"]
        ]
        for key, work in planned.work.items()
    }

    def fake(target: bytes) -> transport.Capture:
        features = [
            _feature("address", {"gid": "synthetic:" + gid, **properties})
            for gid, properties in by_target[target]
        ]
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

    fixture = demo_responses._fixture_driver(planned, [])
    return replace(fixture, dispatch=fake)


def _annotations(
    planned: responses.Planned, stage12: Path
) -> tuple[list[Row], list[Row]]:
    path = (
        Path(__file__).resolve().parents[3]
        / "tests"
        / "fixtures"
        / "stage13_evaluation_relevance.json"
    )
    truth = json.loads(path.read_bytes())
    manifest = json.loads(snapshot.read_checked(stage12, "manifest.json"))
    candidates = demo_responses._records(
        stage12, manifest["candidate_artifacts"]["candidates"]
    )
    by_execution: dict[bytes, list[Row]] = {}
    for candidate in candidates:
        by_execution.setdefault(candidate["request_execution_id"], []).append(candidate)
    labels = []
    primaries = []
    seen = set()
    for _, _, rows, links in snapshot.chunks(planned.snapshot):
        by_row = {row["source_logical_record_number"]: row for row in rows}
        for link in links:
            key = link["query_semantic_id"]
            row = by_row[link["source_logical_record_number"]]
            source = evaluation._source_record(delivery._source_key(row))
            # The demo predeclares STANDARD as its primary-query rule. No
            # rankings or score fields are available to this annotation step.
            if link["representation"] == "STANDARD":
                primaries.append({**source, "query_semantic_id": key.hex()})
            execution = planned.work[key].execution_id
            for candidate in by_execution.get(execution, []):
                gid = candidate["gid"]
                label = truth.get(row["id"], {}).get(gid)
                if label is not None:
                    labels.append(
                        {
                            **source,
                            "request_execution_id": execution.hex(),
                            "pelias_rank": candidate["rank"],
                            "raw_feature_sha256": candidate["raw_feature_sha256"].hex(),
                            "relevance": label,
                        }
                    )
                    seen.add((row["id"], gid))
    if seen != {(row, gid) for row, members in truth.items() for gid in members}:
        raise DeliveryError("STAGE13_EVAL_DEMO_LABEL_TARGET_INVALID")
    return labels, primaries


def example(root: Path) -> Row:
    reject_holdout(root)
    if root.is_symlink() or root.exists():
        raise DeliveryError("STAGE13_EVAL_DEMO_REQUIRES_FRESH_DIRECTORY")
    root = root.resolve()
    reject_holdout(root)
    root.mkdir(mode=0o700)
    path = root / "synthetic_evaluation.csv"
    cases = (
        "promoted",
        "demoted",
        "adjudicated-none",
        "unresolved",
        "zero",
        "cross-query",
        "no-query",
    )
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=SOURCE_COLUMNS)
        writer.writeheader()
        for case in cases:
            writer.writerow(
                {
                    "id": case,
                    "street_address_line_1": ""
                    if case == "no-query"
                    else "Fixture " + case,
                    "street_address_line_1_native": "Fixture secondary"
                    if case == "cross-query"
                    else "",
                    "postcode": "01234",
                    "city": "Teststadt",
                    "country_iso_code": "DE",
                }
            )
    digest = run._sha(path)
    offline = root / "offline"
    run.execute(
        Plan(
            (Source(path.name, digest, len(cases), path, digest),),
            SYNTHETIC_SCOPE,
            ResponseMode.NONE,
            ("DE",),
            chunk_rows=2,
        ),
        offline,
    )
    offline_sha = run._sha(offline / "manifest.json")
    profile = replace(demo_responses._profile(), result_limit=3)
    budget = len(REPLIES)
    planned = responses._plan(offline, offline_sha, profile, budget, SYNTHETIC_SCOPE)
    stage12 = root / "stage12"
    responses.execute_fixture(
        offline, offline_sha, stage12, profile, budget, driver=_driver(planned)
    )
    label_rows, primaries = _annotations(planned, stage12)
    ranking = root / "stage13"
    manifest = delivery.execute(
        offline,
        offline_sha,
        stage12,
        run._sha(stage12 / "manifest.json"),
        run._sha(stage12 / "campaign" / "closure.json"),
        ranking,
    )
    binding = {
        "stage12_projection_id": manifest["stage12_projection"]["projection_id"],
        "offline_manifest_sha256": offline_sha,
    }
    labels_path, plan_path = root / "labels.json", root / "plan.json"
    run._publish_once(
        labels_path,
        {
            **binding,
            "version": evaluation.LABELS_VERSION,
            "labels": label_rows,
        },
    )
    run._publish_once(
        plan_path,
        {
            **binding,
            "version": evaluation.PLAN_VERSION,
            "top_k": [2],
            "primary_queries": primaries,
        },
    )
    report = evaluation.compare(
        ranking,
        run._sha(ranking / "manifest.json"),
        labels_path,
        run._sha(labels_path),
        plan_path,
        run._sha(plan_path),
    )
    report_path = root / "report.json"
    run._publish_once(report_path, report)
    return {
        "report": str(report_path),
        "request_level": {
            key: value
            for key, value in report["request_level"].items()
            if key != "units"
        },
        "source_row_level": {
            key: value
            for key, value in report["source_row_level"].items()
            if key != "units"
        },
    }
