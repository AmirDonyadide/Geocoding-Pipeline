"""Hand-calculated acceptance checks for the Stage 13 paired evaluator."""

from __future__ import annotations

from pathlib import Path
from typing import Any
import json
import socket

import pytest

from safe_geocoding_pipeline.delivery_v01 import run
from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.delivery_v01.model import Status, json_text
from safe_geocoding_pipeline.preprocessing.stages import s12_transport as transport
from safe_geocoding_pipeline.scoring_v01 import evaluation as ev
from safe_geocoding_pipeline.scoring_v01.__main__ import main


@pytest.fixture
def example(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> tuple[Path, Any]:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("fixture entered a network or credential port")

    for obj, name in (
        (socket.socket, "connect"),
        (socket, "create_connection"),
        (transport, "send"),
        (transport.Secret, "runtime"),
    ):
        monkeypatch.setattr(obj, name, forbidden)
    path = tmp_path / "example"
    assert main(["evaluation-demo", "--run-dir", str(path)]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["report"] == str(path / "report.json")
    return path, json.loads((path / "report.json").read_bytes())


def test_independent_hand_calculation_and_existing_ranking_entrypoint(
    example: tuple[Path, Any],
    capsys: pytest.CaptureFixture[str],
) -> None:
    path, report = example
    requests = report["request_level"]
    rows = report["source_row_level"]
    assert (
        requests["unique_request_executions"]
        == requests["unique_semantic_requests"]
        == 7
    )
    assert requests["processing_status_counts"] == {
        "CANDIDATES_RETURNED": 6,
        "NO_RETURNED_RESULT": 1,
    }
    oracle = requests["stage13_retrieval"]
    assert oracle == requests["pelias_retrieval"]
    assert oracle["units"] == 7
    assert (
        oracle["known_relevant"] == 3 and oracle["known_availability_denominator"] == 6
    )
    assert oracle["outcomes"] == {
        "NO_RELEVANT_ADJUDICATED": 2,
        "RELEVANCE_UNRESOLVED": 1,
        "RELEVANT_RETRIEVED": 3,
        "ZERO_RESULTS": 1,
    }
    assert requests["label_counts"] == {
        "RELEVANT": 3,
        "NOT_RELEVANT": 5,
        "UNKNOWN": 1,
        "AMBIGUOUS": 1,
        "UNJUDGED": 1,
    }
    assert requests["paired_first_relevant_reciprocal_rank"] == {
        "paired_denominator": 3,
        "unresolved_pairs": 0,
        "pelias_sum": "5/2",
        "stage13_sum": "5/2",
        "pelias_mean": "5/6",
        "stage13_mean": "5/6",
        "mean_paired_change": "0",
        "improved": 1,
        "demoted": 1,
        "tied": 1,
    }
    assert (
        requests["paired_top_k"]["1"]["pelias_mean"]
        == (requests["paired_top_k"]["1"]["stage13_mean"])
        == "2/3"
    )
    assert requests["paired_top_k"]["2"]["stage13_mean"] == "1"
    assert rows["processing_status_counts"]["NO_ELIGIBLE_QUERY"] == 1
    assert rows["pelias_retrieval"]["known_relevant"] == 2
    assert rows["stage13_retrieval"]["known_relevant"] == 3
    assert rows["pelias_retrieval"]["known_availability_denominator"] == 5
    assert rows["stage13_retrieval"]["known_availability_denominator"] == 5
    assert rows["stage13_retrieval"]["outcomes"]["NO_QUERY"] == 1
    assert rows["paired_first_relevant_reciprocal_rank"]["paired_denominator"] == 2
    assert (
        rows["paired_first_relevant_reciprocal_rank"]["pelias_mean"]
        == (rows["paired_first_relevant_reciprocal_rank"]["stage13_mean"])
        == "3/4"
    )
    a, b = rows["units"][:2]
    assert (a["pelias_first_relevant_rank"], a["stage13_first_relevant_rank"]) == (2, 1)
    assert (b["pelias_first_relevant_rank"], b["stage13_first_relevant_rank"]) == (1, 2)
    cross = rows["units"][5]
    assert (cross["pelias_oracle"], cross["stage13_oracle"]) == (
        "NO_RELEVANT_ADJUDICATED",
        "RELEVANT_RETRIEVED",
    )
    assert requests["ranking_diagnostics"]["pelias_top1_with_strong_contradiction"] == 1
    assert (
        requests["ranking_diagnostics"]["stage13_top1_with_strong_contradiction"] == 0
    )
    assert (
        main(
            [
                "evaluate",
                "--ranking",
                str(path / "stage13"),
                "--ranking-sha256",
                run._sha(path / "stage13" / "manifest.json"),
                "--labels",
                str(path / "labels.json"),
                "--labels-sha256",
                run._sha(path / "labels.json"),
                "--plan",
                str(path / "plan.json"),
                "--plan-sha256",
                run._sha(path / "plan.json"),
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out) == report


def test_unknown_ahead_of_relevant_leaves_exact_rank_unresolved() -> None:
    first = ev.Hit((b"a", 1), 2, b"u", 1, 0)
    second = ev.Hit((b"a", 2), 1, b"r", 1, 0)
    labels = {first.key: ev.UNJUDGED, second.key: ev.RELEVANT}
    results = ev.Results(top={1: ev.PairMetric(), 2: ev.PairMetric()})
    results.add(
        {},
        [second, first],
        [first, second],
        [Status.CANDIDATES_RETURNED],
        [Status.CANDIDATES_RETURNED],
        lambda hit: labels[hit.key],
    )
    report = results.report()
    assert report["pelias_retrieval"]["known_relevant"] == 1
    assert report["stage13_retrieval"]["known_relevant"] == 1
    assert report["paired_first_relevant_reciprocal_rank"]["paired_denominator"] == 0
    assert report["paired_first_relevant_reciprocal_rank"]["unresolved_pairs"] == 1
    assert report["paired_first_relevant_reciprocal_rank"]["pelias_mean"] is None
    assert report["paired_top_k"]["1"]["unresolved_pairs"] == 1
    assert report["paired_top_k"]["2"]["paired_denominator"] == 1
    assert report["paired_top_k"]["2"]["stage13_mean"] == "1"


def test_failure_pending_and_unjudged_distinct_from_known_absence() -> None:
    assert ev._oracle(
        [ev.NOT_RELEVANT], [Status.CANDIDATES_RETURNED, Status.UNKNOWN_DELIVERY]
    ) == ("INCOMPLETE_RETRIEVAL")
    assert ev._oracle([], [Status.NOT_YET_PROCESSED]) == "INCOMPLETE_RETRIEVAL"
    assert (
        ev._oracle([ev.UNJUDGED], [Status.CANDIDATES_RETURNED])
        == "RELEVANCE_UNRESOLVED"
    )
    assert (
        ev._oracle([ev.NOT_RELEVANT], [Status.CANDIDATES_RETURNED])
        == "NO_RELEVANT_ADJUDICATED"
    )
    assert ev._oracle([], [Status.NO_RETURNED_RESULT]) == "ZERO_RESULTS"
    assert ev._oracle([], []) == "NO_QUERY"


@pytest.mark.parametrize(
    "change", ["duplicate", "orphan", "wrong_projection", "primary"]
)
def test_input_binding_rejects_bad_label_and_primary_keys(example: tuple[Path, Any], change: str) -> None:
    path, _ = example
    labels_path, plan_path = path / "labels.json", path / "plan.json"
    labels, plan = (
        json.loads(labels_path.read_bytes()),
        json.loads(plan_path.read_bytes()),
    )
    match = "LABEL_KEY_INVALID"
    if change == "duplicate":
        labels["labels"].append(labels["labels"][0])
    elif change == "orphan":
        labels["labels"][0]["source_file"] = "another-synthetic-file"
    elif change == "wrong_projection":
        labels["stage12_projection_id"] = "0" * 64
        match = "LABEL_OR_PLAN_BINDING_INVALID"
    else:
        plan["primary_queries"][0]["query_semantic_id"] = "0" * 64
        match = "PRIMARY_QUERY_INVALID"
    labels_path.write_text(json_text(labels))
    plan_path.write_text(json_text(plan))
    with pytest.raises(DeliveryError, match=match):
        ev.compare(
            path / "stage13",
            run._sha(path / "stage13" / "manifest.json"),
            labels_path,
            run._sha(labels_path),
            plan_path,
            run._sha(plan_path),
        )
