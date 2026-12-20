"""Parity, refusal and memory checks for disk-backed paired accumulation."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
import tracemalloc
from typing import Any

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.delivery_v01.model import Status
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.scoring_v01 import evaluation as ev
from safe_geocoding_pipeline.scoring_v01 import stream_evaluation as stream


def make_row(index: int, state: str = Status.CANDIDATES_RETURNED) -> ev.SourceRanking:
    source = (f"file-{index % 2}.csv", index + 1, index.to_bytes(32, "big"))
    execution, semantic = b"e" * 32, b"q" * 32
    requests = (
        {}
        if state == Status.NO_ELIGIBLE_QUERY
        else {semantic: ev.Request(semantic, execution, state, b"r" * 32)}
    )
    hits = (
        []
        if state != Status.CANDIDATES_RETURNED
        else [
            ev.Hit((execution, 2), 1, b"2" * 32, 1, 0),
            ev.Hit((execution, 1), 2, b"1" * 32, 2, 0),
        ]
    )
    return ev.SourceRanking(source, state, requests, hits)


def label(row: ev.SourceRanking, hit: ev.Hit, relevance: str) -> dict[str, Any]:
    return {
        **ev._source_record(row.source),
        "request_execution_id": hit.key[0].hex(),
        "pelias_rank": hit.key[1],
        "raw_feature_sha256": hit.feature_sha.hex(),
        "relevance": relevance,
    }


def example() -> tuple[list[ev.SourceRanking], dict[str, Any], dict[str, Any]]:
    rows = [
        make_row(0),
        make_row(1),
        make_row(2, Status.NO_ELIGIBLE_QUERY),
        make_row(3, Status.NO_RETURNED_RESULT),
        make_row(4, Status.NOT_YET_PROCESSED),
    ]
    # Distinct failed/empty responses do not falsely reuse the successful execution.
    for i in (3, 4):
        request = next(iter(rows[i].requests.values()))
        rows[i].requests[request.semantic] = ev.Request(
            request.semantic,
            i.to_bytes(32, "big") if i == 3 else None,
            request.status,
            b"z" * 32 if i == 3 else None,
        )
    labels = {
        "labels": [
            label(rows[0], rows[0].hits[0], ev.RELEVANT),
            label(rows[0], rows[0].hits[1], ev.NOT_RELEVANT),
            label(rows[1], rows[1].hits[0], ev.UNKNOWN),
            label(rows[1], rows[1].hits[1], ev.AMBIGUOUS),
        ]
    }
    plan = {
        "primary_queries": [
            {
                **ev._source_record(r.source),
                "query_semantic_id": next(iter(r.requests)).hex(),
            }
            for r in rows
            if r.requests
        ]
    }
    return rows, labels, plan


def evaluate(
    tmp_path: Path,
    rows: list[ev.SourceRanking],
    labels: dict[str, Any],
    plan: dict[str, Any],
) -> dict[str, Any]:
    tmp_path.chmod(0o700)
    requests: list[dict[str, Any]] = []
    sources: list[dict[str, Any]] = []
    report = stream.compare_stream(
        iter(reversed(rows)),
        iter(labels["labels"]),
        iter(plan["primary_queries"]),
        [2],
        {"version": "SYNTHETIC_TEST"},
        scratch=tmp_path / "evaluation.sqlite",
        request_writer=requests.append,
        source_writer=sources.append,
        expected_sources=len(rows),
        population_scope=b2.SYNTHETIC,
    )
    assert report["request_level"]["units"] == report["source_row_level"]["units"] == []
    report["request_level"]["units"] = requests
    report["source_row_level"]["units"] = sources
    assert (tmp_path / "evaluation.sqlite").stat().st_mode & 0o777 == 0o600
    return report


def test_exact_report_and_order_match_original(tmp_path: Path) -> None:
    rows, labels, plan = example()
    expected = ev._compare_rankings(
        {r.source: r for r in rows}, labels, plan, [2], {"version": "SYNTHETIC_TEST"}
    )
    assert evaluate(tmp_path, rows, labels, plan) == expected


@pytest.mark.parametrize(
    "fault",
    [
        "duplicate-source",
        "duplicate-label",
        "orphan-label",
        "feature",
        "unknown-label",
        "primary-duplicate",
        "primary-orphan",
        "primary-request",
        "shared-execution",
        "totality",
    ],
)
def test_invalid_evidence_matches_existing_refusal(tmp_path: Path, fault: str) -> None:
    rows, labels, plan = example()
    if fault == "duplicate-source":
        rows.append(rows[0])
    elif fault == "duplicate-label":
        labels["labels"].append(labels["labels"][0])
    elif fault == "orphan-label":
        labels["labels"][0]["source_file"] = "absent.csv"
    elif fault == "feature":
        labels["labels"][0]["raw_feature_sha256"] = "00" * 32
    elif fault == "unknown-label":
        labels["labels"][0]["relevance"] = "INVENTED"
    elif fault == "primary-duplicate":
        plan["primary_queries"].append(plan["primary_queries"][0])
    elif fault == "primary-orphan":
        plan["primary_queries"][0]["source_file"] = "absent.csv"
    elif fault == "primary-request":
        plan["primary_queries"][0]["query_semantic_id"] = "00" * 32
    elif fault == "shared-execution":
        rows[1].hits[0] = ev.Hit(rows[1].hits[0].key, 1, b"0" * 32, 1, 0)
        labels["labels"] = labels["labels"][:2]
    elif fault == "totality":
        rows.pop(0)
    with pytest.raises(DeliveryError) as streamed:
        evaluate(tmp_path, rows, labels, plan)
    if fault != "duplicate-source":
        with pytest.raises(DeliveryError) as original:
            ev._compare_rankings({r.source: r for r in rows}, labels, plan, [2], {})
        assert str(streamed.value) == str(original.value)


@pytest.mark.parametrize(
    "fault", ["writer", "reader", "count", "depth", "scope", "existing", "symlink"]
)
def test_failure_never_returns_completed_aggregate(tmp_path: Path, fault: str) -> None:
    tmp_path.chmod(0o700)
    rows, labels, plan = example()
    calls: list[int] = []

    def write(row: dict[str, Any]) -> None:
        calls.append(1)
        if fault == "writer":
            raise RuntimeError("synthetic writer failure")

    def read() -> Any:
        yield rows[0]
        if fault == "reader":
            raise RuntimeError("synthetic reader failure")
        yield from rows[1:]

    scratch = tmp_path / "evaluation.sqlite"
    if fault == "existing":
        scratch.write_bytes(b"preserved original")
    if fault == "symlink":
        (tmp_path / "original").write_bytes(b"preserved original")
        scratch.symlink_to(tmp_path / "original")
    with pytest.raises((RuntimeError, ValueError, FileExistsError)):
        stream.compare_stream(
            read(),
            labels["labels"],
            plan["primary_queries"],
            [1] if fault == "depth" else [2],
            {},
            scratch=scratch,
            request_writer=write,
            source_writer=write,
            expected_sources=99 if fault == "count" else len(rows),
            population_scope=b2.DEVELOPMENT if fault == "scope" else b2.SYNTHETIC,
        )
    if fault == "scope":
        assert not scratch.exists() and not calls
    if fault in ("existing", "symlink"):
        assert scratch.read_bytes() == b"preserved original"


def test_empty_population_parity(tmp_path: Path) -> None:
    assert evaluate(
        tmp_path, [], {"labels": []}, {"primary_queries": []}
    ) == ev._compare_rankings(
        {}, {"labels": []}, {"primary_queries": []}, [2], {"version": "SYNTHETIC_TEST"}
    )


def test_many_distinct_occurrences_are_kept_on_disk(tmp_path: Path) -> None:
    tmp_path.chmod(0o700)
    seen = [0, 0]

    def sink(kind: int) -> Any:
        def write(row: dict[str, Any]) -> None:
            seen[kind] += 1

        return write

    tracemalloc.start()
    try:
        report = stream.compare_stream(
            (make_row(i, Status.NO_ELIGIBLE_QUERY) for i in range(12000)),
            [],
            [],
            [2],
            {},
            scratch=tmp_path / "evaluation.sqlite",
            request_writer=sink(0),
            source_writer=sink(1),
            expected_sources=12000,
            population_scope=b2.SYNTHETIC,
        )
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 6 * 2**20
    assert seen == [0, 12000]
    assert report["source_row_level"]["stage13_retrieval"]["outcomes"] == {
        "NO_QUERY": 12000
    }
    assert report["request_level"]["unique_request_executions"] == 0


def test_shared_execution_changes_are_checked_after_full_input(tmp_path: Path) -> None:
    rows, labels, plan = example()
    # Execution metadata must stay consistent even if both source judgments exist.
    r = next(iter(rows[1].requests.values()))
    rows[1].requests[r.semantic] = ev.Request(
        r.semantic, r.execution, r.status, b"x" * 32
    )
    with pytest.raises(DeliveryError, match="SHARED_EXECUTION_BINDING"):
        evaluate(tmp_path, rows, labels, plan)


def test_input_objects_remain_unchanged(tmp_path: Path) -> None:
    inputs = example()
    before = deepcopy(inputs)
    evaluate(tmp_path, *inputs)
    assert inputs == before


def test_distinct_requests_and_label_index_remain_bounded(tmp_path: Path) -> None:
    tmp_path.chmod(0o700)
    total = 6000
    counts = [0, 0]

    def row(index: int) -> ev.SourceRanking:
        value = make_row(index)
        execution = index.to_bytes(32, "big")
        semantic = (index + 20000).to_bytes(32, "big")
        value.requests = {
            semantic: ev.Request(
                semantic, execution, Status.CANDIDATES_RETURNED, b"r" * 32
            )
        }
        value.hits = [ev.Hit((execution, 1), 1, b"1" * 32, 1, 0)]
        return value

    def write_request(value: dict[str, Any]) -> None:
        counts[0] += 1

    def write_source(value: dict[str, Any]) -> None:
        counts[1] += 1

    tracemalloc.start()
    try:
        report = stream.compare_stream(
            (row(i) for i in range(total)),
            (label(row(i), row(i).hits[0], ev.RELEVANT) for i in range(total)),
            (
                {
                    **ev._source_record(row(i).source),
                    "query_semantic_id": next(iter(row(i).requests)).hex(),
                }
                for i in range(total)
            ),
            [2],
            {},
            scratch=tmp_path / "evaluation.sqlite",
            request_writer=write_request,
            source_writer=write_source,
            expected_sources=total,
            population_scope=b2.SYNTHETIC,
        )
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 6 * 2**20
    assert counts == [total, total]
    assert report["request_level"]["unique_request_executions"] == total
    assert report["request_level"]["unique_semantic_requests"] == total
    assert (
        report["source_row_level"]["paired_first_relevant_reciprocal_rank"][
            "stage13_mean"
        ]
        == "1"
    )


@pytest.mark.parametrize(
    "which", ["score-child", "evaluation-original", "parent", "mutual", "alias"]
)
def test_stream_scratch_cannot_overlap_originals(tmp_path: Path, which: str) -> None:
    from safe_geocoding_pipeline.scoring_v01 import development_evaluation as adapter

    original = tmp_path / "original"
    original.mkdir()
    payload = original / "pinned.json"
    payload.write_bytes(b"original evidence")
    score, evaluation = tmp_path / "score", tmp_path / "evaluation.sqlite"
    if which == "score-child":
        score = original / "score"
    elif which == "evaluation-original":
        evaluation = payload
    elif which == "parent":
        score = tmp_path
    elif which == "mutual":
        evaluation = score / "evaluation.sqlite"
    elif which == "alias":
        alias = tmp_path / "alias"
        alias.symlink_to(original, target_is_directory=True)
        score = alias / "score"
    with pytest.raises(DeliveryError, match="SCRATCH_OVERLAP"):
        adapter._scratch_separation(score, evaluation, (original,))
    assert payload.read_bytes() == b"original evidence"
    assert not (original / "score").exists()


def test_fixture_document_limit_is_checked_before_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from safe_geocoding_pipeline.scoring_v01 import development_evaluation as adapter

    document = tmp_path / "oversized.json"
    with document.open("wb") as handle:
        handle.truncate(adapter.MAX_FIXTURE_DOCUMENT_BYTES + 1)
    document.chmod(0o600)

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("oversized fixture entered whole document read")

    # String target: the adapter's private os import is not a public export.
    monkeypatch.setattr(f"{adapter.__name__}.os.fdopen", forbidden)
    with pytest.raises(DeliveryError, match="FIXTURE_DOCUMENT_LIMIT"):
        adapter._fixture_document(document, "0" * 64)


def test_fixture_document_ceiling_and_hash_are_exact(tmp_path: Path) -> None:
    from safe_geocoding_pipeline.scoring_v01 import development_evaluation as adapter

    raw = b'{"fixture":true}' + b" " * (adapter.MAX_FIXTURE_DOCUMENT_BYTES - 16)
    assert len(raw) == adapter.MAX_FIXTURE_DOCUMENT_BYTES
    document = tmp_path / "fixture.json"
    document.write_bytes(raw)
    document.chmod(0o600)
    assert adapter._fixture_document(document, b2.sha(raw).hex()) == {"fixture": True}
    with pytest.raises(DeliveryError, match="INPUT_HASH_MISMATCH"):
        adapter._fixture_document(document, "0" * 64)
