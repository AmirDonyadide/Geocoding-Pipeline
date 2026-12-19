"""Synthetic-only parity and streaming checks for the descriptive adapter."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_calibration as cal
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b
from safe_geocoding_pipeline.preprocessing.stages import s12_response as response
from safe_geocoding_pipeline.preprocessing.stages import s12b_calibration_report as report
from stage12_b2_synthetic import World
from stage12_synthetic import body
from test_stage12_b2_calibration import memory_observations


def _arguments(world: World, rows: list[Any]) -> dict[str, Any]:
    return {
        "window_hash": world.window_hash,
        "selection_hash": world.selection_hash,
        "authority": world.gate,
        "comparison_writer": rows.append,
    }


@pytest.mark.parametrize("mutation", [None, "tail_beyond_C", "repeat_difference", "paired_loss"])
def test_report_preserves_real_evaluator_rows_and_scientific_result(
    tmp_path: Path, mutation: str | None
) -> None:
    world = World(tmp_path)
    observations = memory_observations(world, world.selection, mutation)
    original_rows: list[Any] = []
    baseline = cal.evaluate(
        world.catalog, world.selection, observations, **_arguments(world, original_rows)
    )
    rows: list[Any] = []
    result, summary = report.evaluate_with_report(
        world.catalog, world.selection, observations, **_arguments(world, rows)
    )
    assert result == baseline
    assert rows == original_rows
    assert b.digest(rows) == summary["comparison_inventory_sha256"]
    assert b.digest(result) == summary["adequacy_result_sha256"]
    assert summary["comparison_rows"] == len(rows)
    assert summary["full_C_contexts"] == 2
    assert summary["full_C_contexts_with_candidates"] == 2
    assert summary["full_C_contexts_with_valid_empty_response"] == 0
    assert summary["scientific_N_selected"] is False
    for cell in summary["context_evidence_counts"]:
        matching = [r for r in rows if r.get("comparison") == cell["comparison"] and r["size"] == cell["limit"]]
        assert cell["context_comparisons"] == len(matching)
        assert cell["context_evidence_losses"] == sum(not r["preserved"] for r in matching)
    assert summary["depth_requirements"][-1]["after_owner_selection"] == "VERIFY_FULL_C_REUSE"
    assert summary["depth_requirements"][0]["after_owner_selection"] == "COMPLETE_DIRECT_N_REQUIRED"


def test_valid_empty_response_remains_distinct_from_missing_observation(tmp_path: Path) -> None:
    world = World(tmp_path)
    observations = memory_observations(world, world.selection)

    def empty(q: bytes) -> tuple[Any, bytes]:
        raw = body([])
        return response.extract(
            raw, b.sha(q), size=5, layers=world.rules.layers,
            sources=world.rules.sources, expected_echo={}, http_status=200,
            content_type="application/json", encoding="absent",
        ), raw

    observations = [replace(obs, read=empty) for obs in observations]
    _, summary = report.evaluate_with_report(
        world.catalog, world.selection, observations, **_arguments(world, [])
    )
    assert summary["full_C_contexts_with_candidates"] == 0
    assert summary["full_C_contexts_with_valid_empty_response"] == 2
    with pytest.raises(Exception, match="B2_CALIBRATION_TOTALITY"):
        report.evaluate_with_report(
            world.catalog, world.selection, observations[:-1], **_arguments(world, [])
        )


@pytest.mark.parametrize("mutation", ["authority", "window", "population", "reader_failure", "writer_failure", "writer_mutation", "selection_mutation"])
def test_invalid_or_incomplete_evidence_never_returns_report(tmp_path: Path, mutation: str) -> None:
    world = World(tmp_path)
    observations = memory_observations(world, world.selection)
    options = _arguments(world, [])
    if mutation == "authority":
        world.gate.authority.reject = "calibration_selection"
    elif mutation == "window":
        options["window_hash"] = "0" * 64
    elif mutation == "population":
        observations[0] = replace(observations[0], semantic_count=0)
    elif mutation == "reader_failure":
        def failed() -> None:
            raise RuntimeError("synthetic reader unavailable")
        observations[-1] = replace(observations[-1], validate=failed)
    elif mutation == "writer_failure":
        def failed_write(row: Any) -> None:
            raise OSError("synthetic persistence failure")
        options["comparison_writer"] = failed_write
    elif mutation == "writer_mutation":
        options["comparison_writer"] = lambda row: row.update(extra="changed")
    else:
        options["comparison_writer"] = lambda row: world.selection.update(ordinary_observations=0)
    with pytest.raises(Exception):
        report.evaluate_with_report(world.catalog, world.selection, observations, **options)


def test_more_than_4096_contexts_stream_without_source_deduplication(tmp_path: Path) -> None:
    """Real evaluator with a generated reader seam, not a population acceptance."""
    world = World(tmp_path, count=1)
    original = world.catalog
    q = next(original.semantics())["query_semantic_id"]
    context = next(original.contexts(q))
    context["channels"] = list(context["channels"])
    n = 4100

    class FanoutCatalog:
        binding = {**original.binding, "source_count": n // 2 + 1, "map_count": n}

        def verify(self) -> None:
            original.verify()

        def semantics(self) -> Any:
            return original.semantics()

        def contexts(self, semantic: bytes) -> Any:
            assert semantic == q
            for i in range(n):
                # Two representations per supplied source; the last source is
                # deliberately no-query and therefore absent from comparisons.
                yield {
                    **context,
                    "query_context_id": f"{i:064x}",
                    "stable_source_row_id_v1": f"{i // 2:064x}",
                    "representation": "STANDARD" if i % 2 == 0 else "NATIVE",
                }

    reader: Any = FanoutCatalog()
    observations = memory_observations(world, world.selection)
    written = 0

    def count_only(row: Any) -> None:
        nonlocal written
        written += 1

    result, summary = report.evaluate_with_report(
        reader, world.selection, observations,
        window_hash=world.window_hash, selection_hash=world.selection_hash,
        authority=world.gate, comparison_writer=count_only,
    )
    assert result["disposition"] == "ELIGIBLE_FOR_OWNER_REVIEW"
    assert summary["full_C_contexts"] == n
    assert summary["comparison_rows"] == written > 4096
    assert summary["catalog_semantic_requests"] == 1
    assert summary["catalog_source_rows"] == n // 2 + 1
    assert len(summary["context_evidence_counts"]) == 7
    assert len(summary["context_rank_counts"]) == 6
    assert summary["availability_unit"] == "QUERY_CONTEXT_ASSOCIATION"


def test_report_rejects_reversed_context_stream(tmp_path: Path) -> None:
    world = World(tmp_path)
    counts = report._Counts(world.selection, lambda row: None)
    row = {"comparison": "FULL_C_PREFIX", "size": 1, "preserved": True,
           "semantic": "f" * 64, "context": "f" * 64}
    counts.append(row)
    with pytest.raises(Exception, match="B2_REPORT_CONTEXT_ORDER"):
        counts.append({**row, "context": "0" * 64})


def test_adapter_adds_no_publication_reads_or_catalogue_verifications(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = World(tmp_path)
    observed = {"catalog": 0, "publication": 0, "read": 0}
    verify = world.catalog.verify

    def checked_catalogue() -> None:
        observed["catalog"] += 1
        verify()

    monkeypatch.setattr(world.catalog, "verify", checked_catalogue)
    observations = []
    for obs in memory_observations(world, world.selection):
        def checked_read(q: bytes, obs: Any = obs) -> Any:
            observed["read"] += 1
            return obs.read(q)

        def checked_publication(obs: Any = obs) -> None:
            observed["publication"] += 1
            obs.validate()

        observations.append(replace(obs, read=checked_read, validate=checked_publication))
    cal.evaluate(world.catalog, world.selection, observations, **_arguments(world, []))
    baseline = dict(observed)
    observed.update(dict.fromkeys(observed, 0))
    report.evaluate_with_report(world.catalog, world.selection, observations, **_arguments(world, []))
    assert observed == baseline
    assert baseline["catalog"] == 2
    assert baseline["publication"] == 2 * len(observations)


@pytest.mark.parametrize("mutation", ["duplicate", "out_of_order_ids"])
def test_publication_membership_is_not_weakened(tmp_path: Path, mutation: str) -> None:
    world = World(tmp_path)
    observations = memory_observations(world, world.selection)
    if mutation == "duplicate":
        observations[-1] = observations[0]
    else:
        observation = observations[0]
        observations[0] = replace(
            observation, semantic_ids=lambda: reversed(list(observation.semantic_ids()))
        )
    with pytest.raises(Exception, match="B2_CALIBRATION_TOTALITY"):
        report.evaluate_with_report(world.catalog, world.selection, observations, **_arguments(world, []))
