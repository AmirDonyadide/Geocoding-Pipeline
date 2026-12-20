"""Independent Stage 14 inventory and evidence replay for the registered join."""

from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
import sqlite3
from typing import Any

import pytest

from safe_geocoding_pipeline.matching_v01 import (
    boundary,
    final_input,
    model,
    publication,
    stream,
)
from safe_geocoding_pipeline.matching_v01.fixtures import Feature, Request, make


def packets() -> Iterator[model.Packet]:
    # Identical input bytes in distinct source files stay separate occurrences.
    for name in ("one.csv", "two.csv"):
        yield make((Request(1, (Feature(),)),), name=name)
    yield make((), name="no-query.csv", none=True)


def counts(rows: list[model.Packet]) -> dict[str, int]:
    return {
        "sources": len(rows),
        "requests": len(
            {
                x["query_semantic_id"]
                for p in rows
                for x in p.row.links
                if x["query_semantic_id"] is not None
            }
        ),
        "candidates": len({c.key for p in rows for c in p.row.score.candidates}),
        "associations": sum(len(p.row.score.candidates) for p in rows),
    }


def test_sorted_receipt_equals_independent_reference(tmp_path: Path) -> None:
    rows = list(packets())
    assert (
        rows[0].row.source["source_file_sha256"]
        == rows[1].row.source["source_file_sha256"]
    )
    assert rows[0].r != rows[1].r
    expected = stream.fixture_feed(lambda: reversed(rows)).expected
    actual = final_input._receipt(lambda: iter(rows), counts(rows), tmp_path)
    assert expected == actual
    feed = model.Feed(actual, lambda: iter(rows))
    with stream.admitted(feed, tmp_path) as inv:
        decisions = [r.decision for _, r in inv.results()]
    assert len(decisions) == 3
    assert sum(r["decision_status"] == "NO_QUERY" for r in decisions) == 1
    assert not any(r["point_usable"] for r in decisions)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("field", ["sources", "requests", "candidates", "associations"])
def test_registered_counts_are_exact(tmp_path: Path, field: str) -> None:
    rows = list(packets())
    changed = {**counts(rows), field: counts(rows)[field] + 1}
    with pytest.raises(ValueError, match="INCOMPLETE_POPULATION"):
        final_input._receipt(lambda: iter(rows), changed, tmp_path)
    assert not list(tmp_path.iterdir())


def test_incomplete_stream_and_duplicate_occurrence(tmp_path: Path) -> None:
    rows = list(packets())

    def stopped() -> Iterator[model.Packet]:
        yield rows[0]
        raise ValueError("SOURCE_EPILOGUE_INCOMPLETE")

    with pytest.raises(ValueError, match="SOURCE_EPILOGUE_INCOMPLETE"):
        final_input._receipt(stopped, counts(rows), tmp_path)
    with pytest.raises(sqlite3.IntegrityError):
        final_input._receipt(lambda: iter([rows[0], rows[0]]), counts(rows), tmp_path)
    assert not list(tmp_path.iterdir())


def test_many_occurrences_and_shared_requests_publish_and_reopen(
    tmp_path: Path,
) -> None:
    def factory() -> Iterator[model.Packet]:
        for index in range(129):
            yield make((Request(1, (Feature(),)),), name=f"file-{index:04d}.csv")

    metadata = counts(list(factory()))
    assert metadata == {
        "sources": 129,
        "requests": 1,
        "candidates": 1,
        "associations": 129,
    }
    receipt = final_input._receipt(factory, metadata, tmp_path)
    feed = model.Feed(receipt, factory)
    target = tmp_path / "decisions"
    pin = publication.publish(target, feed)
    output = publication.reopen(target, feed, pin)
    assert output["counts"]["decision"] == 129
    assert len(output["file_map"]) == 129
    assert output["research_export"] is False
    assert publication.reopen(target, feed, pin) == output


@pytest.mark.parametrize("pin", ["", "bad", "A" * 64])
def test_stage13_binding_rejects_malformed_pin(pin: str) -> None:
    original = next(packets())
    with pytest.raises(ValueError):
        boundary.check_binding(
            {**original.row.binding, "stage13_publication_sha256": pin}
        )


def bound_packets(pin: str) -> Iterator[model.Packet]:
    for packet in packets():
        row = replace(
            packet.row,
            binding={**packet.row.binding, "stage13_publication_sha256": pin},
        )
        yield boundary.bind(row, packet.raw, packet.anchors, packet.authority)


def test_stage13_pin_is_part_of_published_provenance(tmp_path: Path) -> None:
    feed = stream.fixture_feed(lambda: bound_packets("a" * 64))
    target = tmp_path / "registered"
    pin = publication.publish(target, feed)
    output = publication.reopen(target, feed, pin)
    assert output["upstream"]["stage13_publication_sha256"] == "a" * 64
    changed = stream.fixture_feed(lambda: bound_packets("b" * 64))
    with pytest.raises(ValueError):
        publication.reopen(target, changed, pin)


def test_file_handoff_reconciles_every_occurrence_and_fails_closed(
    tmp_path: Path,
) -> None:
    score_pin = "a" * 64
    feed = stream.fixture_feed(lambda: bound_packets(score_pin))
    target = tmp_path / "decisions"
    pin = publication.publish(target, feed)
    original = sorted(p.r for p in packets())
    assert original[1][2] == original[2][2]  # Same bytes in two different files.

    def reopen(
        rows: Iterator[model.Occurrence], expected: str = score_pin
    ) -> model.Row:
        return publication.reopen_delivery(
            target, feed, pin, stage13_sha256=expected, occurrences=rows
        )

    checked = reopen(iter(original))
    files = checked["by_source"]
    assert checked["manifest_sha256"] == pin
    assert [f["source_file"] for f in files] == [r[0] for r in original]
    assert files[0]["statuses"] == {"NO_QUERY": 1}
    assert all(f["rows"] == 1 and f["point_usable"] == 0 for f in files)
    assert [p for f in files for p in f["parts"]] == checked["manifest"]["files"]
    first, middle, last = original
    for altered in (
        [middle, last],
        [first, last],
        [first, (middle[0], True, middle[2]), last],
        [first, (middle[0], middle[1], bytes(32)), last],
        [first, first, last],
        [first, last, middle],
        [*original, last],
    ):
        with pytest.raises(model.Invalid, match="DELIVERY_"):
            reopen(iter(altered))

    def interrupted() -> Iterator[model.Occurrence]:
        yield from original
        raise InterruptedError("roster did not close")

    with pytest.raises(InterruptedError):
        reopen(interrupted())
    with pytest.raises(model.Invalid, match="DELIVERY_STAGE13"):
        reopen(iter(original), "b" * 64)
    assert reopen(iter(original)) == checked
    (target / "_COMMITTED").unlink()
    with pytest.raises(FileNotFoundError):
        reopen(iter(original))


def test_company_metadata_preserves_decision_and_coordinate_outcome(
    tmp_path: Path,
) -> None:
    def result(metadata: dict[str, Any]) -> dict[str, Any]:
        packet = make((Request(1, (Feature(),)),), metadata=metadata)
        feed = stream.fixture_feed(lambda: [packet])
        with stream.admitted(feed, tmp_path) as inv:
            (output,) = [r.decision for _, r in inv.results()]
        return {
            key: output[key]
            for key in (
                "decision_status",
                "granularity",
                "longitude",
                "latitude",
                "point_usable",
                "reasons",
            )
        }

    assert result({}) == result(
        {"company": "Invented", "occupancy": "unknown", "activity": "closed"}
    )


def stage13_totals(rows: list[model.Packet]) -> dict[str, str]:
    from safe_geocoding_pipeline.scoring_v01.registered import (
        handoff_totals,
        occurrence_digests,
    )

    return handoff_totals(sorted(occurrence_digests(p.row) for p in rows))


def test_received_sources_and_scores_must_match_stage13_totals(tmp_path: Path) -> None:
    rows = list(packets())
    published = {**counts(rows), **stage13_totals(rows)}
    assert final_input._receipt(
        lambda: iter(rows), published, tmp_path
    ) == final_input._receipt(lambda: iter(rows), counts(rows), tmp_path)
    first = rows[0].row
    changed_source = replace(first, source={**first.source, "postcode": "99999"})
    changed_score = replace(
        first, score=replace(first.score, agreements={"changed": 1})
    )
    for other in (changed_source, changed_score):
        stage13 = {
            **counts(rows),
            **stage13_totals([replace(rows[0], row=other), *rows[1:]]),
        }
        with pytest.raises(ValueError, match="STAGE13_HANDOFF_MISMATCH"):
            final_input._receipt(lambda: iter(rows), stage13, tmp_path)
    missing = {**counts(rows), **stage13_totals(rows[1:])}
    with pytest.raises(ValueError, match="STAGE13_HANDOFF_MISMATCH"):
        final_input._receipt(lambda: iter(rows), missing, tmp_path)
    assert not list(tmp_path.iterdir())


def test_partial_stage13_totals_are_refused(tmp_path: Path) -> None:
    rows = list(packets())
    totals = stage13_totals(rows)
    for key in totals:
        with pytest.raises(ValueError, match="STAGE13_HANDOFF_TOTALS"):
            final_input._receipt(
                lambda: iter(rows), {**counts(rows), key: totals[key]}, tmp_path
            )
    assert not list(tmp_path.iterdir())
