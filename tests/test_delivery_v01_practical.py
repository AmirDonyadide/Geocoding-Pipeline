"""Positive and adversarial checks on generated files only."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterator
import hashlib
import json
import sqlite3
from contextlib import closing

import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import file_adapter
from safe_geocoding_pipeline.delivery_v01 import (
    alignment,
    file_fixture,
    file_publication as outputs,
    files,
    model,
    partitions,
    suggestions,
)
from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.matching_v01.model import Invalid, identity
from safe_geocoding_pipeline.raw_csv import SOURCE_COLUMNS


def supplied(first: str, third: str="", native: str="") -> Any:
    raw: dict[str, Any] = dict.fromkeys(SOURCE_COLUMNS, "")
    raw.update(
        street_address_line_1=first,
        street_address_line_3=third,
        street_address_line_1_native=native,
        source_file="invented.csv",
        source_logical_record_number=4,
        stable_source_row_id_v1=b"x" * 32,
        source_file_sha256=b"y" * 32,
        country_iso_code="DE",
        city="Teststadt",
        region_in_country="Testland",
        postcode="01234",
    )
    return model.project(raw, ("DE",))[0]


@pytest.mark.parametrize(
    "road", ["Östlicher Weg Süd", "北通り", "Rue Étoile", "East Paper Rd"]
)
def test_fragments(road: str) -> None:
    row = supplied(road, "007A", "北通り 007A")
    trace = alignment.align(
        row,
        "standard",
        alignment.SCRIPT,
        (("road", road.lower()), ("house_number", "007a")),
    )
    assert trace["civic"] == "007a" and trace["road"] == road.lower()
    first, last = trace["ordered_components"]
    assert last["fragments"][0]["column"] == "street_address_line_3"
    assert last["fragments"][0]["original"] == [0, 4]
    assert last["fragments"][0]["literal"] == "007A"
    assert first["ordinal"] == 0 and last["ordinal"] == 1
    assert first["fragments"][0]["literal"] == road
    row["street_address_line_2"], row["street_address_line_3"] = "007A", ""
    with pytest.raises(Invalid, match="LINE_CHANGED"):
        alignment.align(row, "standard", alignment.SCRIPT, (("house_number", "007a"),))


@pytest.mark.parametrize(
    ("text", "assertions", "blocked"),
    [
        ("Lane 02 02", (("road", "lane"), ("house_number", "02")), "AMBIGUOUS_SPAN"),
        ("Lane 007A", (("road", "lane"), ("house_number", "007")), "NO_LITERAL_SPAN"),
        ("Lane 007A", (("road", "lane"), ("house_number", "7a")), "NO_LITERAL_SPAN"),
        (
            "Lane 01/2",
            (("road", "lane"), ("house_number", "01/2")),
            "RANGE_OR_COMPOUND",
        ),
        (
            "Lane 01-2",
            (("road", "lane"), ("house_number", "01-2")),
            "RANGE_OR_COMPOUND",
        ),
        (
            "Lane 4 Apt 7",
            (("road", "lane"), ("house_number", "4"), ("unit", "apt 7")),
            "UNIT_UNVERIFIED",
        ),
        (
            "House 2 Lane 7",
            (("house", "house 2"), ("road", "lane"), ("house_number", "7")),
            "ROAD_NOT_PROVEN",
        ),
        (
            "PO Box 004",
            (("road", "po box"), ("house_number", "004")),
            "ROAD_NOT_PROVEN",
        ),
        (
            "Müllerstraße 8",
            (("road", "mullerstrasse"), ("house_number", "8")),
            "NO_LITERAL_SPAN",
        ),
        ("Lane  8", (("road", "lane"), ("house_number", "8")), "UNSUPPORTED_TRANSFORM"),
        ("Lane East 2", (("road", "lane"), ("house_number", "2")), "ROAD_NOT_PROVEN"),
        (
            "Lane North 2",
            (("road", "lane north"), ("unit", "north"), ("house_number", "2")),
            "OVERLAPPING_ASSERTIONS",
        ),
    ],
)
def test_literal_failures(
    text: str,
    assertions: tuple[tuple[str, str], tuple[str, str]] | tuple[tuple[str, str], tuple[str, str], tuple[str, str]],
    blocked: str,
) -> None:
    t = alignment.align(supplied(text), "standard", alignment.SCRIPT, assertions)
    assert blocked in t["reasons"] and t["civic"] is None


def load(path: Path) -> Any:
    return json.loads(path.read_bytes())


def rows(root: Any, relation: Any, file: str="east.csv") -> Iterator[Any]:
    for path in sorted(
        (root / "files" / file).glob("*/part-*/" + relation + ".parquet")
    ):
        yield from pq.ParquetFile(path).read().to_pylist()


def clinical(root: Any) -> Iterator[tuple[Any, Any]]:
    # Compare ALL original scientific fields. Only campaign receipts, physical
    # paths, projection ID and evidence asset hashes depend on this specific run.
    for name in file_fixture.FILES:
        for relation in file_adapter.SCHEMAS:
            for row in rows(root, relation, name):
                for key in (
                    "capture_evidence_json",
                    "response_map_part",
                    "source_row_part",
                    "response_row_part",
                    "projection_id",
                ):
                    row.pop(key, None)
                for test in row.get("tests", []):
                    for ref in test["evidence"]:
                        del ref["asset_sha256"]
                yield relation, row


@pytest.mark.parametrize(
    ("left", "right", "opt_in"),
    [
        ("legacy", "equivalence", False),
        ("mixed", "mixed", True),
    ],
)
def test_strict_identity(tmp_path: Path, left: str, right: str, opt_in: bool) -> None:
    old, new = tmp_path / "old", tmp_path / "new"
    a = files.execute(old, 16, workload=left)
    b = files.execute(new, 16, workload=right, suggestions=opt_in)
    assert a["totals"]["associations"] == b["totals"]["associations"]
    assert a["totals"]["statuses"] == b["totals"]["statuses"]
    for first, second in zip(clinical(old), clinical(new), strict=True):
        assert first == second
    assert "suggestions" not in a["totals"]
    assert not list(old.rglob("suggestion.parquet"))


def test_synthetic_pool(tmp_path: Path) -> None:
    root = tmp_path / "experiment"
    result = files.execute(root, 16, workload="mixed", suggestions=True)
    t = result["totals"]
    assert (
        result["events"]["dispatch"]
        == t["distinct_requests"]
        == t["shared_across_files"]
        == 15
    )
    pin = result["manifest_sha256"]
    assert files.verify(root, pin)["totals"] == t
    assert t["counts"]["decision"] == t["counts"]["suggestion"] == 64
    assert t["associations"] == t["counts"]["assessment"] == 120
    assert t["statuses"] == dict(NO_QUERY=4, EMPTY=4, ABSTAINED=56)
    same = [next(rows(root, "suggestion", n)) for n in file_fixture.FILES[:2]]
    assert identity(same[0])[1:] == identity(same[1])[1:]
    assert identity(same[0]) != identity(same[1])
    assert same[0]["request_execution_id"] == same[1]["request_execution_id"]
    assert same[0]["alignment_sha256"] != same[1]["alignment_sha256"]
    numbered, street, none = "NUMBERED_ADDRESS", "STREET", "WITHHELD"
    experimental = list(rows(root, "suggestion"))
    assert [s["resolution"] for s in experimental] == [
        numbered,
        none,
        street,
        street,
        none,
        none,
        none,
        street,
        street,
        none,
        street,
        none,
        numbered,
        street,
        none,
        numbered,
    ]
    for i, reason in [
        (2, "STRONG_CONTRADICTION"),
        (3, "AMBIGUOUS_SPAN"),
        (4, "INTERPOLATION"),
        (5, "NO_LITERAL_SPAN"),
        (6, "NO_QUERY"),
        (7, "EMPTY"),
        (8, "RANGE_OR_COMPOUND"),
        (9, "UNIT_UNVERIFIED"),
        (11, "COMPETING_CIVICS"),
        (12, "REPRESENTATION_CONFLICT"),
        (15, "UNSUPPORTED_METHOD"),
    ]:
        assert reason in experimental[i - 1]["blocked"]
    assert experimental[2]["ambiguous"] and experimental[10]["ambiguous"]
    assert experimental[3]["method"] == "interpolated"
    assert experimental[0]["resolution"] == experimental[15]["resolution"]
    view = outputs.inspect(root, pin, "east.csv", 1, False)
    assert "alternatives" not in view
    assert view["decision"]["decision_status"] == "ABSTAINED"
    assert not view["decision"]["point_usable"]
    s = view["experimental_suggestion"]
    assert s["experimental"] and s["pelias_rank"] == 2
    assert not set(s) & {
        "longitude",
        "latitude",
        "point_usable",
        "confidence",
        "accepted",
    }
    assert (
        hashlib.sha256(s["alignment_json"].encode()).digest() == s["alignment_sha256"]
    )
    audit = outputs.inspect(root, pin, "east.csv", 1, True)
    (candidate,) = [
        c
        for c in audit["alternatives"]
        if c["original_rank"] == s["pelias_rank"]
        and c["execution"] == s["request_execution_id"]
    ]
    assert (
        candidate["audit_only_point"]
        and candidate["raw_feature_sha256"] == s["raw_feature_sha256"]
    )
    assert len(json.loads(experimental[12]["alignment_json"])) == 2
    # Metadata is never geographic evidence. Rebind the occurrence under a new digest.
    r = supplied("Fabelweg 007A")
    pool = [
        c
        for c in rows(root, "score_candidate")
        if c["source_logical_record_number"] == 1
    ]

    def decide(row: Any) -> Any:
        return suggestions.decide(row, [{}], pool, alignment.SCRIPT)

    before = decide(r)
    after = decide(
        dict(
            r,
            id="different",
            location_information="office dates",
            source_file_sha256=b"z" * 32,
            stable_source_row_id_v1=b"w" * 32,
        )
    )
    assert before["alignment_sha256"] != after["alignment_sha256"]
    for field in (
        "resolution",
        "blocked",
        "reasons",
        "request_execution_id",
        "pelias_rank",
    ):
        assert before[field] == after[field]
    c = next(c for c in pool if c["pelias_rank"] == 2)["candidate"]
    for road, civic in (
        ("fabelweg", "007a"),
        ("Fabelweg", "007a"),
        ("fabelweg", "007A"),
    ):
        rival = dict(
            pool[0],
            candidate=dict(
                c, street=road, housenumber=civic, longitude=55.0, latitude=50.0
            ),
        )
        assert (
            "COMPETING_ENTITIES"
            in suggestions.decide(r, [{}], [*pool, rival], alignment.SCRIPT)["blocked"]
        )
    c["housenumber"] = "007"
    assert decide(r)["resolution"] == street
    c["region"] = "Testland-other"
    assert decide(r)["resolution"] == none
    c["region"] = "Testland"
    c["postalcode"] = "1234"
    assert decide(r)["resolution"] == none


def stop(event: Any, n: int=1) -> Any:
    def hit(e: Any) -> None:
        nonlocal n
        if e == event:
            n -= 1
            if n == 0:
                raise InterruptedError(e)

    return hit


@pytest.mark.parametrize(
    "event", ["partition", "captured", "merge", "file", "verification"]
)
def test_partition_restart(tmp_path: Path, event: str) -> None:
    root = tmp_path / "restart"
    with pytest.raises(InterruptedError, match=event):
        files.execute(root, 33, stop(event), workload="diverse", suggestions=True)
    assert not (root / "_COMMITTED").exists()
    first = root / "capture/000000.parquet"
    retained = (first.stat().st_ino, first.read_bytes())
    result = files.execute(root, None)
    assert (first.stat().st_ino, first.read_bytes()) == retained
    assert result["events"].get("dispatch", 0) == (3 if event == "partition" else 0)
    t = result["totals"]
    assert t["distinct_requests"] == t["executions"] == 131 and t["partitions"] == 2
    assert t["distinct_requests"] >= 0.8 * t["request_links"]
    assert t["blocked_groups"] > 0
    assert t["counts"]["assessment"] == 262
    assert len(list(root.glob("failure-*.json"))) == 1
    assert files.verify(root, result["manifest_sha256"])["totals"] == t
    with pytest.raises(Invalid, match="ALREADY_SEALED"):
        files.execute(root, None)


def test_uncertain_partition(tmp_path: Path) -> None:
    root = tmp_path / "uncertain"
    with pytest.raises(InterruptedError):
        files.execute(root, 33, stop("dispatch", 129), workload="diverse")
    with pytest.raises(Invalid, match="NO_REDISPATCH"):
        files.execute(root, None, stop("dispatch"))
    assert not (root / "_COMMITTED").exists()


@pytest.mark.parametrize(
    "problem", ["missing", "duplicate", "receipt", "window", "orphan", "inventory"]
)
def test_partition_substitution(tmp_path: Path, problem: str) -> None:
    root = tmp_path / "damaged"
    with pytest.raises(InterruptedError):
        files.execute(root, 33, stop("captured"), workload="diverse")
    part = root / "capture/000000.parquet"
    receipt = root / "capture/000000.json"
    if problem == "missing":
        part.unlink()
    if problem == "duplicate":
        table = pq.read_table(part)
        records = table.to_pylist()
        records[1] = records[0]
        pq.write_table(type(table).from_pylist(records, schema=partitions.SCHEMA), part)
        value = load(receipt)
        value["sha256"] = hashlib.sha256(part.read_bytes()).hexdigest()
        receipt.write_bytes(outputs.encoded(value))
    if problem == "receipt":
        receipt.write_bytes(b"{}")
    if problem == "orphan":
        (root / "capture/000002.json").write_bytes(receipt.read_bytes())
    if problem == "window":
        path = root / "run.json"
        path.write_bytes(outputs.encoded(dict(load(path), window="0" * 32)))
    if problem == "inventory":
        with closing(sqlite3.connect(root / "offline/registry.sqlite")) as db:
            db.execute(
                "delete from semantic_requests where semantic_id=(select min(semantic_id) from semantic_requests)"
            )
            db.commit()
    with pytest.raises((Invalid, DeliveryError, FileNotFoundError)):
        files.execute(root, None, stop("dispatch"))
    assert not (root / "_COMMITTED").exists()


def test_experiment_opt_in(tmp_path: Path) -> None:
    with pytest.raises(Invalid, match="EXPERIMENT_SCOPE"):
        files.execute(tmp_path / "refused", 12, suggestions=True)
    with pytest.raises(Invalid, match="SMALL_PARSER"):
        files.execute(
            tmp_path / "refused",
            2500,
            suggestions=True,
            local_parser=True,
            workload="mixed",
        )


@pytest.mark.parametrize(
    "tail",
    [
        "007A Unit 02",
        "007A - 009",
        "007A / 009",
        "007A 009",
        "007A # 02",
        "Wohnung 02",
        "007A, 009",
    ],
)
def test_split_designation_cannot_hide_inside_road(tail: str) -> None:
    row = supplied("Fabelweg " + tail)
    text = row["stage05_standard_candidate_lower"]
    assertions = alignment.parse(text, alignment.SCRIPT)
    trace = alignment.align(row, "standard", alignment.SCRIPT, assertions)
    assert trace["civic"] is None and trace["road"] is None
    assert "DISPUTED_ROAD_TOKENS" in trace["reasons"]


@pytest.mark.parametrize("mode", ["uncertain", "completed", "log"])
def test_lost_start_evidence(tmp_path: Path, mode: str) -> None:
    root = tmp_path / "interrupted"
    hit = stop("dispatch", 130) if mode == "uncertain" else stop("partition")
    with pytest.raises(InterruptedError):
        files.execute(root, 40, hit, workload="diverse")
    if mode == "log":
        (root / "dispatch.log").write_bytes(b"")
    else:
        suffix = "000001" if mode == "uncertain" else "000000"
        for path in (root / "capture").glob(suffix + ".*"):
            path.rename(tmp_path / path.name)
    with pytest.raises(Invalid, match="NO_REDISPATCH"):
        files.execute(root, None, stop("dispatch"))
    assert not (root / "_COMMITTED").exists()


def test_changed_pre_capture_summary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "before"
    with monkeypatch.context() as patch:

        def interrupt(*args: Any, **kwargs: Any) -> None:
            raise InterruptedError

        patch.setattr(outputs, "project", interrupt)
        with pytest.raises(InterruptedError):
            files.execute(root, 40, workload="diverse")
    path = root / "offline/manifest.json"
    old = load(path)
    old["summary"].update(unique_semantic_requests=2, checkpointed_rows=9)
    path.write_bytes(outputs.encoded(old))
    with pytest.raises(Invalid, match="RECORD_MISMATCH"):
        files.execute(root, None, stop("dispatch"))
    assert not (root / "intent.json").exists()


def test_mixed_cross_partition(tmp_path: Path) -> None:
    root = tmp_path / "shared"
    result = files.execute(root, 150, workload="mixed", suggestions=True)
    t = result["totals"]
    assert t["distinct_requests"] == result["events"]["dispatch"] == 283
    assert t["shared_across_files"] == 149
    assert t["request_links"] == 604 and t["associations"] == 1192
    assert t["partitions"] == 3 and t["rows"] == 600
    assert (root / "inputs/east.csv").read_bytes() == (
        root / "inputs/east_copy.csv"
    ).read_bytes()
    groups: dict[tuple[str, int], tuple[int, str, str]] = {}
    shared_parts = set()
    for name in file_fixture.FILES:
        for record in rows(root, "score_candidate", name):
            k = (record["request_execution_id"], record["pelias_rank"])
            part = json.loads(record["capture_evidence_json"])["partition"]
            feature = record["candidate"]["raw_feature_sha256"]
            previous = groups.setdefault(k, (part, feature, name))
            assert previous[:2] == (part, feature)
            if previous[2] != name:
                shared_parts.add(part)
    assert shared_parts == {0, 1, 2}
    assert len(groups) == t["features"]
