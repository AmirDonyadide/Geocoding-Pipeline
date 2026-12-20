"""Small admitted-relation fixtures test stream totality and original pointers."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b
from safe_geocoding_pipeline.scoring_v01 import development, policy, trace_join
from safe_geocoding_pipeline.preprocessing.stages.s11_semantic_io import parquet_sql
from safe_geocoding_pipeline.preprocessing.stages.s10_query_contexts import sql_rows
from test_stage13_source_trace import fixture


def world(tmp_path: Path) -> tuple[Any, list[development.DevelopmentRow]]:
    tables: dict[str, list[Any]] = {
        k: []
        for k in (
            "source_candidate_map",
            "original_lines",
            "stage08_occurrence",
            "candidate_evidence",
            "parser_component_evidence",
        )
    }
    rows = []
    for index in range(3):
        raw = ("Main Road", "007", "", "") if index < 2 else ("", "", "", "")
        parsed = (("road", "main road"), ("house_number", "007")) if index < 2 else ()
        source, lines, occurrence, candidate, components = fixture(raw, parsed=parsed)
        nsource, nlines, _, _, _ = fixture(("", "", "", ""), "NATIVE", ())
        lines.update({k: v for k, v in nlines.items() if "native" in k})
        source["stage06_native_exact_candidate_id"] = None
        source["stable_source_row_id_v1"] = lines["stable_source_row_id_v1"] = (
            bytes([index + 1]) * 32
        )
        source["source_file"] = lines["source_file"] = f"invented-{index}.csv"
        source["stage08_source_row_ordinal"] = index
        occurrence["stable_source_row_id_v1"] = source["stable_source_row_id_v1"]
        occurrence["stage08_source_row_ordinal"] = index
        tables["source_candidate_map"].append(source)
        tables["original_lines"].append(lines)
        links: tuple[dict[str, Any], ...] = ()
        if index < 2:
            tables["stage08_occurrence"].append(occurrence)
            links = ({**occurrence, "representation": "STANDARD"},)
            if index == 0:
                candidate["stage07_libpostal_components"] = [
                    {"label": x[0], "value": x[1]} for x in parsed
                ]
                tables["candidate_evidence"].append(candidate)
                tables["parser_component_evidence"].extend(components)
        rows.append(
            development.DevelopmentRow(
                source, links, {}, (), cast(policy.ScoredRow, None), {}
            )
        )
    paths = {}
    tmp_path.chmod(0o700)
    for name, records in tables.items():
        path = tmp_path / (name + ".parquet")
        pq.write_table(pa.Table.from_pylist(records), path)
        path.chmod(0o600)
        paths[name] = path

    def register(db: Any) -> None:
        for name, path in paths.items():
            if name != "original_lines":
                db.execute(
                    f"create view {name} as select * from " + parquet_sql([path])
                )

    accepted = SimpleNamespace(
        binding={"SYNTHETIC_ONLY": True},
        paths={"stage06_row_map": [paths["original_lines"]]},
        register_views=register,
    )
    return SimpleNamespace(
        population_scope=b.SYNTHETIC, accepted=accepted, validate=lambda: None
    ), rows


def collect(
    lineage: Any, rows: list[development.DevelopmentRow], root: Path
) -> list[Any]:
    results = []
    for row, dossier in trace_join.attach(lineage, iter(rows), root):
        for role in dossier["representations"]:
            role["component_traces"] = list(role["component_traces"])
        results.append((row, dossier))
    return results


def test_complete_join_shared_candidate_and_no_query(tmp_path: Path) -> None:
    lineage, rows = world(tmp_path)
    result = collect(lineage, rows, tmp_path / "out")
    assert len(result) == 3
    assert (
        result[0][1]["source"]["source_file"] != result[1][1]["source"]["source_file"]
    )
    assert (
        result[0][1]["representations"][0]["component_traces"][1]["fragments"][0][
            "literal"
        ]
        == "007"
    )
    assert result[2][1]["representations"][0]["line_verification"]["mask"] == "0000"
    assert result[2][1]["representations"][0]["component_traces"] == []
    assert result == collect(lineage, rows, tmp_path / "reopen")


def test_consumer_must_drain_components_before_next_source(tmp_path: Path) -> None:
    lineage, rows = world(tmp_path)
    stream = trace_join.attach(lineage, iter(rows), tmp_path / "out")
    next(stream)
    with pytest.raises(DeliveryError, match="COMPONENTS_NOT_DRAINED"):
        next(stream)


@pytest.mark.parametrize("damage", ["missing", "reversed", "source", "links", "extra"])
def test_scored_source_totality_and_order(tmp_path: Path, damage: str) -> None:
    lineage, rows = world(tmp_path)
    if damage == "missing":
        rows = rows[:-1]
    if damage == "extra":
        rows.append(rows[-1])
    if damage == "reversed":
        rows = list(reversed(rows))
    if damage == "source":
        rows[0] = replace(rows[0], source={**rows[0].source, "id": "changed"})
    if damage == "links":
        rows[0] = replace(rows[0], links=())
    with pytest.raises(DeliveryError):
        collect(lineage, rows, tmp_path / "out")


def test_protected_scope_denied_before_paths(tmp_path: Path) -> None:
    lineage: Any = SimpleNamespace(population_scope=b.DEVELOPMENT)
    with pytest.raises(DeliveryError, match="SYNTHETIC_ONLY"):
        list(trace_join.attach(lineage, iter(()), tmp_path / "must-not-exist"))
    assert not (tmp_path / "must-not-exist").exists()


@pytest.mark.parametrize("damage", ["lines", "raw", "duplicate"])
def test_changed_original_relations(tmp_path: Path, damage: str) -> None:
    lineage, rows = world(tmp_path)
    path = tmp_path / (
        "candidate_evidence.parquet" if damage == "raw" else "original_lines.parquet"
    )
    records = pq.read_table(path).to_pylist()
    if damage == "lines":
        records[0]["street_address_line_1"] = "Other"
    if damage == "raw":
        records[0]["stage07_libpostal_components"][0]["value"] = "Other"
    if damage == "duplicate":
        records.append(records[0])
    pq.write_table(pa.Table.from_pylist(records), path)
    with pytest.raises(DeliveryError):
        collect(lineage, rows, tmp_path / "out")


def test_per_row_lookups_use_indexed_scratch_copies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lineage, rows = world(tmp_path)
    queries: list[str] = []
    original = sql_rows

    def recorded(db: Any, sql: str, *args: Any) -> Any:
        queries.append(sql)
        return original(db, sql, *args)

    monkeypatch.setattr(trace_join, "sql_rows", recorded)
    assert len(collect(lineage, rows, tmp_path / "out")) == 3
    # Everything after the single ordered source join is a per-row lookup.
    per_row = queries[1:]
    assert per_row and all("trace_" in q for q in per_row)
    for view in (
        "stage08_occurrence",
        "candidate_evidence",
        "parser_component_evidence",
    ):
        assert not any(view in q for q in per_row)


def test_duplicate_content_files_are_refused_before_output(tmp_path: Path) -> None:
    # Accepted Stage 1 forbids duplicate stable IDs: identical file content at
    # the same record number collides. That population belongs to the per-file
    # path, so this join refuses it before yielding anything.
    lineage, rows = world(tmp_path)
    for name in ("source_candidate_map", "original_lines"):
        path = tmp_path / (name + ".parquet")
        records = pq.read_table(path).to_pylist()
        copy = {**records[2], "source_file": "identical-copy.csv"}
        pq.write_table(pa.Table.from_pylist([*records, copy]), path)
    rows.append(
        replace(rows[2], source={**rows[2].source, "source_file": "identical-copy.csv"})
    )
    stream = trace_join.attach(lineage, iter(rows), tmp_path / "out")
    with pytest.raises(DeliveryError, match="DUPLICATE_SOURCE"):
        next(stream)
