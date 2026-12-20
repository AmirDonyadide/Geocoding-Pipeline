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


@pytest.mark.parametrize(
    "damage",
    [
        "orphan-occurrence",
        "orphan-candidate",
        "orphan-component",
        "extra-raw",
        "missing-raw",
        "unknown-role",
        "null-key",
    ],
)
def test_unvisited_trace_rows_are_rejected_before_yield(
    tmp_path: Path, damage: str
) -> None:
    lineage, rows = world(tmp_path)
    relation = (
        "stage08_occurrence"
        if damage in ("orphan-occurrence", "unknown-role", "null-key")
        else "parser_component_evidence"
        if damage == "orphan-component"
        else "candidate_evidence"
    )
    path = tmp_path / (relation + ".parquet")
    table = pq.read_table(path)
    records = table.to_pylist()
    if damage == "orphan-occurrence":
        records.append({**records[0], "stable_source_row_id_v1": b"z" * 32})
    elif damage == "orphan-candidate":
        records.append(
            {
                **records[0],
                "stage06_exact_candidate_id": b"z" * 32,
                "stage07_libpostal_components": [],
                "stage08_raw_component_count": 0,
            }
        )
    elif damage == "orphan-component":
        records.append({**records[0], "stage06_exact_candidate_id": b"z" * 32})
    elif damage == "extra-raw":
        records[0]["stage07_libpostal_components"].append(
            {"label": "road", "value": "extra"}
        )
    elif damage == "missing-raw":
        records[0]["stage07_libpostal_components"].pop()
    elif damage == "unknown-role":
        records.append({**records[0], "stage08_representation": "OTHER"})
    else:
        records[0]["stable_source_row_id_v1"] = None
    pq.write_table(pa.Table.from_pylist(records, schema=table.schema), path)
    before = path.read_bytes()
    stream = trace_join.attach(lineage, iter(rows), tmp_path / "out")
    with pytest.raises(DeliveryError, match="TOTALITY"):
        next(stream)
    assert path.read_bytes() == before
    assert not list((tmp_path / "out").glob("trace.sqlite*"))


def test_per_row_lookups_use_indexed_scratch_copies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lineage, rows = world(tmp_path)
    queries: list[str] = []
    plans: list[str] = []
    original = sql_rows
    materialize = trace_join._Lookups.materialize

    def recorded(db: Any, sql: str, *args: Any, **kwargs: Any) -> Any:
        queries.append(sql)
        return original(db, sql, *args, **kwargs)

    def check_plans(self: Any, db: Any) -> None:
        def check(sql: str) -> None:
            if sql.lstrip().lower().startswith("select"):
                plans.extend(
                    str(row[-1]) for row in self.db.execute("explain query plan " + sql)
                )

        self.db.set_trace_callback(check)
        materialize(self, db)

    monkeypatch.setattr(trace_join, "sql_rows", recorded)
    monkeypatch.setattr(trace_join._Lookups, "materialize", check_plans)
    assert len(collect(lineage, rows, tmp_path / "out")) == 3
    # Each admitted relation is read once; all later probes use disk B-trees.
    assert len(queries) == 5
    assert plans and any("PRIMARY KEY" in plan for plan in plans)
    assert not any(
        term in plan
        for plan in plans
        for term in ("TEMP B-TREE", "AUTOMATIC", "MATERIALIZE")
    )
    assert not (tmp_path / "out" / "trace.sqlite").exists()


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


@pytest.mark.parametrize("mode", ["complete", "consumer-close", "tamper"])
def test_private_index_cleanup_on_every_exit(tmp_path: Path, mode: str) -> None:
    lineage, rows = world(tmp_path)
    scratch = tmp_path / "out"
    if mode == "tamper":
        path = tmp_path / "original_lines.parquet"
        originals = pq.read_table(path).to_pylist()
        originals[0]["source_file"] = "different.csv"
        pq.write_table(pa.Table.from_pylist(originals), path)
        with pytest.raises(DeliveryError, match="SOURCE_CHANGED"):
            collect(lineage, rows, scratch)
    elif mode == "consumer-close":
        stream = trace_join.attach(lineage, iter(rows), scratch)
        next(stream)
        index = scratch / "trace.sqlite"
        assert index.stat().st_mode & 0o777 == 0o600
        cast(Any, stream).close()
    else:
        collect(lineage, rows, scratch)
    assert not list(scratch.glob("trace.sqlite*"))


def test_data_only_scratch_roundtrip_preserves_types() -> None:
    row = {
        "bytes": "ordinary text",
        "null": None,
        "binary": b"\x00\xff",
        "nested": [{"bytes": ["dict", "list", "α Straße 道"]}],
        "number": 7,
        "flag": False,
    }
    assert trace_join._load(trace_join._dump(row)) == row


@pytest.mark.slow
def test_disk_index_exceeds_former_400k_key_limit(tmp_path: Path) -> None:
    from contextlib import closing
    from safe_geocoding_pipeline.preprocessing.stages import s11_semantic_io as io

    tmp_path.chmod(0o700)
    with closing(io.connect(tmp_path, memory="64MB", threads=1)) as db:
        db.execute(
            "create view keys as select unhex(sha256(i::varchar)) k, i n from range(1000001) r(i)"
        )
        db.execute(
            "create view source_candidate_map as select k stable_source_row_id_v1, 'synthetic.csv' source_file, n source_logical_record_number from keys"
        )
        db.execute("create view original_lines as select * from source_candidate_map")
        db.execute(
            "create view stage08_occurrence as select k stable_source_row_id_v1, k stage06_exact_candidate_id,'STANDARD' stage08_representation, 0 stage08_representation_ordinal from keys"
        )
        db.execute(
            "create view candidate_evidence as select k stage06_exact_candidate_id, []::struct(label varchar,value varchar)[] stage07_libpostal_components,0 stage08_raw_component_count from keys"
        )
        db.execute(
            "create view parser_component_evidence as select k stage06_exact_candidate_id,0 stage08_component_ordinal from keys where false"
        )
        with closing(trace_join._Lookups(tmp_path / "trace.sqlite")) as store:
            store.materialize(db)
            count = 0
            for pair in store.joined():
                assert pair["source"] == pair["lines"]
                if count in (0, 500000, 1000000):
                    stable = pair["source"]["stable_source_row_id_v1"]
                    assert len(store.occurrences(stable, "STANDARD")) == 1
                    assert store.candidate(stable)[0]["original_component_count"] == 0
                count += 1
            assert count == 1000001
    assert not list(tmp_path.glob("trace.sqlite*"))


def test_frozen_pre_m04_reference_dossiers(tmp_path: Path) -> None:
    import hashlib

    lineage, rows = world(tmp_path)
    dossiers = [dossier for _, dossier in collect(lineage, rows, tmp_path / "out")]
    # Captured from trace_join.py at 06f827d4692266ed570b7e4629bc2acc65dca144.
    assert hashlib.sha256(
        trace_join._dump({"rows": dossiers}).encode()
    ).hexdigest() == (
        "23b4e4463ae3c58e5aee80fbe200410e8e105be51441a2a2755c4e60d34529b4"
    )
