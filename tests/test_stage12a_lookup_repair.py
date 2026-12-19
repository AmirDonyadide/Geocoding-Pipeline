"""Invented exact lookup scaling/equivalence, never native performance forecasts."""

from __future__ import annotations
from pathlib import Path
from typing import Any
import json
import time
from copy import deepcopy
import shutil
from types import SimpleNamespace

import pyarrow as pa
import pytest

import duckdb
from safe_geocoding_pipeline.preprocessing.stages import s09_reference_contract
from safe_geocoding_pipeline.preprocessing.stages import s10_query_contract
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_allocation_limits
from test_stage09_reference_evaluator import reference_view as reference_view
from test_stage10_context_pipeline import synthetic_inputs as synthetic_inputs
from test_stage12_b2_lineage import project
from test_stage12a_context_repair import build_invented_catalog
from safe_geocoding_pipeline.preprocessing.stages import (
    s10_query_contexts as contexts,
    s12_b2_contract as b,
    s12_b2_lineage as lineage,
    s12_storage as io,
    s12a_local_preparation as local,
)


class TypedPrototype(contexts.ReferenceAccess):
    """TEST_ONLY proposed lineage-local miss path; cache policy stays original."""

    def __init__(self, db: Any) -> None:
        super().__init__(db)
        self.point: duckdb.DuckDBPyConnection | None = None

    def close(self) -> None:
        value, self.point = self.point, None
        if value is not None:
            value.close()

    def _material(self, name: str, key: str, identifier: Any) -> tuple[Any, Any]:
        assert self.prepared is None
        cache_key = name.encode() + identifier
        material = self.cache.get(cache_key)
        if material is None:
            try:
                if self.point is None:
                    self.point = self.db.cursor()
                result = self.point.execute(
                    f"SELECT * FROM stage10_{name} WHERE {key}=?", [identifier]
                )
                columns = [column[0] for column in result.description]
                row, extra = result.fetchone(), result.fetchone()
                s10_query_contract.require(
                    row is not None and extra is None,
                    "STAGE10_EXACT_KEY_CARDINALITY_INVALID",
                )
                assert row is not None
                record = dict(zip(columns, row))
                relation = {
                    "capabilities": "reference_capability",
                    "objects": "reference_object",
                    "registry": "reference_registry",
                }[name]
                payload = contexts.encoded(
                    s10_query_contract.ordered_values(
                        record, contexts.reference_schema(relation)
                    )
                )
                material = record, payload
                self.cache.put(cache_key, material, len(payload) * 2)
            except BaseException:
                try:
                    self.close()
                except BaseException:
                    pass
                raise
        return material[0], material[1]


def add_country_shape(p: Any) -> None:
    base = contexts.one(
        p.db,
        "select * from stage10_objects where object_kind='ISO_COUNTRY' limit 1",
        [],
    )
    rows = []
    for index in range(240):
        fields = [
            {
                **base["fields"][0],
                "field_name": name,
                "original_value": text,
                "ordinal": ordinal,
            }
            for ordinal, (name, text) in enumerate(
                [
                    ("alpha_2", f"T{index:03}"),
                    ("alpha_3", f"TEST{index:03}"),
                    *(
                        (f"invented_field_{k}", f"Invented {index} {k}")
                        for k in range(20)
                    ),
                ]
            )
        ]
        rows.append(
            {
                **base,
                "reference_object_id": b.sha(f"TEST_ONLY_COUNTRY_{index}".encode()),
                "fields": fields,
            }
        )
    p.db.register(
        "test_only_countries",
        pa.Table.from_pylist(
            rows, schema=s09_reference_contract.relation_schema("reference_object")
        ),
    )
    p.db.execute("insert into stage10_objects select * from test_only_countries")
    p.db.unregister("test_only_countries")
    p.db.execute(
        "create temp table test_only_basis as select * from stage10_objects where object_kind<>'ISO_COUNTRY' limit 1"
    )


def test_measured_same_table_country_index_scaling(synthetic_inputs: Any, tmp_path: Path) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        p.db.execute("set memory_limit='268435456B'")  # TEST_ONLY fixture sort ceiling.
        add_country_shape(p)
        original_count = p.db.execute(
            "select count(*) from stage10_objects"
        ).fetchone()[0]
        previous = 0
        measurements = []
        query = next(
            x
            for x in lineage.LineageProjection.country.__code__.co_consts
            if isinstance(x, str) and x.startswith("select * from ")
        ).format("stage10_objects")
        for count in (1000, 25000, 100000):
            p.db.execute(
                "insert into stage10_objects select p.* replace(from_hex(sha256('TEST_ONLY_OTHER_'||i::varchar)) as reference_object_id) from test_only_basis p cross join range(?,?) t(i)",
                [previous, count],
            )
            previous = count
            # Match the real ctor's object-ID ordering rather than clustering all
            # countries into the fixture's first append-only row group.
            p.db.execute(
                "create or replace table stage10_objects as select * from stage10_objects order by reference_object_id"
            )
            results, elapsed, plans = [], [], []
            for indexed in (False, True):
                if indexed:
                    started = time.perf_counter()
                    p.db.execute(
                        "create index test_only_object_kind on stage10_objects(object_kind)"
                    )
                    index_seconds = time.perf_counter() - started
                started = time.perf_counter()
                results.append([p.country(code) for code in ["DE", "USA", "ZZ"] * 8])
                elapsed.append(time.perf_counter() - started)
                plan = p.db.execute("explain analyze " + query, ["DE"]).fetchall()
                plans.append("Index Scan" in str(plan))
            assert results[0] == results[1]
            measurements.append(
                dict(
                    other_rows=count,
                    country_rows=249,
                    table_rows=original_count + count,
                    queries_per_variant=24,
                    baseline_seconds=elapsed[0],
                    indexed_seconds=elapsed[1],
                    index_build_seconds=index_seconds,
                    index_scan=plans,
                    result_sha256=b.digest(results[0]),
                )
            )
            p.db.execute("drop index test_only_object_kind")
        print(json.dumps({"TEST_ONLY_COUNTRY_INDEX": measurements}, sort_keys=True))
        p.db.execute(
            "create index test_only_object_kind on stage10_objects(object_kind)"
        )
        predicate = query.split("and (", 1)[1]
        variants = {
            "standalone": "select * from stage10_objects where object_kind='ISO_COUNTRY'",
            "materialized": "with countries as materialized (select * from stage10_objects where object_kind='ISO_COUNTRY') select * from countries where ("
            + predicate,
            "offset_zero": "select * from (select * from stage10_objects where object_kind='ISO_COUNTRY' offset 0) countries where ("
            + predicate,
            "fields_only_offset": "select fields from (select fields from stage10_objects where object_kind='ISO_COUNTRY' offset 0) countries where ("
            + predicate,
        }
        probes = []
        for name, sql in variants.items():
            args = [] if name == "standalone" else ["DE"]
            started = time.perf_counter()
            for _ in range(24):
                values = list(contexts.sql_rows(p.db, sql, args))
            seconds = time.perf_counter() - started
            plan = p.db.execute("explain analyze " + sql, args).fetchall()
            probes.append(
                dict(
                    variant=name,
                    index_scan="Index Scan" in str(plan),
                    returned_rows=len(values),
                    seconds=seconds,
                )
            )
        print(
            json.dumps({"TEST_ONLY_COUNTRY_PREDICATE_PROBES": probes}, sort_keys=True)
        )
        started = time.perf_counter()
        p.freeze_reference_inputs(tmp_path / "projection", 256 * 2**20)
        freeze_seconds = time.perf_counter() - started
        started = time.perf_counter()
        frozen = [p.country(code) for code in ["DE", "USA", "ZZ"] * 8]
        assert frozen == results[0]
        print(
            json.dumps(
                {
                    "TEST_ONLY_COUNTRY_FROZEN": dict(
                        queries=24,
                        seconds=time.perf_counter() - started,
                        freeze_seconds=freeze_seconds,
                        frozen_rows=p.db.execute(
                            "select count(*) from b2_iso_countries"
                        ).fetchone()[0],
                        access_mode=p.db.execute(
                            "select current_setting('access_mode')"
                        ).fetchone()[0],
                    )
                },
                sort_keys=True,
            )
        )
    finally:
        p.close()


def add_points(p: Any, count: int=512) -> list[Any]:
    p.db.execute(
        "create temp table test_only_points as select p.* replace(from_hex(sha256('TEST_ONLY_POINT_'||i::varchar)) as reference_object_id) from (select * from stage10_objects where object_kind<>'ISO_COUNTRY' limit 1) p cross join range(?) t(i)",
        [count],
    )
    p.db.execute("insert into stage10_objects select * from test_only_points")
    return [
        row[0]
        for row in p.db.execute(
            "select reference_object_id from test_only_points order by 1"
        ).fetchall()
    ]


def test_measured_reused_typed_point_rows_and_payload_are_identical(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    typed = None
    try:
        ids = add_points(p)
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        typed = p.access
        baseline = contexts.ReferenceAccess(p.db)
        expected: list[Any]
        measurements, expected = [], []
        plain = TypedPrototype(p.db)
        for access in (baseline, plain, typed):
            started = time.perf_counter()
            observed = [
                access._material("objects", "reference_object_id", key)
                for key in ids * 2
            ]
            measurements.append(time.perf_counter() - started)
            if not expected:
                expected = observed
            assert observed == expected
            assert (
                access.cache.limit == baseline.cache.limit
                and len(access.cache.items) <= 256
            )
        for name, key in (
            ("registry", "reference_version_id"),
            ("capabilities", "capability_id"),
        ):
            for (identifier,) in p.db.execute(
                f"select {key} from stage10_{name} order by {key} limit 16"
            ).fetchall():
                assert typed._material(name, key, identifier) == baseline._material(
                    name, key, identifier
                )
        print(
            json.dumps(
                {
                    "TEST_ONLY_TYPED_POINTS": dict(
                        lookups=1024,
                        keys=512,
                        baseline_seconds=measurements[0],
                        plain_typed_seconds=measurements[1],
                        prepared_typed_seconds=measurements[2],
                        logical_material_sha256=b.sha(
                            lineage.shape_bytes(expected)
                        ).hex(),
                        existing_cache_limit=baseline.cache.limit,
                    )
                },
                sort_keys=True,
            )
        )
    finally:
        if typed is not None:
            typed.close()
        if "plain" in locals():
            plain.close()
        p.close()


def test_prepared_point_probes(synthetic_inputs: Any, tmp_path: Path) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    cursor = p.db.cursor()
    try:
        ids = add_points(p)
        cursor.execute(
            "prepare test_only_point as select * from stage10_objects where reference_object_id=$1"
        )
        probes = []
        for variant in ("bound", "hex_literal"):
            try:
                started = time.perf_counter()
                values = []
                for key in ids * 2:
                    if variant == "bound":
                        result = cursor.execute("execute test_only_point(?)", [key])
                    else:
                        result = cursor.execute(
                            "execute test_only_point(from_hex('" + key.hex() + "'))"
                        )
                    values.append(result.fetchone())
                    assert result.fetchone() is None
                probes.append(
                    dict(
                        variant=variant,
                        seconds=time.perf_counter() - started,
                        rows=len(values),
                        status="SUPPORTED",
                    )
                )
            except Exception as error:
                probes.append(
                    dict(
                        variant=variant,
                        status="UNSUPPORTED",
                        exception_class=type(error).__name__,
                    )
                )
        print(json.dumps({"TEST_ONLY_PREPARED_POINT_PROBES": probes}, sort_keys=True))
    finally:
        cursor.close()
        p.close()


def test_complete_real_catalog_prototype_equivalence(synthetic_inputs: Any, tmp_path: Path) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        p.db.execute(
            "update b2_occurrences set source=struct_update(source,stage03_clean_postcode:='00123',stage03_clean_city:='München δοκιμή')"
        )
        baseline = build_invented_catalog(p, tmp_path / "baseline.sqlite")
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        measured = build_invented_catalog(p, tmp_path / "typed.sqlite")
        assert measured == baseline
        rows = [{**r, "channels": list(r["channels"])} for r in p.rows()]
        assert {r["representation"] for r in rows} == {"STANDARD", "NATIVE"}
        assert any(c["source_value"] == "00123" for r in rows for c in r["channels"])
        assert any(
            c["source_value"] == "München δοκιμή" for r in rows for c in r["channels"]
        )
        print(json.dumps({"TEST_ONLY_FULL_CATALOG_DIGEST": measured}, sort_keys=True))
    finally:
        p.close()


def add_fanout(p: Any, count: int=384) -> tuple[Any, int, int]:
    evidence = witness = None
    for candidate in contexts.sql_rows(
        p.db,
        "select * from b2_evidence where question_catalog_id in ('Q01','Q04','Q05','Q06','Q07','Q08','Q09','Q10','Q11')",
    ):
        for value in p.access.witnesses(candidate):
            evidence, witness = candidate, value
            break
        if evidence is not None:
            break
    assert evidence is not None
    assert witness is not None
    ids = {
        witness["reference_object_id"],
        *(x["reference_object_id"] for x in witness["fields"]),
    }
    originals = {key: p.access.object(key) for key in ids}
    non_country_kind = p.db.execute(
        "select object_kind from test_only_basis"
    ).fetchone()[0]
    rows, members = [], []
    match = b.sha(b"TEST_ONLY_FANOUT_MATCH")
    for index in range(count):
        keys = {
            key: key
            if row["object_kind"] == "ISO_COUNTRY"
            and key != witness["reference_object_id"]
            else b.sha(b"TEST_ONLY_FANOUT" + index.to_bytes(4, "big") + key)
            for key, row in originals.items()
        }
        for key, row in originals.items():
            if keys[key] != key:
                rows.append(
                    {
                        **row,
                        "reference_object_id": keys[key],
                        "object_kind": non_country_kind
                        if row["object_kind"] == "ISO_COUNTRY"
                        else row["object_kind"],
                    }
                )
        assert witness is not None
        current = {
            **witness,
            "reference_object_id": keys[witness["reference_object_id"]],
            "fields": [
                {**field, "reference_object_id": keys[field["reference_object_id"]]}
                for field in witness["fields"]
            ],
        }
        members.append(dict(match_set_id=match, member_ordinal=index, witness=current))
    for relation, table, values in (
        ("reference_object", "objects", rows),
        ("reference_match_member", "members", members),
    ):
        p.db.register(
            "test_only_fanout",
            pa.Table.from_pylist(values, schema=s09_reference_contract.relation_schema(relation)),
        )
        p.db.execute(f"insert into stage10_{table} select * from test_only_fanout")
        p.db.unregister("test_only_fanout")
    p.db.execute(
        "update b2_evidence set single_witness=NULL,match_set_id=?,witness_count=? where evidence_id=?",
        [match, count, evidence["evidence_id"]],
    )
    parser = {
        **evidence,
        "evidence_id": b.sha(b"TEST_ONLY_PARSER_FANOUT"),
        "evidence_scope": "PARSER_CANDIDATE",
        "stable_source_row_id_v1": None,
        "single_witness": None,
        "match_set_id": match,
        "witness_count": count,
    }
    p.db.register(
        "test_only_parser",
        pa.Table.from_pylist(
            [parser], schema=s09_reference_contract.relation_schema("candidate_reference_evidence")
        ),
    )
    p.db.execute("insert into b2_evidence select * from test_only_parser")
    p.db.unregister("test_only_parser")
    return match, count, len(rows)


def test_combined_high_fanout_full_catalog_digest_and_measurement(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        add_country_shape(p)
        p.db.execute(
            "insert into stage10_objects select p.* replace(from_hex(sha256('TEST_ONLY_OTHER_'||i::varchar)) as reference_object_id) from test_only_basis p cross join range(25000) t(i)"
        )
        p.db.execute(
            "create or replace table stage10_objects as select * from stage10_objects order by reference_object_id"
        )
        p.db.execute(
            "create index b2_test_object_key on stage10_objects(reference_object_id)"
        )
        match, fanout, objects = add_fanout(p)
        p.db.execute(
            "update b2_occurrences set source=struct_update(source,stage03_clean_postcode:='00123',stage03_clean_city:='München δοκιμή')"
        )
        started = time.perf_counter()
        baseline = build_invented_catalog(p, tmp_path / "fanout_baseline.sqlite")
        baseline_seconds = time.perf_counter() - started
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        started = time.perf_counter()
        observed = build_invented_catalog(p, tmp_path / "fanout_repaired.sqlite")
        repaired_seconds = time.perf_counter() - started
        assert observed == baseline
        assert len(list(p.access.members(match))) == fanout
        assert p.access.prepared_points == {"objects", "registry", "capabilities"}
        print(
            json.dumps(
                {
                    "TEST_ONLY_COMBINED_FANOUT": dict(
                        contexts=4,
                        witnesses_per_selected_evidence=fanout,
                        copied_objects=objects,
                        source_and_parser_evidence=True,
                        baseline_seconds=baseline_seconds,
                        repaired_seconds=repaired_seconds,
                        logical_sha256=observed,
                    )
                },
                sort_keys=True,
            )
        )
    finally:
        p.close()


@pytest.mark.parametrize(
    "case",
    [
        "missing",
        "last_null",
        "duplicate_field",
        "null_array",
        "null_element",
        "ambiguous",
    ],
)
@pytest.mark.parametrize("namespace", ["UNKNOWN", "ISO_ALPHA2", "ISO_ALPHA3"])
def test_frozen_country_preserves_original_edge_cases(
    synthetic_inputs: Any, tmp_path: Path, case: str, namespace: str
) -> None:
    p = project(synthetic_inputs, tmp_path, namespace)
    try:
        row = contexts.one(
            p.db,
            "select * from stage10_objects where object_kind='ISO_COUNTRY' and country_code='DE'",
            [],
        )
        fields = deepcopy(row["fields"])
        alpha2 = next(field for field in fields if field["field_name"] == "alpha_2")
        if case == "missing":
            fields = [
                field
                for field in fields
                if field["field_name"] not in {"alpha_2", "alpha_3"}
            ]
        elif case == "last_null":
            fields.append({**alpha2, "original_value": None})
        elif case == "duplicate_field":
            fields.append({**alpha2, "original_value": "XX"})
            fields.append({**alpha2, "original_value": "DE"})
        elif case == "null_array":
            fields = None
        elif case == "null_element":
            fields.append(None)
        elif case == "ambiguous":
            p.db.execute(
                "insert into stage10_objects select * from stage10_objects where reference_object_id=?",
                [row["reference_object_id"]],
            )
        p.db.execute(
            "update stage10_objects set fields=? where reference_object_id=?",
            [fields, row["reference_object_id"]],
        )

        def result() -> tuple[str, Any] | tuple[Any, Any]:
            try:
                return "VALUE", p.country("DE")
            except Exception as error:
                return type(error), error.args

        expected = result()
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        assert result() == expected
    finally:
        p.close()


def test_frozen_owner_rejects_root_and_cursor_mutation_and_keeps_all_views(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = project(synthetic_inputs, tmp_path)
    try:
        expected = list(p.source_rows())
        countries = list(
            contexts.sql_rows(
                p.db,
                "select * from stage10_objects where object_kind='ISO_COUNTRY' order by reference_object_id",
            )
        )
        original = s12_b2_allocation_limits.duck_connect
        calls = []

        def tracked(connect: Any, *args: Any, **kwargs: Any) -> Any:
            calls.append(kwargs)
            return original(connect, *args, **kwargs)

        monkeypatch.setattr(s12_b2_allocation_limits, "duck_connect", tracked)
        checkpoints = []
        with io.cooperative_io(lambda: checkpoints.append(True)):
            p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        assert calls == [dict(read_only=True)] and len(checkpoints) >= 2
        assert list(p.source_rows()) == expected
        assert (
            list(
                contexts.sql_rows(
                    p.db, "select * from b2_iso_countries order by reference_object_id"
                )
            )
            == countries
        )
        assert p.db.execute(
            "select current_setting('access_mode'),current_setting('threads'),current_setting('temp_directory')"
        ).fetchone() == ("read_only", 1, str(tmp_path / "projection/spill"))
        path = tmp_path / "projection/working.duckdb"
        digest = b.sha(path.read_bytes())
        for db in (p.db, p.db.cursor()):
            try:
                for table in ("stage10_objects", "b2_iso_countries", "stage10_members"):
                    with pytest.raises(duckdb.Error):
                        db.execute("delete from " + table)
            finally:
                if db is not p.db:
                    db.close()
        for _ in range(3):
            assert p.country("DE")[0] == "DE"
        assert b.sha(path.read_bytes()) == digest
        p.validate()
    finally:
        p.close()


def test_reopen_rejects_byte_equal_file_replacement(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = project(synthetic_inputs, tmp_path)
    original = duckdb.connect

    def replacement(path: Path, **kwargs: Any) -> Any:
        source = tmp_path / "projection/working.duckdb"
        backup = tmp_path / "projection/TEST_ONLY_original.duckdb"
        source.rename(backup)
        shutil.copyfile(backup, source)
        source.chmod(0o600)
        return original(path, **kwargs)

    try:
        monkeypatch.setattr(duckdb, "connect", replacement)
        with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
            p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
    finally:
        p.close()


def test_reopen_check_error_survives_failed_close(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = project(synthetic_inputs, tmp_path)
    original = duckdb.connect
    primary = OSError("SECRET_CHECK")
    closed = []

    class BrokenClose:
        def __init__(self, db: Any) -> None:
            self.db = db

        def execute(self, query: Any) -> Any:
            if query.startswith("select current_setting"):
                raise primary
            return self.db.execute(query)

        def close(self) -> None:
            self.db.close()
            closed.append(True)
            raise ValueError("SECRET_CLOSE")

    try:
        monkeypatch.setattr(
            duckdb,
            "connect",
            lambda *a, **kw: BrokenClose(original(*a, **kw)),
        )
        with pytest.raises(OSError) as caught:
            p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        assert caught.value is primary and closed == [True]
    finally:
        p.close()


def test_freeze_binds_the_current_database_before_mutation(synthetic_inputs: Any, tmp_path: Path) -> None:
    p = project(synthetic_inputs, tmp_path)
    other_root = tmp_path / "other"
    other_root.mkdir(mode=0o700)
    other = project(synthetic_inputs, other_root)
    expected = [list(value.source_rows()) for value in (p, other)]
    try:
        with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
            p.freeze_reference_inputs(other_root / "projection", 64 * 2**20)
        assert not hasattr(p, "_country_relation")
        for value, rows in zip((p, other), expected):
            assert value.db.execute(
                "select count(*) from duckdb_tables() where table_name='b2_iso_countries'"
            ).fetchone() == (0,)
            assert list(value.source_rows()) == rows
    finally:
        p.close()
        other.close()


@pytest.mark.parametrize("multiplicity", [0, 2])
def test_typed_point_missing_duplicate_and_error_recovery(
    synthetic_inputs: Any, tmp_path: Path, multiplicity: int
) -> None:
    p = project(synthetic_inputs, tmp_path)
    try:
        key, good = p.db.execute(
            "select reference_object_id from stage10_objects order by reference_object_id limit 2"
        ).fetchall()
        key, good = key[0], good[0]
        if multiplicity == 0:
            p.db.execute(
                "delete from stage10_objects where reference_object_id=?", [key]
            )
        else:
            p.db.execute(
                "insert into stage10_objects select * from stage10_objects where reference_object_id=?",
                [key],
            )
        with pytest.raises(s10_query_contract.Stage10Error) as baseline:
            contexts.ReferenceAccess(p.db).object(key)
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        with pytest.raises(s10_query_contract.Stage10Error) as observed:
            p.access.object(key)
        assert (
            observed.value.args
            == baseline.value.args
            == ("STAGE10_EXACT_KEY_CARDINALITY_INVALID",)
        )
        assert p.access.point is None and p.access.prepared_points == set()
        assert p.access.object(good)["reference_object_id"] == good
        assert p.access.prepared_points == {"objects"}
    finally:
        p.close()


@pytest.mark.parametrize(
    "key", [b"", b"x" * 31, b"x" * 33, "SECRET_CANARY", None, bytearray(32)]
)
def test_prepared_point_rejects_noncanonical_blob_before_sql(key: Any) -> None:
    db = SimpleNamespace(cursor=lambda: pytest.fail("SQL must not start"))
    access = lineage._PointReferenceAccess(db)
    with pytest.raises(
        s10_query_contract.Stage10Error, match="STAGE10_EXACT_KEY_CARDINALITY_INVALID"
    ):
        access.object(key)
    assert access.point is None


def test_point_cleanup_clears_all_statements_and_preserves_primary() -> None:
    primary = OSError("SECRET_PRIMARY")

    class Broken:
        def execute(self, *args: Any) -> None:
            raise primary

        def close(self) -> None:
            raise ValueError("SECRET_CLEANUP")

    access = lineage._PointReferenceAccess(SimpleNamespace(cursor=Broken))
    with pytest.raises(OSError) as caught:
        access.object(bytes(32))
    assert (
        caught.value is primary and access.point is None and not access.prepared_points
    )
    assert "SECRET" not in json.dumps(local.safe_failure(caught.value, "CATALOG_BUILD"))


def test_exact_boundary_blob_ids_and_registry_statement_lifetime(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = project(synthetic_inputs, tmp_path)
    try:
        template = contexts.one(
            p.db,
            "select * from stage10_objects where object_kind<>'ISO_COUNTRY' limit 1",
            [],
        )
        rows = [
            {**template, "reference_object_id": key}
            for key in (bytes(32), b"\xff" * 32, bytes(31) + b"\xff")
        ]
        p.db.register(
            "test_only_boundary_ids",
            pa.Table.from_pylist(
                rows, schema=s09_reference_contract.relation_schema("reference_object")
            ),
        )
        p.db.execute("insert into stage10_objects select * from test_only_boundary_ids")
        p.db.unregister("test_only_boundary_ids")
        baseline = contexts.ReferenceAccess(p.db)
        expected = [
            baseline._material(
                "objects", "reference_object_id", row["reference_object_id"]
            )
            for row in rows
        ]
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        assert [
            p.access._material(
                "objects", "reference_object_id", row["reference_object_id"]
            )
            for row in rows
        ] == expected
        for name, key in [
            ("registry", "reference_version_id"),
            ("capabilities", "capability_id"),
        ]:
            identifier = p.db.execute(
                f"select {key} from stage10_{name} limit 1"
            ).fetchone()[0]
            assert p.access._material(
                name, key, identifier
            ) == contexts.ReferenceAccess(p.db)._material(name, key, identifier)
        assert p.access.prepared_points == {"registry", "capabilities", "objects"}
        point = p.access.point
        p.close()
        assert p.access.point is None and p.access.prepared_points == set()
        with pytest.raises(duckdb.Error):
            point.execute("select 1")
    finally:
        p.close()


@pytest.mark.parametrize("fault", ["ordinal", "count", "representation"])
def test_witness_count_ordinal_representation_guards_unchanged(
    synthetic_inputs: Any, tmp_path: Path, fault: str
) -> None:
    p = project(synthetic_inputs, tmp_path)
    try:
        add_country_shape(p)
        match, count, _ = add_fanout(p, 3)
        evidence = dict(witness_count=count, single_witness=None, match_set_id=match)
        if fault == "ordinal":
            p.db.execute(
                "update stage10_members set member_ordinal=member_ordinal+1 where match_set_id=?",
                [match],
            )
        elif fault == "count":
            evidence["witness_count"] = 4
        else:
            evidence["witness_count"] = 0
        with pytest.raises(s10_query_contract.Stage10Error) as baseline:
            list(contexts.ReferenceAccess(p.db).witnesses(evidence))
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        with pytest.raises(s10_query_contract.Stage10Error) as observed:
            list(p.access.witnesses(evidence))
        assert observed.value.args == baseline.value.args
    finally:
        p.close()
