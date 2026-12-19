"""Invented matched 12A layout/witness repairs, never native forecasts."""

from __future__ import annotations
from pathlib import Path
from typing import Any, Iterator
import json
import time
from unittest.mock import patch

import pytest

import duckdb
from safe_geocoding_pipeline.preprocessing.stages import s10_query_contract
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
import os
import sqlite3
from test_stage09_reference_evaluator import reference_view as reference_view
from test_stage10_context_pipeline import synthetic_inputs as synthetic_inputs
from test_stage12_b2_lineage import project
from test_stage12_b2_allocation_limits import selection
from test_stage12a_catalog_lineage import configuration
from test_stage12a_context_repair import build_invented_catalog
from test_stage12a_lookup_repair import add_country_shape, add_fanout
from safe_geocoding_pipeline.preprocessing.stages import (
    s10_query_contexts as contexts,
    s12_b2_allocation_limits as limits,
    s12_b2_catalog as catalog,
    s12_b2_lineage as lineage,
    s12_storage as io,
    s12a_local_preparation as local,
    s12a_reference_lookup as lookup,
)


class CountingDB:
    """TEST_ONLY scalar counts, no query/argument/result retained."""

    def __init__(self, db: Any, counts: Any) -> None:
        self.db, self.counts = db, counts

    def cursor(self) -> CountingDB:
        return CountingDB(self.db.cursor(), self.counts)

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        for token, name in (
            ("EXECUTE b2_point_objects", "point_object_execute"),
            ("FROM stage10_members", "member_execute"),
        ):
            if token in sql:
                self.counts[name] = self.counts.get(name, 0) + 1
        result = self.db.execute(sql, *args, **kwargs)
        assert result is self.db
        return self

    def __getattr__(self, name: str) -> Any:
        return getattr(self.db, name)


@pytest.mark.parametrize("fanout", [64, 384, 768])
def test_matched_real_highfanout_final_lookup_and_layout(
    synthetic_inputs: Any, tmp_path: Path, fanout: int
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    accesses = []
    try:
        add_country_shape(p)
        p.db.execute(
            "insert into stage10_objects select p.* replace(from_hex(sha256('TEST_ONLY_OTHER_'||i::varchar)) as reference_object_id) from test_only_basis p cross join range(25000) t(i)"
        )
        p.db.execute(
            "create or replace table stage10_objects as select * from stage10_objects order by reference_object_id"
        )
        p.db.execute(
            "create index test_only_object_key on stage10_objects(reference_object_id)"
        )
        _, count, copied = add_fanout(p, fanout)
        p.db.execute(
            "update b2_occurrences set source=struct_update(source,stage03_clean_postcode:='00123',stage03_clean_city:='München δοκιμή')"
        )
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        before = time.perf_counter()
        p.index_reference_objects(tmp_path / "projection")
        preparation_seconds = time.perf_counter() - before
        indexed = p.access
        original = p.db
        measurements, expected = [], None
        build = getattr(catalog.Catalog.build, "__func__")
        for name, access in (
            ("current", lineage._PointReferenceAccess(original)),
            ("indexed_8192", indexed),
        ):
            counts: dict[str, Any] = {}
            p.db = CountingDB(original, counts)
            access.db, p.access = p.db, access
            accesses.append(access)
            path = tmp_path / (name + ".sqlite")

            def selected(cls: Any, *args: Any, **kwargs: Any) -> Any:
                return build(
                    cls,
                    *args,
                    **kwargs,
                    **({"new_page_size": 8192} if name == "indexed_8192" else {}),
                )

            before = time.perf_counter()
            with patch.object(catalog.Catalog, "build", classmethod(selected)):
                observed = build_invented_catalog(p, path)
            elapsed = time.perf_counter() - before
            if expected is None:
                expected = observed
            assert observed == expected
            db = catalog.connect(path, read_only=True)
            try:
                storage = dict(
                    page_size=db.execute("pragma page_size").fetchone()[0],
                    total_bytes=path.stat().st_size,
                    channel_pages=db.execute(
                        "select count(*),sum(pgsize),sum(pagetype='overflow') from dbstat where name='channel'"
                    ).fetchone(),
                )
            finally:
                db.close()
            measurements.append(
                dict(
                    variant=name,
                    seconds=elapsed,
                    counts=counts,
                    logical_sha256=observed,
                    storage=storage,
                    cache_bytes=access.cache.size,
                    cache_limit=access.cache.limit,
                    cache_entries=len(access.cache.items),
                    member_cache_limit=access.member_cache.limit,
                )
            )
        p.db = original
        inventory = dict(indexed.object_lookup.inventory)
        before = time.perf_counter()
        indexed.close()  # Include actual final full content hashes/identity/closure.
        closure_seconds = time.perf_counter() - before
        print(
            json.dumps(
                dict(
                    TEST_ONLY_FINAL_MATCHED_LOOKUP=dict(
                        contexts=4,
                        fanout=count,
                        copied_objects=copied,
                        preparation_seconds=preparation_seconds,
                        closure_seconds=closure_seconds,
                        inventory=inventory,
                        measurements=measurements,
                    )
                ),
                sort_keys=True,
            )
        )
    finally:
        for value in accesses:
            value.close()
        p.close()


def prepare(synthetic_inputs: Any, tmp_path: Path, *, fanout: int=16) -> Any:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    add_country_shape(p)
    add_fanout(p, fanout)
    p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
    p.index_reference_objects(tmp_path / "projection")
    return p


def test_named_optional_pair_is_closed_and_authorization_bound(tmp_path: Path) -> None:
    old = configuration(tmp_path)
    assert local.validate_config(old) is old
    new = {
        **old,
        "catalog_layout": local.CATALOG_LAYOUT,
        "reference_lookup": local.REFERENCE_LOOKUP,
    }
    assert local.validate_config(new) is new
    assert local.authorization_record(old) != local.authorization_record(new)
    for field in ("catalog_layout", "reference_lookup"):
        for invalid in (None, True, 8192, "UNKNOWN", {"schema_version": "UNKNOWN"}):
            with pytest.raises(Exception, match="S12A_LOCAL_IMPLEMENTATION"):
                local.validate_config({**new, field: invalid})


@pytest.mark.parametrize("page", [True, 4096, 16384, "8192", 0])
def test_new_layout_rejects_unknown_sizes_before_creation(tmp_path: Path, page: Any) -> None:
    path = tmp_path / "new.sqlite"
    with pytest.raises(Exception, match="B2_CATALOG_NEW_LAYOUT"):
        catalog.connect(path, new_page_size=page)
    assert not path.exists()


def test_new_layout_preserves_default_and_selected_byte_caps(tmp_path: Path) -> None:
    tmp_path.chmod(0o700)
    ordinary = catalog.connect(tmp_path / "default.sqlite")
    original_ceiling = (
        ordinary.execute("pragma page_size").fetchone()[0]
        * ordinary.execute("pragma max_page_count").fetchone()[0]
    )
    assert ordinary.execute("pragma page_size").fetchone() == (4096,)
    ordinary.close()
    selected = catalog.connect(tmp_path / "selected.sqlite", new_page_size=8192)
    try:
        assert selected.execute("pragma page_size").fetchone() == (8192,)
        assert (
            selected.execute("pragma max_page_count").fetchone()[0] * 8192
            <= original_ceiling
        )
        selected.execute("create table invented(value blob)")
        selected.commit()
    finally:
        selected.close()
    for readonly in (False, True):
        with pytest.raises(Exception, match="B2_CATALOG_NEW_LAYOUT"):
            catalog.connect(
                tmp_path / "selected.sqlite", read_only=readonly, new_page_size=8192
            )
    controls = limits.Controls(selection(sqlite_main_bytes=65536))
    with io.allocation_controls(controls):
        db = catalog.connect(tmp_path / "capped.sqlite", new_page_size=8192)
        try:
            assert db.execute("pragma max_page_count").fetchone()[0] * 8192 == 65536
            db.execute("create table data(value blob)")
            with pytest.raises(sqlite3.OperationalError):
                db.execute("insert into data values(?)", (b"x" * 65536,))
        finally:
            db.close()
    assert (tmp_path / "capped.sqlite").stat().st_size <= 65536


def test_selected_layout_actual_artifact_reopen_and_wrong_layout_rejection(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    build = getattr(catalog.Catalog.build, "__func__")
    retained = []
    try:
        artifact = tmp_path / "artifact"
        io.reserve(artifact)

        def selected(cls: Any, *args: Any, **kwargs: Any) -> Any:
            result = build(cls, *args, **kwargs, new_page_size=8192)
            retained.append(result)
            return result

        with patch.object(catalog.Catalog, "build", classmethod(selected)):
            build_invented_catalog(p, artifact / "catalog.sqlite")
        built = retained[0]
        config = {
            "input_binding": built.binding,
            "source_git_sha": "a" * 40,
            "catalog_layout": local.CATALOG_LAYOUT,
        }
        io.write(artifact / "binding.json", s12_b2_contract.canonical(built.binding))
        provenance = s12_b2_contract.canonical({"SYNTHETIC_ONLY": True})
        io.write(artifact / "accepted_inputs.json", provenance)
        io.write(
            artifact / "_COMMITTED",
            s12_b2_contract.canonical(
                local.artifact_seal(
                    config, built.file_sha256, s12_b2_contract.sha(provenance).hex()
                )
            ),
        )
        assert (
            local.reopen_artifact(artifact, config, expected_counts=None)[
                "catalog_sha256"
            ]
            == built.file_sha256
        )
        # The original config binding remains strict even for equivalent rows.
        with pytest.raises(Exception, match="S12A_ARTIFACT_SEAL"):
            local.reopen_artifact(
                artifact,
                {k: v for k, v in config.items() if k != "catalog_layout"},
                expected_counts=None,
            )
    finally:
        p.close()


def test_index_material_payloads_and_uncovered_keys_are_exact(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = prepare(synthetic_inputs, tmp_path)
    try:
        index = p.access.object_lookup
        baseline = lineage._PointReferenceAccess(p.db)
        try:
            for ordinal in range(index.count):
                key = index.key(ordinal)
                assert p.access._material(
                    "objects", "reference_object_id", key
                ) == baseline._material("objects", "reference_object_id", key)
            covered = {index.key(i) for i in range(index.count)}
            key = next(
                row[0]
                for row in p.db.execute(
                    "select reference_object_id from stage10_objects order by 1"
                ).fetchall()
                if row[0] not in covered
            )
            assert p.access.object(key) == baseline.object(key)
            assert p.access.prepared_points == {"objects"}
            assert (
                index.data_size <= lookup.MAX_PAYLOAD_BYTES
                and index.count * 48 == index.inventory["index_bytes"]
            )
        finally:
            baseline.close()
    finally:
        p.close()


@pytest.mark.parametrize("which", ["record", "payload", "weight"])
def test_explicit_optimization_caps_fallback_without_omitting_science(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, which: str
) -> None:
    name = {
        "record": "MAX_RECORD_BYTES",
        "payload": "MAX_PAYLOAD_BYTES",
        "weight": "MAX_RECORD_WEIGHT",
    }[which]
    monkeypatch.setattr(lookup, name, 1)
    p = prepare(synthetic_inputs, tmp_path)
    try:
        assert p.access.object_lookup.count == p.access.object_lookup.data_size == 0
        selected = p.access
        baseline = lineage._PointReferenceAccess(p.db)
        p.access = baseline
        try:
            expected = build_invented_catalog(p, tmp_path / "fallback_baseline.sqlite")
        finally:
            baseline.close()
            p.access = selected
        assert (
            build_invented_catalog(p, tmp_path / "fallback_indexed.sqlite") == expected
        )
        rows = [{**row, "channels": list(row["channels"])} for row in p.rows()]
        assert rows and any(
            channel["kind"] == "ACCEPTED_REFERENCE"
            for row in rows
            for channel in row["channels"]
        )
        assert p.access.prepared_points == {"objects", "registry", "capabilities"}
    finally:
        p.close()


@pytest.mark.parametrize("multiplicity", [0, 2])
def test_missing_or_duplicate_requested_objects_keep_original_exact_error(
    synthetic_inputs: Any, tmp_path: Path, multiplicity: int
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        row = next(
            contexts.sql_rows(
                p.db, "select * from b2_evidence where single_witness is not null"
            )
        )
        key = row["single_witness"]["reference_object_id"]
        if multiplicity:
            p.db.execute(
                "insert into stage10_objects select * from stage10_objects where reference_object_id=?",
                [key],
            )
        else:
            p.db.execute(
                "delete from stage10_objects where reference_object_id=?", [key]
            )
        with pytest.raises(s10_query_contract.Stage10Error) as expected:
            lineage._PointReferenceAccess(p.db).object(key)
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        p.index_reference_objects(tmp_path / "projection")
        assert p.access.object_lookup.get_or_none(key) is None
        with pytest.raises(s10_query_contract.Stage10Error) as actual:
            p.access.object(key)
        assert (
            actual.value.args
            == expected.value.args
            == ("STAGE10_EXACT_KEY_CARDINALITY_INVALID",)
        )
        assert p.access.object_lookup is None and p.access.point is None
    finally:
        p.close()


@pytest.mark.parametrize("name", ["index", "payload"])
def test_mutated_lookup_never_falls_back_and_closes_all_handles(
    synthetic_inputs: Any, tmp_path: Path, name: str
) -> None:
    p = prepare(synthetic_inputs, tmp_path)
    item = p.access.object_lookup
    key = item.key(0)
    try:
        path = item.root / name
        raw = path.read_bytes()
        path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
            p.access.object(key)
        assert item.closed and p.access.object_lookup is None
        assert item.index_file.closed and item.data.closed
    finally:
        p.close()


def test_cached_hit_does_not_hide_full_content_closure_failure(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = prepare(synthetic_inputs, tmp_path)
    item = p.access.object_lookup
    key = item.key(0)
    p.access.object(key)
    raw = (item.root / "payload").read_bytes()
    (item.root / "payload").write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    assert p.access.object(key)["reference_object_id"] == key
    with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
        p.close()
    assert item.closed
    p.close()


def test_reference_generation_and_fresh_directory_are_bound(synthetic_inputs: Any, tmp_path: Path) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        with pytest.raises(Exception, match="B2_REFERENCE_LOOKUP_SCOPE"):
            p.index_reference_objects(tmp_path / "projection")
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
            p.index_reference_objects(tmp_path / "other")
        p.index_reference_objects(tmp_path / "projection")
        with pytest.raises(Exception, match="B2_REFERENCE_LOOKUP_SCOPE"):
            p.index_reference_objects(tmp_path / "projection")
        with pytest.raises(duckdb.Error):
            p.db.execute("delete from stage10_objects")
    finally:
        p.close()


@pytest.mark.parametrize("case", ["ordinal", "count"])
def test_witness_order_and_count_guards_are_identical(
    synthetic_inputs: Any,
    tmp_path: Path,
    case: str,
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        add_country_shape(p)
        match, count, _ = add_fanout(p, 16)
        p.db.execute(
            "delete from stage10_members where match_set_id=? and member_ordinal=?",
            [match, 0 if case == "ordinal" else count - 1],
        )

        def consume() -> None:
            stream = p.rows()
            try:
                for row in stream:
                    list(row["channels"])
            finally:
                stream.close()

        def outcome() -> tuple[Any, Any]:
            try:
                consume()
            except s10_query_contract.Stage10Error as error:
                return type(error), error.args
            pytest.fail("Witness corruption must be rejected")

        expected = outcome()
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        p.index_reference_objects(tmp_path / "projection")
        assert outcome() == expected
    finally:
        p.close()


def test_lookup_failure_keeps_first_error_even_when_cleanup_fails() -> None:
    primary = OSError("SECRET_PRIMARY")

    class Broken:
        def get_or_none(self, key: str) -> None:
            raise primary

        def close(self) -> None:
            raise ValueError("SECRET_CLEANUP")

    access = lineage._PointReferenceAccess(None)
    setattr(access, "object_lookup", Broken())
    with pytest.raises(OSError) as actual:
        access.object(bytes(32))
    assert actual.value is primary and access.object_lookup is None
    assert "SECRET" not in json.dumps(local.safe_failure(primary, "CATALOG_BUILD"))


def test_builder_failure_is_distinct_from_point_cardinality_and_preserves_primary(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
    primary = OSError("SECRET_BUILD")
    original_rows = contexts.sql_rows
    original_open = os.fdopen
    closed = []

    class BrokenClose:
        def __init__(self, stream: Any) -> None:
            self.stream = stream

        def __getattr__(self, name: str) -> Any:
            return getattr(self.stream, name)

        def close(self) -> None:
            self.stream.close()
            closed.append(True)
            raise ValueError("SECRET_CLOSE")

    def failed(*args: Any, **kwargs: Any) -> Iterator[Any]:
        stream = original_rows(*args, **kwargs)
        try:
            yield next(stream)
            raise primary
        finally:
            stream.close()

    try:
        monkeypatch.setattr(contexts, "sql_rows", failed)
        monkeypatch.setattr(
            os, "fdopen", lambda *a, **kw: BrokenClose(original_open(*a, **kw))
        )
        with pytest.raises(OSError) as actual:
            p.index_reference_objects(tmp_path / "projection")
        assert actual.value is primary and len(closed) == 2
        assert p.access.object_lookup is None
        assert "SECRET" not in json.dumps(
            local.safe_failure(actual.value, "LINEAGE_INPUT_VALIDATE")
        )
    finally:
        p.close()


def test_decode_failure_is_not_treated_as_uncovered(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
    monkeypatch.setattr(lookup, "bounded_material", lambda row: b"invalid")
    p.index_reference_objects(tmp_path / "projection")
    item = p.access.object_lookup
    try:
        with pytest.raises(s10_query_contract.Stage10Error, match="STAGE10_REFERENCE_CACHE"):
            p.access.object(item.key(0))
        assert item.closed and p.access.object_lookup is None and p.access.point is None
    finally:
        p.close()


def test_full_content_hash_is_checked_even_if_metadata_check_is_injected_away(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = prepare(synthetic_inputs, tmp_path)
    item = p.access.object_lookup
    raw = (item.root / "payload").read_bytes()
    (item.root / "payload").write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    monkeypatch.setattr(item, "check", lambda: None)  # TEST_ONLY isolate content check.
    with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
        p.close()
    assert item.closed and item.index_file.closed and item.data.closed
    p.close()


def test_all_typed_edge_bytes_and_boundary_blob_keys_roundtrip(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    item = None
    try:
        template = contexts.one(
            p.db,
            "select * from stage10_objects where object_kind<>'ISO_COUNTRY' limit 1",
            [],
        )
        fields = template["fields"]
        fields = [
            {**field, "original_value": "00123 München δοκιμή"} for field in fields
        ]
        for key, value in ((bytes(32), fields), (b"\xff" * 32, None)):
            p.db.execute(
                "insert into stage10_objects select * replace(? as reference_object_id,? as fields) from stage10_objects where reference_object_id=?",
                [key, value, template["reference_object_id"]],
            )
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        monkeypatch.setattr(
            lookup,
            "QUERY",
            "select * from stage10_objects order by reference_object_id",
        )
        row_limit = p.db.execute("select count(*) from stage10_objects").fetchone()[0]
        item = lookup.prepare(p.db, tmp_path / "boundary_lookup", row_limit=row_limit)
        for key in (bytes(32), b"\xff" * 32):
            expected = p.access._material("objects", "reference_object_id", key)
            actual = item.get_or_none(key)
            assert actual == expected
            assert (
                contexts.encoded(s10_query_contract.ordered_values(actual[0], item.schema))
                == actual[1]
            )
    finally:
        if item is not None:
            item.close()
        p.close()


def test_new_layout_preserves_initiating_failure_when_close_also_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tmp_path.chmod(0o700)
    primary = OSError("SECRET_CAP")
    real_connect = sqlite3.connect

    class BrokenClose:
        def __init__(self, db: Any) -> None:
            self.db = db

        def __getattr__(self, name: str) -> Any:
            return getattr(self.db, name)

        def close(self) -> None:
            self.db.close()
            raise ValueError("SECRET_CLOSE")

    monkeypatch.setattr(
        sqlite3, "connect", lambda *a, **kw: BrokenClose(real_connect(*a, **kw))
    )

    def failed(db: Any) -> None:
        raise primary

    monkeypatch.setattr(limits, "sqlite_cap", failed)
    with pytest.raises(OSError) as actual:
        catalog.connect(tmp_path / "selected.sqlite", new_page_size=8192)
    assert actual.value is primary


def test_new_layout_never_adopts_an_intervening_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tmp_path.chmod(0o700)
    path = tmp_path / "intervening.sqlite"
    original = limits.sqlite_before
    saved = []

    def intervening(selected: Path) -> None:
        original(selected)
        selected.touch(mode=0o600)
        saved.append(selected.stat().st_ino)

    monkeypatch.setattr(limits, "sqlite_before", intervening)
    monkeypatch.setattr(
        sqlite3,
        "connect",
        lambda *a, **kw: pytest.fail("Existing file must never be opened"),
    )
    with pytest.raises(FileExistsError):
        catalog.connect(path, new_page_size=8192)
    assert path.stat().st_ino == saved[0] and path.read_bytes() == b""


def test_lookup_requires_the_current_frozen_database(synthetic_inputs: Any, tmp_path: Path) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
    try:
        p.db.execute("set search_path='system'")
        assert p.db.execute("select current_database()").fetchone() == ("system",)
        with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
            p.index_reference_objects(tmp_path / "projection")
        assert not (tmp_path / "projection/object_lookup").exists()
    finally:
        p.close()


def test_short_write_is_a_build_failure_before_any_lookup_is_installed(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
    original = os.fdopen

    class ShortWrite:
        def __init__(self, stream: Any) -> None:
            self.stream = stream

        def __getattr__(self, name: str) -> Any:
            return getattr(self.stream, name)

        def write(self, raw: bytes) -> Any:
            return self.stream.write(raw[:-1])

    try:
        monkeypatch.setattr(
            os, "fdopen", lambda *a, **kw: ShortWrite(original(*a, **kw))
        )
        with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
            p.index_reference_objects(tmp_path / "projection")
        assert p.access.object_lookup is None
        assert (tmp_path / "projection/object_lookup/index").stat().st_size == 47
    finally:
        p.close()
