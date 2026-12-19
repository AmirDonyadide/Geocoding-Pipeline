"""Current12A exact decode/member/body path; invented bounded conformance only."""

from __future__ import annotations
from pathlib import Path
from typing import Any, Callable, Iterator
from copy import deepcopy
import json
import struct
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s10_query_contract
from safe_geocoding_pipeline.preprocessing.stages import s10_query_operations
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
import os
from test_stage09_reference_evaluator import reference_view as reference_view
from test_stage10_context_pipeline import synthetic_inputs as synthetic_inputs
from test_stage12_b2_lineage import project
from test_stage12a_catalog_lineage import configuration
from test_stage12a_context_repair import build_invented_catalog
from test_stage12a_lookup_repair import add_country_shape, add_fanout
from test_stage12a_profiling import control
from stage12_b2_synthetic import Authority
from safe_geocoding_pipeline.preprocessing.stages import (
    s10_query_contexts as cx,
    s10_reference_store as store,
    s12_b2_catalog as catalog,
    s12_b2_lineage as lineage,
    s12a_hot_path as hot,
    s12a_local_preparation as local,
    s12a_profiling as profile,
)


def prepare(synthetic_inputs: Any, tmp_path: Path, *, enabled: bool=True, fanout: int=64) -> tuple[Any, Any]:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    add_country_shape(p)
    match, _, _ = add_fanout(p, fanout)
    p.db.execute(
        "update b2_occurrences set source=struct_update(source,stage03_clean_postcode:='00123',stage03_clean_city:='München δοκιμή')"
    )
    p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
    p.index_reference_objects(tmp_path / "projection", hot_path=enabled)
    return p, match


def outcome(fn: Callable[..., Any]) -> tuple[str, Any] | tuple[Any, Any]:
    try:
        return ("VALUE", fn())
    except Exception as error:
        return (type(error), error.args)


def test_named_hot_scope_requires_both_options_and_rejects_frozen_work_v1(tmp_path: Path) -> None:
    cfg = configuration(tmp_path)
    cfg.update(
        catalog_layout=local.CATALOG_LAYOUT,
        reference_lookup=local.REFERENCE_LOOKUP,
        hot_path=hot.VERSION,
    )
    assert local.validate_config(cfg) is cfg
    for field in ("catalog_layout", "reference_lookup"):
        changed = {k: v for k, v in cfg.items() if k != field}
        with pytest.raises(Exception, match="S12A_LOCAL_IMPLEMENTATION"):
            local.validate_config(changed)
    for invalid in (None, True, "UNKNOWN", dict[str, object]()):
        with pytest.raises(Exception, match="S12A_LOCAL_IMPLEMENTATION"):
            local.validate_config({**cfg, "hot_path": invalid})
    outer = control(tmp_path)
    outer["build_configuration"].update(
        catalog_layout=local.CATALOG_LAYOUT,
        reference_lookup=local.REFERENCE_LOOKUP,
        hot_path=hot.VERSION,
    )
    assert profile.validate_profile_config(outer) is outer
    outer["work_attribution"] = "stage12a_lookup_channel_work_v1"
    with pytest.raises(Exception, match="S12A_PROFILE_CONFIGURATION"):
        profile.validate_profile_config(outer)


@pytest.mark.parametrize("invalid", [None, 1, "UNKNOWN", {}])
def test_accepted_build_rejects_non_boolean_body_policy_before_input(invalid: Any) -> None:
    # Deliberately omit the other inputs to check the order of validation.
    missing: Any = None
    with pytest.raises(Exception, match="B2_CATALOG_BODY_POLICY"):
        catalog.build_accepted(
            missing,
            missing,
            missing,
            repository=missing,
            lineage=missing,
            authority=missing,
            scratch=missing,
            memory_bytes=missing,
            reuse_channel_body=invalid,
        )


def test_all_material_and_malformed_decoding_are_the_original_result(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p, match = prepare(synthetic_inputs, tmp_path)
    try:
        item = p.access.object_lookup
        decode = hot.decoder(item.schema)
        for i in range(item.count):
            row, payload = item.material(i)
            assert decode(payload) == store.decode(payload, item.schema) == row
            assert cx.encoded(s10_query_contract.ordered_values(row, item.schema)) == payload
        payload = item.material(0)[1]
        cases = [payload[:i] for i in range(len(payload))]
        cases += [
            payload + b"X",
            b"",
            struct.pack(">Q", 999),
            payload[:8] + b"\xff" + payload[9:],
        ]
        for value in cases:
            assert outcome(lambda: decode(value)) == outcome(
                lambda: store.decode(value, item.schema)
            )
        for value in (
            None,
            True,
            b"\x00",
            2**64 - 1,
            "00123 München δοκιμή",
            [None],
            (b"x" * 32,),
        ):
            # Wrong primitive/list kinds retain the old decoder's exact behavior.
            values: list[Any] = [None] * len(item.schema)
            values[0] = value
            raw = cx.encoded(values)
            assert outcome(lambda: decode(raw)) == outcome(
                lambda: store.decode(raw, item.schema)
            )
    finally:
        p.close()


def test_hot_material_does_not_convert_io_or_identity_failures_to_decode_fallback(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, _ = prepare(synthetic_inputs, tmp_path)
    primary = OSError("TEST_ONLY_IO")
    item = p.access.object_lookup
    try:

        def failed(*a: Any) -> None:
            raise primary

        with patch.object(os, "pread", failed):
            with pytest.raises(OSError) as actual:
                item.material(0)
        assert actual.value is primary
        path = item.root / "index"
        raw = path.read_bytes()
        path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
        with pytest.raises(Exception, match="B2_REFERENCE_GENERATION"):
            p.access.object(item.key(0))
    finally:
        p.close()


@pytest.mark.parametrize("fanout", [2, 64, 768])
def test_typed_member_values_payloads_order_and_caches_match_original(
    synthetic_inputs: Any, tmp_path: Path, fanout: int
) -> None:
    p, match = prepare(synthetic_inputs, tmp_path, fanout=fanout)
    baseline = lineage._PointReferenceAccess(p.db)
    try:
        expected = list(baseline.members(match))
        actual = list(p.access.members(match))
        assert actual == expected and len(actual) == fanout
        for a, b in zip(actual, expected, strict=True):
            schema = cx.reference_schema("reference_match_member")
            assert cx.encoded(s10_query_contract.ordered_values(a, schema)) == cx.encoded(
                s10_query_contract.ordered_values(b, schema)
            )
        assert p.access.member_cache.limit == baseline.member_cache.limit == 4 * 2**20
        assert (
            len(p.access.member_cache.items) <= 256
            and p.access.member_cache.size <= 4 * 2**20
        )
    finally:
        baseline.close()
        p.close()


def test_pre_fetch_bound_and_post_fetch_weight_are_both_within_original_page_budget(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        add_country_shape(p)
        match, _, _ = add_fanout(p, 32)
        row = next(
            cx.sql_rows(
                p.db, "select * from stage10_members where match_set_id=?", [match]
            )
        )
        witness = deepcopy(row["witness"])
        witness["fields"] = [
            {**witness["fields"][0], "field_name": "A" * 65536 + "東京都", "ordinal": i}
            for i in range(4)
        ]
        p.db.execute(
            "update stage10_members set witness=? where match_set_id=?",
            [witness, match],
        )
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        count = hot.batch_size(p.db, match)
        assert count is not None and 1 <= count < 32
        pre = p.db.execute(hot.BOUND_QUERY, [match]).fetchone()[0]
        assert pre * count <= s10_query_operations.PAGE_BYTES
        rows = list(hot.typed_members(p.db, match, count))
        assert len(rows) == 32
        assert all(hot.row_weight(row) <= pre for row in rows)
        assert all(
            sum(hot.row_weight(x) for x in rows[i : i + count]) <= s10_query_operations.PAGE_BYTES
            for i in range(0, len(rows), count)
        )
    finally:
        p.close()


@pytest.mark.parametrize("case", ["ordinal", "count", "duplicate"])
def test_witness_failures_keep_the_same_original_guard(
    synthetic_inputs: Any, tmp_path: Path, case: str
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        add_country_shape(p)
        match, count, _ = add_fanout(p, 64)
        if case == "duplicate":
            p.db.execute(
                "insert into stage10_members select * from stage10_members where match_set_id=? and member_ordinal=0",
                [match],
            )
        else:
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

        expected = outcome(consume)
        p.freeze_reference_inputs(tmp_path / "projection", 64 * 2**20)
        p.index_reference_objects(tmp_path / "projection", hot_path=True)
        assert outcome(consume) == expected
    finally:
        p.close()


@pytest.mark.parametrize("shape", ["null", "oversize"])
def test_unsafe_pre_fetch_extent_uses_the_unchanged_original_member_stream(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shape: str
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    try:
        add_country_shape(p)
        match, _, _ = add_fanout(p, 2)
        row = next(cx.sql_rows(p.db, hot.MEMBER_QUERY, [match]))
        witness = deepcopy(row["witness"])
        witness["fields"] = (
            None
            if shape == "null"
            else [{**witness["fields"][0], "field_name": "X" * (2**21 + 1)}]
        )
        p.db.execute(
            "update stage10_members set witness=? where match_set_id=?",
            [witness, match],
        )
        expected = list(p.access.members(match))
        p.access.member_cache = cx.ByteCache(4 * 2**20)
        p.access.hot_path = True
        assert hot.batch_size(p.db, match) is None
        monkeypatch.setattr(
            hot,
            "typed_members",
            lambda *a: pytest.fail("Unsafe extent must retain original Arrow stream"),
        )
        assert list(p.access.members(match)) == expected
    finally:
        p.close()


@pytest.mark.parametrize(
    "mode", ["early", "fetch_error", "close_error", "too_many", "too_heavy"]
)
def test_typed_stream_closes_and_preserves_primary_and_post_fetch_guards(
    synthetic_inputs: Any, tmp_path: Path, mode: str
) -> None:
    p = project(synthetic_inputs, tmp_path, "UNKNOWN")
    add_country_shape(p)
    match, _, _ = add_fanout(p, 64)
    closed, counts = [], []
    primary, secondary = OSError("TEST_ONLY_FETCH"), OSError("TEST_ONLY_CLOSE")

    class Cursor:
        def __init__(self) -> None:
            self.raw = p.db.cursor()

        @property
        def description(self) -> Any:
            return self.raw.description

        def execute(self, *args: Any) -> Any:
            self.raw.execute(*args)
            return self

        def fetchmany(self, count: int) -> Any:
            counts.append(count)
            if mode == "fetch_error":
                raise primary
            values = self.raw.fetchmany(count)
            if mode == "too_many":
                return values + values[:1]
            if mode == "too_heavy":
                values[0][2]["fields"][0]["field_name"] = "X" * (2**21 + 1)
            return values

        def close(self) -> None:
            closed.append(True)
            self.raw.close()
            if mode in ("early", "fetch_error", "close_error"):
                raise secondary

    stream = hot.typed_members(SimpleNamespace(cursor=Cursor), match, 32)
    try:
        if mode == "early":
            assert next(stream)["member_ordinal"] == 0
            stream.close()  # GeneratorExit remains primary over close failure.
        elif mode in ("fetch_error", "close_error"):
            with pytest.raises(OSError) as actual:
                list(stream)
            assert actual.value is (primary if mode == "fetch_error" else secondary)
        else:
            with pytest.raises(Exception, match="B2_MEMBER_BATCH_BOUND"):
                next(stream)  # Invalid returned batch cannot expose even its first row.
        assert closed == [True] and counts and max(counts) == 32
    finally:
        stream.close()
        p.close()


def test_positive_lineage_callback_mutation_retains_the_original_second_encoding(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, _ = prepare(synthetic_inputs, tmp_path, fanout=2)
    original_rows, require = p.rows, Authority.require
    observed = []

    def rows() -> Iterator[dict[str, Any]]:
        for row in original_rows():
            channels = list(row["channels"])
            channels[0]["dependence_class"] = "PROVEN_DISJOINT"
            yield {**row, "channels": channels}

    def authority(self: Any, purpose: str, digest: Any, context: Any) -> None:
        require(self, purpose, digest, context)
        if purpose == "positive_importer_lineage":
            context["TEST_ONLY_CALLBACK_VALUE"] = "00123 München 東京都"
            observed.append(True)

    monkeypatch.setattr(p, "rows", rows)
    monkeypatch.setattr(Authority, "require", authority)
    build = getattr(catalog.Catalog.build, "__func__")
    try:
        expected = build_invented_catalog(p, tmp_path / "callback_original.sqlite")
        first = len(observed)

        def selected(cls: Any, *args: Any, **kwargs: Any) -> Any:
            return build(cls, *args, reuse_channel_body=True, **kwargs)

        with patch.object(catalog.Catalog, "build", classmethod(selected)):
            assert (
                build_invented_catalog(p, tmp_path / "callback_hot.sqlite") == expected
            )
        assert first > 0 and len(observed) == first * 2
    finally:
        p.close()


@pytest.mark.parametrize("fanout", [384, 768])
def test_connected_production_selected_hot_path_scaling_matches_complete_digest(
    synthetic_inputs: Any, tmp_path: Path, fanout: int
) -> None:
    measurements, expected = [], None
    for enabled in (False, True):
        root = tmp_path / ("selected" if enabled else "original")
        root.mkdir(mode=0o700)
        p = project(synthetic_inputs, root, "UNKNOWN")
        try:
            add_country_shape(p)
            match, _, _ = add_fanout(p, fanout)
            # Same16-field invented high-fanout shape as the paired prototype.
            values = list(
                cx.sql_rows(
                    p.db,
                    "select * from stage10_objects where reference_object_id in (select witness.reference_object_id from stage10_members where match_set_id=?)",
                    [match],
                )
            )
            for row in values:
                fields = [
                    *row["fields"],
                    *[
                        {
                            **row["fields"][0],
                            "field_name": f"INVENTED_{i}",
                            "ordinal": i + 100,
                            "original_value": f"00123 München δοκιμή 東京都 {i}",
                        }
                        for i in range(14)
                    ],
                ]
                p.db.execute(
                    "update stage10_objects set fields=? where reference_object_id=?",
                    [fields, row["reference_object_id"]],
                )
            p.db.execute(
                "update b2_occurrences set source=struct_update(source,stage03_clean_postcode:='00123',stage03_clean_city:='München δοκιμή')"
            )
            p.freeze_reference_inputs(root / "projection", 64 * 2**20)
            p.index_reference_objects(root / "projection", hot_path=enabled)
            build = getattr(catalog.Catalog.build, "__func__")

            def selected(cls: Any, *args: Any, **kwargs: Any) -> Any:
                return build(
                    cls, *args, new_page_size=8192, reuse_channel_body=enabled, **kwargs
                )

            started = time.perf_counter()
            with patch.object(catalog.Catalog, "build", classmethod(selected)):
                digest = build_invented_catalog(p, root / "catalog.sqlite")
            p.close()  # Include real selected lookup identity/hash closure in timing.
            elapsed = time.perf_counter() - started
            expected = digest if expected is None else expected
            assert digest == expected
            measurements.append(
                dict(selected=enabled, seconds=elapsed, logical_sha256=digest)
            )
        finally:
            p.close()
    print(
        json.dumps(
            dict(TEST_ONLY_ACTUAL_CURRENT_PATH=measurements, fanout=fanout),
            sort_keys=True,
        )
    )


def test_complete_catalog_digest_and_single_row_body_are_identical(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, _ = prepare(synthetic_inputs, tmp_path, fanout=64)
    build = getattr(catalog.Catalog.build, "__func__")
    real = s12_b2_contract.canonical
    calls = []

    def canonical(value: Any) -> Any:
        if (
            type(value) is dict
            and "origin_claim_key" in value
            and "candidate_field" in value
        ):
            calls.append(id(value))
        return real(value)

    monkeypatch.setattr(s12_b2_contract, "canonical", canonical)
    try:
        expected = build_invented_catalog(p, tmp_path / "original.sqlite")
        before = len(calls)

        def selected(cls: Any, *args: Any, **kwargs: Any) -> Any:
            return build(
                cls, *args, new_page_size=8192, reuse_channel_body=True, **kwargs
            )

        with patch.object(catalog.Catalog, "build", classmethod(selected)):
            actual = build_invented_catalog(p, tmp_path / "hot.sqlite")
        assert actual == expected and len(calls) - before == before // 2
        assert p.access.hot_path and p.access.object_lookup.decoder is not None
    finally:
        p.close()
