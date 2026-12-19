"""Invented SQLite endpoints only; no native/protected access or authority."""

from __future__ import annotations
from pathlib import Path
from typing import Any
from copy import deepcopy
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
from safe_geocoding_pipeline.preprocessing.stages import s12_retrieval_contract
from safe_geocoding_pipeline.preprocessing.stages import s12a_retained_state
import os
from test_stage12a_retained_cost import endpoint as endpoint, make_owner, finish
from test_stage12a_retained_state import invented_endpoint as invented_endpoint
from test_stage12a_catalog_lineage import population as population
from safe_geocoding_pipeline.preprocessing.stages import s12a_retained_cost as cost


def select(endpoint: tuple[dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any]:
    config, path = endpoint
    config["validation_temp_policy"] = cost.TEMP_POLICY
    monkeypatch.setattr(
        cost, "SELECTED_CATALOG_SHA", hashlib.sha256(path.read_bytes()).hexdigest()
    )
    # TEST_ONLY resource report; no corresponding space is allocated or needed.
    monkeypatch.setattr(
        os, "statvfs", lambda path: SimpleNamespace(f_bavail=2**28, f_frsize=4096)
    )
    return config, path


def verified_owner(endpoint: tuple[dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch) -> Any:
    select(endpoint, monkeypatch)
    owner = make_owner(endpoint)
    owner.invoke("OPEN", 60, owner.open)
    owner.invoke("SCHEMA", 30, owner.schema)
    owner.state["catalog_sha256"] = owner.invoke("FULL_HASH", 900, owner.full_hash)
    owner.hash_verified = True
    return owner


def mutate_before_owner(endpoint: tuple[dict[str, Any], Path], sql: str, parameters: Any) -> None:
    _, path = endpoint
    db = sqlite3.connect(path)
    try:
        db.execute(sql, parameters)
        db.commit()
    finally:
        db.close()
    info = path.stat()
    s12a_retained_state.EXPECTED.update(
        bytes=info.st_size,
        mtime_seconds=info.st_mtime_ns // 10**9,
        ctime_seconds=info.st_ctime_ns // 10**9,
    )


def test_selected_real_validation_ro_main_default_and_quote(
    endpoint: tuple[dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config, path = select(endpoint, monkeypatch)
    before = path.read_bytes()
    result = cost.run(config, repository=tmp_path)
    assert result["status"] == "COST_MEASUREMENTS_CLOSED", result.get("failure")
    assert result["outcomes"]["VALIDATE_RELATIONS"]["status"] == "COMPLETE"
    assert path.read_bytes() == before
    assert result["temp_page_cap_bytes"] == 16 * 2**30
    storage = cost.decode_temporary_storage(result["temporary_storage"])
    assert storage["initial"]["page_count"] == storage["initial"]["freelist_count"] == 0
    assert storage["quote"] == cost.storage_quote(
        storage["inputs"], storage["initial"]["page_size"]
    )
    assert storage["quote"]["operating_quote"] <= 64 * 2**30
    assert storage["last"]["page_count"] > 0 and storage["sample_count"] == 2
    assert storage["compared_mask"] == 63
    assert (
        storage["last"]["page_size"] * storage["last"]["max_page_count"] == 16 * 2**30
    )
    incomplete = deepcopy(result)
    incomplete["temporary_storage"][
        cost.TEMP_STORAGE_FIELDS.index("compared_mask")
    ] ^= 1
    with pytest.raises(Exception, match="S12A_COST_OUTPUT"):
        cost.validate_result(incomplete, config)
    assert result["journal"]["records"] == 64
    assert cost.validate_result(result, config) is result
    ordinary = deepcopy(config)
    del ordinary["validation_temp_policy"]
    with pytest.raises(Exception):
        cost.validate_result(result, ordinary)
    for invalid in (True, 1, None, "UNKNOWN"):
        bad = deepcopy(config)
        bad["validation_temp_policy"] = invalid
        with pytest.raises(Exception, match="S12A_COST_CONFIG"):
            cost.validate_config(bad)
    print(
        json.dumps(
            {
                "selected_result_bytes": len(s12_b2_contract.canonical(result)),
                "quote": storage["quote"],
            }
        )
    )


def test_selected_rejects_wrong_hash_and_existing_temp(
    endpoint: tuple[dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner = verified_owner(endpoint, monkeypatch)
    try:
        monkeypatch.setattr(cost, "SELECTED_CATALOG_SHA", "0" * 64)
        with pytest.raises(Exception, match="S12A_COST_TEMP_QUOTE"):
            cost.CostView(owner)
        assert "temporary_storage" not in owner.state
        monkeypatch.setattr(cost, "SELECTED_CATALOG_SHA", owner.state["catalog_sha256"])
        owner.db.execute("pragma query_only=off")
        owner.db.execute("create temp table TEST_ONLY_PRIOR(x)")
        owner.db.execute("pragma query_only=on")
        with pytest.raises(Exception, match="S12A_COST_TEMP_QUOTE"):
            cost.CostView(owner)
    finally:
        finish(owner)


def test_named_cap_and_quote_fit_gate_remain_distinct(
    endpoint: tuple[dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner = verified_owner(endpoint, monkeypatch)
    try:
        monkeypatch.setattr(cost, "MAX_DIAGNOSTIC_STORAGE", 1)
        with pytest.raises(Exception, match="S12A_COST_TEMP_QUOTE"):
            cost.CostView(owner)
        assert "quote" in owner.state["temporary_storage"]
        assert owner.temp_storage_ready is False
        assert "temp_page_cap_bytes" not in owner.state
    finally:
        finish(owner)


def test_real_cap13_and_automatic_rollback_sampled_pages(
    endpoint: tuple[dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner = verified_owner(endpoint, monkeypatch)
    monkeypatch.setattr(cost, "TEMP_SAMPLE_INTERVAL", 1)
    try:
        view = cost.CostView(owner)
        with pytest.raises(sqlite3.Error):
            view.db.execute("create table TEST_ONLY_FORBIDDEN(x)")
        owner.db.execute("pragma temp.max_page_count=16")
        view.db.executescript(
            "create temp table expected_membership(q blob,cell blob,source blob,primary key(q,cell,source)) without rowid;"
        )
        with pytest.raises(sqlite3.OperationalError) as actual:
            for n in range(512):
                view.db.execute(
                    "insert or ignore into expected_membership values(?,?,?)",
                    (n.to_bytes(32, "big"), b"TEST_ONLY" * 128, b"x" * 32),
                )
        assert actual.value.sqlite_errorcode == sqlite3.SQLITE_FULL
        storage = owner.state["temporary_storage"]
        assert storage["peak"]["page_count"] == 16
        assert storage["first_error"]["page_count"] < storage["peak"]["page_count"]
        assert storage["first_error"]["max_page_count"] == 16
        assert storage["first_error"]["inserts"] == owner.temp_inserts
        decoded = cost.decode_temporary_storage(cost.export_temporary_storage(storage))
        assert decoded["operation"] == "EXPECTED_MEMBERSHIP_INSERT"
        assert decoded["compared_mask"] == 0
    finally:
        finish(owner)


def test_error_snapshot_failure_preserves_actual_sqlite13_object(
    endpoint: tuple[dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner = verified_owner(endpoint, monkeypatch)
    seen = []
    try:
        cost.CostView(owner)
        owner.db.execute("pragma temp.max_page_count=16")
        owner.db.execute(
            "create temp table expected_membership(q blob,cell blob,source blob,primary key(q,cell,source)) without rowid"
        )
        monkeypatch.setattr(owner, "sample_temporary_storage", lambda: None)

        def bad_snapshot() -> None:
            error = ValueError("TEST_ONLY_SECRET")
            owner.state["limit"] = {"reason": "TEST_ONLY_SNAPSHOT_LIMIT"}
            owner.first.append(error)
            raise error

        monkeypatch.setattr(owner, "temporary_snapshot", bad_snapshot)

        def execute(*args: Any) -> Any:
            try:
                return owner.db.execute(*args)
            except sqlite3.OperationalError as error:
                seen.append(error)
                raise

        def exhausted() -> None:
            for n in range(512):
                owner.sql_call(
                    "EXPECTED_INSERT",
                    execute,
                    "insert into expected_membership values(?,?,?)",
                    (n.to_bytes(32, "big"), b"TEST_ONLY" * 128, b"x" * 32),
                )

        with pytest.raises(sqlite3.OperationalError) as actual:
            owner.invoke("VALIDATE_RELATIONS", 60, exhausted)
        assert actual.value is seen[0] and actual.value.sqlite_errorcode == 13
        assert not owner.first and owner.state["limit"] is None
        assert (
            owner.state["outcomes"]["VALIDATE_RELATIONS"]["failure"]["sqlite_errorcode"]
            == 13
        )
        safe = owner.state["temporary_storage"]["snapshot_failure"]
        assert safe[
            "exception_class"
        ] == "ValueError" and "TEST_ONLY_SECRET" not in json.dumps(safe)
    finally:
        finish(owner)


def test_expected_quote_uses_mapped_metadata_not_derived_payload(
    endpoint: tuple[dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner = verified_owner(endpoint, monkeypatch)
    try:
        cost.CostView(owner)
        inputs = deepcopy(owner.state["temporary_storage"]["inputs"])
        base = cost.storage_quote(inputs, 4096)
        inputs["metadata_edges"] += 1000000
        larger_expected = cost.storage_quote(inputs, 4096)
        assert larger_expected["named_quote"] > base["named_quote"]
        inputs = deepcopy(owner.state["temporary_storage"]["inputs"])
        inputs["membership_bytes"] += 100000000
        larger_actual = cost.storage_quote(inputs, 4096)
        assert larger_actual["named_quote"] == base["named_quote"]
        assert larger_actual["except_quote"] > base["except_quote"]
        for key, value in (
            ("edges", 142678),
            ("families", 172113),
            ("metadata_max", s12_b2_contract.MAX_METADATA + 1),
        ):
            bad = deepcopy(inputs)
            bad[key] = value
            with pytest.raises(Exception, match="S12A_COST_TEMP_QUOTE"):
                cost.storage_quote(bad, 4096)
        wide = deepcopy(inputs)
        wide.update(
            edges=142677,
            families=172112,
            queries=105805,
            contexts=69747,
            metadata_max=s12_b2_contract.MAX_METADATA,
            metadata_edges=142677 * s12_b2_contract.MAX_METADATA,
            metadata_families=172112 * s12_b2_contract.MAX_METADATA,
        )
        assert cost.storage_quote(wide, 4096)["named_quote"] > cost.MAX_NAMED_TEMP
    finally:
        finish(owner)


@pytest.mark.parametrize("name", ("UNKNOWN", 'Q1"\\\n', "Q" * 1000))
def test_quote_rejects_nonfrozen_family_without_exporting_name(
    endpoint: tuple[dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    mutate_before_owner(
        endpoint,
        "update family set name=? where u=(select u from family limit 1) and name='Q1'",
        (name,),
    )
    owner = verified_owner(endpoint, monkeypatch)
    try:
        with pytest.raises(Exception, match="S12A_COST_TEMP_QUOTE"):
            cost.CostView(owner)
        assert "inputs" not in owner.state["temporary_storage"]
        assert name not in json.dumps(
            cost.failure(s12_retrieval_contract.Stage12Error("S12A_COST_TEMP_QUOTE"))
        )
    finally:
        finish(owner)


def test_quote_rejects_noncanonical_context_blob_before_fill(
    endpoint: tuple[dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, path = endpoint
    db = sqlite3.connect(path)
    raw = db.execute("select metadata from context limit 1").fetchone()[0]
    db.close()
    noncanonical = json.dumps(json.loads(raw), indent=1, ensure_ascii=False).encode()
    mutate_before_owner(
        endpoint,
        "update context set metadata=? where u=(select u from context limit 1)",
        (noncanonical,),
    )
    owner = verified_owner(endpoint, monkeypatch)
    try:
        with pytest.raises(Exception, match="S12A_COST_TEMP_QUOTE"):
            cost.CostView(owner)
        assert "inputs" not in owner.state["temporary_storage"]
    finally:
        finish(owner)


def test_quote_canonical_unicode_and_utf8_mode_country_lengths(
    endpoint: tuple[dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, path = endpoint
    db = sqlite3.connect(path)
    raw = db.execute("select metadata from context limit 1").fetchone()[0]
    db.close()
    metadata = json.loads(raw)
    metadata["script"] = 'TEST_ONLY_Я\x00"'
    mutate_before_owner(
        endpoint,
        "update context set metadata=? where u=(select u from context limit 1)",
        (s12_b2_contract.canonical(metadata),),
    )
    mode, country = 'TEST_ONLY_Я\x00"', '国\\"'
    mutate_before_owner(
        endpoint, "update semantic set mode=?,country=?", (mode, country)
    )
    owner = verified_owner(endpoint, monkeypatch)
    try:
        cost.CostView(owner)
        inputs = owner.state["temporary_storage"]["inputs"]
        assert inputs["mode_max"] == len(mode.encode())
        assert inputs["country_max"] == len(country.encode())
        assert inputs["family_name_max"] == 2
    finally:
        finish(owner)


@pytest.mark.parametrize("part", ("initial", "inputs", "quote", "first_error"))
def test_selected_nested_safe_schema_rejects_unknown_text(
    endpoint: tuple[dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path, part: str
) -> None:
    config, _ = select(endpoint, monkeypatch)
    result = cost.run(config, repository=tmp_path)
    bad = deepcopy(result)
    index = cost.TEMP_STORAGE_FIELDS.index(part)
    if bad["temporary_storage"][index] is None:
        bad["temporary_storage"][index] = []
    bad["temporary_storage"][index].append("TEST_ONLY_SECRET")
    with pytest.raises(Exception):
        cost.validate_result(bad, config)


def test_selected_complete_late_failure_and_sample_widths_fit(
    endpoint: tuple[dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config, _ = select(endpoint, monkeypatch)
    result = cost.run(config, repository=tmp_path)
    assert result["status"] == "COST_MEASUREMENTS_CLOSED"
    for metric in result["metrics"].values():
        for group in (
            "function",
            "guard",
            "callback_guard",
            "diagnostic",
            "identity",
            "recorder",
            "fsync",
        ):
            metric[group].update(wall_ns=1_800_000_000_000, cpu_ns=3_600_000_000_000)
            if group != "function":
                metric[group]["calls"] = (
                    5 if group in ("recorder", "fsync") else 12_115_735
                )
        metric["vm_steps_approx"] = 50_000_000
    for metric in result["sql_metrics"].values():
        metric.update(
            calls=1_600_000, wall_ns=1_800_000_000_000, cpu_ns=3_600_000_000_000
        )
    storage = cost.decode_temporary_storage(result["temporary_storage"])
    storage["inputs"].update(
        edges=142677,
        families=172112,
        contexts=69747,
        queries=105805,
        metadata_max=2000,
        metadata_edges=142677 * 2000,
        metadata_families=172112 * 2000,
        membership_rows=711691,
        membership_bytes=1000000000,
        tuple_rows=172038,
        tuple_bytes=500000000,
        stratum_rows=105805,
        stratum_bytes=500000000,
    )
    storage["quote"] = cost.storage_quote(
        storage["inputs"], storage["initial"]["page_size"]
    )
    for label in ("last", "peak", "first_error"):
        storage[label] = dict(
            inserts=1163414,
            page_size=4096,
            page_count=4194303,
            freelist_count=0,
            max_page_count=4194304,
            available_bytes=123456789012345,
            visible_bytes=1234567890,
        )
    storage["sample_count"] = 20
    storage["operation"] = "OCCURRENCE_TUPLE_EXPECTED_MINUS_ACTUAL"
    result["temporary_storage"] = cost.export_temporary_storage(storage)
    cost.validate_result(result, config)
    late = deepcopy(result)
    late.update(
        status="COST_INSPECTION_INCOMPLETE",
        phase="VALIDATE_RELATIONS",
        failure=cost.failure(s12_retrieval_contract.Stage12Error("S12A_COST_RUN_LIMIT")),
    )
    operands = deepcopy(late["pre_sql"]["before_call"])
    operands.update(run_remaining_ns=-1, run_remaining_ms=-1)
    late["limit"] = dict(reason="RUN", **operands)
    returned = late["outcomes"]["VALIDATE_RELATIONS"]["value"]
    late["outcomes"]["VALIDATE_RELATIONS"] = dict(
        status="FAILED",
        failure=late["failure"],
        limit=late["limit"],
        observed_return=returned,
    )
    storage["snapshot_failure"] = cost.failure(ValueError("TEST_ONLY_SECRET"))
    late["temporary_storage"] = cost.export_temporary_storage(storage)
    late["cleanup_failure"] = cost.failure(ValueError("TEST_ONLY_SECRET"))
    late["closure_complete"] = False
    cost.validate_result(late, config)
    sizes = {
        "complete": len(s12_b2_contract.canonical(result)),
        "late_failure": len(s12_b2_contract.canonical(late)),
    }
    print(json.dumps({"selected_wide_result_bytes": sizes}))
    assert max(sizes.values()) + 256 <= cost.MAX_RESULT
