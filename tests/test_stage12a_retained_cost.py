"""Invented endpoints and clocks only; no native/protected execution authority."""

from __future__ import annotations
from typing import Any
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sqlite3
import time

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_catalog
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
from safe_geocoding_pipeline.preprocessing.stages import s12_retrieval_contract
from safe_geocoding_pipeline.preprocessing.stages import s12a_retained_state
from test_stage12a_retained_state import invented_endpoint as invented_endpoint
from test_stage12a_catalog_lineage import population as population
from safe_geocoding_pipeline.preprocessing.stages import s12a_retained_cost as cost


@pytest.fixture
def endpoint(invented_endpoint: Any, population: Any, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any]:
    selected, path = invented_endpoint
    original, _, _ = population
    db = sqlite3.connect(path)
    for table in (
        "stratum",
        "occurrence_tuple",
        "membership",
        "family",
        "mapping",
        "hypothesis",
        "channel",
        "context",
        "semantic",
        "source_lineage",
    ):
        db.execute("delete from " + table)
    for table in (
        "source_lineage",
        "semantic",
        "context",
        "channel",
        "hypothesis",
        "mapping",
        "family",
        "membership",
        "occurrence_tuple",
        "stratum",
    ):
        rows = original.db.execute("select * from " + table).fetchall()
        if rows:
            db.executemany(
                "insert into "
                + table
                + " values("
                + ",".join("?" for _ in rows[0])
                + ")",
                rows,
            )
    db.commit()
    db.close()
    record = s12a_retained_state.CONFIG_PATH
    data = json.loads(record.read_bytes())
    data["input_binding"] = original.binding
    record.write_bytes(s12_b2_contract.canonical(data))
    monkeypatch.setattr(
        s12a_retained_state, "ORIGINAL_CONFIG", hashlib.sha256(record.read_bytes()).hexdigest()
    )
    info = path.stat()
    s12a_retained_state.EXPECTED.update(
        bytes=info.st_size,
        mtime_seconds=info.st_mtime_ns // 10**9,
        ctime_seconds=info.st_ctime_ns // 10**9,
    )
    selected.update(
        schema_version=cost.VERSION,
        operation=cost.OPERATION,
        prior_inspection_result_sha256=cost.PRIOR_RESULT_SHA,
        original_configuration_sha256=s12a_retained_state.ORIGINAL_CONFIG,
        expected_catalog=deepcopy(s12a_retained_state.EXPECTED),
    )
    monkeypatch.setattr(cost, "require_goethe_nhr_slurm", lambda *a: None)
    return selected, path


def make_owner(endpoint: tuple[Any, Any]) -> Any:
    cfg, _ = endpoint
    out, scratch = Path(cfg["output_path"]), Path(cfg["scratch_path"])
    out.mkdir(mode=0o700)
    scratch.mkdir(mode=0o700)
    owner = cost.Owner(cfg, time.monotonic())
    owner.journal = cost.Journal(
        out / "state.jsonl", owner.started, anchor=s12a_retained_state.ROOT
    )
    return owner


def finish(owner: Any) -> None:
    owner.cleanup()
    if owner.journal:
        owner.journal.close()
    owner.guard.close()


def test_actual_cost_flow_single_hash_closed_output_and_unchanged_main(
    endpoint: tuple[Any, Any], tmp_path: Path
) -> None:
    cfg, path = endpoint
    before = path.read_bytes()
    result = cost.run(cfg, repository=tmp_path)
    assert result["status"] == "COST_MEASUREMENTS_CLOSED", result.get("failure")
    assert result["scientific_completion"] is False and result["closure_complete"]
    assert result["catalog_sha256"] == hashlib.sha256(before).hexdigest()
    assert result["hash_bytes_read"] == len(before) and path.read_bytes() == before
    assert result["observations"]["context"] == dict(
        rows=3, eof=True, upper_bound=69747, extra_row=False
    )
    assert set(result["plans"]) == {
        "SOURCE_CONTEXT",
        "REQUEST_CONTEXT",
        "TRAVERSE_CONTEXT",
        "ANTI_NEW",
    }
    assert result["outcomes"]["VALIDATE_RELATIONS"]["status"] == "COMPLETE"
    assert result["view_scope"] == "COST_ONLY_VERIFIED_OWNER_VIEW"
    assert cost.validate_result(result, cfg) is result
    out = Path(cfg["output_path"])
    rows = [
        json.loads(line) for line in (out / "state.jsonl").read_bytes().splitlines()
    ]
    assert len(rows) == 64 and result["journal"]["records"] == 64
    assert (out / "state.jsonl").stat().st_size <= cost.MAX_JOURNAL
    assert (out / "result.json").stat().st_size <= cost.MAX_RESULT
    assert [r["phase"] for r in rows if r["event"] == "BEGIN"] == list(cost.PHASES)
    assert next(i for i, r in enumerate(rows) if r["phase"] == "PLANS") < next(
        i for i, r in enumerate(rows) if r["phase"] == "COUNT_CORE"
    )
    for field, extra in [
        ("metrics", {"UNKNOWN": "TEST_ONLY_SECRET"}),
        ("outcomes", {"UNKNOWN": {"status": "COMPLETE", "value": "TEST_ONLY_SECRET"}}),
        ("plans", {"UNKNOWN": "TEST_ONLY_SECRET"}),
    ]:
        bad = deepcopy(result)
        bad[field].update(extra)
        with pytest.raises(Exception):
            cost.validate_result(bad, cfg)


def test_returned_value_is_persisted_before_postguard_and_not_end(
    endpoint: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = make_owner(endpoint)
    now = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(time, "monotonic_ns", lambda: int(now[0] * 10**9))
    owner.started = owner.journal.started = 100.0

    def returned() -> int:
        now[0] += 2
        return 7

    try:
        with pytest.raises(Exception, match="S12A_COST_PHASE_LIMIT"):
            owner.invoke("COUNT_CONTEXT", 1, returned)
        rows = [json.loads(r) for r in owner.journal.path.read_bytes().splitlines()]
        assert [r["event"] for r in rows] == [
            "BEGIN",
            "PRE_FUNCTION",
            "FUNCTION_ENTER",
            "RETURN",
            "FAILED",
        ]
        assert rows[-2]["details"]["value"] == 7
        assert owner.state["outcomes"]["COUNT_CONTEXT"]["observed_return"] == 7
        assert (
            owner.state["limit"]["reason"] == "PHASE"
            and owner.state["limit"]["phase_remaining_ns"] < 0
        )
        assert owner.metrics["COUNT_CONTEXT"]["function_returned"] is True
    finally:
        finish(owner)


def test_cap_is_retained_and_next_genuine_phase_uses_original_run_origin(
    endpoint: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = make_owner(endpoint)
    now = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(time, "monotonic_ns", lambda: int(now[0] * 10**9))
    owner.started = owner.journal.started = 100.0

    def over() -> int:
        now[0] += 2
        return 1

    try:
        assert owner.invoke("ANTI_OLD", 1, over, capped=True) is None
        old = deepcopy(owner.state["outcomes"]["ANTI_OLD"])
        assert old["status"] == "CAPPED" and old["limit"]["reason"] == "PHASE"
        assert owner.invoke("ANTI_NEW", 1, lambda: 0) == 0
        assert owner.started == 100 and owner.state["outcomes"]["ANTI_OLD"] == old
        now[0] = 1901
        with pytest.raises(Exception, match="S12A_COST_RUN_LIMIT"):
            owner.invoke("CLOSE", 60, lambda: None)
        assert owner.state["limit"]["reason"] == "RUN"
    finally:
        finish(owner)


@pytest.mark.parametrize(
    "code", ["S12A_COST_OUTPUT", "S12A_COST_STATE", "LP1_DENIAL_NOT_ACTIVE"]
)
def test_actual_sqlite_callback_preserves_any_first_guard_identity(
    endpoint: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    owner = make_owner(endpoint)
    db = sqlite3.connect(":memory:")
    expected = s12_retrieval_contract.Stage12Error(code)

    def failed() -> None:
        raise expected

    monkeypatch.setattr(owner, "check", failed)
    db.set_progress_handler(owner.callback, 1000)
    try:
        with pytest.raises(type(expected)) as actual:
            owner.sql_call(
                "RELATIONS",
                db.execute,
                "with recursive n(x) as(values(1) union all select x+1 from n where x<100000) select sum(x) from n",
            )
        assert actual.value is expected and owner.first == []
    finally:
        db.close()
        finish(owner)


def test_diagnostic_only_sql_checks_do_not_add_resource_guard_per_row(
    endpoint: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = make_owner(endpoint)
    calls = []
    monkeypatch.setattr(owner, "guarded", lambda: calls.append(True))
    db = sqlite3.connect(":memory:")
    try:
        cursor = cost.Cursor(
            owner, db.execute("select 1 union all select 1"), "RELATIONS"
        )
        assert list(cursor) == [(1,), (1,)]
        assert calls == [] and owner.metrics["OPEN"]["diagnostic_calls"] == 3
    finally:
        db.close()
        finish(owner)


def test_view_requires_full_verified_owner_and_main_is_ro_temp_is_writable(
    endpoint: tuple[Any, Any],
) -> None:
    owner = make_owner(endpoint)
    try:
        owner.invoke("OPEN", 60, owner.open)
        owner.invoke("SCHEMA", 30, owner.schema)
        with pytest.raises(Exception, match="COST_ONLY_VERIFIED_OWNER_VIEW"):
            cost.CostView(owner)
        owner.state["catalog_sha256"] = owner.invoke("FULL_HASH", 900, owner.full_hash)
        owner.hash_verified = True
        view = cost.CostView(owner)
        with pytest.raises(sqlite3.Error):
            view.db.execute("create table TEST_ONLY_MAIN(x)")
        view.db.execute("create temp table TEST_ONLY_TEMP(x)")
        view.db.execute("drop table temp.TEST_ONLY_TEMP")
        with pytest.raises(sqlite3.Error):
            view.db.execute("attach ':memory:' as TEST_ONLY_OTHER")
        for method in (view.seal, view.verify, view.close):
            with pytest.raises(Exception, match="COST_ONLY_VERIFIED_OWNER_VIEW"):
                method()
    finally:
        finish(owner)


def test_partial_walk_extra_sentinel_and_true_eof_are_distinct(
    endpoint: tuple[Any, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner = make_owner(endpoint)
    try:
        owner.invoke("OPEN", 60, owner.open)
        actual = owner.invoke("COUNT_CONTEXT", 60, lambda: owner.count("context"))
        assert actual == dict(rows=3, eof=True, upper_bound=69747, extra_row=False)
        monkeypatch.setitem(cost.TABLE_LIMITS, "context", 2)
        limited = owner.invoke("COUNT_CONTEXT", 60, lambda: owner.count("context"))
        assert limited == dict(rows=3, eof=False, upper_bound=2, extra_row=True)
    finally:
        finish(owner)


def test_unrelated_sqlite_interrupt_is_not_relabelled_as_prior_guard(endpoint: tuple[Any, Any]) -> None:
    owner = make_owner(endpoint)
    db = sqlite3.connect(":memory:")
    db.set_progress_handler(lambda: 1, 1000)
    try:
        with pytest.raises(sqlite3.OperationalError) as actual:
            owner.sql_call(
                "RELATIONS",
                db.execute,
                "with recursive n(x) as(values(1) union all select x+1 from n where x<100000) select sum(x) from n",
            )
        assert (
            actual.value.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT
            and owner.first == []
        )
    finally:
        db.close()
        finish(owner)


def test_slow_identity_is_measured_before_function_without_entering_sql(
    endpoint: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = make_owner(endpoint)
    try:
        owner.invoke("OPEN", 60, owner.open)
        now = [100.0]
        monkeypatch.setattr(time, "monotonic", lambda: now[0])
        monkeypatch.setattr(time, "monotonic_ns", lambda: int(now[0] * 10**9))
        owner.started = owner.journal.started = 100.0
        real = owner.bound.check

        def slow() -> None:
            real()
            now[0] += 2

        monkeypatch.setattr(owner.bound, "check", slow)
        with pytest.raises(Exception, match="S12A_COST_PHASE_LIMIT"):
            owner.invoke(
                "COUNT_CONTEXT",
                1,
                lambda: pytest.fail("No SQL/function after expired identity check"),
            )
        m = owner.metrics["COUNT_CONTEXT"]
        assert not m["function_entered"] and m["identity_wall_ns"] == 2 * 10**9
        assert owner.state["limit"]["reason"] == "PHASE"
    finally:
        finish(owner)


def test_pre_sql_postcheck_operands_prevent_entry_after_check_time(
    endpoint: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = make_owner(endpoint)
    now = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(time, "monotonic_ns", lambda: int(now[0] * 10**9))
    owner.started = owner.phase_started = 100.0
    owner.deadline = 101
    real = owner.limit_only
    armed = [True]

    def delayed(**kw: Any) -> None:
        real(**kw)
        if armed[0]:
            armed[0] = False
            now[0] += 2

    monkeypatch.setattr(owner, "limit_only", delayed)
    try:
        with pytest.raises(Exception, match="S12A_COST_PHASE_LIMIT"):
            owner.sql_call(
                "RELATIONS",
                lambda: pytest.fail("No expensive SQL after expired pre-call check"),
            )
        pre = owner.state["pre_sql"]
        assert (
            not pre["entered"]
            and pre["before_guard"]["phase_remaining_ns"] > 0
            and pre["before_call"]["phase_remaining_ns"] < 0
        )
    finally:
        finish(owner)


def test_complete_and_late_failure_counter_widths_fit_closed_limits(
    endpoint: tuple[Any, Any],
    tmp_path: Path,
) -> None:
    cfg, _ = endpoint
    result = cost.run(cfg, repository=tmp_path)
    assert result["status"] == "COST_MEASUREMENTS_CLOSED"
    for m in result["metrics"].values():
        for group in (
            "function",
            "guard",
            "callback_guard",
            "diagnostic",
            "identity",
            "recorder",
            "fsync",
        ):
            m[group]["wall_ns"] = 1_800_000_000_000
            m[group]["cpu_ns"] = 3_600_000_000_000
            if group != "function":
                m[group]["calls"] = 5 if group in ("recorder", "fsync") else 12_115_735
        m["vm_steps_approx"] = 50_000_000
    for m in result["sql_metrics"].values():
        m.update(calls=1_600_000, wall_ns=1_800_000_000_000, cpu_ns=3_600_000_000_000)
    cost.validate_result(result, cfg)
    complete_bytes = len(s12_b2_contract.canonical(result))
    late = deepcopy(result)
    late["status"] = "COST_INSPECTION_INCOMPLETE"
    late["failure"] = cost.failure(s12_retrieval_contract.Stage12Error("S12A_COST_RUN_LIMIT"))
    operands = deepcopy(late["pre_sql"]["before_call"])
    operands.update(run_remaining_ns=-1, run_remaining_ms=-1)
    late["phase"] = "VALIDATE_RELATIONS"
    late["limit"] = {"reason": "RUN", **operands}
    returned = late["outcomes"]["VALIDATE_RELATIONS"]["value"]
    late["outcomes"]["VALIDATE_RELATIONS"] = {
        "status": "FAILED",
        "failure": late["failure"],
        "limit": late["limit"],
        "observed_return": returned,
    }
    cost.validate_result(late, cfg)
    late_bytes = len(s12_b2_contract.canonical(late))
    assert (
        complete_bytes + 256 <= cost.MAX_RESULT and late_bytes + 256 <= cost.MAX_RESULT
    )
    assert result["journal"]["bytes"] <= cost.MAX_JOURNAL
    rows = [
        json.loads(line)
        for line in (Path(cfg["output_path"]) / "state.jsonl").read_bytes().splitlines()
    ]
    wide = cost.Journal(
        Path(cfg["output_path"]) / "size-stress.jsonl", 0, anchor=s12a_retained_state.ROOT
    )

    def expand(value: Any, key: str="") -> Any:
        if isinstance(value, dict):
            return {k: expand(v, k) for k, v in value.items()}
        if isinstance(value, list):
            return [expand(v, key) for v in value]
        if type(value) is int and (
            "remaining" in key
            or key in ("run_elapsed_ms", "phase_elapsed_ms", "vm_steps_approx")
        ):
            return 1_800_000_000_000 if key.endswith("_ns") else 1_800_000
        return value

    try:
        for row in rows:
            wide.emit(row["phase"], row["event"], expand(row["details"]))
        wide_snapshot = wide.snapshot()
        assert (
            wide_snapshot["records"] == 64
            and wide_snapshot["bytes"] <= cost.MAX_JOURNAL
        )
    finally:
        wide.close()
    print(
        json.dumps(
            dict(
                TEST_ONLY_CLOSED_SIZE_STRESS=dict(
                    complete_bytes=complete_bytes,
                    late_failure_bytes=late_bytes,
                    journal_bytes=result["journal"]["bytes"],
                    wide_journal_bytes=wide_snapshot["bytes"],
                    native_identity_width_reserve=256,
                )
            )
        )
    )


def test_plain_vs_metrics_wrapped_actual_validation_counts_match(
    endpoint: tuple[Any, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg, path = endpoint
    original = s12a_retained_state.read_record(
        s12a_retained_state.CONFIG_PATH, s12a_retained_state.ORIGINAL_CONFIG
    )
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    plain = s12_b2_catalog.Catalog(
        path, original["input_binding"], expected_file_sha256=digest, read_only=True
    )
    try:
        before = time.perf_counter()
        expected = plain.validate_relations()
        plain_seconds = time.perf_counter() - before
    finally:
        plain.close()
    before = time.perf_counter()
    result = cost.run(cfg, repository=tmp_path)
    wrapped_seconds = time.perf_counter() - before
    assert result["status"] == "COST_MEASUREMENTS_CLOSED"
    assert result["outcomes"]["VALIDATE_RELATIONS"]["value"] == expected
    method_seconds = (
        result["metrics"]["VALIDATE_RELATIONS"]["function"]["wall_ns"] / 10**9
    )
    print(
        json.dumps(
            dict(
                TEST_ONLY_ACTUAL_VALIDATION_OVERHEAD=dict(
                    plain_method_seconds=plain_seconds,
                    instrumented_method_seconds=method_seconds,
                    instrumented_whole_fixture_seconds=wrapped_seconds,
                    qualification="Inclusive instrumented cost; no timing gate or native forecast; diagnostic counters do not cover all wrapper bookkeeping.",
                )
            )
        )
    )
