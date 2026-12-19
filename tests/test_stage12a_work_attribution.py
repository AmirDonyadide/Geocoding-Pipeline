"""Actual profile seams with invented rows and strict retained scalar replay."""

from __future__ import annotations
from typing import Any, Iterator
import ast
from copy import deepcopy
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import time
from unittest.mock import patch

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
from test_stage09_reference_evaluator import reference_view as reference_view
from test_stage10_context_pipeline import synthetic_inputs as synthetic_inputs
from test_stage12a_context_repair import build_invented_catalog
from test_stage12a_layout_witness_repair import prepare
from test_stage12a_profiling import control
from safe_geocoding_pipeline.preprocessing.stages import (
    s10_query_contexts as contexts,
    s12_b2_catalog as catalog,
    s12a_disk_attribution as disk,
    s12a_local_preparation as local,
    s12a_profiling as profile,
    s12a_work_attribution as work,
)


def recorder(tmp_path: Path, **kwargs: Any) -> Any:
    tmp_path.chmod(0o700)
    return profile.Recorder(
        tmp_path / "profile.jsonl",
        started=kwargs.pop("started", time.monotonic()),
        disk_attribution=dict(
            schema_version=disk.VERSION,
            summary_path=str(tmp_path / "disk-attribution.json"),
        ),
        work_attribution=work.VERSION,
        **kwargs,
    )


def test_opt_in_is_closed_and_requires_current_inputs_and_disk(tmp_path: Path) -> None:
    cfg = control(tmp_path)
    cfg["build_configuration"].update(
        catalog_layout=local.CATALOG_LAYOUT, reference_lookup=local.REFERENCE_LOOKUP
    )
    cfg["disk_attribution"] = dict(
        schema_version=disk.VERSION,
        summary_path=str(
            Path(cfg["profile_record_path"]).parent / "disk-attribution.json"
        ),
    )
    cfg["work_attribution"] = work.VERSION
    assert profile.validate_profile_config(cfg) is cfg
    for field in ("disk_attribution",):
        changed = deepcopy(cfg)
        changed.pop(field)
        with pytest.raises(Exception, match="S12A_PROFILE_CONFIGURATION"):
            profile.validate_profile_config(changed)
    for field in ("catalog_layout", "reference_lookup"):
        changed = deepcopy(cfg)
        changed["build_configuration"].pop(field)
        with pytest.raises(Exception, match="S12A_PROFILE_CONFIGURATION"):
            profile.validate_profile_config(changed)
    for value in (None, True, "UNKNOWN", dict[str, object]()):
        with pytest.raises(Exception, match="S12A_PROFILE_CONFIGURATION"):
            profile.validate_profile_config({**cfg, "work_attribution": value})


def test_actual_catalog_identity_decode_fallback_member_and_double_canonical_are_transparent(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = prepare(synthetic_inputs, tmp_path, fanout=32)
    r = recorder(tmp_path)
    item = p.access.object_lookup
    original_methods = {
        name: getattr(item, name)
        for name in ("check", "lower", "material", "get_or_none")
    }
    try:
        expected = build_invented_catalog(p, tmp_path / "baseline.sqlite")
        p.access.cache = contexts.ByteCache()
        p.access.member_cache = contexts.ByteCache(4 * 2**20)
        # The baseline warmed its lazy cursor; the actual native binding occurs
        # before the first context access and starts with no point cursor.
        if p.access.point is not None:
            p.access.point.close()
            p.access.point = None
            p.access.prepared_points.clear()
        r.work.bind_projection(
            p
        )  # TEST_ONLY full fixture; native prefix wrapper is tested separately.
        p.progress = r.boundary
        p.db = profile.Database(p.db, r, sqlite=False)
        p.access.db = p.db
        real_canonical = s12_b2_contract.canonical
        calls = []

        def canonical(value: Any) -> Any:
            if (
                type(value) is dict
                and "origin_claim_key" in value
                and "candidate_field" in value
            ):
                calls.append(id(value))
            return real_canonical(value)

        monkeypatch.setattr(s12_b2_contract, "canonical", canonical)
        original_build = getattr(catalog.Catalog.build, "__func__")

        def measured(cls: Any, *args: Any, **kwargs: Any) -> Any:
            return original_build(cls, *args, profiling=r, new_page_size=8192, **kwargs)

        # Count only the unchanged four real metadata calls of lookup.check.
        original_stat, original_lstat = os.fstat, Path.lstat
        counts = dict(fd=0, path=0)
        fds = {item.index_file.fileno(), item.data.fileno()}
        paths = {item.root / "index", item.root / "payload"}

        def stat(fd: int) -> Any:
            if fd in fds:
                counts["fd"] += 1
            return original_stat(fd)

        def lstat(path: Path, *a: Any, **kw: Any) -> Any:
            if path in paths:
                counts["path"] += 1
            return original_lstat(path, *a, **kw)

        with (
            patch.object(catalog.Catalog, "build", classmethod(measured)),
            patch.object(os, "fstat", stat),
            patch.object(Path, "lstat", lstat),
        ):
            observed = build_invented_catalog(p, tmp_path / "measured.sqlite")
        assert observed == expected
        metrics = r.work.metrics
        checks = metrics["LOOKUP_IDENTITY"]["returned"]
        assert checks > 0 and counts == dict(fd=checks * 2, path=checks * 2)
        assert (
            metrics["LOOKUP_INDEX"]["returned"]
            == metrics["LOOKUP_READ_DECODE"]["returned"]
            == checks
        )
        assert metrics["POINT_FALLBACK"]["entered"] == 0
        assert (
            metrics["MEMBER_STREAM"]["entered"]
            == metrics["MEMBER_STREAM"]["returned"]
            > 0
        )
        assert (
            metrics["MEMBER_STREAM"]["items"] >= 32
            and metrics["MEMBER_STREAM"]["execute_calls"] > 0
        )
        channel_count = len(calls) // 2
        assert len(calls) == channel_count * 2 and all(
            a == b for a, b in zip(calls[::2], calls[1::2])
        )
        assert (
            metrics["CHANNEL_CANONICAL"]["entered"]
            == metrics["CHANNEL_CANONICAL"]["returned"]
            == len(calls)
        )
        # Actual verified-uncovered fallback keeps original SQL and its 0/1 guard.
        covered = {item.key(i) for i in range(item.count)}
        key = next(
            x[0]
            for x in p.db.execute(
                "select reference_object_id from stage10_objects"
            ).fetchall()
            if x[0] not in covered
        )
        p.access.object(key)
        assert metrics["POINT_FALLBACK"]["returned"] == 1
        assert (
            metrics["POINT_FALLBACK"]["execute_calls"] >= 1
            and metrics["POINT_FALLBACK"]["fetch_calls"] == 2
        )
        assert work.validate(r.work.snapshot())
        r.work.restore()
        assert all(
            getattr(item, name) == value for name, value in original_methods.items()
        )
    finally:
        r.close()
        p.close()
    summary = json.loads((tmp_path / "disk-attribution.json").read_bytes())
    assert (
        summary["schema_version"] == work.SUMMARY_VERSION
        and len((tmp_path / "disk-attribution.json").read_bytes()) <= disk.MAX_BYTES
    )
    assert work.validate(summary["work_attribution"])


def test_member_return_means_actual_eof_and_consumer_time_is_excluded(tmp_path: Path) -> None:
    now = [0.0]
    r = recorder(tmp_path, started=0, clock=lambda: now[0])
    r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
    closed = []

    def values() -> Iterator[int]:
        try:
            now[0] += 2
            yield 1
            now[0] += 3
            yield 2
        finally:
            closed.append(True)

    stream = r.work.members(values)()
    try:
        assert next(stream) == 1
        assert r.work.metrics["MEMBER_STREAM"]["returned"] == 0
        now[0] += 100  # Invented yielded consumer time is not member work.
        assert next(stream) == 2
        assert r.work.metrics["MEMBER_STREAM"]["returned"] == 0
        with pytest.raises(StopIteration):
            next(stream)
        metric = r.work.metrics["MEMBER_STREAM"]
        assert (
            metric["returned"] == 1
            and metric["inclusive_ns"] == 5_000_000_000
            and metric["closed_early"] == 0
        )
        assert closed == [True]
        assert work.validate(r.work.snapshot())
    finally:
        r.close()


def test_member_early_close_and_primary_failure_are_retained(tmp_path: Path) -> None:
    r = recorder(tmp_path)
    r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
    primary = OSError("SECRET_PRIMARY")

    def values() -> Iterator[int]:
        yield 1
        raise primary

    stream = r.work.members(values)()
    try:
        next(stream)
        stream.close()
        assert (
            r.work.metrics["MEMBER_STREAM"]["closed_early"] == 1
            and r.work.metrics["MEMBER_STREAM"]["returned"] == 0
        )
        stream = r.work.members(values)()
        next(stream)
        with pytest.raises(OSError) as actual:
            next(stream)
        assert (
            actual.value is primary and r.work.metrics["MEMBER_STREAM"]["failed"] == 1
        )
        assert "SECRET" not in json.dumps(r.work.snapshot())
    finally:
        r.close()


def test_detail_cap_uses_original_count_and_never_resets_origin(tmp_path: Path) -> None:
    r = recorder(tmp_path, started=10, clock=lambda: 12)
    r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
    try:
        r.operations = r.limits["max_operations"] - 1
        with r.work.span("OBJECT_ACCESS"):
            pass
        with pytest.raises(profile.ProfileStop, match="OPERATION_CAP"):
            with r.work.span("LOOKUP_INDEX"):
                pass
        assert r.operations == 2_000_000 and r.started == 10 and r.context_started == 12
        assert r.work.metrics["LOOKUP_INDEX"]["entered"] == 0
    finally:
        r.close()


def test_background_scalar_snapshot_keeps_unreturned_phase_without_accessing_owner_objects(
    tmp_path: Path,
) -> None:
    now = [0.0]
    r = recorder(tmp_path, started=0, clock=lambda: now[0])
    r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
    try:
        with r.work.span("OBJECT_ACCESS"):
            with r.work.span("LOOKUP_IDENTITY"):
                now[0] = 5
                r.disk.publish("DEADLINE")
        raw = (tmp_path / "disk-attribution.json").read_bytes()
        value = json.loads(raw)["work_attribution"]
        assert (
            value["metrics"]["LOOKUP_IDENTITY"]["entered"] == 1
            and value["metrics"]["LOOKUP_IDENTITY"]["returned"] == 0
        )
        assert value["active"][-1] == dict(
            category="LOOKUP_IDENTITY", elapsed_ns=5_000_000_000
        )
        assert work.validate(value)
    finally:
        r.close()


def test_identity_error_never_becomes_a_point_fallback(synthetic_inputs: Any, tmp_path: Path) -> None:
    p = prepare(synthetic_inputs, tmp_path)
    r = recorder(tmp_path)
    original = OSError("SECRET_IDENTITY")
    item = p.access.object_lookup

    def fail() -> None:
        raise original

    item.check = fail
    try:
        r.work.bind_projection(p)
        r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
        with pytest.raises(OSError) as actual:
            p.access.object(item.key(0))
        assert (
            actual.value is original
            and r.work.metrics["POINT_FALLBACK"]["entered"] == 0
        )
        assert "SECRET" not in json.dumps(r.work.snapshot())
    finally:
        r.close()
        p.close()


def test_closed_work_schema_rejects_mixed_versions_values_and_extra_fields(tmp_path: Path) -> None:
    r = recorder(tmp_path)
    try:
        good = r.work.snapshot()
        assert work.validate(good) is good
        for change in (
            dict(schema_version=disk.VERSION),
            dict(extra="SECRET"),
            dict(operations_charged=True),
        ):
            with pytest.raises(Exception):
                work.validate({**good, **change})
        bad = deepcopy(good)
        bad["metrics"]["LOOKUP_INDEX"]["entered"] = "SECRET"
        with pytest.raises(Exception):
            work.validate(bad)
    finally:
        r.close()


def test_default_v1_journal_and_disk_keep_the_original_closed_schema(tmp_path: Path) -> None:
    tmp_path.chmod(0o700)
    r = profile.Recorder(
        tmp_path / "profile.jsonl",
        started=time.monotonic(),
        disk_attribution=dict(
            schema_version=disk.VERSION,
            summary_path=str(tmp_path / "disk-attribution.json"),
        ),
    )
    r.close()
    assert r.work is None
    assert (
        json.loads((tmp_path / "disk-attribution.json").read_bytes())["schema_version"]
        == disk.VERSION
    )
    assert "work_attribution" not in json.loads(
        (tmp_path / "disk-attribution.json").read_bytes()
    )
    for line in (tmp_path / "profile.jsonl").read_bytes().splitlines():
        row = json.loads(line)
        assert row["schema_version"] == profile.VERSION and set(row["metrics"]) == set(
            profile.CATEGORIES
        )


def test_real_selected_prefix_restores_hooks_after_truthful_context_stop(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = prepare(synthetic_inputs, tmp_path, fanout=16)
    limits = {**profile.LIMITS, "max_contexts": 2}  # TEST_ONLY smaller fixture cap.
    r = recorder(tmp_path, limits=limits)
    p.progress = r.boundary
    old = p.access._material
    try:
        r.bind_projection(p)
        original = getattr(catalog.Catalog.build, "__func__")

        def measured(cls: Any, *args: Any, **kwargs: Any) -> Any:
            return original(cls, *args, profiling=r, new_page_size=8192, **kwargs)

        with patch.object(catalog.Catalog, "build", classmethod(measured)):
            with pytest.raises(profile.ProfileStop, match="CONTEXT_CAP"):
                build_invented_catalog(p, tmp_path / "prefix.sqlite")
        assert (
            r.contexts_drained == 2
            and r.work.bindings == []
            and p.access._material == old
        )
        assert r.work.metrics["CHANNEL_CANONICAL"]["returned"] > 0
        assert (
            r.work.metrics["MEMBER_STREAM"]["entered"]
            == r.work.metrics["MEMBER_STREAM"]["returned"]
        )
        assert (
            r.metrics["SQLITE_INSERT"]["returned"] > 2
            and not (tmp_path / "_COMMITTED").exists()
        )
    finally:
        p.close()
        r.close()
    value = json.loads((tmp_path / "disk-attribution.json").read_bytes())
    assert value["profile_stop_reason"] == "CONTEXT_CAP" and work.validate(
        value["work_attribution"]
    )


def test_restore_failure_does_not_replace_the_initiating_caller_error(
    synthetic_inputs: Any, tmp_path: Path
) -> None:
    p = prepare(synthetic_inputs, tmp_path)
    r = recorder(tmp_path)
    primary = OSError("SECRET_FIRST")

    def failed() -> Iterator[Any]:
        raise primary
        yield

    p.rows = failed
    try:
        r.bind_projection(p)
        with patch.object(r.work, "restore", side_effect=ValueError("SECRET_SECOND")):
            with pytest.raises(OSError) as actual:
                next(p.rows())
        assert actual.value is primary
    finally:
        r.close()
        p.close()


def test_canonical_delegator_returns_the_original_error_object(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    r = recorder(tmp_path)
    r.boundary("LINEAGE_CONTEXT_PROJECTION_BEGIN")
    primary = ValueError("SECRET_CANONICAL")

    def failed(value: Any) -> None:
        raise primary

    monkeypatch.setattr(s12_b2_contract, "canonical", failed)
    try:
        with pytest.raises(ValueError) as actual:
            r.channel_body({"invented": True})
        assert (
            actual.value is primary
            and r.work.metrics["CHANNEL_CANONICAL"]["failed"] == 1
        )
    finally:
        monkeypatch.undo()
        r.close()


def test_retained_v1_profile_schema_replay_and_negatives_are_pure(monkeypatch: pytest.MonkeyPatch) -> None:
    reader_path = os.environ.get("STAGE12A_HISTORICAL_PROFILE_READER")
    raw_path = os.environ.get("STAGE12A_HISTORICAL_PROFILE_ORIGINAL")
    if not reader_path or not raw_path:
        pytest.skip(
            "Explicit retained safe scalar originals are task-local, not repository fixtures"
        )
    with patch.object(
        subprocess, "Popen", side_effect=AssertionError("NO_NATIVE_PROCESS")
    ):
        spec = importlib.util.spec_from_file_location(
            "historical_profile_schema_only", reader_path
        )
        assert spec is not None and spec.loader is not None
        reader = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(reader)
        tree = ast.parse(Path(profile.__file__).read_bytes())
        recorder_cls = next(
            n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Recorder"
        )
        init = next(
            n
            for n in recorder_cls.body
            if isinstance(n, ast.FunctionDef) and n.name == "__init__"
        )
        snapshot = next(
            n
            for n in recorder_cls.body
            if isinstance(n, ast.FunctionDef) and n.name == "snapshot"
        )
        metric = next(
            n
            for n in ast.walk(init)
            if isinstance(n, ast.Dict)
            and any(
                isinstance(k, ast.Constant) and k.value == "entered" for k in n.keys
            )
        )
        rowdict = next(
            n.value
            for n in ast.walk(snapshot)
            if isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "record" for t in n.targets)
        )
        assert isinstance(rowdict, ast.Dict) and None not in rowdict.keys and None not in metric.keys
        keys = {ast.literal_eval(k) for k in rowdict.keys if k is not None}
        metric_keys = {ast.literal_eval(k) for k in metric.keys if k is not None}
        raw = Path(raw_path).read_bytes()
        assert len(raw) <= profile.LIMITS["max_snapshot_bytes"] and raw.endswith(b"\n")
        previous = None
        for i, line in enumerate(raw.splitlines()):
            item = json.loads(line)
            reader.validate_profile_record(
                item, i, previous, profile, keys, metric_keys, local
            )
            previous = item
        assert i > 0 and previous is not None
        for changed in (
            {**previous, "work_attribution": {}},
            {**previous, "schema_version": work.VERSION},
        ):
            with pytest.raises(reader.Stop):
                reader.validate_profile_record(
                    changed, i, previous, profile, keys, metric_keys, local
                )
