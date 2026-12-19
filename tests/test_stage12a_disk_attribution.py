"""Invented live disk operands, rollback, and one-shot profile-only evidence."""

from __future__ import annotations
from typing import Any, Iterator
import json
from pathlib import Path
import sqlite3
import time
from unittest.mock import patch

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
import os
from test_stage12a_operating_successor import successor
from test_stage12a_profiling import control
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_catalog as catalog,
    s12_retrieval_contract as c,
    s12_storage as io,
    s12a_disk_attribution as disk,
    s12a_local_preparation as local,
    s12a_profiling as profile,
)


def recorder(tmp_path: Path, *, enabled: bool=True) -> Any:
    tmp_path.chmod(0o700)
    option = dict(
        schema_version=disk.VERSION,
        summary_path=str(tmp_path / "disk-attribution.json"),
    )
    return profile.Recorder(
        tmp_path / "profile.jsonl",
        started=time.monotonic(),
        disk_attribution=option if enabled else None,
    )


def write(root: Path, relative: str | Path, size: int) -> Path:
    path = root / relative
    pending = []
    parent = path.parent
    while parent.is_relative_to(root) and not parent.exists():
        pending.append(parent)
        parent = parent.parent
    for parent in reversed(pending):
        parent.mkdir(mode=0o700)
    path.write_bytes(b"X" * size)
    path.chmod(0o600)
    return path


def roots(tmp_path: Path) -> tuple[Any, Any]:
    out, scratch = tmp_path / "out", tmp_path / "scratch"
    out.mkdir(mode=0o700)
    scratch.mkdir(mode=0o700)
    return out, scratch


def test_old_profile_and_native_full_configs_do_not_select_attribution(tmp_path: Path) -> None:
    old = control(tmp_path)
    assert profile.validate_profile_config(old) is old
    assert "disk_attribution" not in old
    old["disk_attribution"] = dict(
        schema_version=disk.VERSION,
        summary_path=str(
            Path(old["build_configuration"]["authorization_record_path"]).parent
            / "disk-attribution.json"
        ),
    )
    assert profile.validate_profile_config(old) is old
    native = successor(tmp_path)
    native["disk_attribution"] = old["disk_attribution"]
    with pytest.raises(c.Stage12Error, match="S12A_LOCAL_SCOPE"):
        local.validate_config(native)
    r = recorder(tmp_path, enabled=False)
    try:
        assert r.disk is None
    finally:
        r.close()
    assert not (tmp_path / "disk-attribution.json").exists()


@pytest.mark.parametrize(
    "change",
    [
        dict(schema_version="UNKNOWN"),
        dict(extra=True),
        dict(summary_path="/tmp/disk-attribution.json"),
        dict(summary_path="/tmp/../disk-attribution.json"),
    ],
)
def test_unknown_mixed_uncontrolled_options_fail(tmp_path: Path, change: dict[str, Any]) -> None:
    cfg = control(tmp_path)
    parent = Path(cfg["build_configuration"]["authorization_record_path"]).parent
    cfg["disk_attribution"] = {
        **dict(
            schema_version=disk.VERSION,
            summary_path=str(parent / "disk-attribution.json"),
        ),
        **change,
    }
    with pytest.raises(c.Stage12Error):
        profile.validate_profile_config(cfg)


def test_every_role_and_other_uses_the_same_stats_without_an_added_walk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out, scratch = roots(tmp_path)
    entries = [
        (out, "building/catalog.sqlite"),
        (out, "building/catalog.sqlite-journal"),
        (out, "building/catalog.sqlite-wal"),
        (out, "building/catalog.sqlite-shm"),
        (out, "SECRET_CANARY"),
        (scratch, "lineage/working.duckdb"),
        (scratch, "lineage/working.duckdb.wal"),
        (scratch, "lineage/spill/one"),
        (scratch, "stage10/working.duckdb"),
        (scratch, "stage10/working.duckdb.wal"),
        (scratch, "stage10/spill/two"),
        (scratch, "sqlite_spill/three"),
        (scratch, "SECRET_CANARY"),
    ]
    for size, (root, name) in enumerate(entries, 1):
        write(root, name, size)
    r = recorder(tmp_path)
    original = Path.stat
    calls = []

    def stat_call(path: Path, *args: Any, **kwargs: Any) -> Any:
        calls.append(True)
        return original(path, *args, **kwargs)

    try:
        with patch.object(Path, "stat", stat_call):
            expected = sum(local._tree_bytes(path) for path in (out, scratch))
            baseline_calls = len(calls)
            calls.clear()
            scan = r.disk.begin(out, scratch, "CATALOG_BUILD", 1000000)
            observed = sum(
                local._tree_bytes(path, disk_scan=scan) for path in (out, scratch)
            )
            attributed_calls = len(calls)
        assert (
            observed == expected == sum(range(1, 14))
            and baseline_calls == attributed_calls
        )
        r.disk.complete(scan, observed)
        assert {
            role: value["files"] for role, value in scan.roles.items()
        } == dict.fromkeys(disk.ROLES, 1)
        assert sum(value["logical_bytes"] for value in scan.roles.values()) == observed
    finally:
        r.close()
    raw = (tmp_path / "disk-attribution.json").read_bytes()
    assert len(raw) <= disk.MAX_BYTES and b"SECRET_CANARY" not in raw


def test_peak_and_final_are_distinct_and_cleanup_never_replaces_live_scan(tmp_path: Path) -> None:
    out, scratch = roots(tmp_path)
    path = write(out, "building/catalog.sqlite", 1000)
    r = recorder(tmp_path)
    try:
        assert local._generated_disk_bytes(out, scratch, 10000, profiling=r) == 1000
        path.unlink()
        write(out, "other", 10)
        assert local._generated_disk_bytes(out, scratch, 10000, profiling=r) == 10
        r.contexts_drained = 256
        for path in out.rglob("*"):
            if path.is_file():
                path.unlink()
    finally:
        r.close()
    item = json.loads((tmp_path / "disk-attribution.json").read_bytes())
    assert item["peak_complete_scan"]["guard_generated_logical_bytes"] == 1000
    assert item["latest_complete_scan"]["guard_generated_logical_bytes"] == 10
    assert item["observations_at_publication"]["contexts_drained"] == 256
    assert item["latest_complete_scan"]["counters"]["contexts_drained"] == 0
    assert item["no_rescan_after_cleanup"] is True


def test_failed_scan_keeps_previous_complete_operand_and_preserves_primary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out, scratch = roots(tmp_path)
    write(out, "one", 1000)
    r = recorder(tmp_path)
    try:
        local._generated_disk_bytes(out, scratch, 10000, profiling=r)
        original = local._tree_bytes
        primary = OSError("SECRET_CANARY")

        def broken(path: Path, **kwargs: Any) -> None:
            original(path, **kwargs)
            raise primary

        monkeypatch.setattr(local, "_tree_bytes", broken)
        with pytest.raises(OSError) as caught:
            local._generated_disk_bytes(out, scratch, 10000, profiling=r)
        assert caught.value is primary
    finally:
        r.close()
    raw = (tmp_path / "disk-attribution.json").read_bytes()
    item = json.loads(raw)
    assert item["latest_complete_scan"]["guard_generated_logical_bytes"] == 1000
    assert item["last_failed_scan"]["complete"] is False
    assert "guard_generated_logical_bytes" not in item["last_failed_scan"]
    assert b"SECRET_CANARY" not in raw


def test_real_sqlite_interrupt_snapshot_precedes_rollback_and_has_statement_bins(
    tmp_path: Path,
) -> None:
    out, scratch = roots(tmp_path)
    (out / "building").mkdir(mode=0o700)
    r = recorder(tmp_path)
    db = r.sqlite(catalog.connect(out / "building/catalog.sqlite"))
    db.executescript(
        "create table channel(u blob,ordinal integer,body blob,primary key(u,ordinal)) without rowid;"
    )
    first: list[Any] = []
    callback = local.remember_guard_failure(
        lambda: local._generated_disk_bytes(out, scratch, 512 * 1024, profiling=r),
        first,
    )
    try:
        with pytest.raises(c.Stage12Error, match="S12A_DISK_LIMIT"):
            try:
                with io.cooperative_io(callback):
                    for ordinal in range(5000):
                        db.execute(
                            "insert into channel values(?,?,?)",
                            (bytes(32), ordinal, b'{"value":"' + b"X" * 1100 + b'"}'),
                        )
            except sqlite3.OperationalError as error:
                assert error.sqlite_errorcode == 9 and first
                local.restore_sqlite_guard(error, first)
        item = json.loads((tmp_path / "disk-attribution.json").read_bytes())
        peak = item["first_limit_scan"]
        assert (
            peak["guard_generated_logical_bytes"] > 512 * 1024 and peak["exceeds_limit"]
        )
        assert (
            peak["counters"]["inserts"]["channel"]["attempted"]
            >= peak["counters"]["inserts"]["channel"]["completed"]
        )
        assert peak["counters"]["completed_channel_bodies"]["maximum"] > 1024
        assert peak["counters"]["pending_statement"]["table"] == "channel"
        assert item["sqlite_settings"]["page_size"] == 4096
        digest = s12_b2_contract.sha((tmp_path / "disk-attribution.json").read_bytes())
        db.close()
        assert (out / "building/catalog.sqlite").stat().st_size < peak["roles"][
            "OUTPUT_CATALOG_MAIN"
        ]["logical_bytes"]
        assert s12_b2_contract.sha((tmp_path / "disk-attribution.json").read_bytes()) == digest
    finally:
        db.close()
        r.close()


def test_publication_failure_cannot_replace_disk_guard_or_be_overwritten(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out, scratch = roots(tmp_path)
    write(out, "building/catalog.sqlite", 1000)
    r = recorder(tmp_path)
    with r.span("TREE_SCAN"):
        pass
    original = os.write

    def failed(fd: int, raw: bytes) -> Any:
        if fd == r.fd:
            return original(fd, raw)
        original(fd, raw[:3])
        raise OSError("SECRET_WRITE")

    try:
        with patch.object(os, "write", failed):
            with pytest.raises(c.Stage12Error, match="S12A_DISK_LIMIT"):
                local._generated_disk_bytes(out, scratch, 10, profiling=r)
        assert r.disk.first_limit["guard_generated_logical_bytes"] == 1000
        assert r.disk.publication_attempted
        before = (tmp_path / "disk-attribution.json").read_bytes()
    finally:
        r.close()
    assert (tmp_path / "disk-attribution.json").read_bytes() == before and len(
        before
    ) == 3


def test_sqlite_handle_is_not_retained_or_read_by_deadline_publisher(tmp_path: Path) -> None:
    r = recorder(tmp_path)
    try:
        assert not hasattr(r.disk, "sqlite")
        r.disk.publish("DEADLINE")
        item = json.loads((tmp_path / "disk-attribution.json").read_bytes())
        assert "sqlite_in_transaction" not in item["observations_at_publication"]
        assert item["peak_complete_scan"] is None
    finally:
        r.close()


def test_opted_in_walk_error_is_incomplete_not_a_complete_zero(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    out, scratch = roots(tmp_path)
    r = recorder(tmp_path)
    primary = OSError("SECRET_DIRECTORY")

    def walk(path: Path, **kwargs: Any) -> Iterator[tuple[Path, list[Any], list[Any]]]:
        kwargs["onerror"](primary)
        yield path, [], []

    try:
        monkeypatch.setattr(os, "walk", walk)
        with pytest.raises(OSError) as caught:
            local._generated_disk_bytes(out, scratch, 1000, profiling=r)
        assert caught.value is primary
    finally:
        r.close()
    item = json.loads((tmp_path / "disk-attribution.json").read_bytes())
    assert (
        item["latest_complete_scan"] is None
        and item["last_failed_scan"]["complete"] is False
    )
    assert "SECRET" not in json.dumps(item)


def test_unknown_insert_is_counted_without_retaining_sql_or_arguments(tmp_path: Path) -> None:
    r = recorder(tmp_path)
    try:
        token = r.disk.before_execute(
            "Insert into expected_membership values(?)", ((b"SECRET_VALUE",),)
        )
        r.disk.after_execute(token, True)
        assert r.disk.inserts["OTHER_INSERT"] == dict(
            attempted=1, completed=1, failed=0
        )
    finally:
        r.close()
    assert b"SECRET_VALUE" not in (tmp_path / "disk-attribution.json").read_bytes()
