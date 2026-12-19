"""Invented read-only inspection, never a production/accepted-input bypass."""

from __future__ import annotations
from typing import Any
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import time

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_catalog
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
from safe_geocoding_pipeline.preprocessing.stages import s12_storage
from safe_geocoding_pipeline.preprocessing.stages import s12a_local_preparation
import subprocess
from safe_geocoding_pipeline.preprocessing.stages import (
    s12a_retained_state as inspect_state,
)


def config() -> dict[str, Any]:
    m = inspect_state
    return dict(
        schema_version=m.VERSION,
        operation=m.OPERATION,
        source_git_sha="a" * 40,
        original_job_id=1825006,
        original_source_git_sha=m.ORIGINAL_SOURCE,
        original_configuration_path=str(m.CONFIG_PATH),
        original_configuration_sha256=m.ORIGINAL_CONFIG,
        catalog_path=str(m.CATALOG_PATH),
        output_path=str(m.ROOT / "artifacts/TEST_ONLY_FRESH"),
        scratch_path=str(m.ROOT / "scratch/TEST_ONLY_FRESH"),
        prior_metadata_record_sha256="b" * 64,
        expected_catalog=deepcopy(m.EXPECTED),
    )


def test_native_configuration_is_closed_and_cannot_select_another_operation() -> None:
    original = config()
    assert inspect_state.validate_config(original) is original
    for key, value in (
        ("operation", "RESUME"),
        ("original_job_id", 1825007),
        ("catalog_path", "/tmp/catalog.sqlite"),
        ("source_git_sha", "UNKNOWN"),
        ("output_path", str(inspect_state.ROOT / "artifacts/../outside")),
        ("scratch_path", str(inspect_state.ROOT / "scratch/DIFFERENT")),
        ("expected_catalog", {**inspect_state.EXPECTED, "nlink": True}),
    ):
        with pytest.raises(Exception, match="S12A_INSPECTION_CONFIG"):
            inspect_state.validate_config({**original, key: value})
    with pytest.raises(Exception, match="S12A_INSPECTION_CONFIG"):
        inspect_state.validate_config({**original, "TEST_ONLY_BYPASS": True})


def test_non_goethe_cli_cannot_read_configuration(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    monkeypatch.setattr(
        inspect_state,
        "read_record",
        lambda *a, **k: pytest.fail("No input access before shared guard"),
    )
    assert inspect_state.main(["--configuration", str(tmp_path / "not_opened")]) == 1
    result = json.loads(capsys.readouterr().out)
    assert (
        result["scientific_completion"] is False
        and result["status"] == "INSPECTION_INCOMPLETE"
    )


@pytest.mark.parametrize("mutation", ["same_bytes", "hardlink", "mode", "symlink"])
def test_actual_bound_file_rejects_mutation_and_retains_first_cleanup(
    tmp_path: Path, mutation: str
) -> None:
    tmp_path.chmod(0o700)
    path = tmp_path / "original"
    path.write_bytes(b"TEST_ONLY")
    path.chmod(0o600)
    bound = inspect_state.BoundFile(path, anchor=tmp_path)
    try:
        if mutation == "same_bytes":
            other = tmp_path / "other"
            other.write_bytes(path.read_bytes())
            other.chmod(0o600)
            os.replace(other, path)
        elif mutation == "hardlink":
            os.link(path, tmp_path / "link")
        elif mutation == "mode":
            path.chmod(0o644)
        else:
            path.rename(tmp_path / "target")
            path.symlink_to(tmp_path / "target")
        with pytest.raises(Exception, match="S12A_INSPECTION_IDENTITY"):
            bound.check()
    finally:
        bound.close()


def test_parent_directory_sibling_creation_is_not_a_regular_file_mutation(tmp_path: Path) -> None:
    tmp_path.chmod(0o700)
    path = tmp_path / "original"
    path.write_bytes(b"TEST_ONLY")
    path.chmod(0o600)
    bound = inspect_state.BoundFile(path, anchor=tmp_path)
    try:
        (tmp_path / "new_sibling").mkdir(mode=0o700)
        bound.check()
        assert bound.fd is not None
        assert bound.expected["device"] == os.fstat(bound.fd).st_dev
    finally:
        bound.close()


def test_held_fd_cleanup_keeps_first_exception_and_attempts_all(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tmp_path.chmod(0o700)
    path = tmp_path / "original"
    path.write_bytes(b"TEST_ONLY")
    path.chmod(0o600)
    bound = inspect_state.BoundFile(path, anchor=tmp_path)
    descriptors = [bound.fd, *bound.directory_fds]
    real, seen = os.close, []
    first, second = OSError("TEST_ONLY_FIRST"), OSError("TEST_ONLY_SECOND")

    def close(fd: int) -> None:
        real(fd)
        seen.append(fd)
        raise first if len(seen) == 1 else second

    monkeypatch.setattr(os, "close", close)
    with pytest.raises(OSError) as actual:
        bound.close()
    assert actual.value is first and seen == descriptors


def test_bounded_journal_readback_rejects_same_width_valid_edit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tmp_path.chmod(0o700)
    monkeypatch.setattr(time, "monotonic", lambda: 100.123)
    journal = inspect_state.Journal(tmp_path / "state.jsonl", 100, anchor=tmp_path)
    try:
        for phase in inspect_state.PHASES:
            journal.emit(phase, "BEGIN", None)
            journal.emit(phase, "END", {"value": None, "vm_steps_approx": 0})
        good = journal.snapshot()
        assert good["records"] == 32 and good["bytes"] <= inspect_state.MAX_JOURNAL
        raw = journal.path.read_bytes()
        rows = [json.loads(line) for line in raw.splitlines()]
        rows[-1]["elapsed_ms"] += 1
        changed = b"".join(s12_b2_contract.canonical(row) for row in rows)
        assert len(raw) == len(changed)
        journal.path.write_bytes(changed)
        with pytest.raises(Exception, match="S12A_INSPECTION_OUTPUT"):
            journal.snapshot()
    finally:
        journal.close()


@pytest.fixture
def invented_endpoint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[dict[str, Any], Path]:
    """Test-local substitution of native constants/guard, never runtime flags."""
    m = inspect_state
    tmp_path.chmod(0o700)
    for name in ("controls", "artifacts", "scratch"):
        (tmp_path / name).mkdir(mode=0o700)
    old = tmp_path / "artifacts" / m.ORIGINAL_RUN
    old.mkdir(mode=0o700)
    (old / "building").mkdir(mode=0o700)
    control = tmp_path / "controls" / m.ORIGINAL_RUN
    control.mkdir(mode=0o700)
    path = old / "building/catalog.sqlite"
    db = sqlite3.connect(path)
    db.execute("pragma page_size=8192")
    expected_schema = m.schema_expected()
    for kind in ("table", "index"):
        for type_, _, _, sql in expected_schema:
            if type_ == kind:
                db.execute(sql)
    db.execute(
        "insert into source_lineage values(?,?)", (b"x" * 32, b'{"TEST_ONLY":true}')
    )
    db.commit()
    db.close()
    path.chmod(0o600)
    owner = control / "OWNER.record"
    owner.write_bytes(b"TEST_ONLY_NOT_AUTHORITY")
    owner.chmod(0o600)
    original = dict(
        SYNTHETIC_ONLY=True,
        source_git_sha=m.ORIGINAL_SOURCE,
        output_path=str(old),
        owner_instruction_record_path=str(owner),
    )
    record = control / "CONFIGURATION.record"
    record.write_bytes(s12_b2_contract.canonical(original))
    record.chmod(0o600)
    info = path.stat()
    expected = dict(
        bytes=info.st_size,
        uid=os.geteuid(),
        gid=info.st_gid,
        mode=0o600,
        nlink=1,
        mtime_seconds=info.st_mtime_ns // 10**9,
        ctime_seconds=info.st_ctime_ns // 10**9,
    )
    real_parents, real_bound = m.parents, m.BoundFile
    monkeypatch.setattr(m, "ROOT", tmp_path)
    monkeypatch.setattr(m, "CONFIG_PATH", record)
    monkeypatch.setattr(m, "CATALOG_PATH", path)
    monkeypatch.setattr(m, "EXPECTED", expected)
    monkeypatch.setattr(
        m, "ORIGINAL_CONFIG", hashlib.sha256(record.read_bytes()).hexdigest()
    )
    monkeypatch.setattr(
        m, "parents", lambda path, anchor=None: real_parents(path, anchor=tmp_path)
    )
    monkeypatch.setattr(
        m, "BoundFile", lambda path, anchor=None: real_bound(path, anchor=tmp_path)
    )
    monkeypatch.setattr(m, "require_goethe_nhr_slurm", lambda *a: None)

    def original_config(value: Any) -> Any:
        assert value.get("SYNTHETIC_ONLY") is True
        return value

    monkeypatch.setattr(s12a_local_preparation, "validate_config", original_config)
    monkeypatch.setattr(
        s12a_local_preparation,
        "OWNER_INSTRUCTION_SHA256",
        hashlib.sha256(owner.read_bytes()).hexdigest(),
    )

    def git(argv: Any, **kw: Any) -> str:
        assert argv[:2] == ["git", "rev-parse"] or argv[:2] == ["git", "status"]
        return "a" * 40 + "\n" if argv[1] == "rev-parse" else ""

    monkeypatch.setattr(subprocess, "check_output", git)
    selected = config()
    monkeypatch.setenv("STAGE12A_SOURCE_SHA", selected["source_git_sha"])
    monkeypatch.setenv(
        "SQLITE_TMPDIR", str(Path(selected["scratch_path"]) / "sqlite_spill")
    )
    return selected, path


def test_actual_readonly_metadata_workflow_hash_counts_close_and_closed_report(
    invented_endpoint: tuple[dict[str, Any], Path], tmp_path: Path
) -> None:
    selected, path = invented_endpoint
    original = path.read_bytes()
    result = inspect_state.run(selected, repository=tmp_path)
    assert result["status"] == "READ_ONLY_METADATA_INSPECTION_COMPLETE"
    assert (
        result["scientific_completion"] is False and result["closure_complete"] is True
    )
    assert result["counts"]["source_lineage"] == 1 and result["counts"]["channel"] == 0
    assert result["catalog_sha256"] == hashlib.sha256(original).hexdigest()
    assert result["hash_bytes_read"] == len(original) and path.read_bytes() == original
    assert inspect_state.validate_result(result, selected) is result
    assert result["catalog_identity"] == result["catalog_identity_after"]
    assert result["journal"]["readback_complete"] is True
    out = Path(selected["output_path"])
    assert (out / "state.jsonl").stat().st_size + (
        out / "result.json"
    ).stat().st_size <= 65536
    rows = [
        json.loads(line) for line in (out / "state.jsonl").read_bytes().splitlines()
    ]
    assert [r["phase"] for r in rows if r["event"] == "BEGIN"] == list(
        inspect_state.PHASES
    )
    for field, bad in (
        ("scientific_completion", True),
        ("catalog_sha256", "UNKNOWN"),
        ("counts", {**result["counts"], "UNKNOWN": 1}),
        ("closure_complete", False),
    ):
        with pytest.raises(Exception):
            inspect_state.validate_result({**result, field: bad}, selected)
    nested = []
    bad = deepcopy(result)
    bad["pragmas"]["TEST_ONLY_ARBITRARY_TEXT"] = "NOT_SAFE"
    nested.append(bad)
    bad = deepcopy(result)
    bad["plans"]["SOURCE_CONTEXT"]["nodes"][0][2] = "TEST_ONLY_ARBITRARY_TEXT"
    nested.append(bad)
    bad = deepcopy(result)
    bad["plans"]["SOURCE_CONTEXT"]["TEST_ONLY_EXTRA"] = "NOT_SAFE"
    nested.append(bad)
    bad = deepcopy(result)
    bad["ancestor_identities"][0]["path"] = "/TEST_ONLY_ARBITRARY_TEXT"
    nested.append(bad)
    bad = deepcopy(result)
    bad["ancestor_identities_after"][0]["inode"] += 1
    nested.append(bad)
    bad = deepcopy(result)
    bad["journal"]["sha256"] = "TEST_ONLY_ARBITRARY_TEXT"
    nested.append(bad)
    bad = deepcopy(result)
    bad["journal"]["TEST_ONLY_EXTRA"] = "NOT_SAFE"
    nested.append(bad)
    for bad in nested:
        with pytest.raises(Exception, match="S12A_INSPECTION_OUTPUT"):
            inspect_state.validate_result(bad, selected)
    # Directory mutation metadata remain descriptive, not an unrelated-file freeze.
    descriptive = deepcopy(result)
    descriptive["ancestor_identities_after"][0]["mtime_ns"] += 1
    inspect_state.validate_result(descriptive, selected)


def test_real_sqlite_interrupt_retains_guard_and_partial_begin_not_end(
    invented_endpoint: tuple[dict[str, Any], Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected, _ = invented_endpoint
    original = s12_b2_catalog.connect

    class DB:
        def __init__(self, db: Any) -> None:
            self.db = db

        def __getattr__(self, name: str) -> Any:
            return getattr(self.db, name)

        def execute(self, sql: str, *args: Any) -> Any:
            if sql == "select count(*) from source_lineage":
                sql = "with recursive t(x) as(values(1) union all select x+1 from t where x<100000) select sum(x) from t"
            return self.db.execute(sql, *args)

    monkeypatch.setattr(
        s12_b2_catalog, "connect", lambda *a, **k: DB(original(*a, **k))
    )
    monkeypatch.setattr(inspect_state, "MAX_VM", 1000)
    result = inspect_state.run(selected, repository=tmp_path)
    assert result["status"] == "INSPECTION_INCOMPLETE" and result["closure_complete"]
    assert result["failure"]["code"] == "S12A_INSPECTION_LIMIT"
    assert result["failure"]["exception_class"] == "Stage12Error"
    assert result["catalog_sha256"] is None and result["counts"] == {}
    rows = [
        json.loads(line)
        for line in (Path(selected["output_path"]) / "state.jsonl")
        .read_bytes()
        .splitlines()
    ]
    assert rows[-2]["event"] == "BEGIN" and rows[-1]["event"] == "FAILED"
    assert rows[-1]["phase"] == "COUNT_source_lineage"


@pytest.mark.parametrize("kind", ["schema", "sidecar"])
def test_unknown_schema_and_live_sidecar_stop_without_emitting_names_or_values(
    invented_endpoint: tuple[dict[str, Any], Path], tmp_path: Path, kind: str
) -> None:
    selected, path = invented_endpoint
    if kind == "sidecar":
        Path(str(path) + "-wal").write_bytes(b"TEST_ONLY_SECRET")
    else:
        db = sqlite3.connect(path)
        db.execute('create table "TEST_ONLY_SECRET"(x)')
        db.close()
        info = path.stat()
        inspect_state.EXPECTED.update(
            bytes=info.st_size,
            mtime_seconds=info.st_mtime_ns // 10**9,
            ctime_seconds=info.st_ctime_ns // 10**9,
        )
        selected["expected_catalog"] = deepcopy(inspect_state.EXPECTED)
    result = inspect_state.run(selected, repository=tmp_path)
    assert result["status"] == "INSPECTION_INCOMPLETE"
    assert result["failure"]["code"] == "S12A_INSPECTION_" + kind.upper()
    assert "TEST_ONLY_SECRET" not in json.dumps(result)


def test_global_origin_expired_before_first_query_is_not_reset(
    invented_endpoint: tuple[dict[str, Any], Path], tmp_path: Path
) -> None:
    selected, _ = invented_endpoint
    result = inspect_state.run(
        selected, repository=tmp_path, started=time.monotonic() - 1801
    )
    assert result["status"] == "INSPECTION_INCOMPLETE"
    assert result["failure"]["code"] == "S12A_INSPECTION_LIMIT"
    assert "catalog_identity" not in result


def test_unrelated_sqlite_primary_and_cleanup_failure_are_separately_safe(
    invented_endpoint: tuple[dict[str, Any], Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected, _ = invented_endpoint
    original = s12_b2_catalog.connect

    class DB:
        def __init__(self, db: Any) -> None:
            self.db = db

        def __getattr__(self, name: str) -> Any:
            return getattr(self.db, name)

        def execute(self, sql: str, *args: Any) -> Any:
            if sql == "select count(*) from source_lineage":
                return self.db.execute("select * from TEST_ONLY_SECRET_TABLE")
            return self.db.execute(sql, *args)

        def close(self) -> None:
            self.db.close()
            raise OSError("TEST_ONLY_SECRET_CLOSE")

    monkeypatch.setattr(
        s12_b2_catalog, "connect", lambda *a, **k: DB(original(*a, **k))
    )
    result = inspect_state.run(selected, repository=tmp_path)
    assert result["failure"]["exception_class"] == "OperationalError"
    assert result["failure"]["sqlite_errorcode"] == sqlite3.SQLITE_ERROR
    assert result["cleanup_failure"]["exception_class"] == "OSError"
    assert (
        result["status"] == "INSPECTION_INCOMPLETE" and not result["closure_complete"]
    )
    assert "TEST_ONLY_SECRET" not in json.dumps(result)


def test_publication_failure_does_not_replace_actual_primary(
    invented_endpoint: tuple[dict[str, Any], Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected, _ = invented_endpoint
    monkeypatch.setattr(
        s12_storage,
        "write",
        lambda *a: (_ for _ in ()).throw(OSError("TEST_ONLY_SECRET_PUBLISH")),
    )
    result = inspect_state.run(
        selected, repository=tmp_path, started=time.monotonic() - 1801
    )
    assert result["failure"]["code"] == "S12A_INSPECTION_LIMIT"
    assert result["publication_failure"]["exception_class"] == "OSError"
    assert "TEST_ONLY_SECRET" not in json.dumps(result)


def test_hash_extent_grows_after_check_and_rejects_first_positive_eof_byte(
    invented_endpoint: tuple[dict[str, Any], Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected, path = invented_endpoint
    requests: list[int]
    original_read, requests, target = os.read, [], path.stat().st_ino

    def read(fd: int, amount: int) -> Any:
        if os.fstat(fd).st_ino == target:
            if not requests:
                with path.open("ab") as stream:
                    stream.write(b"TEST_ONLY_EXTRA")
            requests.append(amount)
        return original_read(fd, amount)

    monkeypatch.setattr(os, "read", read)
    result = inspect_state.run(selected, repository=tmp_path)
    assert result["failure"]["code"] == "S12A_INSPECTION_IDENTITY"
    assert result["phase"] == "FULL_HASH" and result["catalog_sha256"] is None
    assert requests == [selected["expected_catalog"]["bytes"], 1]
    assert set(result["counts"]) == set(inspect_state.TABLES)


def test_journal_fsync_primary_is_not_replaced_by_readback_failure(
    invented_endpoint: tuple[dict[str, Any], Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected, _ = invented_endpoint
    real, armed = os.fsync, [True]

    def fsync(fd: int) -> None:
        real(fd)
        if stat.S_ISREG(os.fstat(fd).st_mode) and armed[0]:
            armed[0] = False
            raise OSError("TEST_ONLY_SECRET_FSYNC")

    monkeypatch.setattr(os, "fsync", fsync)
    result = inspect_state.run(selected, repository=tmp_path)
    assert result["failure"]["exception_class"] == "OSError"
    assert result["journal_failure"]["code"] == "S12A_INSPECTION_OUTPUT"
    assert (
        result["status"] == "INSPECTION_INCOMPLETE"
        and result["journal"]["readback_complete"] is False
    )
    assert result["catalog_sha256"] is None and "catalog_identity" not in result
    assert "TEST_ONLY_SECRET" not in json.dumps(result)
