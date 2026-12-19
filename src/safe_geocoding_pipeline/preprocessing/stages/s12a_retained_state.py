"""Read-only bounded metadata inspection of the failed12A catalog; no acceptance."""
from . import s12_b2_catalog as catalog

import argparse
import ast
import hashlib
import inspect
import json
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
import sys
import textwrap
import time

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable

from ...execution_policy import require_goethe_nhr_slurm
from . import s12_b2_contract as b
from . import s12_storage as io
from . import s12a_local_preparation as _export_local
from .s12_b2_runtime import OfflineGuard
local = _export_local

VERSION = "stage12a_retained_state_inspection_v1"
OPERATION = "INSPECT_UNACCEPTED_DEVELOPMENT_CATALOG_METADATA_ONLY"
ORIGINAL_SOURCE = "460c04defc0157f37b6447bc707356c743a60a37"
ORIGINAL_CONFIG = "c69a2e6ecc7764996f5b355ddfdca36a1f41c3804cd67bee32cd57c5f62f6961"
ORIGINAL_RUN = "stage12a_development_20261207T061215Z_5a44be7e501a"
ROOT = local.CONTROLLED_ROOT
CATALOG_PATH = ROOT / "artifacts" / ORIGINAL_RUN / "building/catalog.sqlite"
CONFIG_PATH = ROOT / "controls" / ORIGINAL_RUN / "CONFIGURATION.record"
EXPECTED = dict(
    bytes=48462938112,
    uid=60099,
    gid=58194,
    mode=0o600,
    nlink=1,
    mtime_seconds=1796658855,
    ctime_seconds=1796658855,
)
TABLES = (
    "source_lineage",
    "context",
    "semantic",
    "hypothesis",
    "family",
    "mapping",
    "membership",
    "stratum",
    "occurrence_tuple",
)
QUERIES = {
    "SOURCE_CONTEXT": "select count(*) from source_lineage s where not exists(select 1 from context c where c.source=s.source)",
    "REQUEST_CONTEXT": "select distinct c.metadata from context c join hypothesis h on h.u=c.u join mapping m on m.h=h.h where m.q=? order by c.u",
}
PHASES = (
    "OPEN",
    "SCHEMA",
    "PRAGMAS",
    *("COUNT_" + t for t in TABLES),
    "PLANS",
    "FULL_HASH",
    "COUNT_channel",
    "CLOSE",
)
MAX_JOURNAL, MAX_RESULT = 48 * 1024, 16 * 1024
MAX_VM = 50_000_000


def validate_config(value: 'Any') -> 'dict[str, Any]':
    b.require(
        type(value) is dict
        and set(value)
        == {
            "schema_version",
            "operation",
            "source_git_sha",
            "original_job_id",
            "original_source_git_sha",
            "original_configuration_path",
            "original_configuration_sha256",
            "catalog_path",
            "output_path",
            "scratch_path",
            "prior_metadata_record_sha256",
            "expected_catalog",
        },
        "S12A_INSPECTION_CONFIG",
    )
    b.require(
        value["schema_version"] == VERSION
        and value["operation"] == OPERATION
        and value["original_job_id"] == 1825006
        and type(value["original_job_id"]) is int
        and value["original_source_git_sha"] == ORIGINAL_SOURCE
        and value["original_configuration_sha256"] == ORIGINAL_CONFIG
        and value["original_configuration_path"] == str(CONFIG_PATH)
        and value["catalog_path"] == str(CATALOG_PATH)
        and value["expected_catalog"] == EXPECTED
        and all(type(v) is int for v in value["expected_catalog"].values()),
        "S12A_INSPECTION_CONFIG",
    )
    for name, size in (("source_git_sha", 40), ("prior_metadata_record_sha256", 64)):
        v = value[name]
        b.require(
            type(v) is str
            and len(v) == size
            and all(c in "0123456789abcdef" for c in v),
            "S12A_INSPECTION_CONFIG",
        )
    for key, parent in (("output_path", "artifacts"), ("scratch_path", "scratch")):
        b.require(type(value[key]) is str, "S12A_INSPECTION_CONFIG")
        path = Path(value[key])
        b.require(
            type(value[key]) is str
            and path.is_absolute()
            and path.parent == ROOT / parent
            and path.name not in ("", ".", "..", ORIGINAL_RUN)
            and str(path) == value[key]
            and not any(c in value[key] for c in ("\\", "\x00")),
            "S12A_INSPECTION_CONFIG",
        )
    b.require(
        Path(value["output_path"]).name == Path(value["scratch_path"]).name,
        "S12A_INSPECTION_CONFIG",
    )
    validated_result: 'dict[str, Any]' = (value)
    return validated_result


def identity(info: 'os.stat_result') -> 'dict[str, Any]':
    return {
        "device": info.st_dev,
        "inode": info.st_ino,
        "uid": info.st_uid,
        "gid": info.st_gid,
        "mode": stat.S_IMODE(info.st_mode),
        "nlink": info.st_nlink,
        "bytes": info.st_size,
        "mtime_ns": info.st_mtime_ns,
        "ctime_ns": info.st_ctime_ns,
    }


def parents(path: 'Path', anchor: 'Path'=ROOT) -> 'list[tuple[Path, dict[str, Any]]]':
    b.require(
        path.is_absolute()
        and path.is_relative_to(anchor)
        and path != anchor
        and path.parent.resolve(strict=True) == path.parent,
        "S12A_INSPECTION_IDENTITY",
    )
    result = []
    parent = path.parent
    while parent.is_relative_to(anchor):
        info = parent.lstat()
        b.require(
            stat.S_ISDIR(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o700
            and info.st_uid == os.geteuid(),
            "S12A_INSPECTION_IDENTITY",
        )
        result.append((parent, identity(info)))
        parent = parent.parent
    return result


class BoundFile:
    """One no-follow descriptor plus same-endpoint path/ancestor identity lifetime."""

    def __init__(self, path: 'Path', *, anchor: 'Path'=ROOT) -> None:
        self.path, self.fd = Path(path), None
        self.directory_fds = []
        self.ancestors = parents(self.path, anchor)
        info = self.path.lstat()
        b.require(
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_uid == os.geteuid()
            and info.st_nlink == 1,
            "S12A_INSPECTION_IDENTITY",
        )
        self.expected = identity(info)
        try:
            for parent, _ in self.ancestors:
                self.directory_fds.append(
                    os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                )
            self.fd = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            self.check()
        except BaseException:
            try:
                self.close()
            except BaseException:
                pass
            raise

    def check(self) -> None:
        b.require(
            self.fd is not None
            and identity(os.fstat(self.fd)) == self.expected
            and self.path.resolve(strict=True) == self.path
            and identity(self.path.lstat()) == self.expected,
            "S12A_INSPECTION_IDENTITY",
        )
        assert self.fd is not None
        for (path, expected), fd in zip(
            self.ancestors, self.directory_fds, strict=True
        ):
            path_info, fd_info = path.lstat(), os.fstat(fd)
            b.require(
                path.resolve(strict=True) == path
                and stat.S_ISDIR(path_info.st_mode)
                and stat.S_ISDIR(fd_info.st_mode)
                and all(
                    identity(info)[key] == expected[key]
                    for info in (path_info, fd_info)
                    for key in ("device", "inode", "uid", "gid", "mode")
                ),
                "S12A_INSPECTION_IDENTITY",
            )

    def close(self) -> None:
        fd, self.fd = self.fd, None
        descriptors, self.directory_fds = self.directory_fds, []
        failure = None
        for item in ([fd] if fd is not None else []) + descriptors:
            try:
                os.close(item)
            except BaseException as error:
                if failure is None:
                    failure = error
        if failure is not None:
            raise failure


def read_bytes(path: 'Path', expected_sha: 'str | None', *, maximum: int=16384, anchor: 'Path'=ROOT) -> 'bytes':
    bound = BoundFile(path, anchor=anchor)
    primary = None
    try:
        size = bound.expected["bytes"]
        b.require(size <= maximum, "S12A_INSPECTION_CONFIG")
        raw = bytearray()
        while len(raw) < size:
            assert bound.fd is not None
            part = os.read(bound.fd, size - len(raw))
            b.require(bool(part), "S12A_INSPECTION_IDENTITY")
            raw.extend(part)
        assert bound.fd is not None
        b.require(
            os.read(bound.fd, 1) == b""
            and hashlib.sha256(raw).hexdigest() == expected_sha,
            "S12A_INSPECTION_CONFIG",
        )
        bound.check()
        return bytes(raw)
    except BaseException as error:
        primary = error
        raise
    finally:
        try:
            bound.close()
        except BaseException:
            if primary is None:
                raise


def read_record(path: 'Path', expected_sha: 'str | None', *, maximum: int=16384, anchor: 'Path'=ROOT) -> 'Any':
    raw = read_bytes(path, expected_sha, maximum=maximum, anchor=anchor)
    value = json.loads(raw)
    b.require(b.canonical(value) == raw, "S12A_INSPECTION_CONFIG")
    return value


class Journal:
    """Fixed bounded main-thread records; every completed record is durable."""

    def __init__(self, path: 'Path', started: 'float', *, anchor: 'Path'=ROOT) -> None:
        self.path, self.started, self.size, self.count = path, started, 0, 0
        self.anchor = anchor
        self.fd: int | None = os.open(
            path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
        )
        self.initial = identity(os.fstat(self.fd))
        self.digest = hashlib.sha256()

    def emit(self, phase: 'str', event: 'Any', details: 'Any') -> None:
        b.require(
            phase in PHASES and event in ("BEGIN", "END", "FAILED") and self.count < 40,
            "S12A_INSPECTION_OUTPUT",
        )
        assert self.fd is not None
        for current in (identity(os.fstat(self.fd)), identity(self.path.lstat())):
            b.require(
                all(
                    current[k] == self.initial[k]
                    for k in ("device", "inode", "uid", "gid", "mode", "nlink")
                )
                and current["bytes"] == self.size,
                "S12A_INSPECTION_OUTPUT",
            )
        row = dict(
            schema_version=VERSION,
            sequence=self.count + 1,
            phase=phase,
            event=event,
            elapsed_ms=int((time.monotonic() - self.started) * 1000),
            details=details,
        )
        raw = b.canonical(row)
        b.require(self.size + len(raw) <= MAX_JOURNAL, "S12A_INSPECTION_OUTPUT")
        view = memoryview(raw)
        while view:
            assert self.fd is not None
            written = os.write(self.fd, view)
            b.require(written > 0, "S12A_INSPECTION_OUTPUT")
            view = view[written:]
        assert self.fd is not None
        os.fsync(self.fd)
        self.digest.update(raw)
        self.size += len(raw)
        self.count += 1

    def snapshot(self) -> 'dict[str, Any]':
        bound = BoundFile(self.path, anchor=self.anchor)
        primary = None
        try:
            assert self.fd is not None
            b.require(
                bound.expected == identity(os.fstat(self.fd))
                and bound.expected["bytes"] == self.size,
                "S12A_INSPECTION_OUTPUT",
            )
            digest, seen = hashlib.sha256(), 0
            while seen < self.size:
                assert bound.fd is not None
                raw = os.read(bound.fd, self.size - seen)
                b.require(bool(raw), "S12A_INSPECTION_OUTPUT")
                digest.update(raw)
                seen += len(raw)
            assert bound.fd is not None
            b.require(
                os.read(bound.fd, 1) == b"" and digest.digest() == self.digest.digest(),
                "S12A_INSPECTION_OUTPUT",
            )
            bound.check()
            return dict(
                bytes=self.size,
                records=self.count,
                sha256=digest.hexdigest(),
                readback_complete=True,
            )
        except BaseException as error:
            primary = error
            raise
        finally:
            try:
                bound.close()
            except BaseException:
                if primary is None:
                    raise

    def close(self) -> None:
        fd, self.fd = self.fd, None
        if fd is not None:
            os.close(fd)


def no_sidecars(path: 'Path') -> None:
    b.require(
        all(
            not Path(str(path) + suffix).exists()
            and not Path(str(path) + suffix).is_symlink()
            for suffix in ("-journal", "-wal", "-shm")
        ),
        "S12A_INSPECTION_SIDECAR",
    )


def schema_expected() -> 'Any':
    tree = ast.parse(textwrap.dedent(inspect.getsource(getattr(catalog.Catalog.build, "__func__"))))
    sql = next(
        n.args[0].value
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr == "executescript"
        and n.args
        and isinstance(n.args[0], ast.Constant)
    )
    db = sqlite3.connect(":memory:")
    primary = None
    try:
        assert isinstance(sql, str)
        db.executescript(sql)
        return db.execute(
            "select type,name,tbl_name,sql from sqlite_master order by type,name"
        ).fetchall()
    except BaseException as error:
        primary = error
        raise
    finally:
        try:
            db.close()
        except BaseException:
            if primary is None:
                raise


def plans(db: 'Any') -> 'Any':
    result = {}
    allowed = {
        "SCAN s": "SCAN_SOURCE",
        "SCAN c": "SCAN_CONTEXT",
        "SEARCH m USING COVERING INDEX mapping_query (q=?)": "SEARCH_MAPPING_QUERY",
        "SEARCH h USING PRIMARY KEY (h=?)": "SEARCH_HYPOTHESIS_PK",
        "SEARCH c USING PRIMARY KEY (u=?)": "SEARCH_CONTEXT_PK",
        "USE TEMP B-TREE FOR DISTINCT": "TEMP_DISTINCT",
        "USE TEMP B-TREE FOR ORDER BY": "TEMP_ORDER",
    }
    for name, sql in QUERIES.items():
        raw = db.execute(
            "explain query plan " + sql, (b"\x00" * 32,) if "?" in sql else ()
        ).fetchall()
        b.require(len(raw) <= 32, "S12A_INSPECTION_SCHEMA")
        nodes = []
        for a, parent, _, detail in raw:
            b.require(
                type(a) is int and type(parent) is int and type(detail) is str,
                "S12A_INSPECTION_SCHEMA",
            )
            label = allowed.get(detail, "OTHER")
            if (
                detail.startswith("CORRELATED SCALAR SUBQUERY ")
                and detail.rsplit(" ", 1)[-1].isdigit()
            ):
                label = "CORRELATED_SUBQUERY"
            nodes.append([a, parent, label])
        result[name] = dict(nodes=nodes, exact_plan_sha256=b.digest(raw))
    return result


def safe_failure(error: 'BaseException') -> 'dict[str, Any]':
    safe = local.safe_failure(error, "CATALOG_BUILD")
    code = error.args[0] if error.args and type(error.args[0]) is str else None
    allowed = {
        "S12A_INSPECTION_" + x
        for x in (
            "CONFIG",
            "IDENTITY",
            "SCHEMA",
            "SIDECAR",
            "OUTPUT",
            "LIMIT",
            "SOURCE",
        )
    }
    return dict(
        code=code if code in allowed else safe["code"],
        exception_class=safe["exception_class"],
        sqlite_errorcode=safe["sqlite_errorcode"],
    )


def validate_result(value: 'Any', config: 'dict[str, Any]') -> 'dict[str, Any]':
    """Pure closed metadata-result check; never a catalog acceptance validator."""
    validate_config(config)
    base = {
        "status",
        "scientific_completion",
        "schema_version",
        "operation",
        "source_git_sha",
        "original_job_id",
        "original_source_git_sha",
        "original_configuration_sha256",
        "prior_metadata_record_sha256",
        "catalog_path",
        "counts",
        "phase",
        "hash_bytes_read",
        "catalog_sha256",
        "closure_complete",
    }
    optional = {
        "catalog_identity",
        "catalog_identity_after",
        "ancestor_identities",
        "ancestor_identities_after",
        "schema",
        "pragmas",
        "plans",
        "failure",
        "journal_failure",
        "publication_failure",
        "cleanup_failure",
        "journal",
    }
    b.require(
        type(value) is dict
        and base <= set(value) <= base | optional
        and value["schema_version"] == VERSION
        and value["operation"] == OPERATION
        and value["scientific_completion"] is False
        and value["phase"] in PHASES
        and type(value["closure_complete"]) is bool
        and value["status"]
        in ("INSPECTION_INCOMPLETE", "READ_ONLY_METADATA_INSPECTION_COMPLETE"),
        "S12A_INSPECTION_OUTPUT",
    )
    for name in (
        "source_git_sha",
        "original_job_id",
        "original_source_git_sha",
        "original_configuration_sha256",
        "prior_metadata_record_sha256",
        "catalog_path",
    ):
        b.require(value[name] == config[name], "S12A_INSPECTION_OUTPUT")
    b.require(
        type(value["counts"]) is dict
        and set(value["counts"]) <= set(TABLES) | {"channel"}
        and all(type(n) is int and 0 <= n < 2**63 for n in value["counts"].values())
        and type(value["hash_bytes_read"]) is int
        and 0 <= value["hash_bytes_read"] <= EXPECTED["bytes"],
        "S12A_INSPECTION_OUTPUT",
    )
    if value["catalog_sha256"] is not None:
        v = value["catalog_sha256"]
        b.require(
            type(v) is str
            and len(v) == 64
            and all(c in "0123456789abcdef" for c in v)
            and value["hash_bytes_read"] == EXPECTED["bytes"],
            "S12A_INSPECTION_OUTPUT",
        )
    for name in ("catalog_identity", "catalog_identity_after"):
        if name in value:
            v = value[name]
            b.require(
                type(v) is dict
                and set(v)
                == {
                    "device",
                    "inode",
                    "uid",
                    "gid",
                    "mode",
                    "nlink",
                    "bytes",
                    "mtime_ns",
                    "ctime_ns",
                }
                and all(type(x) is int and 0 <= x < 2**64 for x in v.values())
                and all(
                    v[k] == EXPECTED[k]
                    for k in ("bytes", "uid", "gid", "mode", "nlink")
                )
                and v["mtime_ns"] // 10**9 == EXPECTED["mtime_seconds"]
                and v["ctime_ns"] // 10**9 == EXPECTED["ctime_seconds"],
                "S12A_INSPECTION_OUTPUT",
            )
    for name in ("ancestor_identities", "ancestor_identities_after"):
        if name in value:
            paths, parent = [], CATALOG_PATH.parent
            while parent.is_relative_to(ROOT):
                paths.append(str(parent))
                parent = parent.parent
            rows = value[name]
            b.require(
                type(rows) is list and [r.get("path") for r in rows] == paths,
                "S12A_INSPECTION_OUTPUT",
            )
            for row in rows:
                b.require(
                    set(row)
                    == {
                        "path",
                        "device",
                        "inode",
                        "uid",
                        "gid",
                        "mode",
                        "nlink",
                        "bytes",
                        "mtime_ns",
                        "ctime_ns",
                    }
                    and all(
                        type(v) is int and 0 <= v < 2**64
                        for k, v in row.items()
                        if k != "path"
                    )
                    and row["mode"] == 0o700
                    and row["uid"] == EXPECTED["uid"],
                    "S12A_INSPECTION_OUTPUT",
                )
    if "schema" in value:
        b.require(
            value["schema"] == {"exact_source_schema": True, "tables": len(TABLES) + 1},
            "S12A_INSPECTION_OUTPUT",
        )
    if "pragmas" in value:
        v = value["pragmas"]
        b.require(
            type(v) is dict
            and set(v)
            == {"page_size", "page_count", "freelist_count", "trailing_file_bytes"}
            and all(type(n) is int and 0 <= n < 2**63 for n in v.values())
            and v["page_size"] == 8192
            and v["page_count"] * 8192 + v["trailing_file_bytes"] == EXPECTED["bytes"]
            and v["freelist_count"] <= v["page_count"],
            "S12A_INSPECTION_OUTPUT",
        )
    if "plans" in value:
        b.require(
            type(value["plans"]) is dict and set(value["plans"]) == set(QUERIES),
            "S12A_INSPECTION_OUTPUT",
        )
        for v in value["plans"].values():
            b.require(
                type(v) is dict
                and set(v) == {"nodes", "exact_plan_sha256"}
                and type(v["exact_plan_sha256"]) is str
                and len(v["exact_plan_sha256"]) == 64
                and all(c in "0123456789abcdef" for c in v["exact_plan_sha256"])
                and type(v["nodes"]) is list
                and len(v["nodes"]) <= 32,
                "S12A_INSPECTION_OUTPUT",
            )
            for node in v["nodes"]:
                b.require(
                    type(node) is list
                    and len(node) == 3
                    and all(type(n) is int and 0 <= n < 2**63 for n in node[:2])
                    and node[2]
                    in {
                        "SCAN_SOURCE",
                        "SCAN_CONTEXT",
                        "SEARCH_MAPPING_QUERY",
                        "SEARCH_HYPOTHESIS_PK",
                        "SEARCH_CONTEXT_PK",
                        "TEMP_DISTINCT",
                        "TEMP_ORDER",
                        "CORRELATED_SUBQUERY",
                        "OTHER",
                    },
                    "S12A_INSPECTION_OUTPUT",
                )
    if "journal" in value:
        v = value["journal"]
        b.require(
            type(v) is dict and type(v.get("readback_complete")) is bool,
            "S12A_INSPECTION_OUTPUT",
        )
        digest_key = "sha256" if v["readback_complete"] else "emitted_sha256"
        b.require(
            set(v) == {"bytes", "records", digest_key, "readback_complete"}
            and type(v["bytes"]) is int
            and 0 <= v["bytes"] <= MAX_JOURNAL
            and type(v["records"]) is int
            and 0 <= v["records"] <= 40
            and type(v[digest_key]) is str
            and len(v[digest_key]) == 64
            and all(c in "0123456789abcdef" for c in v[digest_key]),
            "S12A_INSPECTION_OUTPUT",
        )
    for name in (
        "failure",
        "journal_failure",
        "publication_failure",
        "cleanup_failure",
    ):
        if name in value:
            v = value[name]
            b.require(
                type(v) is dict
                and set(v) == {"code", "exception_class", "sqlite_errorcode"}
                and v == safe_failure_from_fields(v),
                "S12A_INSPECTION_OUTPUT",
            )
    if value["status"] == "READ_ONLY_METADATA_INSPECTION_COMPLETE":
        b.require(
            len(value["ancestor_identities"]) == len(value["ancestor_identities_after"])
            and all(
                before[k] == after[k]
                for before, after in zip(
                    value["ancestor_identities"],
                    value["ancestor_identities_after"],
                    strict=True,
                )
                for k in ("path", "device", "inode", "uid", "gid", "mode")
            ),
            "S12A_INSPECTION_OUTPUT",
        )
        b.require(
            value["closure_complete"] is True
            and value["phase"] == "CLOSE"
            and value["catalog_sha256"] is not None
            and set(value["counts"]) == set(TABLES) | {"channel"}
            and value["catalog_identity"] == value["catalog_identity_after"]
            and value["schema"]
            == {"exact_source_schema": True, "tables": len(TABLES) + 1}
            and value["pragmas"]["page_size"] == 8192
            and value["pragmas"]["page_count"] * 8192
            + value["pragmas"]["trailing_file_bytes"]
            == EXPECTED["bytes"]
            and value["journal"]["readback_complete"] is True
            and value["journal"]["records"] == 2 * len(PHASES)
            and not any(
                k in value
                for k in (
                    "failure",
                    "journal_failure",
                    "publication_failure",
                    "cleanup_failure",
                )
            ),
            "S12A_INSPECTION_OUTPUT",
        )
    validated_result: 'dict[str, Any]' = (value)
    return validated_result


def safe_failure_from_fields(value: 'Any') -> 'Any':
    # Validate the already-closed report fields without accepting arbitrary text.
    classes = {
        "Stage12Error",
        "Stage11Error",
        "Stage10Error",
        "ExecutionPolicyError",
        "OSError",
        "FileExistsError",
        "FileNotFoundError",
        "PermissionError",
        "MemoryError",
        "IntegrityError",
        "OperationalError",
        "ValueError",
        "KeyError",
        "TypeError",
        "UNCLASSIFIED_ERROR",
    }
    codes = {
        "S12A_INSPECTION_" + x
        for x in (
            "CONFIG",
            "IDENTITY",
            "SCHEMA",
            "SIDECAR",
            "OUTPUT",
            "LIMIT",
            "SOURCE",
        )
    }
    # Other upstream guards retain only the existing source's static allowlist.
    code = value["code"]
    recognized = safe_failure(ValueError(code))["code"]
    number = value["sqlite_errorcode"]
    b.require(code in codes or code == recognized, "S12A_INSPECTION_OUTPUT")
    b.require(
        value["exception_class"] in classes
        and (number is None or type(number) is int and 0 <= number <= 65535),
        "S12A_INSPECTION_OUTPUT",
    )
    return value


def run(config: 'dict[str, Any]', *, repository: 'Path', started: 'float | None'=None) -> 'Any':
    started = time.monotonic() if started is None else started
    require_goethe_nhr_slurm("scientific12A read-only retained catalog metadata")
    b.require(
        type(started) in (int, float) and started <= time.monotonic(),
        "S12A_INSPECTION_LIMIT",
    )
    config = validate_config(config)
    b.require(os.geteuid() == EXPECTED["uid"], "S12A_INSPECTION_IDENTITY")
    actual = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=repository, text=True
    ).strip()
    dirty = subprocess.check_output(
        ["git", "status", "--porcelain"], cwd=repository, text=True
    )
    b.require(
        actual == config["source_git_sha"] == os.environ.get("STAGE12A_SOURCE_SHA")
        and not dirty,
        "S12A_INSPECTION_SOURCE",
    )
    out, scratch = Path(config["output_path"]), Path(config["scratch_path"])
    b.require(
        not out.exists()
        and not out.is_symlink()
        and not scratch.exists()
        and not scratch.is_symlink(),
        "S12A_INSPECTION_CONFIG",
    )
    for path in (out.parent, scratch.parent):
        parents(path / "not_created")
    guard = OfflineGuard()
    journal = bound = db = None
    first: 'list[Any]' = []
    state = dict(
        status="INSPECTION_INCOMPLETE",
        scientific_completion=False,
        schema_version=VERSION,
        operation=OPERATION,
        source_git_sha=actual,
        original_job_id=1825006,
        original_source_git_sha=ORIGINAL_SOURCE,
        original_configuration_sha256=ORIGINAL_CONFIG,
        prior_metadata_record_sha256=config["prior_metadata_record_sha256"],
        catalog_path=config["catalog_path"],
        counts={},
        phase="OPEN",
        hash_bytes_read=0,
        catalog_sha256=None,
        closure_complete=False,
    )
    deadline, vm, last_disk = started + 1800, 0, [0.0]
    primary = None
    close_failed = False
    write_parents: 'list[Any]' = []

    def check() -> None:
        now = time.monotonic()
        b.require(
            now < started + 1800 and now < deadline and vm <= MAX_VM,
            "S12A_INSPECTION_LIMIT",
        )
        guard.assert_active()
        for path, expected in write_parents:
            current = identity(path.lstat())
            b.require(
                path.resolve(strict=True) == path
                and all(
                    current[k] == expected[k]
                    for k in ("device", "inode", "uid", "gid", "mode")
                ),
                "S12A_INSPECTION_IDENTITY",
            )
        if now - last_disk[0] >= 10:
            last_disk[0] = now
            b.require(
                local._tree_bytes(out) <= 65536 and local._tree_bytes(scratch) <= 2**30,
                "S12A_INSPECTION_OUTPUT",
            )

    guarded = local.remember_guard_failure(check, first)

    def progress() -> int:
        nonlocal vm
        vm += 1000
        guarded()
        return 0

    def phase(name: 'str', seconds: 'int', function: 'Callable[..., Any]') -> 'Any':
        nonlocal deadline, vm
        state["phase"], deadline, vm = (
            name,
            min(started + 1800, time.monotonic() + seconds),
            0,
        )
        # Shared original origin: reserve channel/close time without extending
        # any stage ceiling or pretending that native BtreeCount is preemptible.
        if name == "FULL_HASH":
            deadline = min(deadline, started + 1560)
        elif name == "COUNT_channel":
            deadline = min(deadline, started + 1740)
        assert journal is not None
        journal.emit(name, "BEGIN", None)
        guarded()
        if bound is not None:
            bound.check()
            no_sidecars(bound.path)
        try:
            value = function()
        except sqlite3.OperationalError as error:
            local.restore_sqlite_guard(error, first)
        guarded()
        if bound is not None:
            bound.check()
            no_sidecars(bound.path)
        assert journal is not None
        journal.emit(name, "END", dict(value=value, vm_steps_approx=vm))
        return value

    try:
        io.reserve(out)
        io.reserve(scratch)
        io.reserve(scratch / "sqlite_spill")
        write_parents.extend(parents(out / "state.jsonl"))
        write_parents.extend(parents(scratch / "sqlite_spill/not_created"))
        b.require(
            os.environ.get("SQLITE_TMPDIR") == str(scratch / "sqlite_spill"),
            "S12A_INSPECTION_CONFIG",
        )
        journal = Journal(out / "state.jsonl", started)

        def opened() -> 'dict[str, Any]':
            nonlocal bound, db
            original = local.validate_config(read_record(CONFIG_PATH, ORIGINAL_CONFIG))
            b.require(
                original["source_git_sha"] == ORIGINAL_SOURCE
                and Path(original["output_path"]) / "building/catalog.sqlite"
                == CATALOG_PATH,
                "S12A_INSPECTION_CONFIG",
            )
            read_bytes(
                Path(original["owner_instruction_record_path"]),
                local.OWNER_INSTRUCTION_SHA256,
            )
            bound = BoundFile(CATALOG_PATH)
            info = bound.expected
            b.require(
                all(
                    info[k] == EXPECTED[k]
                    for k in ("bytes", "uid", "gid", "mode", "nlink")
                )
                and info["mtime_ns"] // 10**9 == EXPECTED["mtime_seconds"]
                and info["ctime_ns"] // 10**9 == EXPECTED["ctime_seconds"],
                "S12A_INSPECTION_IDENTITY",
            )
            no_sidecars(bound.path)
            assert bound.fd is not None
            header = os.pread(bound.fd, 100, 0)
            b.require(
                len(header) == 100
                and header[:16] == b"SQLite format 3\x00"
                and int.from_bytes(header[16:18], "big") == 8192,
                "S12A_INSPECTION_SCHEMA",
            )
            db = catalog.connect(bound.path, read_only=True)
            db.execute("pragma query_only=ON")
            b.require(
                db.execute("pragma query_only").fetchone() == (1,),
                "S12A_INSPECTION_SCHEMA",
            )
            db.set_progress_handler(progress, 1000)
            state["catalog_identity"] = info
            state["ancestor_identities"] = [
                {"path": str(p), **i} for p, i in bound.ancestors
            ]
            return dict(catalog_identity=info, read_only=True, query_only=True)

        phase("OPEN", 60, opened)

        def schema() -> 'dict[str, Any]':
            assert db is not None
            actual_schema = db.execute(
                "select type,name,tbl_name,sql from sqlite_master order by type,name"
            ).fetchall()
            b.require(actual_schema == schema_expected(), "S12A_INSPECTION_SCHEMA")
            return {"exact_source_schema": True, "tables": len(TABLES) + 1}

        state["schema"] = phase("SCHEMA", 60, schema)

        def pragmas() -> 'Any':
            assert db is not None
            values = {
                name: db.execute("pragma " + name).fetchone()[0]
                for name in ("page_size", "page_count", "freelist_count")
            }
            b.require(
                all(type(x) is int and 0 <= x < 2**63 for x in values.values())
                and values["page_size"] == 8192
                and values["page_count"] * 8192 <= EXPECTED["bytes"]
                and values["freelist_count"] <= values["page_count"],
                "S12A_INSPECTION_SCHEMA",
            )
            values["trailing_file_bytes"] = (
                EXPECTED["bytes"] - values["page_count"] * 8192
            )
            return values

        state["pragmas"] = phase("PRAGMAS", 60, pragmas)

        def count(table: 'str') -> 'int':
            assert db is not None
            value = db.execute("select count(*) from " + table).fetchone()[0]
            b.require(
                type(value) is int and 0 <= value < 2**63, "S12A_INSPECTION_SCHEMA"
            )
            validated_result: 'int' = (value)
            return validated_result

        for table in TABLES:
            state["counts"][table] = phase(
                "COUNT_" + table, 60, lambda t=table: count(t)
            )
        state["plans"] = phase("PLANS", 60, lambda: plans(db))

        def full_hash() -> 'str':
            assert bound is not None
            assert bound.fd is not None
            os.lseek(bound.fd, 0, os.SEEK_SET)
            digest = hashlib.sha256()
            while state["hash_bytes_read"] < EXPECTED["bytes"]:
                assert bound is not None
                assert bound.fd is not None
                raw = os.read(
                    bound.fd,
                    min(8 * 2**20, EXPECTED["bytes"] - state["hash_bytes_read"]),
                )
                b.require(bool(raw), "S12A_INSPECTION_IDENTITY")
                digest.update(raw)
                state["hash_bytes_read"] += len(raw)
                guarded()
            assert bound is not None
            assert bound.fd is not None
            b.require(os.read(bound.fd, 1) == b"", "S12A_INSPECTION_IDENTITY")
            return digest.hexdigest()

        state["catalog_sha256"] = phase("FULL_HASH", 900, full_hash)
        state["counts"]["channel"] = phase(
            "COUNT_channel", 180, lambda: count("channel")
        )

        def close_original() -> None:
            nonlocal db, bound, close_failed
            try:
                assert db is not None
                db.close()
            except BaseException as error:
                close_failed = True
                state.setdefault("cleanup_failure", safe_failure(error))
                raise
            db = None
            assert bound is not None
            bound.check()
            assert bound is not None
            no_sidecars(bound.path)
            assert bound is not None
            assert bound.fd is not None
            state["catalog_identity_after"] = identity(os.fstat(bound.fd))
            assert bound is not None
            state["ancestor_identities_after"] = [
                {"path": str(p), **identity(p.lstat())} for p, _ in bound.ancestors
            ]
            try:
                assert bound is not None
                bound.close()
            except BaseException as error:
                close_failed = True
                state.setdefault("cleanup_failure", safe_failure(error))
                raise
            bound = None

        phase("CLOSE", 60, close_original)
        state["status"] = "READ_ONLY_METADATA_INSPECTION_COMPLETE"
    except BaseException as error:
        primary = error
        state["failure"] = safe_failure(error)
        if journal is not None:
            try:
                journal.emit(state["phase"], "FAILED", state["failure"])
            except BaseException:
                pass
    finally:
        for value in (db, bound):
            if value is not None:
                try:
                    value.close()
                except BaseException as error:
                    close_failed = True
                    state.setdefault("cleanup_failure", safe_failure(error))
                    if primary is None:
                        primary = error
                        state["failure"] = safe_failure(error)
                        state["status"] = "INSPECTION_INCOMPLETE"
                        state["closure_complete"] = False
        first.clear()
        if journal is not None:
            state["journal"] = dict(
                bytes=journal.size,
                records=journal.count,
                emitted_sha256=journal.digest.hexdigest(),
                readback_complete=False,
            )
            try:
                state["journal"] = journal.snapshot()
            except BaseException as error:
                state["journal_failure"] = safe_failure(error)
                if primary is None:
                    primary = error
                    state["failure"] = safe_failure(error)
                state["status"] = "INSPECTION_INCOMPLETE"
                state["closure_complete"] = False
            try:
                journal.close()
            except BaseException as error:
                close_failed = True
                state.setdefault("cleanup_failure", safe_failure(error))
                if primary is None:
                    primary = error
                    state["failure"] = safe_failure(error)
                    state["status"] = "INSPECTION_INCOMPLETE"
                    state["closure_complete"] = False
        try:
            guard.close()
        except BaseException as error:
            close_failed = True
            state.setdefault("cleanup_failure", safe_failure(error))
            if primary is None:
                primary = error
                state["failure"] = safe_failure(error)
                state["status"] = "INSPECTION_INCOMPLETE"
                state["closure_complete"] = False
        state["closure_complete"] = not close_failed
    validate_result(state, config)
    raw = b.canonical(state)
    b.require(len(raw) <= MAX_RESULT, "S12A_INSPECTION_OUTPUT")
    try:
        for path, expected in write_parents:
            current = identity(path.lstat())
            b.require(
                path.resolve(strict=True) == path
                and all(
                    current[k] == expected[k]
                    for k in ("device", "inode", "uid", "gid", "mode")
                ),
                "S12A_INSPECTION_IDENTITY",
            )
        io.write(out / "result.json", raw)
    except BaseException as error:
        state["status"] = "INSPECTION_INCOMPLETE"
        state["publication_failure"] = safe_failure(error)
        if primary is None:
            state["failure"] = safe_failure(error)
    return state


def main(argv: 'list[str] | None'=None) -> 'Any':
    started = time.monotonic()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        require_goethe_nhr_slurm("scientific12A retained state entry")
        b.require(
            args.configuration.parent.parent == ROOT / "controls",
            "S12A_INSPECTION_CONFIG",
        )
        config = read_record(
            args.configuration, os.environ.get("STAGE12A_CONFIGURATION_SHA")
        )
        b.require(
            args.configuration.parent.name == Path(config["output_path"]).name,
            "S12A_INSPECTION_CONFIG",
        )
        result = run(
            config, repository=Path(__file__).resolve().parents[4], started=started
        )
        print(
            json.dumps(
                {
                    k: result[k]
                    for k in (
                        "schema_version",
                        "status",
                        "scientific_completion",
                        "failure",
                        "publication_failure",
                    )
                    if k in result
                },
                sort_keys=True,
            )
        )
        return 0 if result["status"] == "READ_ONLY_METADATA_INSPECTION_COMPLETE" else 1
    except BaseException as error:
        print(
            json.dumps(
                dict(
                    schema_version=VERSION,
                    status="INSPECTION_INCOMPLETE",
                    scientific_completion=False,
                    failure=safe_failure(error),
                ),
                sort_keys=True,
            )
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
