from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import stat
import sys
import unicodedata
import uuid
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from importlib.metadata import version
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ..execution_policy import require_goethe_nhr_slurm
from ..preprocessing.stages.s01_constants import STAGING_COLUMNS
from ..preprocessing.stages.s11_semantic_contract import framed
from ..preprocessing.stages.s03_cleaning import validate_stage03_runtime
from . import inputs, model
from .inputs import (
    STAGE1_SCOPE,
    DeliveryError,
    Row,
    Source,
    private_file,
    reject_holdout,
)
from .model import (
    LINK_SCHEMA,
    QUERY_PROFILE,
    ROW_SCHEMA,
    VERSION,
    Plan,
    Request,
    ResponseMode,
    Status,
    json_text,
)

DB_SCHEMA = """
CREATE TABLE IF NOT EXISTS run_binding (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    binding TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS semantic_requests (
    semantic_id BLOB PRIMARY KEY NOT NULL,
    core BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS executions (
    execution_id BLOB PRIMARY KEY NOT NULL,
    semantic_id BLOB NOT NULL REFERENCES semantic_requests(semantic_id),
    binding TEXT NOT NULL,
    response TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS chunks (
    source_file TEXT NOT NULL,
    first_record INTEGER NOT NULL,
    last_record INTEGER NOT NULL,
    input_bytes INTEGER NOT NULL,
    receipt TEXT NOT NULL,
    PRIMARY KEY (source_file, first_record)
);
"""
CheckpointHook = Callable[[str], None]
PACKAGE = Path(__file__).resolve().parents[1]
UPSTREAM_CODE = (
    "execution_policy.py",
    "raw_csv.py",
    "preprocessing/fingerprints.py",
    *(
        f"preprocessing/stages/{name}.py"
        for name in (
            "s00_config",
            "s01_constants",
            "s01_identity",
            "s01_schema",
            "s02_harmonization",
            "s03_cleaning",
            "s04_lowercase",
            "s05_reconstruction",
            "s07_country_eligibility",
            "s10_query_contract",
            "s11_semantic_contract",
            "s12_retrieval_contract",
        )
    ),
)


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _directory(path: Path) -> None:
    try:
        path.mkdir(mode=0o700)
    except FileExistsError:
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700:
            raise DeliveryError("PRIVATE_DIRECTORY_REQUIRED") from None
    _fsync_dir(path.parent)


def _create(path: Path, flags: int = 0) -> int:
    return os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | flags, 0o600)


def _sha(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _binding(plan: Plan) -> Row:
    return {
        "version": VERSION,
        "query_profile": QUERY_PROFILE,
        "scope": plan.scope,
        "response_mode": plan.response_mode,
        "execution_settings": plan.execution_settings(),
        "upstream_manifest_sha256": (
            inputs.PRODUCTION_MANIFEST if plan.scope == STAGE1_SCOPE else None
        ),
        "country_allowlist": sorted(set(plan.countries)),
        "country_reference_sha256": model.country_reference().sha256,
        "chunk_rows": plan.chunk_rows,
        "chunk_bytes": plan.chunk_bytes,
        "oversized_record_policy": plan.singleton_policy(),
        "runtime": {
            "python": list(sys.version_info[:3]),
            "unicode": unicodedata.unidata_version,
            "ftfy": version("ftfy"),
            "pyarrow": pa.__version__,
            "sqlite": sqlite3.sqlite_version,
        },
        "implementation_sha256": {
            name: _sha(PACKAGE / name)
            for name in (
                "delivery_v01/__main__.py",
                "delivery_v01/inputs.py",
                "delivery_v01/model.py",
                "delivery_v01/run.py",
                *UPSTREAM_CODE,
            )
        },
        "sources": [
            source.binding()
            for source in sorted(plan.sources, key=lambda s: s.source_file)
        ],
    }


@contextmanager
def _registry(
    root: Path, binding: Row, *, status_only: bool
) -> Iterator[sqlite3.Connection]:
    path = root / "registry.sqlite"
    if status_only:
        private_file(path)
    else:
        _directory(root)
    with os.fdopen(_create(root / "writer.lock"), "r+b") as lock:
        private_file(root / "writer.lock")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise DeliveryError("RUN_ALREADY_OPEN_BY_ANOTHER_PROCESS") from None
        if not status_only and not path.exists():
            os.close(_create(path, os.O_EXCL))
            _fsync_dir(root)
        private_file(path)
        # Opening a hot rollback journal may require writes even in status mode.
        db = sqlite3.connect(path)
        try:
            db.execute("PRAGMA journal_mode=DELETE")
            db.execute("PRAGMA synchronous=EXTRA")
            db.execute("PRAGMA foreign_keys=ON")
            if not status_only:
                db.executescript(DB_SCHEMA)
                with db:
                    db.execute(
                        "INSERT OR IGNORE INTO run_binding(id,binding) VALUES (1,?)",
                        (json_text(binding),),
                    )
            if db.execute("SELECT binding FROM run_binding WHERE id=1").fetchone() != (
                json_text(binding),
            ):
                raise DeliveryError("RUN_BINDING_MISMATCH")
            yield db
        finally:
            db.close()


def _row_bytes(row: Row) -> int:
    # Field lengths and framing are counted from the decoded Stage 1 row.
    return sum(
        8
        + (
            len(value.encode("utf-8"))
            if isinstance(value, str)
            else len(value)
            if isinstance(value, bytes)
            else 8
        )
        for value in row.values()
    )


def _admitted_row_bytes(row: Row, chunk_bytes: int, singleton_bytes: int | None) -> int:
    size = _row_bytes(row)
    if size > chunk_bytes:
        if singleton_bytes is None:
            raise DeliveryError("SINGLE_RECORD_EXCEEDS_CHUNK_BYTE_BUDGET")
        if size > singleton_bytes:
            raise DeliveryError("SINGLE_RECORD_EXCEEDS_SINGLETON_BYTE_CEILING")
    return size


def _chunks(source: Source, plan: Plan) -> Iterator[tuple[list[Row], int]]:
    rows: list[Row] = []
    size = 0
    for row in inputs.verified_rows(source, plan.scope):
        row_size = _admitted_row_bytes(row, plan.chunk_bytes, plan.singleton_bytes)
        if row_size > plan.chunk_bytes:
            if rows:
                yield rows, size
                rows, size = [], 0
            yield [row], row_size
            continue
        if rows and (
            len(rows) == plan.chunk_rows or size + row_size > plan.chunk_bytes
        ):
            yield rows, size
            rows, size = [], 0
        rows.append(row)
        size += row_size
    if rows:
        yield rows, size


def _link(db: sqlite3.Connection, plan: Plan, row: Row, request: Request) -> Row:
    key = request.semantic_id
    db.execute(
        "INSERT OR IGNORE INTO semantic_requests VALUES (?,?)",
        (key, request.core_bytes),
    )
    if db.execute(
        "SELECT core FROM semantic_requests WHERE semantic_id=?", (key,)
    ).fetchone() != (request.core_bytes,):
        raise DeliveryError("SEMANTIC_ID_COLLISION")

    execution_id = None
    response: Row = {
        "status": Status.NOT_YET_PROCESSED,
        "reason": "OFFLINE_NO_RESPONSE_SOURCE",
        "origin": ResponseMode.NONE,
        "candidates": [],
    }
    if plan.response_mode == ResponseMode.SYNTHETIC:
        execution_id, binding = model.synthetic_execution_binding(plan, request)
        encoded_binding = json_text(binding)
        stored = db.execute(
            "SELECT semantic_id,binding,response FROM executions WHERE execution_id=?",
            (execution_id,),
        ).fetchone()
        if stored is None:
            response = model.synthetic_response(plan, request)
            db.execute(
                "INSERT INTO executions VALUES (?,?,?,?)",
                (execution_id, key, encoded_binding, json_text(response)),
            )
        else:
            if stored[:2] != (key, encoded_binding):
                raise DeliveryError("EXECUTION_ID_COLLISION")
            response = json.loads(stored[2])
    return {
        "source_file": row["source_file"],
        "source_logical_record_number": row["source_logical_record_number"],
        "stable_source_row_id_v1": row["stable_source_row_id_v1"],
        "representation": request.representation,
        "query_semantic_id": key,
        "request_execution_id": execution_id,
        "processing_status": response["status"],
        "reason": response["reason"],
        "response_origin": response["origin"],
        "geographic_candidates": response["candidates"],
    }


def _project_chunk(
    db: sqlite3.Connection, plan: Plan, source_rows: Sequence[Row]
) -> tuple[list[Row], list[Row]]:
    rows, links = [], []
    for source_row in source_rows:
        row, requests = model.project(source_row, plan.countries)
        row_links = [_link(db, plan, source_row, request) for request in requests]
        status = model.row_status(row_links)
        if row_links:
            row["reason"] = next(
                link["reason"]
                for link in row_links
                if link["processing_status"] == status
            )
        row.update(
            query_count=len(requests),
            processing_status=status,
            response_mode=plan.response_mode,
        )
        rows.append(row)
        links.extend(row_links)
    return rows, links


def _write_parquet(path: Path, rows: list[Row], schema: Any) -> str:
    table = pa.Table.from_pylist(rows, schema=schema)
    with os.fdopen(_create(path, os.O_EXCL), "wb") as stream:
        pq.write_table(table, stream, write_page_checksum=True)
        stream.flush()
        os.fsync(stream.fileno())
    # Arrow preserves nulls, strings, candidate order and original raw values.
    reopened = pq.ParquetFile(path, page_checksum_verification=True).read()
    if not reopened.equals(table):
        raise DeliveryError("CHUNK_PARQUET_READBACK_MISMATCH")
    return _sha(path)


def _verify_receipt(root: Path, receipt: Row) -> None:
    for key in ("rows", "request_map"):
        path = root / receipt[key]["path"]
        if not path.resolve(strict=True).is_relative_to(root):
            raise DeliveryError("COMMITTED_CHUNK_PATH_INVALID")
        private_file(path)
        if _sha(path) != receipt[key]["sha256"]:
            raise DeliveryError("COMMITTED_CHUNK_HASH_MISMATCH")


def _checkpoint(
    db: sqlite3.Connection,
    root: Path,
    source_dir: Path,
    source: Source,
    plan: Plan,
    source_rows: list[Row],
    size: int,
    verify_input: Callable[[], None],
    hook: CheckpointHook | None,
) -> Row:
    verify_input()
    input_digest = hashlib.sha256()
    for row in source_rows:
        input_digest.update(framed([row[name] for name in STAGING_COLUMNS]))
    input_sha = input_digest.hexdigest()
    first = source_rows[0]["source_logical_record_number"]
    last = source_rows[-1]["source_logical_record_number"]
    found = db.execute(
        "SELECT last_record,input_bytes,receipt FROM chunks "
        "WHERE source_file=? AND first_record=?",
        (source.source_file, first),
    ).fetchone()
    if found is not None:
        if found[:2] != (last, size):
            raise DeliveryError("CHECKPOINT_CHUNK_BOUNDARY_MISMATCH")
        receipt: Row = json.loads(found[2])
        if receipt["input_sha256"] != input_sha:
            raise DeliveryError("CHECKPOINT_CHUNK_INPUT_MISMATCH")
        _verify_receipt(root, receipt)
        return receipt

    attempt = source_dir / ("chunk-" + uuid.uuid4().hex)
    _directory(attempt)
    with db:
        rows, links = _project_chunk(db, plan, source_rows)
        outputs = {}
        for name, records, schema in (
            ("rows", rows, ROW_SCHEMA),
            ("request_map", links, LINK_SCHEMA),
        ):
            target = attempt / (name + ".parquet")
            outputs[name] = {
                "path": str(target.relative_to(root)),
                "sha256": _write_parquet(target, records, schema),
                "records": len(records),
            }
        _fsync_dir(attempt)
        receipt = {
            "first_record": first,
            "last_record": last,
            "input_bytes": size,
            "input_sha256": input_sha,
            "chunk_kind": "OVERSIZED_SINGLETON"
            if size > plan.chunk_bytes
            else "ORDINARY",
            "statuses": dict(Counter(row["processing_status"] for row in rows)),
            **outputs,
        }
        db.execute(
            "INSERT INTO chunks VALUES (?,?,?,?,?)",
            (source.source_file, first, last, size, json_text(receipt)),
        )
        if hook is not None:
            hook("before-commit")
        verify_input()
    if hook is not None:
        hook("after-commit")
    return receipt


def _publish_once(path: Path, value: Row) -> None:
    raw = (json_text(value) + "\n").encode("utf-8")
    if path.exists():
        private_file(path)
        if path.read_bytes() != raw:
            raise DeliveryError("PUBLISHED_MANIFEST_MISMATCH")
        _fsync_dir(path.parent)
        return
    pending = path.with_name(".pending-" + uuid.uuid4().hex)
    with os.fdopen(_create(pending, os.O_EXCL), "wb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    os.link(pending, path)
    _fsync_dir(path.parent)
    pending.unlink()
    _fsync_dir(path.parent)


def _source_run(
    db: sqlite3.Connection,
    root: Path,
    binding: Row,
    plan: Plan,
    source: Source,
    hook: CheckpointHook | None,
) -> None:
    source_dir = root / "files" / source.key
    _directory(source_dir)
    snapshot = (
        None
        if plan.scope == inputs.SYNTHETIC_STAGE1_SCOPE
        else inputs.file_snapshot(source.path.stat())
    )

    def verify_input() -> None:
        if (
            snapshot is not None
            and inputs.file_snapshot(source.path.stat()) != snapshot
        ):
            raise DeliveryError("INPUT_ARTIFACT_CHANGED_DURING_READ")

    receipts = [
        _checkpoint(db, root, source_dir, source, plan, rows, size, verify_input, hook)
        for rows, size in _chunks(source, plan)
    ]
    verify_input()
    total, chunk_count = db.execute(
        "SELECT coalesce(sum(last_record-first_record+1),0),count(*) "
        "FROM chunks WHERE source_file=?",
        (source.source_file,),
    ).fetchone()
    if (total, chunk_count) != (source.rows, len(receipts)):
        raise DeliveryError("SOURCE_COVERAGE_MISMATCH")
    _publish_once(
        source_dir / "manifest.json",
        {
            "scope": plan.scope,
            "response_mode": plan.response_mode,
            "binding_sha256": hashlib.sha256(json_text(binding).encode()).hexdigest(),
            **source.binding(),
            "chunks": receipts,
        },
    )


def _summary(db: sqlite3.Connection, plan: Plan, root: Path) -> Row:
    statuses: Counter[str] = Counter()
    committed = 0
    published = 0
    for source in plan.sources:
        published += (root / "files" / source.key / "manifest.json").is_file()
        for (encoded,) in db.execute(
            "SELECT receipt FROM chunks WHERE source_file=?",
            (source.source_file,),
        ):
            receipt = json.loads(encoded)
            committed += receipt["rows"]["records"]
            statuses.update(receipt["statuses"])
    return {
        "scope": plan.scope,
        "response_mode": plan.response_mode,
        "source_files": len(plan.sources),
        "published_source_files": published,
        "checkpointed_rows": committed,
        "uncheckpointed_source_rows": sum(source.rows for source in plan.sources)
        - committed,
        "row_statuses": dict(statuses),
        "unique_semantic_requests": db.execute(
            "SELECT count(*) FROM semantic_requests"
        ).fetchone()[0],
        "unique_request_executions": db.execute(
            "SELECT count(*) FROM executions"
        ).fetchone()[0],
    }


def execute(
    plan: Plan,
    root: Path,
    *,
    status_only: bool = False,
    hook: CheckpointHook | None = None,
) -> Row:
    if plan.scope == STAGE1_SCOPE:
        require_goethe_nhr_slurm("delivery_v01_stage1_run")
        validate_stage03_runtime()
    reject_holdout(root)
    if root.is_symlink():
        raise DeliveryError("RUN_DIRECTORY_SYMLINK_PROHIBITED")
    root = root.resolve()
    reject_holdout(root)
    binding = _binding(plan)
    with _registry(root, binding, status_only=status_only) as db:
        if not status_only:
            _directory(root / "files")
            for source in sorted(plan.sources, key=lambda s: s.source_file):
                _source_run(db, root, binding, plan, source, hook)
        summary = _summary(db, plan, root)
        if not status_only:
            _publish_once(
                root / "manifest.json",
                {
                    "binding": binding,
                    "summary": summary,
                    "source_manifests": [
                        f"files/{source.key}/manifest.json"
                        for source in sorted(plan.sources, key=lambda s: s.source_file)
                    ],
                },
            )
        return summary


def stage1_offline(plan: Plan, root: Path, *, status_only: bool = False) -> Row:
    """Shared stage1-offline command for explicit and manifest-selected inputs."""
    if plan.scope != STAGE1_SCOPE or plan.response_mode != ResponseMode.NONE:
        raise DeliveryError("STAGE1_OFFLINE_PLAN_REQUIRED")
    return execute(plan, root, status_only=status_only)
