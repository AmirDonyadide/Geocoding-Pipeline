"""Disk-backed accumulation of verified synthetic ranking streams.

The caller drains and authenticates the upstream reader and owns atomic output
publication. Unit callbacks receive provisional rows until this function returns.
"""

from __future__ import annotations

from collections.abc import (
    Callable,
    Iterable,
    Iterator,
    MutableMapping,
    MutableSet,
    Sequence,
)
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Generic, TypeVar, cast

from ..delivery_v01.inputs import DeliveryError, Row, reject_holdout
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_storage as storage
from . import evaluation as ev

K = TypeVar("K")
V = TypeVar("V")


def _pack(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"bytes": value.hex()}
    if isinstance(value, tuple):
        return {"tuple": [_pack(v) for v in value]}
    if isinstance(value, ev.Request):
        return {
            "request": _pack(
                (value.semantic, value.execution, value.status, value.response_sha)
            )
        }
    if isinstance(value, ev.Hit):
        return {
            "hit": _pack(
                (
                    value.key,
                    value.position,
                    value.feature_sha,
                    value.evidence_tie,
                    value.conflicts,
                )
            )
        }
    if isinstance(value, ev.SourceRanking):
        return {
            "ranking": _pack(
                (value.source, value.status, list(value.requests.values()), value.hits)
            )
        }
    if isinstance(value, list):
        return [_pack(v) for v in value]
    return value


def _unpack(value: Any) -> Any:
    if isinstance(value, list):
        return [_unpack(v) for v in value]
    if isinstance(value, dict):
        if "bytes" in value:
            return bytes.fromhex(value["bytes"])
        if "tuple" in value:
            return tuple(_unpack(v) for v in value["tuple"])
        if "request" in value:
            return ev.Request(*_unpack(value["request"]))
        if "hit" in value:
            return ev.Hit(*_unpack(value["hit"]))
        if "ranking" in value:
            source, status, requests, hits = _unpack(value["ranking"])
            return ev.SourceRanking(
                source, status, {r.semantic: r for r in requests}, hits
            )
    return value


def _dump(value: Any) -> str:
    return json.dumps(
        _pack(value), ensure_ascii=True, separators=(",", ":"), sort_keys=True
    )


def _load(value: str) -> Any:
    return _unpack(json.loads(value))


class _Map(MutableMapping[K, V], Generic[K, V]):
    def __init__(self, db: sqlite3.Connection, name: str) -> None:
        if name not in {
            "truth",
            "primary_queries",
            "universe",
            "executions",
            "semantics",
        }:
            raise ValueError("STAGE13_EVAL_INTERNAL_TABLE")
        self.db, self.name = db, name
        db.execute(
            f"CREATE TABLE {name}(k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID"
        )

    def __getitem__(self, key: K) -> V:
        row = self.db.execute(
            f"SELECT v FROM {self.name} WHERE k=?", (_dump(key),)
        ).fetchone()
        if row is None:
            raise KeyError(key)
        return cast(V, _load(row[0]))

    def __setitem__(self, key: K, value: V) -> None:
        self.db.execute(
            f"INSERT OR REPLACE INTO {self.name} VALUES (?,?)",
            (_dump(key), _dump(value)),
        )

    def __delitem__(self, key: K) -> None:
        if not self.db.execute(
            f"DELETE FROM {self.name} WHERE k=?", (_dump(key),)
        ).rowcount:
            raise KeyError(key)

    def __len__(self) -> int:
        return int(self.db.execute(f"SELECT count(*) FROM {self.name}").fetchone()[0])

    def __iter__(self) -> Iterator[K]:
        for row in self.db.execute(f"SELECT k FROM {self.name} ORDER BY k"):
            yield cast(K, _load(row[0]))


class _Set(MutableSet[bytes]):
    def __init__(self, db: sqlite3.Connection) -> None:
        self.values = _Map[bytes, bool](db, "semantics")

    def __contains__(self, value: object) -> bool:
        return isinstance(value, bytes) and value in self.values

    def __iter__(self) -> Iterator[bytes]:
        return iter(self.values)

    def __len__(self) -> int:
        return len(self.values)

    def add(self, value: bytes) -> None:
        self.values[value] = True

    def discard(self, value: bytes) -> None:
        if value in self.values:
            del self.values[value]


def compare_stream(
    rankings: Iterable[ev.SourceRanking],
    labels: Iterable[Row],
    primary_queries: Iterable[Row],
    depths: Sequence[int],
    binding: Row,
    *,
    scratch: Path,
    request_writer: Callable[[Row], None],
    source_writer: Callable[[Row], None],
    expected_sources: int,
    population_scope: str,
) -> Row:
    """Use the original arithmetic with disk joins and streamed unit rows.

    Scratch is exclusive and is retained after failure for diagnosis. Memory is
    proportional to one occurrence's candidate pool and a bounded SQLite cache.
    The returned units arrays are empty because both complete arrays were sent
    to the mandatory callbacks. Their order matches the original evaluator.
    """
    if population_scope != b2.SYNTHETIC:
        raise DeliveryError("STAGE13_DEVELOPMENT_FIXTURE_ONLY")
    reject_holdout(scratch)
    reject_holdout(scratch.resolve())
    if type(expected_sources) is not int or expected_sources < 0:
        raise DeliveryError("STAGE13_EVAL_RANKING_TOTALITY_INVALID")
    ev._top_depths({"top_k": list(depths)})
    storage.private_directory(scratch.parent)
    if scratch.parent.resolve(strict=True) != scratch.parent:
        raise DeliveryError("STAGE13_EVAL_SCRATCH_INVALID")
    fd = os.open(scratch, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    with closing(sqlite3.connect(scratch)) as db:
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("PRAGMA cache_size=-2048")
        # Temporary structures stay in memory so nothing outside the
        # controlled scratch is written; every query uses a key (tested).
        db.execute("PRAGMA temp_store=MEMORY")
        if db.execute("PRAGMA temp_store").fetchone() != (2,):
            raise DeliveryError("STAGE13_EVAL_TEMP_STORE")
        db.execute(
            "CREATE TABLE rankings(file TEXT, ordinal INTEGER, stable BLOB, v TEXT NOT NULL, PRIMARY KEY(file,ordinal,stable)) WITHOUT ROWID"
        )
        universe = _Map[tuple[ev.SourceKey, ev.CandidateKey], ev.Hit](db, "universe")
        truth = _Map[tuple[ev.SourceKey, ev.CandidateKey], str](db, "truth")
        primary = _Map[ev.SourceKey, bytes](db, "primary_queries")
        count = 0
        for row in rankings:
            try:
                db.execute(
                    "INSERT INTO rankings VALUES (?,?,?,?)", (*row.source, _dump(row))
                )
            except sqlite3.IntegrityError as exc:
                raise DeliveryError("STAGE13_EVAL_DUPLICATE_SOURCE") from exc
            count += 1
            for hit in row.hits:
                universe[(row.source, hit.key)] = hit
        if count != expected_sources:
            raise DeliveryError("STAGE13_EVAL_RANKING_TOTALITY_INVALID")
        for entry in labels:
            rank = entry["pelias_rank"]
            key = (
                ev._source(entry, json_input=True),
                (ev._digest(entry["request_execution_id"]), rank),
            )
            found = universe.get(key)
            if (
                type(rank) is not int
                or rank < 1
                or key in truth
                or found is None
                or ev._digest(entry["raw_feature_sha256"]) != found.feature_sha
                or entry["relevance"]
                not in (ev.RELEVANT, ev.NOT_RELEVANT, ev.UNKNOWN, ev.AMBIGUOUS)
            ):
                raise DeliveryError("STAGE13_EVAL_LABEL_KEY_INVALID")
            truth[key] = entry["relevance"]
        for entry in primary_queries:
            source, semantic = (
                ev._source(entry, json_input=True),
                ev._digest(entry["query_semantic_id"]),
            )
            original = db.execute(
                "SELECT v FROM rankings WHERE file=? AND ordinal=? AND stable=?", source
            ).fetchone()
            if (
                source in primary
                or original is None
                or semantic not in cast(ev.SourceRanking, _load(original[0])).requests
            ):
                raise DeliveryError("STAGE13_EVAL_PRIMARY_QUERY_INVALID")
            primary[source] = semantic
        executions = _Map[bytes, tuple[ev.Request, tuple[tuple[int, bytes], ...]]](
            db, "executions"
        )
        ordered = (
            cast(ev.SourceRanking, _load(r[0]))
            for r in db.execute("SELECT v FROM rankings ORDER BY file,ordinal,stable")
        )
        report = ev._accumulate_rankings(
            ordered,
            truth,
            primary,
            depths,
            binding,
            executions=executions,
            semantics=_Set(db),
            request_writer=request_writer,
            source_writer=source_writer,
        )
        db.commit()
        return report
