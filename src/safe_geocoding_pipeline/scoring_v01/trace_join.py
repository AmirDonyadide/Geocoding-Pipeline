"""Attach admitted synthetic Stage 8 originals to each complete score occurrence.

Nested component iterators must be exhausted before advancing the outer reader.
The caller publishes only after this stream and its upstream reader close.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import closing
from itertools import zip_longest
import json
from pathlib import Path
import sqlite3
from typing import Any, cast

from ..delivery_v01.inputs import DeliveryError, reject_holdout
from ..preprocessing.stages import s11_semantic_io as io
from ..preprocessing.stages import s12_b2_contract as b
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages.s10_query_contexts import sql_rows
from ..preprocessing.stages.s12_b2_lineage import LineageProjection
from .development import DevelopmentRow
from .source_trace import KEYS, trace_components, verify_lines

Row = dict[str, Any]
VERSION = "stage13_full_original_trace_join_v1"


def _need(value: object, reason: str) -> None:
    if not value:
        raise DeliveryError("STAGE13_TRACE_JOIN_" + reason)


class _Components:
    def __init__(self, rows: Iterator[Row]) -> None:
        self.rows = rows
        self.complete = False

    def __iter__(self) -> _Components:
        return self

    def __next__(self) -> Row:
        try:
            return next(self.rows)
        except StopIteration:
            self.complete = True
            raise


def _pack(value: Any) -> Any:
    # Tag containers too: an original field named "bytes" cannot collide with
    # the binary encoding. This is data-only JSON, never executable pickle.
    if isinstance(value, bytes):
        return ["bytes", value.hex()]
    if isinstance(value, dict):
        return ["dict", [[k, _pack(v)] for k, v in value.items()]]
    if isinstance(value, list):
        return ["list", [_pack(v) for v in value]]
    return value


def _unpack(value: Any) -> Any:
    if isinstance(value, list):
        tag, contents = value
        if tag == "bytes":
            return bytes.fromhex(contents)
        if tag == "dict":
            return {k: _unpack(v) for k, v in contents}
        if tag == "list":
            return [_unpack(v) for v in contents]
        raise DeliveryError("STAGE13_TRACE_JOIN_SCRATCH_TYPE")
    return value


def _dump(row: Row) -> str:
    return json.dumps(
        _pack(row), ensure_ascii=True, separators=(",", ":"), allow_nan=False
    )


def _load(value: str) -> Row:
    return cast(Row, _unpack(json.loads(value)))


class _Lookups:
    """Incremental disk B-trees; no population-sized ART build or hash join.

    Joins use indexed key probes; source traversal uses an ordered primary-key
    scan. Temporary sorts and automatic indexes are unnecessary; the page
    cache is 2 MiB.
    The caller owns the private directory and removes it with other scratch.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        storage.write(path, b"")
        self.db = sqlite3.connect(path)
        try:
            self.db.executescript("""
                pragma cache_size=-2048;
                pragma mmap_size=0;
                pragma temp_store=memory;
                pragma automatic_index=off;
                create table trace_source(k blob primary key, v text not null) without rowid;
                create table trace_lines(k blob primary key, v text not null) without rowid;
                create table trace_occurrence(k blob, role text, n integer, exact blob not null,
                    v text not null, primary key(k,role,n),
                    check ((role='STANDARD' and n=0) or (role='NATIVE' and n=1))) without rowid;
                create index trace_occurrence_exact on trace_occurrence(exact);
                create table trace_candidate(k blob primary key, v text not null) without rowid;
                create table trace_component(k blob, n integer, v text not null,
                    primary key(k,n)) without rowid;
                create table trace_raw(k blob, n integer, v text not null,
                    primary key(k,n)) without rowid;
            """)
            _need(self.db.execute("pragma temp_store").fetchone() == (2,), "TEMP_STORE")
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        self.db.close()
        self.path.unlink(missing_ok=True)

    def materialize(self, db: Any) -> None:
        specs = (
            ("trace_source", "source_candidate_map", "DUPLICATE_SOURCE"),
            ("trace_lines", "original_lines", "DUPLICATE_SOURCE"),
            ("trace_occurrence", "stage08_occurrence", "OCCURRENCE_TOTALITY"),
            ("trace_candidate", "candidate_evidence", "CANDIDATE_TOTALITY"),
            ("trace_component", "parser_component_evidence", "COMPONENT_TOTALITY"),
        )
        for table, view, reason in specs:
            copied = 0
            key: tuple[Any, ...]
            try:
                for row in sql_rows(db, f"select * from {view}", batch_rows=256):
                    if table in ("trace_source", "trace_lines"):
                        key = (row["stable_source_row_id_v1"],)
                    elif table == "trace_occurrence":
                        key = (
                            row["stable_source_row_id_v1"],
                            row["stage08_representation"],
                            row["stage08_representation_ordinal"],
                            row["stage06_exact_candidate_id"],
                        )
                    else:
                        key = (row["stage06_exact_candidate_id"],)
                        if table == "trace_component":
                            key += (row["stage08_component_ordinal"],)
                        else:
                            raw = row.pop("stage07_libpostal_components")
                            row["original_component_count"] = (
                                len(raw) if raw is not None else None
                            )
                            if raw is not None:
                                self.db.executemany(
                                    "insert into trace_raw values (?,?,?)",
                                    (
                                        (key[0], n, _dump(item))
                                        for n, item in enumerate(raw)
                                    ),
                                )
                    placeholders = ",".join("?" for _ in range(len(key) + 1))
                    self.db.execute(
                        f"insert into {table} values ({placeholders})",
                        (*key, _dump(row)),
                    )
                    copied += 1
                _need(
                    db.execute(f"select count(*) from {view}").fetchone() == (copied,),
                    "LOOKUP_COPY",
                )
                self.db.commit()
            except sqlite3.IntegrityError as exc:
                raise DeliveryError("STAGE13_TRACE_JOIN_" + reason) from exc
        # Both directions are checked before any provisional source is emitted.
        for left, right in (
            ("trace_source", "trace_lines"),
            ("trace_lines", "trace_source"),
        ):
            _need(
                self.db.execute(
                    f"select 1 from {left} l left join {right} r on l.k=r.k "
                    "where r.k is null limit 1"
                ).fetchone()
                is None,
                "SOURCE_TOTALITY",
            )
        # Reconcile descendants too: source-scoped traversal alone cannot see
        # orphan parser/candidate rows or an unrecognized representation role.
        # Each probe uses an existing primary key or the disk-backed exact-ID
        # index; no population-sized Python set or temporary sort is needed.
        for left, right, condition, reason in (
            ("trace_occurrence", "trace_source", "l.k=r.k", "OCCURRENCE_TOTALITY"),
            (
                "trace_occurrence",
                "trace_candidate",
                "l.exact=r.k",
                "CANDIDATE_TOTALITY",
            ),
            (
                "trace_candidate",
                "trace_occurrence",
                "l.k=r.exact",
                "CANDIDATE_TOTALITY",
            ),
            ("trace_component", "trace_candidate", "l.k=r.k", "COMPONENT_TOTALITY"),
            (
                "trace_component",
                "trace_raw",
                "l.k=r.k and l.n=r.n",
                "COMPONENT_TOTALITY",
            ),
            (
                "trace_raw",
                "trace_component",
                "l.k=r.k and l.n=r.n",
                "COMPONENT_TOTALITY",
            ),
        ):
            _need(
                self.db.execute(
                    f"select 1 from {left} l where not exists "
                    f"(select 1 from {right} r where {condition}) limit 1"
                ).fetchone()
                is None,
                reason,
            )

    def joined(self) -> Iterator[Row]:
        for source, lines in self.db.execute("""
            select s.v,l.v from trace_source s join trace_lines l on l.k=s.k order by s.k
        """):
            yield dict(source=_load(source), lines=_load(lines))

    def occurrences(self, stable: bytes, role: str) -> list[Row]:
        return [
            _load(row[0])
            for row in self.db.execute(
                "select v from trace_occurrence where k=? and role=? order by n limit 2",
                (stable, role),
            )
        ]

    def candidate(self, exact: bytes) -> list[Row]:
        return [
            _load(row[0])
            for row in self.db.execute(
                "select v from trace_candidate where k=?", (exact,)
            )
        ]

    def components(self, exact: bytes) -> Iterator[Row]:
        for value, original in self.db.execute(
            """
            select c.v,r.v from trace_component c left join trace_raw r
                on r.k=c.k and r.n=c.n where c.k=? order by c.n
        """,
            (exact,),
        ):
            row = _load(value)
            raw = _load(original) if original is not None else None
            _need(
                raw is not None
                and raw["label"] == row["stage08_raw_libpostal_label"]
                and raw["value"] == row["stage08_raw_libpostal_value"],
                "RAW_PARSER_CHANGED",
            )
            yield row


def attach(
    lineage: LineageProjection, rows: Iterator[DevelopmentRow], scratch: Path
) -> Iterator[tuple[DevelopmentRow, Row]]:
    """One bounded source join, complete roles and streamed parser descendants."""
    _need(
        lineage.population_scope == b.SYNTHETIC
        and lineage.accepted.binding == {"SYNTHETIC_ONLY": True},
        "SYNTHETIC_ONLY",
    )
    reject_holdout(scratch)
    for path in lineage.accepted.paths["stage06_row_map"]:
        reject_holdout(path)
        reject_holdout(path.resolve())
    storage.reserve(scratch)
    with closing(io.connect(scratch, memory="64MB", threads=1)) as db:
        lineage.accepted.register_views(db)
        db.execute(
            "create view original_lines as select * from "
            + io.parquet_sql(lineage.accepted.paths["stage06_row_map"])
        )
        with closing(_Lookups(scratch / "trace.sqlite")) as lookups:
            lookups.materialize(db)
            yield from _attach_rows(lineage, rows, lookups)


def _attach_rows(
    lineage: LineageProjection, rows: Iterator[DevelopmentRow], lookups: _Lookups
) -> Iterator[tuple[DevelopmentRow, Row]]:
    previous: bytes | None = None
    for scored, pair in zip_longest(rows, lookups.joined()):
        _need(scored is not None and pair is not None, "SOURCE_TOTALITY")
        assert scored is not None and pair is not None
        source, lines = pair["source"], pair["lines"]
        _need(source is not None and lines is not None, "SOURCE_TOTALITY")
        stable = source["stable_source_row_id_v1"]
        _need(previous is None or previous < stable, "SOURCE_ORDER")
        previous = stable
        _need(
            scored.source == source and all(lines.get(k) == source[k] for k in KEYS),
            "SOURCE_CHANGED",
        )
        roles = []
        streams = []
        for ordinal, role in enumerate(("STANDARD", "NATIVE")):
            checked = verify_lines(source, lines, role)
            _need(
                checked["status"] != "ORIGINAL_LINES_UNAVAILABLE",
                "ORIGINAL_LINES_REQUIRED",
            )
            occurrences = lookups.occurrences(stable, role)
            exact = source["stage06_" + role.lower() + "_exact_candidate_id"]
            _need(len(occurrences) == int(exact is not None), "OCCURRENCE_TOTALITY")
            occurrence = occurrences[0] if occurrences else None
            link_rows = [
                link for link in scored.links if link["representation"] == role
            ]
            _need(bool(link_rows) == (occurrence is not None), "FAMILY_TOTALITY")
            for link in link_rows:
                _need(
                    link["stable_source_row_id_v1"] == stable
                    and link["stage06_exact_candidate_id"] == exact
                    and link["stage08_source_row_ordinal"]
                    == source["stage08_source_row_ordinal"]
                    and link["stage08_representation_ordinal"] == ordinal,
                    "FAMILY_CHANGED",
                )
            candidate = None
            trace: Iterator[Row] = iter(())
            if occurrence is not None:
                candidates = lookups.candidate(exact)
                _need(len(candidates) == 1, "CANDIDATE_TOTALITY")
                candidate = candidates[0]
                _need(
                    candidate.pop("original_component_count")
                    == candidate["stage08_raw_component_count"],
                    "COMPONENT_TOTALITY",
                )
                trace = trace_components(
                    source, lines, occurrence, candidate, lookups.components(exact)
                )
            stream = _Components(trace)
            streams.append(stream)
            roles.append(
                dict(
                    representation=role,
                    line_verification=checked,
                    occurrence=occurrence,
                    candidate=candidate,
                    component_traces=stream,
                )
            )
        yield (
            scored,
            dict(
                version=VERSION,
                source=source,
                original_lines=lines,
                representations=roles,
            ),
        )
        _need(all(stream.complete for stream in streams), "COMPONENTS_NOT_DRAINED")
    lineage.validate()
