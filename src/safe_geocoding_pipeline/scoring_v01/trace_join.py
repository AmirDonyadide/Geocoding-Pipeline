"""Attach admitted synthetic Stage 8 originals to each complete score occurrence.

Nested component iterators must be exhausted before advancing the outer reader.
The caller publishes only after this stream and its upstream reader close.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import closing
from itertools import zip_longest
from pathlib import Path
from typing import Any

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


# Lookup relations copied once into the private scratch database, sorted and
# indexed on their lookup key. Per-row probes then avoid rescanning every
# Parquet file and recomputing the Stage 8 occurrence view for each row.
_LOOKUPS = (
    (
        "trace_occurrence",
        "stage08_occurrence",
        "stable_source_row_id_v1",
        "stage08_representation, stage08_representation_ordinal",
    ),
    ("trace_candidate", "candidate_evidence", "stage06_exact_candidate_id", ""),
    (
        "trace_component",
        "parser_component_evidence",
        "stage06_exact_candidate_id",
        "stage08_component_ordinal",
    ),
)


def _materialize_lookups(db: Any) -> None:
    for table, view, key, then in _LOOKUPS:
        order = key + (", " + then if then else "")
        db.execute(f"create table {table} as select * from {view} order by {order}")
        db.execute(f"create index {table}_key on {table}({key})")
        _need(
            db.execute(f"select count(*) from {table}").fetchone()
            == db.execute(f"select count(*) from {view}").fetchone(),
            "LOOKUP_COPY",
        )


def _components(db: Any, exact: bytes) -> Iterator[Row]:
    for row in sql_rows(
        db,
        """
        select c.*, list_extract(e.stage07_libpostal_components,
            cast(c.stage08_component_ordinal as bigint)+1) as original_component
        from trace_component c join trace_candidate e
            using(stage06_exact_candidate_id)
        where c.stage06_exact_candidate_id=?
        order by c.stage08_component_ordinal
    """,
        [exact],
    ):
        raw = row.pop("original_component")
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
        for table in ("source_candidate_map", "original_lines"):
            _need(
                db.execute(f"""
                select count(*) from (select stable_source_row_id_v1
                from {table} group by all having count(*)<>1)
            """).fetchone()
                == (0,),
                "DUPLICATE_SOURCE",
            )
        _materialize_lookups(db)
        joined = sql_rows(
            db,
            """
            select s as source, l as lines
            from source_candidate_map s full outer join original_lines l
              using(stable_source_row_id_v1)
            order by coalesce(s.stable_source_row_id_v1,l.stable_source_row_id_v1)
        """,
        )
        previous: bytes | None = None
        for scored, pair in zip_longest(rows, joined):
            _need(scored is not None and pair is not None, "SOURCE_TOTALITY")
            assert scored is not None and pair is not None
            source, lines = pair["source"], pair["lines"]
            _need(source is not None and lines is not None, "SOURCE_TOTALITY")
            stable = source["stable_source_row_id_v1"]
            _need(previous is None or previous < stable, "SOURCE_ORDER")
            previous = stable
            _need(
                scored.source == source
                and all(lines.get(k) == source[k] for k in KEYS),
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
                occurrences = list(
                    sql_rows(
                        db,
                        """
                    select * from trace_occurrence where stable_source_row_id_v1=?
                      and stage08_representation=? order by stage08_representation_ordinal
                """,
                        [stable, role],
                    )
                )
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
                    candidates = list(
                        sql_rows(
                            db,
                            """
                        select * exclude(stage07_libpostal_components),
                            len(stage07_libpostal_components) as original_component_count
                        from trace_candidate where stage06_exact_candidate_id=?
                    """,
                            [exact],
                        )
                    )
                    _need(len(candidates) == 1, "CANDIDATE_TOTALITY")
                    candidate = candidates[0]
                    _need(
                        candidate.pop("original_component_count")
                        == candidate["stage08_raw_component_count"],
                        "COMPONENT_TOTALITY",
                    )
                    trace = trace_components(
                        source, lines, occurrence, candidate, _components(db, exact)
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
