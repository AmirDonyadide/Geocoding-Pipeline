"""SQLite stores read in key order; temporary storage is where each design wants it.

Every statement the stores actually run is recorded, and no query plan may
need a temporary b-tree, automatic index or materialization. The registered
package stores keep temporary data in memory. The Stage 14 spool and the
per-file delivery store keep their designed file spill under TMPDIR.
"""

from __future__ import annotations

from collections.abc import Iterator
from itertools import count
from pathlib import Path
import re
import sqlite3
from types import SimpleNamespace
from typing import Any, cast

import pytest

from safe_geocoding_pipeline.matching_v01 import final_input
from safe_geocoding_pipeline.preprocessing.stages.s01_identity import (
    stable_source_row_id_v1,
)
from safe_geocoding_pipeline.scoring_v01 import development, policy, registered
from test_stage13_stream_evaluation import evaluate, example
from test_stage14_registered_evidence import counts, packets, stage13_totals

REAL_CONNECT = sqlite3.connect
Trace = list[tuple[int, str]]


@pytest.fixture
def traced(monkeypatch: pytest.MonkeyPatch) -> Iterator[Trace]:
    log: Trace = []
    opened = count()

    def connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        connection: sqlite3.Connection = REAL_CONNECT(*args, **kwargs)
        # A counter, not id(): closed connections can share an id.
        key = next(opened)
        connection.set_trace_callback(lambda sql: log.append((key, sql)))
        return connection

    monkeypatch.setattr(sqlite3, "connect", connect)
    yield log


def assert_memory_and_keyed(log: Trace, temp_store: str = "memory") -> int:
    statements: dict[int, list[str]] = {}
    for key, sql in log:
        statements.setdefault(key, []).append(" ".join(sql.split()).rstrip(";"))
    assert statements
    checked = 0
    for executed in statements.values():
        lowered = [s.lower() for s in executed]
        pragmas = [
            s.replace(" ", "")
            for s in lowered
            if s.startswith("pragma temp_store") and "=" in s
        ]
        # File spill is also SQLite's default, so those stores may leave it unset.
        assert pragmas or temp_store == "file"
        assert all(p == "pragmatemp_store=" + temp_store for p in pragmas)
        schema = REAL_CONNECT(":memory:")
        # Replay this connection in order, so each statement is planned with
        # exactly the tables and indexes that existed when it ran. A store
        # reopened by a later connection borrows a definition only for a table
        # that is genuinely missing.
        others = [
            x
            for k in statements
            for x in statements[k]
            if x.lower().startswith("create ")
        ]
        for sql, low in zip(executed, lowered, strict=True):
            if low.startswith("create "):
                try:
                    schema.execute(sql)
                except sqlite3.OperationalError as error:
                    assert "already exists" in str(error), (sql, error)
            elif re.match(r"(select|insert|delete|update|replace|with) ", low):
                plan = None
                while plan is None:
                    try:
                        plan = schema.execute("explain query plan " + sql).fetchall()
                    except sqlite3.OperationalError as error:
                        missing = re.search(r"no such table: (\w+)", str(error))
                        assert missing, (sql, error)
                        table = missing.group(1).lower()
                        borrowed = [
                            d
                            for d in others
                            if re.match(
                                rf"create table (if not exists )?{table}\b", d.lower()
                            )
                        ]
                        assert borrowed, (sql, error)
                        schema.execute(borrowed[0])
                        name = re.escape(table)
                        for index in others:
                            if re.search(
                                rf"create (unique )?index \w+ on {name}\b",
                                index.lower(),
                            ):
                                schema.execute(index)
                # Each of these grows temporary storage with the population.
                # File-spill stores may build IN lists on disk under TMPDIR.
                unbounded = ["TEMP B-TREE", "AUTOMATIC", "MATERIALIZE"]
                if temp_store == "memory":
                    unbounded.append("LIST SUBQUERY")
                assert not any(u in row[-1] for row in plan for u in unbounded), (
                    sql,
                    plan,
                )
                checked += 1
        schema.close()
    return checked


def development_row(name: str, query: bytes) -> development.DevelopmentRow:
    stable = stable_source_row_id_v1(b"f" * 32, 1)
    return development.DevelopmentRow(
        dict(
            source_file=name,
            source_logical_record_number=1,
            stable_source_row_id_v1=stable,
        ),
        ({"query_semantic_id": query, "request_execution_id": b"e" * 32},),
        {
            query: dict(
                request_execution_id=(b"e" * 32).hex(),
                response_sha256=(b"r" * 32).hex(),
                candidate_count=0,
            )
        },
        (),
        policy.ScoredRow([], [], {}),
        {},
    )


def test_stage13_inventory(tmp_path: Path, traced: Trace) -> None:
    tmp_path.chmod(0o700)
    inventory = registered._Inventory(tmp_path / "index.sqlite")
    # Two occurrences share one zero-result request, exercising the request lookup.
    for name in ("one.csv", "two.csv"):
        inventory.add(development_row(name, b"q" * 32))
    projection = SimpleNamespace(
        reader=SimpleNamespace(
            catalog=SimpleNamespace(binding={"source_count": 2, "semantic_count": 1})
        ),
        stage10=SimpleNamespace(population={"decisions": 2}),
    )
    summary = inventory.summary(cast(registered.FinalProjection, projection))
    inventory.db.close()
    assert summary["sources"] == 2 and summary["requests"] == 1
    assert assert_memory_and_keyed(traced) >= 4


def test_stage14_receipt(tmp_path: Path, traced: Trace) -> None:
    rows = list(packets())
    final_input._receipt(
        lambda: iter(rows), {**counts(rows), **stage13_totals(rows)}, tmp_path
    )
    assert assert_memory_and_keyed(traced) >= 6


def test_stream_evaluation(tmp_path: Path, traced: Trace) -> None:
    evaluate(tmp_path, *example())
    assert assert_memory_and_keyed(traced) >= 6


def test_stage14_spool_and_delivery_read_in_key_order(
    tmp_path: Path, traced: Trace
) -> None:
    from safe_geocoding_pipeline.delivery_v01 import files
    from safe_geocoding_pipeline.matching_v01 import publication, stream

    tmp_path.chmod(0o700)
    rows = list(packets())
    feed = stream.fixture_feed(lambda: iter(rows))
    publication.reopen(
        tmp_path / "s14", feed, publication.publish(tmp_path / "s14", feed)
    )
    files.execute(tmp_path / "delivery", 8)
    assert assert_memory_and_keyed(traced, temp_store="file") >= 20
