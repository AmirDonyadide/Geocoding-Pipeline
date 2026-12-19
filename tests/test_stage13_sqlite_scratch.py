"""Package SQLite stores keep temporary data in memory and never sort off a key.

Every statement the stores actually run is recorded. Each connection must set
in-memory temporary storage, and no query plan may need a temporary b-tree,
so nothing spills outside the controlled scratch and memory stays bounded.
"""

from __future__ import annotations

from collections.abc import Iterator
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

    def connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        connection: sqlite3.Connection = REAL_CONNECT(*args, **kwargs)
        key = id(connection)
        connection.set_trace_callback(lambda sql: log.append((key, sql)))
        return connection

    monkeypatch.setattr(sqlite3, "connect", connect)
    yield log


def assert_memory_and_keyed(log: Trace) -> int:
    statements: dict[int, list[str]] = {}
    for key, sql in log:
        statements.setdefault(key, []).append(" ".join(sql.split()).rstrip(";"))
    assert statements
    checked = 0
    for executed in statements.values():
        lowered = [s.lower() for s in executed]
        pragmas = [s.replace(" ", "") for s in lowered if s.startswith("pragma temp_store") and "=" in s]
        assert pragmas and all(p == "pragmatemp_store=memory" for p in pragmas)
        schema = REAL_CONNECT(":memory:")
        for sql, low in zip(executed, lowered, strict=True):
            if low.startswith("create "):
                schema.execute(sql)
            elif re.match(r"(select|insert|delete|update|replace) ", low):
                plan = schema.execute("explain query plan " + sql).fetchall()
                # Each of these grows in-memory temporary storage without bound.
                unbounded = ("TEMP B-TREE", "AUTOMATIC", "MATERIALIZE")
                assert not any(u in row[-1] for row in plan for u in unbounded), (sql, plan)
                checked += 1
        schema.close()
    return checked


def development_row(name: str, query: bytes) -> development.DevelopmentRow:
    stable = stable_source_row_id_v1(b"f" * 32, 1)
    return development.DevelopmentRow(
        dict(source_file=name, source_logical_record_number=1, stable_source_row_id_v1=stable),
        ({"query_semantic_id": query, "request_execution_id": b"e" * 32},),
        {query: dict(request_execution_id=(b"e" * 32).hex(), response_sha256=(b"r" * 32).hex(), candidate_count=0)},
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
        reader=SimpleNamespace(catalog=SimpleNamespace(binding={"source_count": 2, "semantic_count": 1})),
        stage10=SimpleNamespace(population={"decisions": 2}),
    )
    summary = inventory.summary(cast(registered.FinalProjection, projection))
    inventory.db.close()
    assert summary["sources"] == 2 and summary["requests"] == 1
    assert assert_memory_and_keyed(traced) >= 4


def test_stage14_receipt(tmp_path: Path, traced: Trace) -> None:
    rows = list(packets())
    final_input._receipt(lambda: iter(rows), {**counts(rows), **stage13_totals(rows)}, tmp_path)
    assert assert_memory_and_keyed(traced) >= 6


def test_stream_evaluation(tmp_path: Path, traced: Trace) -> None:
    evaluate(tmp_path, *example())
    assert assert_memory_and_keyed(traced) >= 6
