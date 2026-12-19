"""Exact source anti-set, including nullable SQL edges beyond valid Catalog data."""

from __future__ import annotations
from typing import Any
import sqlite3

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s11_semantic_contract
from test_stage12a_catalog_lineage import population as population
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_catalog as catalog

ORIGINAL = "select count(*) from source_lineage s where not exists(select 1 from context c where c.source=s.source)"


@pytest.mark.parametrize(
    "sources,contexts",
    [
        ([], []),
        ([None], [None]),
        ([None, b"a"], [None]),
        ([b"a", b"b", b"c"], [b"a", b"a", None]),
        ([None, b"a", b"a", b"b"], [b"a", None, b"x"]),
        (["00123", b"00123", 123, 123.0, None], [b"00123", 123, None]),
        (["München", "MÜNCHEN", b"M\xc3\xbcnchen"], ["München", None]),
    ],
)
def test_exact_nullable_duplicate_empty_and_absent_equivalence(
    sources: Any,
    contexts: list[Any] | list[None],
) -> None:
    db = sqlite3.connect(":memory:")
    try:
        db.executescript(
            "create table source_lineage(source blob);create table context(source blob)"
        )
        db.executemany("insert into source_lineage values(?)", [(v,) for v in sources])
        db.executemany("insert into context values(?)", [(v,) for v in contexts])
        assert (
            db.execute(catalog.SOURCE_WITHOUT_CONTEXT_SQL).fetchone()
            == db.execute(ORIGINAL).fetchone()
        )
    finally:
        db.close()


def test_real_catalog_and_readonly_reopen_remain_byte_identical(population: Any) -> None:
    original, _, _ = population
    before = original.file_sha256
    expected = original.db.execute(ORIGINAL).fetchone()[0]
    counts = original.validate_relations()
    assert counts["sources_without_context"] == expected == 1
    reopened = catalog.Catalog(
        original.path, original.binding, expected_file_sha256=before, read_only=True
    )
    try:
        assert reopened.validate_relations() == counts
        assert s11_semantic_contract.sha256_file(original.path) == before
        plan = reopened.db.execute(
            "explain query plan " + catalog.SOURCE_WITHOUT_CONTEXT_SQL
        ).fetchall()
        assert any("LIST SUBQUERY" in r[3] for r in plan)
        assert not any("CORRELATED" in r[3] for r in plan)
    finally:
        reopened.close()
