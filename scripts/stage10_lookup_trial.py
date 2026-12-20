"""Evaluate bounded Stage 10 reference reads in an isolated invented workspace.

No production entry point. The reference implementation is also the oracle.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterator, Sequence
from contextlib import redirect_stdout
from io import StringIO
from itertools import islice
import json
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time
from typing import Any
from unittest.mock import patch

if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    sys.path[:0] = [str(root / name) for name in ("src", "scripts", "tests")]

from safe_geocoding_pipeline.preprocessing.stages import (
    s10_query_contexts as cx,
    s10_query_contract as contract,
    s10_query_families as families,
)
from test_stage09_reference_evaluator import invented_reference
from test_stage10_context_pipeline import invented_inputs
from test_stage10_query_families import SyntheticTransform

Key = tuple[bytes, bytes]
Row = dict[str, Any]
QUERY = (
    "SELECT * FROM stage10_source_reference WHERE stable_source_row_id_v1=? "
    "AND stage06_exact_candidate_id=? ORDER BY evidence_id"
)
WIDTH = 16


def fetch(db: Any, keys: Sequence[Key]) -> dict[Key, list[Row]]:
    """One bounded lookup per page. Preserve empty groups and evidence order."""
    if not 1 <= len(keys) <= WIDTH:
        raise ValueError("Invalid fixture page")
    groups: dict[Key, list[Row]] = {key: [] for key in keys}
    pairs = ",".join(["(?,?)"] * len(groups))
    query = f"""WITH wanted(stable_source_row_id_v1,stage06_exact_candidate_id) AS (VALUES {pairs})
    SELECT r.* FROM stage10_source_reference r JOIN wanted
    USING(stable_source_row_id_v1, stage06_exact_candidate_id)
    ORDER BY r.stable_source_row_id_v1,r.stage06_exact_candidate_id,r.evidence_id"""
    params = [x for key in groups for x in key]
    # The experiment accepts fixed tiny fixtures only. Reject any growth.
    size = 0
    cursor = db.cursor()
    try:
        reader = cursor.execute(query, params).to_arrow_reader(batch_size=32)
        for part in reader:
            size += part.nbytes
            if size > 8 * 1024 * 1024:
                raise ValueError("Unexpected reference bytes")
            for row in part.to_pylist():
                key = (
                    row["stable_source_row_id_v1"],
                    row["stage06_exact_candidate_id"],
                )
                if key not in groups or len(groups[key]) >= 128:
                    raise ValueError("Unexpected reference expansion")
                groups[key].append(row)
    finally:
        cursor.close()
    return groups


def batched(
    work: cx.ContextWorkspace, counters: dict[str, int]
) -> Iterator[families.QueryContext]:
    """Substitute only the exact lookup during one synchronous fixture call."""
    original = cx.sql_rows
    source = work.context_rows()
    while page := list(islice(source, WIDTH)):
        keys = [
            (
                r["source"]["stable_source_row_id_v1"],
                r["candidate"]["stage06_exact_candidate_id"],
            )
            for r in page
        ]
        groups = fetch(work.db, keys)
        counters["queries"] += 1

        def lookup(
            db: Any, sql: str, parameters: Sequence[Any] = (), *, batch_rows: int = 1
        ) -> Iterator[Row]:
            if db is work.db and sql == QUERY:
                if len(parameters) != 2:
                    raise ValueError("Unexpected source selector")
                counters["contexts"] += 1
                yield from groups[(parameters[0], parameters[1])]
            else:
                yield from original(db, sql, parameters, batch_rows=batch_rows)

        for row in page:
            with (
                patch.object(cx, "sql_rows", lookup),
                work.progress.measure("context_construction"),
            ):
                context = work._context(row, False)
            yield context


def compare(rows: int, same_country: bool) -> dict[str, Any]:
    if (
        rows not in (6, 24, 96)
        or type(rows) is not int
        or type(same_country) is not bool
    ):
        raise ValueError("Unsupported fixture")
    with (
        tempfile.TemporaryDirectory() as folder,
        invented_reference() as view,
        redirect_stdout(StringIO()),
    ):
        base = Path(folder).resolve(strict=True)
        accepted = invented_inputs(
            view,
            base,
            dict(
                complete_source_identity=True,
                offline_rows=rows,
                same_country=same_country,
            ),
        )
        transform = SyntheticTransform()
        work = cx.ContextWorkspace(
            accepted,
            base / "work",
            contract.science_fingerprint(transform.asset_binding),
        )
        try:
            work.prepare()
            times: dict[str, list[float]] = {"single": [], "page": []}
            expected = None
            stats: dict[str, int] = {}
            # Warm both paths and balance order within a single immutable fixture.
            for order in (
                "single page",
                "single page",
                "page single",
                "page single",
                "single page",
            ):
                for name in order.split():
                    stats = {"queries": 0, "contexts": 0}
                    start = time.perf_counter_ns()
                    stream = (
                        batched(work, stats)
                        if name == "page"
                        else work.contexts(diagnostics=False)
                    )
                    actual = [
                        (
                            ctx.identifier,
                            ctx.certificates,
                            families.generate(ctx, transform),
                        )
                        for ctx in stream
                    ]
                    elapsed = (time.perf_counter_ns() - start) / 1e6
                    if expected is None:
                        expected = actual
                    if (
                        not actual
                        or actual != expected
                        or len(actual) != 2 * (rows - rows // 3)
                    ):
                        raise ValueError("Context or output mismatch")
                    if name == "page" and stats["contexts"] != len(actual):
                        raise ValueError("Source query changed")
                    times[name].append(elapsed)
            if expected is None:
                raise ValueError("Missing oracle")
            return dict(
                scope="SYNTHETIC_ONLY",
                rows=rows,
                same_country=same_country,
                contexts=len(expected),
                page_width=WIDTH,
                group_queries=stats["queries"],
                family_decisions=sum(len(result[1]) for _, _, result in expected),
                hypotheses=sum(len(result[0]) for _, _, result in expected),
                exact_match=True,
                timings_ms={
                    name: [round(t, 3) for t in values[1:]]
                    for name, values in times.items()
                },
                median_ms={
                    name: round(statistics.median(values[1:]), 3)
                    for name, values in times.items()
                },
            )
        finally:
            work.close()


def publication_trial(grouped: bool, size: str = "large") -> Row:
    """Compare full fixture wall time. Always reopen with the original reader."""
    import offline_speed_profile as profile

    if type(grouped) is not bool or size not in ("small", "large"):
        raise ValueError("Invalid publication trial")
    original = cx.ContextWorkspace.contexts
    stats = {"queries": 0, "contexts": 0}
    visits = 0

    def contexts(
        work: cx.ContextWorkspace, *args: Any, **kwargs: Any
    ) -> Iterator[families.QueryContext]:
        nonlocal visits
        if not args and kwargs == {"diagnostics": False}:
            visits += 1
            if grouped and visits <= 3:
                yield from batched(work, stats)
                return
        yield from original(work, *args, **kwargs)

    with patch.object(cx.ContextWorkspace, "contexts", contexts):
        result = profile.trial("queries", size, "large")
    count = 32 if size == "large" else 8
    if visits != 4 or stats["contexts"] != (3 * count if grouped else 0):
        raise ValueError("Unexpected replay coverage")
    return dict(
        grouped=grouped,
        replays=visits,
        verified_unmodified_reopen=True,
        **stats,
        fingerprint=result["fingerprint"],
        elapsed_ms=result["elapsed_ms"],
        replay_ms=round(
            result["inclusive_probes"]["10_scientific_replay"]["wall_ns"] / 1e6, 3
        ),
    )


def paired_publications() -> Row:
    runs = []
    publication_trial(False, "small")
    for pair in ((False, True), (True, False), (False, True)):
        for mode in pair:
            runs.append(publication_trial(mode))
    if len({r["fingerprint"] for r in runs}) != 1:
        raise ValueError("Publication mismatch")
    return dict(scope="SYNTHETIC_ONLY", rows=24, exact_match=True, trials=runs)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--publication",
        action="store_true",
        help="Compare three pairs including replay and final unmodified validation",
    )
    args = parser.parse_args()
    os.umask(0o077)
    print(
        json.dumps(
            paired_publications()
            if args.publication
            else [compare(n, same) for n in (6, 24, 96) for same in (True, False)]
        )
    )
