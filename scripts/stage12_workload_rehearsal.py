"""Offline Stage 12 workload accounting. No files, service or real split.

See docs/runbooks/STAGE12_WORKLOAD_REHEARSAL.md for the aggregate sources.
The invented fixture carries only opaque semantic IDs and eligible family links.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.preprocessing.stages.s01_identity import (
    stable_source_row_id_v1,
)
from safe_geocoding_pipeline.scoring_v01.evaluation import SourceKey
from safe_geocoding_pipeline.scoring_v01.primary import primary
from safe_geocoding_pipeline.scoring_v01.reserve import reserve, verify_reserve

FAMILIES = ("Q1", "Q2", "Q3", "Q4", "Q5", "Q6")
Link = tuple[str, str, bytes]  # representation, family, frozen semantic ID
Frame = Mapping[SourceKey, Sequence[Link]]


def sharing_bounds(
    hypotheses: int, distinct: int, both_same_source: int, multi_source: int
) -> dict[str, int]:
    """Conservative bounds using only released counts, for one fixed policy."""
    # Each same-source pair consumes at least one link beyond its source/request pair.
    # Each multi-source request needs at least two source/request pairs.
    if any(
        type(n) is not int
        for n in (hypotheses, distinct, both_same_source, multi_source)
    ):
        raise ValueError("counts must be integers")
    lower = distinct + multi_source
    upper = hypotheses - both_same_source
    if not (
        0 <= multi_source <= distinct
        and 0 <= both_same_source <= distinct
        and 0 < distinct
        and lower <= upper
    ):
        raise ValueError("inconsistent sharing counts")
    if multi_source == 0:
        upper = distinct
    return {
        "source_request_pairs_min": lower,
        "source_request_pairs_max": upper,
        "extra_per_file_requests_min": 0,
        "extra_per_file_requests_max": upper - distinct,
    }


def development() -> dict[str, int]:
    """Fixed aggregate arithmetic from accepted Stage 10 and 11 evidence."""
    rows, eligible, hypotheses, distinct = 35_000, 34_155, 142_677, 105_805
    q1, q2, q3, q4, q5, q6 = 33_977, 34_102, 68_079, 33_556, 50, 2_348
    constructions = q1 + q2 + q3 + q4 + q5 + q6
    both = q1 + q2 - eligible
    return {
        "sources": rows,
        "eligible_sources": eligible,
        "no_query_sources": rows - eligible,
        "q1_only": q1 - both,
        "q2_only": q2 - both,
        "both_full_roles": both,
        "eligible_family_links": constructions,
        "within_context_reduction": constructions - hypotheses,
        "hypotheses": hypotheses,
        "semantic_reduction": hypotheses - distinct,
        "distinct_requests": distinct,
        "multi_source_requests": 33,
        **sharing_bounds(hypotheses, distinct, 36_806, 33),
    }


def _token(name: str) -> bytes:
    return hashlib.sha256(("invented:" + name).encode("ascii")).digest()


def fixture() -> tuple[dict[SourceKey, list[Link]], dict[str, bytes]]:
    """One same-file repeat, a file copy, alternate roles and a no-query row."""
    files = {f: _token("file:" + f) for f in "abcdef"}
    files["copy"] = files["e"]
    standard, native = "STANDARD", "NATIVE"
    a = [(standard, "Q1", "r"), (standard, "Q3", "r")]
    e = [(standard, "Q1", "z"), (standard, "Q3", "z")]
    data = {
        ("a", 1): a + [(native, "Q2", "r"), (native, "Q3", "r"), (standard, "Q4", "s")],
        ("a", 2): a + [(standard, "Q4", "s")],
        ("b", 1): [(native, "Q2", "r"), (native, "Q3", "t"), (native, "Q6", "v")],
        ("c", 1): [(standard, "Q1", "t"), (standard, "Q3", "t"), (standard, "Q5", "w")],
        ("d", 1): [(native, "Q2", "y"), (native, "Q3", "y")],
        ("e", 1): e,
        ("copy", 1): e,
        ("f", 1): [],
    }
    return {
        (file, record, stable_source_row_id_v1(files[file], record)): [
            (role, family, _token(query)) for role, family, query in links
        ]
        for (file, record), links in data.items()
    }, files


def _requests(frame: Frame, omit: str | None = None) -> dict[SourceKey, set[bytes]]:
    # Omit only the selected family link, never its other owners or the source row.
    return {
        row: {q for _, family, q in links if family != omit}
        for row, links in frame.items()
    }


def invented_value() -> dict[str, Any]:
    """Exercise paired label accounting only. Never infer real family value."""
    frame, _ = fixture()
    # Which invented requests contain a correct feature for each occurrence?
    # None denotes missing judgment. A known empty set is distinct.
    answers: dict[tuple[str, int], str | None] = {
        ("a", 1): "s",
        ("a", 2): "r",
        ("b", 1): None,
        ("c", 1): "tw",
        ("d", 1): "",
        ("e", 1): "z",
        ("copy", 1): "z",
        ("f", 1): None,
    }
    full = _requests(frame)
    truth = {
        key: {_token(t) for t in labels}
        for key in frame
        if (labels := answers[key[:2]]) is not None
    }
    if any(not q <= full[row] for row, q in truth.items()):
        raise ValueError("Answer absent from the invented pool")
    hits = {row for row, q in truth.items() if q}
    comparisons = {}
    for family in FAMILIES:
        kept = _requests(frame, family)
        lost = sum(not (truth[row] & kept[row]) for row in hits)
        unknown = sum(bool(full[row] - kept[row]) for row in frame if row not in truth)
        comparisons[family] = {
            "global_requests_saved": len(
                set().union(*full.values()) - set().union(*kept.values())
            ),
            "known_correct_rows_lost": lost,
            "changed_rows_without_judgment": unknown,
            "possible_loss_upper_count": lost + unknown,
        }
    return {
        "scope": "INVENTED_LABELS_ONLY",
        "sources": len(frame),
        "judged": len(truth),
        "with_correct_candidate": len(hits),
        "missing_judgment": len(frame) - len(truth),
        "comparisons": comparisons,
        "pruning_authorized": False,
    }


def rehearse() -> dict[str, Any]:
    frame, files = fixture()
    requests = _requests(frame)
    by_source = Counter(q for queries in requests.values() for q in queries)
    file_pairs = {(row[0], q) for row, queries in requests.items() for q in queries}
    by_file = Counter(q for _, q in file_pairs)
    # Bind the original family map, including rows that have no links.
    population = b2.digest(
        [
            [
                f,
                n,
                key.hex(),
                sorted((role, family, q.hex()) for role, family, q in links),
            ]
            for (f, n, key), links in sorted(frame.items())
        ]
    )
    baseline = {
        row: primary(
            [
                dict(representation=role, family=family, query_semantic_id=q)
                for role, family, q in links
            ]
        )
        for row, links in frame.items()
    }
    seed, validation_groups = 23, 1
    protocol = b2.digest(
        dict(
            version="invented_workload_v1",
            families=FAMILIES,
            primary=["Q1", "Q2"],
            seed=seed,
            validation_groups=validation_groups,
        )
    )

    def split(rows: Frame) -> dict[str, Any]:
        return reserve(
            {r: sorted(q) for r, q in _requests(rows).items()},
            file_digests=files,
            links={
                r: ["address:v1:invented"] if r[0] in ("c", "d") else [] for r in rows
            },
            exposure={r: "UNKNOWN" if r[0] == "d" else "UNEXPOSED" for r in rows},
            scope=b2.SYNTHETIC,
            population_sha256=population,
            protocol_sha256=protocol,
            expected_rows=len(frame),
            seed=seed,
            validation_groups=validation_groups,
        )

    saved = split(frame)
    replay = split({r: list(reversed(frame[r])) for r in reversed(frame)})
    verify_reserve(saved, replay, expected_sha256=saved["reserve_sha256"])
    contrasts = {}
    for family in FAMILIES:
        kept = _requests(frame, family)
        contrasts[family] = {
            "source_request_pairs_lost": sum(len(requests[r] - kept[r]) for r in frame),
            "global_requests_saved": len(set(by_source) - set().union(*kept.values())),
            "sources_losing_all_queries": sum(
                bool(requests[r]) and not kept[r] for r in frame
            ),
            "sources_losing_primary": sum(
                q is not None and q not in kept[r] for r, q in baseline.items()
            ),
        }
    return {
        "scope": b2.SYNTHETIC,
        "sources": len(frame),
        "no_query_sources": sum(not q for q in requests.values()),
        "family_links": sum(map(len, frame.values())),
        "source_request_pairs": by_source.total(),
        "file_request_pairs": len(file_pairs),
        "distinct_requests": len(by_source),
        "multi_source_requests": sum(k > 1 for k in by_source.values()),
        "multi_file_requests": sum(k > 1 for k in by_file.values()),
        "extra_per_file_requests": len(file_pairs) - len(by_source),
        "connected_groups": len(saved["assignment"]),
        "excluded_rows": sum(
            r["group"] in saved["excluded_from_validation"] for r in saved["ledger"]
        ),
        "validation_rows": saved["validation_rows"],
        "reserve_sha256": saved["reserve_sha256"],
        "omit_one_family": contrasts,
        "invented_label_comparison": invented_value(),
    }


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    print(
        json.dumps(
            {"development_aggregates": development(), "invented": rehearse()},
            sort_keys=True,
            indent=2,
        )
    )
