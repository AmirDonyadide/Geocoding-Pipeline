"""Hand-transcribed S14.2 oracle. Each line describes one source occurrence.

Columns: case, winning gid, class (! review, + simulated point), scopes,
score points in Stage 13 order, mandatory reason codes. Cases with two rows
use input filename order. No expected values are computed by the matcher.
"""

from __future__ import annotations
from pathlib import Path
from typing import Any
from collections import Counter
import pytest

from safe_geocoding_pipeline.matching_v01.fixtures import example
from safe_geocoding_pipeline.matching_v01.stream import admitted, fixture_feed
from safe_geocoding_pipeline.matching_v01.model import identity

ORACLE = """
01 a X+ SPL 16 EXACT_MATCH POINT_VERIFIED
02 a X SPL 16 METHOD_UNKNOWN UNCERTAINTY_UNKNOWN
03 a S SL 8 MISSING_FIELD
04 a S! SPL 11 HOUSE_CONFLICT FALLBACK
05 a P P 5 POSTCODE_MATCH
06 a L L 4 LOCALITY_MATCH
07 - U! - 0 COUNTRY_CONFLICT
08 - U! - 13/13 DISTINCT_ALTERNATIVES EVIDENCE_TIE
09 a X SPL 16/16 QUERY_AGREEMENT SAME_ENTITY EVIDENCE_TIE
10 a A SPL 16/16 SHARED_REQUEST DEPENDENT_EVIDENCE EVIDENCE_TIE
11 a X SPL 16 EXACT_MATCH
12 b A SPL 16/5 CIVIC_MATCH
13 - U - 0 COUNTRY_UNKNOWN
14 - U - - NO_ELIGIBLE_QUERY
15 - U - - ZERO_RESULTS
16 - U - 16 PROCESSING_FAILURE PENDING
17 a A SPL 16 INTERPOLATION
18 a S SL 8 CENTROID
19 a P PL 7 BOX_ONLY FALLBACK
20 b X SPL 16/13 IDENTITY_CONFLICT BYPASS
21 a A SPL 16 CIVIC_MATCH
21 a S! SPL 11 HOUSE_CONFLICT FALLBACK
22 a X+ SPL 16 EXACT_MATCH POINT_VERIFIED
23 a R R 3 ADMIN_MATCH
24 a P P 5 NOT_COMPARABLE FALLBACK
25 a P PL 7 PARSER_ONLY FALLBACK
26 a S! SL 13 POSTAL_CONFLICT FALLBACK
27 a A! SPL 16/13 TARGET_AMBIGUOUS
28 a P! PL 16/16 QUERY_DIVERGENCE DISTINCT_ALTERNATIVES EVIDENCE_TIE FALLBACK
29 a X! SPL 16/16 SPATIAL_CONFLICT
30 a X! SPL 16 BOUNDARY_UNCERTAIN
31 a S! SPL 16/11 IDENTITY_CONFLICT FALLBACK
32 a X! SPL 16 TARGET_AMBIGUOUS
33 - U - 16 INELIGIBLE_LAYER
34 a S SPL 11 DISAGREEMENT FALLBACK
35 - U! - 2 SOURCE_CONFLICT
36 a P! P 16 PARENT_CONFLICT FALLBACK
37 b A SPL 16/7 CIVIC_MATCH
38 b X+ SPL 16/13 BYPASS SAME_ENTITY POINT_VERIFIED
39 a X! SPL 16 SPATIAL_CONFLICT
39 other X! SPL 16 SPATIAL_CONFLICT
40 a P P 5 POSTCODE_MATCH
41 a S! SPL 16/16 DISTINCT_ALTERNATIVES EVIDENCE_TIE FALLBACK
42 a S! SL 16/13 DISTINCT_ALTERNATIVES FALLBACK
43 a P! PL 16/7 DISTINCT_ALTERNATIVES FALLBACK
44 a X! SPL 16 SPATIAL_CONFLICT
45 a X+ SPL 16 EXACT_MATCH POINT_VERIFIED
46 a P P 5 POSTCODE_MATCH
46 - U - 2 INSUFFICIENT_SUPPORT
47 a S SPL 16 METHOD_UNKNOWN FALLBACK
48 a X SPL 16 EXACT_MATCH
48 - U - - PENDING
49 a X! SPL 16 SPATIAL_CONFLICT
49 other X! SPL 16 SPATIAL_CONFLICT
""".strip().splitlines()
CLASSES = dict(
    X="EXACT_ADDRESS",
    A="STREET_ADDRESS",
    S="STREET",
    P="POSTCODE",
    L="LOCALITY",
    R="ADMIN",
    U="UNRESOLVED",
)
TARGETS = dict(A="ADDRESS", S="STREET", P="POSTCODE", L="LOCALITY", R="ADMIN")
CLASS_CODES = dict(
    X="EXACT_MATCH",
    A="CIVIC_MATCH",
    S="STREET_MATCH",
    P="POSTCODE_MATCH",
    L="LOCALITY_MATCH",
    R="ADMIN_MATCH",
)


def run(scratch: Any, number: Any, variant: str="", **kwargs: Any) -> tuple[Any, list[Any]]:
    rows = example(number, variant, **kwargs)
    feed = fixture_feed(
        lambda: rows, "DIAGNOSTIC" if number in (13, 16, 48) else "SYNTHETIC"
    )
    with admitted(feed, scratch) as inv:
        results = [r for _, r in inv.results()]
        views = Counter(k for k, _ in inv.views())
    assert views["request_lineage"] == sum(len(p.row.links) for p in rows)
    n = sum(len(p.row.score.candidates) for p in rows)
    assert views["candidate_link"] == (4 if number == 10 else n)
    assert views["evidence"] == 6 * n
    assert views["geometry"] == views["reuse"] == n
    return rows, results


def verify_case(scratch: Any, number: Any) -> list[Any]:
    rows, results = run(scratch, number)
    expected = [s for s in ORACLE if int(s[:2]) == number]
    assert len(rows) == len(results) == len(expected) > 0
    report = []
    for p, r, line in zip(rows, results, expected, strict=True):
        _, gid, tier, uses, points, *codes = line.split()
        d = r.decision
        assert identity(d) == p.r and d["id"] == "0007"
        assert d["source_file_sha256"] == p.row.source["source_file_sha256"]
        status = (
            {14: "NO_QUERY", 15: "EMPTY", 16: "FAILED", 48: "INCOMPLETE"}.get(
                number, "ABSTAINED"
            )
            if gid == "-"
            else "ACCEPTED"
        )
        assert d["decision_status"] == status
        assert d["manual_review"] == ("!" in tier)
        assert d["granularity"] == CLASSES[tier[0]]
        assert d["point_usable"] == ("+" in tier)
        if "+" in tier:
            assert (d["longitude"], d["latitude"]) == (10.125, 50.25)
            assert (
                d["uncertainty"]["kind"] == "HARD_BOUND"
                and d["uncertainty"]["metres"] == 4.0
            )
        else:
            assert d["longitude"] is d["latitude"] is d["uncertainty"] is None
        assert [x["target"] for x in r.scope] == [
            TARGETS[k] for k in ("A" if tier[0] in "AX" else "") + uses.strip("-")
        ]
        candidates = p.row.score.candidates
        assert len(r.assessment) == d["candidate_count"] == len(candidates)
        assert [c.score for c in candidates] == [
            (int(number == 7), int(t), int(number == 11), int(number == 9))
            for t in points.split("/")
            if t != "-"
        ]
        if number in (21, 46):
            assert rows[0].r != rows[1].r
            assert rows[0].raw == rows[1].raw
            if number == 46:
                assert rows[0].r[1:] == rows[1].r[1:]
        if number == 12:
            assert (candidates[0].values["street"], candidates[0].values["house"]) == (
                "光通り",
                "七甲",
            )
        if number == 13:
            assert candidates[0].evidence["country"]["state"] == "MISSING_SOURCE"
        if number == 40:
            assert d["request_counts"]["empty"] == 1
        reasons = set(d["reasons"])
        for i, (a, c) in enumerate(zip(r.assessment, candidates, strict=True), 1):
            assert identity(a) == p.r and a["score_position"] == i
            assert (a["request_execution_id"], a["pelias_rank"]) == c.key
            assert a["query_semantic_id"] == c.semantic_id
            assert a["raw_feature_sha256"] == c.feature["raw_feature_sha256"]
            assert a["evidence_tie_group"] == len({v.score for v in candidates[:i]})
            assert set(c.evidence) == {
                "country",
                "postcode",
                "locality",
                "admin",
                "street",
                "house",
            }
            for t in a["tests"]:
                assert t["evidence"]
                reasons.update(t["reasons"])
                if number == 16:
                    assert t["disposition"] == "NOT_EVALUATED"
        assert set(codes) <= reasons
        if gid == "-":
            assert d["abstention_reason"] in d["reasons"]
            assert all(
                d[k] is None
                for k in (
                    "selected_entity",
                    "selected_representation",
                    "selected_request_execution_id",
                    "selected_query_semantic_id",
                    "pelias_rank",
                    "score_position",
                    "evidence_tie_group",
                )
            )
        else:
            pos = 2 if number in (20, 38) else 1
            winner = candidates[pos - 1]
            assert d["score_position"] == pos and d["evidence_tie_group"] == pos
            assert (d["selected_request_execution_id"], d["pelias_rank"]) == winner.key
            assert d["pelias_rank"] == (2 if number in (20, 37, 38) else 1)
            assert (
                winner.feature["gid"] == gid
                and winner.semantic_id == d["selected_query_semantic_id"]
            )
            assert d["selected_representation"] == {10: "BOTH", 12: "NATIVE"}.get(
                number, "STANDARD"
            )
            assert d["selected_entity"] == r.scope[0]["entity"]
            assert CLASS_CODES[tier[0]] in d["reasons"]
            assert ("BYPASS" in d["reasons"]) == (pos == 2)
            if pos == 2:
                earlier = r.assessment[0]["tests"][0]
                assert earlier["disposition"] == (
                    "EXCLUDED" if number == 20 else "SUPPORT"
                )
            for scope in r.scope:
                if scope["target"] == "POSTCODE":
                    assert scope["entity"]["code"] == "01234"
                assert scope["evidence"]
                assert (
                    sum(
                        1
                        for a in r.assessment
                        for t in a["tests"]
                        if t["target"] == scope["target"]
                        and t["disposition"] == "WITNESS"
                        and t["entity"] == scope["entity"]
                    )
                    == 1
                )
        report.append(
            (
                line,
                p.r[0],
                d["decision_status"],
                d["granularity"],
                str(d["manual_review"]),
                str(d["point_usable"]),
                str(d["score_position"]),
                ",".join(s["target"] for s in r.scope),
                ",".join(sorted(reasons)),
            )
        )
    return report


@pytest.mark.parametrize("number", range(1, 50), ids=lambda n: f"{n:02}")
def test_acceptance(tmp_path: Path, number: Any) -> None:
    verify_case(tmp_path, number)


@pytest.mark.parametrize(
    "number,variant,tier,reason",
    [
        (2, "no_E", "A", "CIVIC_MATCH"),
        (11, "no_E", "A", "CIVIC_MATCH"),
        (14, "none", "U", "NO_ELIGIBLE_QUERY"),
        (16, "uncertain", "U", "UNKNOWN_DELIVERY"),
        (17, "parser", "S", "PARSER_ONLY"),
        (18, "locality", "L", "CENTROID"),
        (23, "localadmin", "U", "INELIGIBLE_LAYER"),
        (26, "change", "A", "CIVIC_MATCH"),
        (27, "essential", "S", "UNIT_UNRESOLVED"),
        (32, "specified", "X+", "POINT_VERIFIED"),
        (40, "same", "U", "CLAIM_REUSED"),
        (43, "single", "X+", "POINT_VERIFIED"),
        (44, "disjoint", "U", "IDENTITY_CONFLICT"),
        (47, "fallback", "S", "FALLBACK_METHOD"),
        (49, "pole", "X", "SPATIAL_CONFLICT"),
    ],
)
def test_variants(tmp_path: Path, number: int, variant: str, tier: str, reason: str) -> None:
    rows, results = run(tmp_path, number, variant)
    for p, r in zip(rows, results, strict=True):
        d = r.decision
        assert d["granularity"] == CLASSES[tier[0]]
        assert d["point_usable"] == ("+" in tier)
        assert reason in d["reasons"]
        if number == 11:
            assert p.row.score.candidates[0].score == (0, 16, 1, 0)
        if number == 16:
            assert d["decision_status"] == "INCOMPLETE"
        if number == 40:
            assert "INSUFFICIENT_SUPPORT" in d["reasons"]
            assert p.row.score.candidates[0].score == (0, 2, 0, 0)
        if number == 44:
            assert d["manual_review"]


def substantive(d: Any) -> dict[Any, Any]:
    result = {
        k: v
        for k, v in d.items()
        if k
        not in ("id", "source_file_sha256", "stable_source_row_id_v1", "uncertainty")
    }
    if d["uncertainty"]:
        result["uncertainty"] = {
            k: v for k, v in d["uncertainty"].items() if k != "basis"
        }
    return result


@pytest.mark.parametrize("number", [1, 22, 45])
@pytest.mark.parametrize(
    "change", ["remove", "role", "contradiction", "identity", "no_E", "no_G"]
)
def test_paired(tmp_path: Path, number: int, change: str) -> None:
    metadata = {
        "name": "Firm",
        "classification": "REGISTERED",
        "registry": True,
        "occupancy": False,
        "employment": 1,
        "lease": "yes",
        "activity": "unknown",
        "operating_date": "yesterday",
    }
    (base,), (original,) = run(tmp_path, number, metadata=metadata)
    assert original.decision["point_usable"]
    changes: dict[str, list[dict[str, Any]]] = {
        "remove": [dict(metadata={})],
        "role": [
            dict(metadata={**metadata, "classification": role})
            for role in (
                "UNKNOWN",
                "HEADQUARTERS",
                "BRANCH",
                "FACILITY",
                "MAILING",
                "VIRTUAL",
                ["MAILING", "VIRTUAL"],
            )
        ],
        "contradiction": [
            dict(
                metadata={
                    **metadata,
                    "activity": ["present", "closed", "never existed"],
                }
            )
        ],
        "identity": [
            dict(metadata={**metadata, "name": "別名"}),
            dict(metadata=metadata, provider="00008"),
        ],
        "no_E": [dict(metadata=metadata)],
        "no_G": [dict(metadata=metadata)],
    }
    for params in changes[change]:
        (p,), (result,) = run(tmp_path, number, change, **params)
        d = result.decision
        assert p.raw == base.raw and p.row.score.candidates == base.row.score.candidates
        assert p.row.source["metadata"] == params["metadata"]
        assert d["id"] == params.get("provider", "0007") and identity(d) == p.r
        assert p.attachment != base.attachment
        if change.startswith("no_"):
            assert p.r == base.r
            assert d["granularity"] == (
                "STREET_ADDRESS" if change == "no_E" else "EXACT_ADDRESS"
            )
            assert (
                not d["point_usable"]
                and d["longitude"] is d["latitude"] is d["uncertainty"] is None
            )
        else:
            assert p.r[:2] == base.r[:2] and p.r[2] != base.r[2]
            assert p.row.links != base.row.links
            assert substantive(d) == substantive(original.decision)
