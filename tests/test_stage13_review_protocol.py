"""Hand-computed checks of the proposed primary and untouched-group rehearsal."""

from __future__ import annotations

import json
from typing import Any

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.delivery_v01.model import Status
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.preprocessing.stages.s01_identity import (
    stable_source_row_id_v1,
)
from safe_geocoding_pipeline.scoring_v01 import evaluation as ev
from safe_geocoding_pipeline.scoring_v01.primary import primary, verify_plan
from safe_geocoding_pipeline.scoring_v01.reserve import reserve, verify_reserve

Q1, Q2, Q3 = b"z" * 32, b"y" * 32, b"a" * 32
SOURCE = ("invented.csv", 1, b"s" * 32)


def edge(family: str, q: bytes | None) -> dict[str, Any]:
    return dict(
        **ev._source_record(SOURCE),
        family=family,
        representation="NATIVE" if family == "Q2" else "STANDARD",
        query_semantic_id=q,
    )


def test_select_before_results_and_verify_exact_plan() -> None:
    links = [edge("Q3", Q3), edge("Q2", Q2), edge("Q1", Q1)]
    assert primary(links) == primary(links[::-1]) == Q1
    assert primary(links, native_first=True) == Q2
    assert primary([edge("Q1", None), *links[:2]]) == Q2
    assert primary([edge("Q2", Q1), *links[2:]]) == Q1
    assert primary(links[:1]) is primary([]) is None
    verify_plan([], links[:1])
    plan = [{**ev._source_record(SOURCE), "query_semantic_id": Q1.hex()}]
    verify_plan(plan, iter(links))
    for bad in ([], plan * 2, [{**plan[0], "query_semantic_id": Q3.hex()}]):
        with pytest.raises(DeliveryError, match="PRIMARY"):
            verify_plan(bad, links)
    with pytest.raises(DeliveryError, match="PRIMARY_UNBOUND"):
        verify_plan(plan, [])
    with pytest.raises(DeliveryError, match="PRIMARY_FAMILY"):
        primary([*links, edge("Q1", Q3)])


@pytest.mark.parametrize(
    "outcome", [Status.NO_RETURNED_RESULT, Status.NOT_YET_PROCESSED]
)
def test_alternate_hit_does_not_replace_empty_or_pending_primary(outcome: str) -> None:
    links = [edge("Q1", Q1), edge("Q3", Q3)]
    choice = primary(links)
    assert choice == Q1
    hit = ev.Hit((Q3, 1), 1, b"h" * 32, 1, 0)
    ranking = ev.SourceRanking(
        SOURCE,
        Status.CANDIDATES_RETURNED,
        {
            Q1: ev.Request(
                Q1, Q1 if outcome == Status.NO_RETURNED_RESULT else None, outcome, None
            ),
            Q3: ev.Request(Q3, Q3, Status.CANDIDATES_RETURNED, b"r" * 32),
        },
        [hit],
    )
    label = {
        **ev._source_record(SOURCE),
        "request_execution_id": Q3.hex(),
        "pelias_rank": 1,
        "raw_feature_sha256": hit.feature_sha.hex(),
        "relevance": ev.RELEVANT,
    }

    def baseline(q: bytes) -> dict[str, Any]:
        result = ev._compare_rankings(
            {SOURCE: ranking},
            {"labels": [label]},
            {
                "primary_queries": [
                    {**ev._source_record(SOURCE), "query_semantic_id": q.hex()}
                ]
            },
            [1],
            {},
        )["source_row_level"]
        assert isinstance(result, dict)
        return result

    correct = baseline(choice)
    assert correct["pelias_retrieval"]["known_relevant"] == 0
    assert correct["stage13_retrieval"]["known_relevant"] == 1
    assert correct["paired_first_relevant_reciprocal_rank"]["paired_denominator"] == 0
    assert baseline(Q3)["pelias_retrieval"]["known_relevant"] == 1


def frame() -> dict[str, Any]:
    files = {
        name: b2.sha(name.encode()) for name in ("a", "b", "c", "d", "e", "f", "g")
    }
    files["copy"] = files["a"]
    keys = {
        file: (file, 1, stable_source_row_id_v1(sha, 1)) for file, sha in files.items()
    }
    # A and its copy share original bytes. A-B share a request, B-C an
    # address, C-D a position, D-E a control. F and G are separate.
    requests = {r: [Q1] if name in ("a", "b") else [] for name, r in keys.items()}
    links: dict[ev.SourceKey, list[str]] = {r: [] for r in keys.values()}
    for left, right, token in (
        ("b", "c", "address:X"),
        ("c", "d", "position:Y"),
        ("d", "e", "control:Z"),
    ):
        links[keys[left]].append(token)
        links[keys[right]].append(token)
    return dict(
        requests=requests,
        links=links,
        file_digests=files,
        exposure={
            r: "EXPOSED" if name == "copy" else "UNEXPOSED" for name, r in keys.items()
        },
        scope=b2.SYNTHETIC,
        population_sha256="b" * 64,
        protocol_sha256="c" * 64,
        seed=23,
        validation_groups=1,
        expected_rows=len(keys),
    )


@pytest.mark.parametrize(
    "bad", ["entity:abc", ["abc"], [":abc"], ["address:"], [" X:v"]]
)
def test_shared_keys_need_explicit_namespaces(bad: Any) -> None:
    args = frame()
    args["links"][next(iter(args["links"]))] = bad
    with pytest.raises(DeliveryError, match="LINK_NAMESPACE"):
        reserve(**args)


def test_exposure_propagates_through_reuse_across_files_and_reopens() -> None:
    args = frame()
    record = reserve(**args)
    assert record["total_rows"] == 8 and record["validation_rows"] == 1
    affected = [r for r in record["ledger"] if r["source_file"] not in ("f", "g")]
    assert len(affected) == 6
    assert {r["group"] for r in affected} == set(record["excluded_from_validation"])
    assert {r["partition"] for r in affected} == {"TUNING"}
    args["requests"] = dict(reversed(list(args["requests"].items())))
    pin = record["reserve_sha256"]
    verify_reserve(json.loads(json.dumps(record)), reserve(**args), expected_sha256=pin)
    args["exposure"][next(k for k in args["requests"] if k[0] == "f")] = "UNKNOWN"
    with pytest.raises(DeliveryError, match="CHANGED"):
        verify_reserve(record, reserve(**args), expected_sha256=pin)
    args["exposure"][next(k for k in args["requests"] if k[0] == "g")] = "EXPOSED"
    with pytest.raises(DeliveryError, match="INSUFFICIENT"):
        reserve(**args)


@pytest.mark.parametrize(
    "bad", ["scope", "omission", "links", "digest", "count", "seal", "leak"]
)
def test_split_refuses_invalid_or_changed_evidence(bad: str) -> None:
    args = frame()
    original = reserve(**args)
    key = next(iter(args["links"]))
    if bad == "scope":
        args["scope"] = b2.DEVELOPMENT
    elif bad == "omission":
        del args["exposure"][key]
    elif bad == "links":
        args["links"][key] = None
    elif bad == "digest":
        args["file_digests"]["a"] = b"x" * 32
    elif bad == "count":
        args["expected_rows"] += 1
    elif bad == "seal":
        original["ledger"][0]["partition"] = "VALIDATION"
    else:
        for k in args["links"]:
            if k[0] in ("f", "g"):
                args["links"][k] = ["entity:joined"]
    with pytest.raises(DeliveryError):
        verify_reserve(
            original, reserve(**args), expected_sha256=original["reserve_sha256"]
        )
