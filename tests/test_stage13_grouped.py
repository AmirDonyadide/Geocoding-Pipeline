"""Small independent oracles for the experimental Stage 13 dependence model."""

from __future__ import annotations
from pathlib import Path
from typing import Any
from collections import Counter
from fractions import Fraction
import json

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.delivery_v01.model import Status
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.scoring_v01 import evaluation as ev
from safe_geocoding_pipeline.scoring_v01 import grouped as g


def key(file: Any, n: int) -> tuple[Any, int, Any]:
    return file, n, b2.sha(f"invented {file} {n}".encode())


def groups(requests: Any, entities: Any) -> Any:
    return g.connect_groups(
        requests, entities, scope=b2.SYNTHETIC, population_sha256="b" * 64
    )


def test_transitive_roles_files_and_entities_and_stable_partition() -> None:
    a, b = key("source-a", 1), key("source-a", 2)
    c, d = key("source-b", 1), key("source-c", 1)
    independent = key("source-d", 1)
    query = b2.sha(b"invented common query")
    requests = {a: [], b: [query], c: [query], d: [], independent: []}
    entities = {a: [], b: [], c: ["known entity"], d: ["known entity"], independent: []}
    linked = groups(requests, entities)
    assert len({linked.membership[s] for s in (a, b, c, d)}) == 1
    assert linked.membership[independent] != linked.membership[a]
    assert linked.record()["largest_group_rows"] == 4
    reordered = groups(
        dict(reversed(list(requests.items()))), dict(reversed(list(entities.items())))
    )
    assert linked == reordered
    split = g.partition(linked, seed=18, validation_groups=1)
    g.verify_partition(
        reordered, json.loads(json.dumps(split)), seed=18, validation_groups=1
    )
    assert Counter(split["assignments"].values()) == {"TUNING": 1, "VALIDATION": 1}
    bad = {**split, "assignments": {**split["assignments"], "extra": "VALIDATION"}}
    with pytest.raises(DeliveryError, match="PARTITION_MISMATCH"):
        g.verify_partition(linked, bad, seed=18, validation_groups=1)
    with pytest.raises(DeliveryError, match="PARTITION_MISMATCH"):
        g.verify_partition(linked, split, seed=19, validation_groups=1)
    seed_one = g.partition(linked, seed=1, validation_groups=1)
    with pytest.raises(DeliveryError, match="PARTITION_MISMATCH"):
        g.verify_partition(
            linked, {**seed_one, "seed": True}, seed=1, validation_groups=1
        )


def test_partial_entity_inventory_cannot_certify_split_or_interval() -> None:
    a, b = key("source-a", 1), key("source-b", 1)
    linked = groups({a: [], b: []}, {a: None, b: []})
    assert linked.record()["group_count"] == 2  # Observed components only.
    with pytest.raises(DeliveryError, match="INSUFFICIENT_PARTITION_INFORMATION"):
        g.partition(linked, seed=18, validation_groups=1)
    report = g.summarize(
        [_unit(a, False, True), _unit(b, False, True)],
        linked,
        g.Resampling(18, 50, Fraction(9, 10), 2, 50),
        depths=[1],
    )["metrics"]["top_1"]
    assert report["status"] == "GROUPING_INCOMPLETE"
    assert report["interval"] is None and report["mean_paired_change"] == "1"
    with pytest.raises(DeliveryError, match="MEMBERSHIP_TOTALITY"):
        groups({a: [], b: []}, {a: []})


def _unit(source: Any, baseline: Any, staged: Any) -> Any:
    return ev.UnitMetrics(
        source,
        None,
        Status.CANDIDATES_RETURNED,
        "RELEVANT_RETRIEVED",
        "RELEVANT_RETRIEVED",
        (ev.RELEVANT,),
        True,
        {"top_1": (baseline, staged)},
    )


def test_hand_calculated_cluster_example(tmp_path: Path) -> None:
    a, b, c, d = [
        key(file, n)
        for file, n in (
            ("source-a", 1),
            ("source-a", 2),
            ("source-b", 1),
            ("source-b", 2),
        )
    ]
    linked = groups(dict.fromkeys((a, b, c, d), []), dict.fromkeys((a, b, c, d), []))
    units = [
        _unit(a, False, True),
        _unit(b, False, True),
        _unit(c, True, False),
        ev.UnitMetrics(
            d,
            None,
            Status.CANDIDATES_RETURNED,
            "RELEVANT_RETRIEVED",
            "RELEVANT_RETRIEVED",
            (ev.UNKNOWN, ev.RELEVANT),
            True,
            {"top_1": (True, None)},
        ),
    ]
    plan = g.Resampling(9, 100, Fraction(9, 10), 2, 100)
    output = g.summarize(units, linked, plan, depths=[1])
    metric = output["metrics"]["top_1"]
    # Possible group bootstrap means: A+A=1, A+B=1/3, B+B=-1.
    assert metric == {
        "paired_denominator": 3,
        "contributing_groups": 2,
        "largest_group_pairs": 2,
        "mean_paired_change": "1/3",
        "interval": ["-1", "1"],
        "usable_replicates": 100,
        "status": "ESTIMATED",
        "leave_one_group_out": {linked.membership[a]: "-1", linked.membership[c]: "1"},
        "outside_cohort": 0,
        "unresolved_pairs": 1,
    }
    assert g.summarize(units[::-1], linked, plan, depths=[1]) == output
    (tmp_path / "synthetic-analytic-multigroup.json").write_text(
        json.dumps(
            {
                "synthetic": True,
                "groups": linked.record(),
                "evaluation": output,
                "replicates": plan.replicates,
                "seed": plan.seed,
                "confidence": str(plan.confidence),
            },
            sort_keys=True,
            indent=2,
        )
        + "\n"
    )


def test_dominant_group_and_sparse_metric_fail_honestly() -> None:
    a, b, c = key("group-a", 1), key("group-a", 2), key("group-b", 1)
    linked = groups(dict.fromkeys((a, b, c), []), dict.fromkeys((a, b, c), []))
    empty = ev.UnitMetrics(
        c, None, Status.NO_ELIGIBLE_QUERY, "NO_QUERY", "NO_QUERY", (), False, {}
    )
    report = g.summarize(
        [_unit(a, False, True), _unit(b, False, True), empty],
        linked,
        g.Resampling(9, 10, Fraction(9, 10), 2, 10),
        depths=[1],
    )
    assert (
        report["groups"] == 2 and report["metrics"]["top_1"]["largest_group_pairs"] == 2
    )
    assert report["metrics"]["top_1"]["status"] == "INSUFFICIENT_GROUPS"
    assert report["metrics"]["availability"]["outside_cohort"] == 1
    same_source_file = groups({a: [], b: []}, {a: [], b: []})
    with pytest.raises(DeliveryError, match="INSUFFICIENT_PARTITION_INFORMATION"):
        g.partition(same_source_file, seed=9, validation_groups=1)
    with pytest.raises(DeliveryError, match="DUPLICATE_UNIT"):
        g.summarize(
            [_unit(a, False, True)] * 2,
            linked,
            g.Resampling(9, 10, Fraction(9, 10), 2, 10),
            depths=[1],
        )


def test_shared_execution_keeps_distinct_relevance_targets_and_one_group() -> None:
    a, b = key("source-a", 1), key("source-b", 1)
    q, execution = b"q" * 32, b"e" * 32
    request = ev.Request(q, execution, Status.CANDIDATES_RETURNED, b"r" * 32)
    hits = [
        ev.Hit((execution, 1), 2, b"x" * 32, 2, 1),
        ev.Hit((execution, 2), 1, b"y" * 32, 1, 0),
    ]
    rows = {
        s: ev.SourceRanking(s, Status.CANDIDATES_RETURNED, {q: request}, hits)
        for s in (a, b)
    }
    labels = {
        "labels": [
            {
                **ev._source_record(s),
                "request_execution_id": execution.hex(),
                "pelias_rank": h.key[1],
                "raw_feature_sha256": h.feature_sha.hex(),
                "relevance": ev.RELEVANT if h.key[1] == desired else ev.NOT_RELEVANT,
            }
            for s, desired in ((a, 2), (b, 1))
            for h in hits
        ]
    }
    captured: tuple[list[ev.UnitMetrics], list[ev.UnitMetrics]] = ([], [])
    report = ev._compare_rankings(
        rows, labels, {"primary_queries": []}, [], {}, unit_metrics=captured
    )
    assert report["request_level"]["unique_request_executions"] == 1
    ranked = report["request_level"]["paired_first_relevant_reciprocal_rank"]
    assert (ranked["paired_denominator"], ranked["improved"], ranked["demoted"]) == (
        2,
        1,
        1,
    )
    linked = groups({a: [q], b: [q]}, {a: [], b: []})
    assert linked.membership[a] == linked.membership[b]


def test_paired_availability_effect_and_sparse_resample_accounting() -> None:
    files = [key(f"invented-{i}", 1) for i in range(10)]
    linked = groups(dict.fromkeys(files, []), dict.fromkeys(files, []))
    units = [
        ev.UnitMetrics(
            files[0],
            None,
            Status.CANDIDATES_RETURNED,
            "ZERO_RESULTS",
            "RELEVANT_RETRIEVED",
            (ev.RELEVANT,),
            False,
            {},
        ),
        ev.UnitMetrics(
            files[1],
            None,
            Status.CANDIDATES_RETURNED,
            "NO_RELEVANT_ADJUDICATED",
            "NO_RELEVANT_ADJUDICATED",
            (ev.NOT_RELEVANT,),
            False,
            {},
        ),
        *[
            ev.UnitMetrics(
                source,
                None,
                Status.CANDIDATES_RETURNED,
                "NO_RELEVANT_ADJUDICATED",
                "RELEVANCE_UNRESOLVED",
                (ev.UNKNOWN,),
                False,
                {},
            )
            for source in files[2:]
        ],
    ]
    report = g.summarize(
        units, linked, g.Resampling(29, 100, Fraction(9, 10), 2, 100), depths=[1]
    )["metrics"]["availability"]
    assert report["mean_paired_change"] == "1/2"
    assert report["paired_denominator"] == 2 and report["unresolved_pairs"] == 8
    assert report["outside_cohort"] == 0
    assert report["contributing_groups"] == 2 and report["interval"] is None
    assert 0 < report["usable_replicates"] < 100
    assert report["status"] == "INSUFFICIENT_USABLE_REPLICATES"
