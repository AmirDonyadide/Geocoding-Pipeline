"""Optional synthetic Stage 14 reserve stays disjoint from tuning and Stage 13."""

from __future__ import annotations

from copy import deepcopy
import json
from typing import Any

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b
from safe_geocoding_pipeline.preprocessing.stages.s01_identity import (
    stable_source_row_id_v1,
)
from safe_geocoding_pipeline.scoring_v01 import grouped
from safe_geocoding_pipeline.scoring_v01.reserve import (
    separate_reserves,
    verify_reserve,
)


def frame() -> dict[str, Any]:
    digests = {name: b.sha(name.encode()) for name in "abcdefghiju"}
    digests["copy"] = digests["a"]
    keys = {
        (name, number): (name, number, stable_source_row_id_v1(digest, number))
        for name, digest in digests.items()
        for number in range(1, 3 if name in ("a", "copy") else 2)
    }
    requests: dict[tuple[str, int, bytes], list[bytes]] = {
        key: [] for key in keys.values()
    }
    for name in ("a", "copy", "b"):
        requests[keys[name, 1]] = [b.sha(b"shared-request")]
    links: dict[Any, list[str]] = {key: [] for key in keys.values()}
    for left, right, token in (
        ("b", "c", "duplicate:v1:address"),
        ("c", "d", "position:v1:control"),
        ("d", "e", "truth:v1:parent"),
    ):
        links[keys[left, 1]].append(token)
        links[keys[right, 1]].append(token)
    exposure = dict.fromkeys(keys.values(), "UNEXPOSED")
    exposure[keys["copy", 2]] = "EXPOSED"
    exposure[keys["u", 1]] = "UNKNOWN"
    return dict(
        requests=requests,
        file_digests=digests,
        links=links,
        exposure=exposure,
        scope=b.SYNTHETIC,
        population_sha256="b" * 64,
        protocol_sha256="c" * 64,
        expected_rows=len(keys),
        seed=23,
        stage13_groups=2,
        stage14_groups=2,
    )


def test_connected_components_and_all_three_roles_are_disjoint() -> None:
    args = frame()
    before = deepcopy(args)
    result = separate_reserves(**args)
    assert args == before
    assert result["version"] == "SEPARATE_SYNTHETIC_RESERVES_V1"
    assert result["total_rows"] == 14 and len(result["ledger"]) == 14
    assert result["total_groups"] == 7 and result["largest_group_rows"] == 8
    assert result["group_counts"] == dict(
        TUNING=1,
        STAGE13_VALIDATION=2,
        STAGE14_RESERVE=2,
        EXCLUDED=2,
    )
    assert result["row_counts"] == dict(
        TUNING=1,
        STAGE13_VALIDATION=2,
        STAGE14_RESERVE=2,
        EXCLUDED=9,
    )
    components = grouped.connect_groups(
        args["requests"],
        args["links"],
        scope=args["scope"],
        population_sha256=args["population_sha256"],
        file_digests=args["file_digests"],
    )
    assert result["linkage_sha256"] == components.membership_sha256
    partitions: dict[str, set[str]] = {}
    for row in result["ledger"]:
        partitions.setdefault(row["partition"], set()).add(row["group"])
        if row["source_file"] in ("a", "copy", "b", "c", "d", "e", "u"):
            assert row["partition"] == "EXCLUDED"
    assert sum(map(len, partitions.values())) == len(set.union(*partitions.values()))
    # Equal input bytes preserve both source files and repeated stable IDs.
    copied = [row for row in result["ledger"] if row["source_file"] in ("a", "copy")]
    assert (
        len(copied) == 4
        and len({row["stable_source_row_id_v1"] for row in copied}) == 2
    )
    assert len({row["group"] for row in copied}) == 1


def test_rebuild_is_order_independent_and_matches_external_pin() -> None:
    args = frame()
    result = separate_reserves(**args)
    pin = result["reserve_sha256"]
    for field in ("requests", "links", "exposure", "file_digests"):
        args[field] = dict(reversed(list(args[field].items())))
    for key in args["requests"]:
        args["requests"][key] *= 2
    verify_reserve(
        json.loads(json.dumps(result)), separate_reserves(**args), expected_sha256=pin
    )


@pytest.mark.parametrize(
    "change", ["edge", "exposure", "protocol", "population", "seed", "roles"]
)
def test_changed_binding_cannot_reuse_external_pin(change: str) -> None:
    args = frame()
    saved = separate_reserves(**args)
    pin = saved["reserve_sha256"]
    key = next(key for key in args["requests"] if key[0] == "copy")
    if change == "edge":
        # A redundant edge leaves component membership unchanged, but is new evidence.
        args["links"][key].append("duplicate:v1:redundant")
    elif change == "exposure":
        args["exposure"][key] = "UNKNOWN"
    elif change in ("protocol", "population"):
        args[change + "_sha256"] = "d" * 64
    elif change == "seed":
        args["seed"] += 1
    else:
        args["stage13_groups"], args["stage14_groups"] = 1, 3
    rebuilt = separate_reserves(**args)
    if change == "edge":
        assert rebuilt["assignment"] == saved["assignment"]
        assert rebuilt["linkage_sha256"] != saved["linkage_sha256"]
    with pytest.raises(DeliveryError, match="RESERVE_CHANGED"):
        verify_reserve(saved, rebuilt, expected_sha256=pin)


@pytest.mark.parametrize(
    "change",
    [
        "scope",
        "unknown-links",
        "missing-exposure",
        "file",
        "rows",
        "counts",
        "no-tuning",
    ],
)
def test_incomplete_or_inadmissible_frame_never_produces_a_reserve(change: str) -> None:
    args = frame()
    key = next(iter(args["requests"]))
    if change == "scope":
        args["scope"] = b.DEVELOPMENT
    elif change == "unknown-links":
        args["links"][key] = None
    elif change == "missing-exposure":
        del args["exposure"][key]
    elif change == "file":
        args["file_digests"]["a"] = b"x" * 32
    elif change == "rows":
        args["expected_rows"] -= 1
    elif change == "counts":
        args["stage14_groups"] = True
    else:
        args["stage14_groups"] = 3
    with pytest.raises(DeliveryError):
        separate_reserves(**args)


def test_resealed_overlap_and_counts_do_not_replace_original_pin() -> None:
    args = frame()
    saved = separate_reserves(**args)
    original_pin = saved["reserve_sha256"]
    forged = deepcopy(saved)
    group = next(
        group
        for group, role in forged["assignment"].items()
        if role == "STAGE14_RESERVE"
    )
    forged["assignment"][group] = "STAGE13_VALIDATION"
    for row in forged["ledger"]:
        if row["group"] == group:
            row["partition"] = "STAGE13_VALIDATION"
    forged["group_counts"]["STAGE14_RESERVE"] -= 1
    forged["group_counts"]["STAGE13_VALIDATION"] += 1
    forged["reserve_sha256"] = b.digest(
        {key: value for key, value in forged.items() if key != "reserve_sha256"}
    )
    with pytest.raises(DeliveryError, match="RESERVE_CHANGED"):
        verify_reserve(forged, forged, expected_sha256=original_pin)
    with pytest.raises(DeliveryError, match="RESERVE_CHANGED"):
        verify_reserve(
            forged, separate_reserves(**args), expected_sha256=forged["reserve_sha256"]
        )
