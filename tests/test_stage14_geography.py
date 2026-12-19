"""Adversarial geographic inputs independently bound before admission."""

from __future__ import annotations
from pathlib import Path
from typing import Any, Callable
from dataclasses import replace
import math
import pytest

from safe_geocoding_pipeline.matching_v01 import boundary, model, spatial, stream
from safe_geocoding_pipeline.matching_v01.fixtures import (
    Feature,
    Request,
    example,
    make,
)
from safe_geocoding_pipeline.matching_v01.authority import code


def modify(p: Any, fn: Callable[..., Any]) -> Any:
    facts = tuple((key, fn(g)) for key, g in p.authority.by_feature)
    return boundary.bind(
        p.row, p.raw, p.anchors, replace(p.authority, by_feature=facts)
    )


def inspect(scratch: Any, *rows: Any) -> list[Any]:
    with stream.admitted(stream.fixture_feed(lambda: rows), scratch) as inv:
        return [r.decision for _, r in inv.results()]


def geo(scratch: Any, fn: Any) -> Any:
    return inspect(scratch, modify(example(1)[0], fn))[0]


@pytest.mark.parametrize(
    "kind,review,blocked",
    [
        ("none", False, "UNCERTAINTY_UNKNOWN"),
        ("copied", False, "METHOD_UNKNOWN"),
        ("moved", True, "SPATIAL_CONFLICT"),
        ("conflict", True, "TARGET_AMBIGUOUS"),
        ("unknown", False, "UNCERTAINTY_UNKNOWN"),
        ("wrong", True, "TARGET_AMBIGUOUS"),
        ("quantile", False, "UNCERTAINTY_UNKNOWN"),
        ("stale", False, "METHOD_UNKNOWN"),
        ("missing", False, "METHOD_UNKNOWN"),
        ("outside", True, "SPATIAL_CONFLICT"),
    ],
)
def test_control_gates(tmp_path: Path, kind: str, review: bool, blocked: str) -> None:
    def alter(g: Any) -> Any:
        c = g.controls[0]
        u = g.uncertainty
        return {
            "none": replace(g, uncertainty=None),
            "copied": replace(g, controls=(replace(c, origin="importer"),)),
            "moved": replace(g, controls=(replace(c, location=(10.126, 50.25)),)),
            "conflict": replace(
                g,
                controls=(
                    replace(c, entrances=("east",)),
                    replace(c, entrances=("west",)),
                ),
            ),
            "unknown": replace(g, uncertainty=replace(u, origin="unknown")),
            "wrong": replace(g, controls=(replace(c, target="unrelated"),)),
            "quantile": replace(
                g,
                uncertainty=replace(
                    u,
                    kind="CONDITIONAL_QUANTILE",
                    coverage=0.9,
                    validation="unverified",
                ),
            ),
            "stale": replace(g, controls=(replace(c, epoch="1999-01-01"),)),
            "missing": replace(g, controls=()),
            "outside": replace(g, controls=(replace(c, boundary="OUTSIDE"),)),
        }[kind]

    d = geo(tmp_path, alter)
    assert d["granularity"] == "EXACT_ADDRESS" and d["manual_review"] == review
    assert not d["point_usable"] and blocked in d["reasons"]
    assert d["uncertainty"] is d["longitude"] is d["latitude"] is None


def test_conditional_and_hard_bounds(tmp_path: Path) -> None:
    d = geo(
        tmp_path,
        lambda g: replace(
            g,
            uncertainty=replace(
                g.uncertainty,
                kind="CONDITIONAL_QUANTILE",
                coverage=0.9,
                validation="fixture:validated-error-domain",
            ),
        ),
    )
    assert d["point_usable"] and d["uncertainty"]["coverage"] == 0.9
    assert spatial.within(98, 100, d["uncertainty"], 0) is None
    u = inspect(tmp_path, *example(1))[0]["uncertainty"]
    assert spatial.within(98, 100, u, 0) is None
    assert spatial.within(96, 100, u, 0)
    assert spatial.within(96, 100, u, 1) is None
    assert spatial.within(105, 100, u, 0) is False


@pytest.mark.parametrize(
    "kind",
    [
        "ancestry",
        "namespace",
        "postal",
        "parent",
        "control",
        "reversed",
        "component",
        "uncertainty",
        "coincidence",
        "duplicate",
        "target",
        "origin",
        "binding",
    ],
)
def test_invalid_geography(tmp_path: Path, kind: str) -> None:
    def alter(g: Any) -> Any:
        address, street, post, *other = g.scopes
        wrong = code("DE", "elsewhere", "street-1")
        other_country = code("AT", "town-1", "street-1")
        return {
            "ancestry": replace(g, origin="unregistered"),
            "namespace": replace(
                g,
                scopes=(
                    address,
                    replace(street, feature_code=other_country),
                    post,
                    *other,
                ),
            ),
            "postal": replace(g, postal_assignment=code("DE", "0123")),
            "parent": replace(
                g,
                scopes=(
                    address,
                    replace(street, feature_code=wrong, source_code=wrong),
                    post,
                    *other,
                ),
            ),
            "control": replace(g, controls=(replace(g.controls[0], crs="UNKNOWN"),)),
            "reversed": replace(
                g, scopes=(replace(address, start="2032-01-01"), street, post, *other)
            ),
            "component": replace(
                g, scopes=(replace(address, components=("DE",)), street, post, *other)
            ),
            "uncertainty": replace(g, uncertainty=replace(g.uncertainty, metres=-1)),
            "coincidence": replace(
                g,
                coincidence=model.Coincidence(
                    ("x", "y"), (0.0, 0.0), "2026-01-01", "survey"
                ),
            ),
            "duplicate": replace(g, scopes=g.scopes + (street,)),
            "target": replace(g, exact_key="wrong"),
            "origin": replace(g, origin="fixture:unknown"),
            "binding": replace(g, reuse_target="wrong"),
        }[kind]

    with pytest.raises(model.Invalid):
        geo(tmp_path, alter)


@pytest.mark.parametrize(
    "field", ["expired", "unresolved", "missing", "unstable", "stable"]
)
def test_scope_independence(tmp_path: Path, field: str) -> None:
    def alter(g: Any) -> Any:
        first, *rest = g.scopes
        scope = {
            "expired": replace(first, end="2025-01-01"),
            "unresolved": replace(first, unique=False),
            "missing": None,
            "unstable": replace(first, start=None),
            "stable": replace(first, start=None, stable=True),
        }[field]
        return replace(
            g,
            scopes=(scope, *rest) if scope else tuple(rest),
            exact_key=None,
            reuse_target=None,
        )

    d = geo(tmp_path, alter)
    assert d["granularity"] == ("STREET_ADDRESS" if field == "stable" else "STREET")
    assert not d["manual_review"]
    if field in ("expired", "unstable"):
        assert "TIME_UNRESOLVED" in d["reasons"]


def test_repeated_control_and_geodesy(tmp_path: Path) -> None:
    f = Feature(controlled=True, exact="unit")
    second = replace(f, point=(10.125, 50.250108))
    distance = spatial.metres(f.point, second.point)
    assert 11.9 < distance < 12.1
    assert 0 < spatial.metres((179.99999, 0.0), (-179.99999, 0.0)) < 3
    assert spatial.metres((-50.0, -90.0), (50.0, -90.0)) == 0
    p = make((Request(1, (f, second)),))
    # Even a permissive pair allowance cannot override incompatible bounds.
    q = modify(
        p,
        lambda g: replace(
            g, controls=(replace(g.controls[0], pair_allowance_m=100.0),)
        ),
    )
    d = inspect(tmp_path, q)[0]
    assert d["granularity"] == "EXACT_ADDRESS" and not d["point_usable"]
    assert "SPATIAL_CONFLICT" in d["reasons"]


@pytest.mark.parametrize(
    "points",
    [
        ((180.0, -0.0), (-180.0, 0.0)),
        ((0.0, -0.0), (-0.0, 0.0)),
        ((0.0, 90.0), (155.0, 90.0)),
        ((0.0, -90.0), (155.0, -90.0)),
    ],
)
def test_coarse_collision(tmp_path: Path, points: tuple[tuple[float, float], tuple[float, float]]) -> None:
    fine = Feature(controlled=True, exact="unit", point=points[0])
    coarse = Feature("CL", "locality", point=points[1], record="CENTROID")
    p = make((Request(1, (fine,)),))
    q = make((Request(2, (coarse,)),), name="other.csv")
    d = inspect(tmp_path, p)[0]
    assert d["point_usable"]
    for raw, stored in zip(fine.point, (d["longitude"], d["latitude"]), strict=True):
        assert raw == stored and math.copysign(1, raw) == math.copysign(1, stored)
    a, b = inspect(tmp_path, q, p)
    assert not a["point_usable"] and "SPATIAL_CONFLICT" in a["reasons"]
    assert b["granularity"] == "LOCALITY" and not b["point_usable"]


def test_documented_coincidence(tmp_path: Path) -> None:
    p, q = example(39)
    keys = [x.authority.by_feature[0][1].exact_key for x in (p, q)]
    assert all(key is not None for key in keys)
    targets = tuple(sorted(key for key in keys if key is not None))
    proof = model.Coincidence(targets, (10.125, 50.25), "2026-01-01", "survey")
    revised = [modify(x, lambda g: replace(g, coincidence=proof)) for x in (p, q)]
    assert all(r["point_usable"] for r in inspect(tmp_path, *revised))


def test_civic_range_box_and_suffix(tmp_path: Path) -> None:
    for value in ("007", "07B", "7", "07"):
        p = make((Request(1, (Feature(values=(("H", value),)),)),))
        assert inspect(tmp_path, p)[0]["granularity"] == "STREET"
    f = Feature(values=(("H", "01–09"),))
    p = make((Request(1, (f,)),), source={"house": "01–09"})
    assert inspect(tmp_path, p)[0]["granularity"] == "STREET"
    assert (
        inspect(tmp_path, modify(p, lambda g: replace(g, range_verified=True)))[0][
            "granularity"
        ]
        == "STREET_ADDRESS"
    )
    both = make((Request(1, (Feature(exact="full", controlled=True),)),), box="007")
    assert inspect(tmp_path, both)[0]["point_usable"]


def test_nfc_native_and_ref_resolution(tmp_path: Path) -> None:
    p = make(
        (
            Request(
                1,
                (Feature(values=(("S", "Allée"),), exact="unit1", controlled=True),),
                ("NATIVE",),
            ),
        ),
        source={"street": "Alle\u0301e"},
    )
    with stream.admitted(stream.fixture_feed(lambda: [p]), tmp_path) as inv:
        _, r = next(inv.results())
        assert (
            r.decision["point_usable"]
            and r.decision["selected_representation"] == "NATIVE"
        )
        for scope in r.scope:
            for ref in scope["evidence"]:
                assert list(inv.resolve(ref))
                with pytest.raises(model.Invalid):
                    list(inv.resolve({**ref, "asset_sha256": bytes(32)}))
        assert list(inv.resolve(r.decision["uncertainty"]["basis"]))
        views = dict(inv.views())
        assert views["request_lineage"]["source"]["address"]["street"] == "Alle\u0301e"
        assert b"07A" in views["geometry"]["raw_feature"]
        assert b"01234" in views["geometry"]["raw_feature"]


@pytest.mark.parametrize(
    "second",
    [
        Feature(gid="b", exact="unit1", controlled=True, entrances=("west",)),
        Feature(
            gid="b",
            exact="unit1",
            controlled=True,
            entrances=("west",),
            point=(10.125, 50.25002),
        ),
        Feature(
            gid="b",
            exact="unit2",
            record="UNKNOWN",
            controlled=True,
            point=(10.125, 50.25002),
        ),
    ],
)
def test_cross_feature_target_conflict(tmp_path: Path, second: Any) -> None:
    first = Feature(exact="unit1", controlled=True, entrances=("east",))
    p = make((Request(1, (first, second)),))
    for variant in (
        p,
        modify(
            p,
            lambda g: replace(
                g, controls=(replace(g.controls[0], method="VERIFIED_ENTRANCE"),)
            ),
        ),
    ):
        d = inspect(tmp_path, variant)[0]
        assert d["granularity"] == "EXACT_ADDRESS" and d["manual_review"]
        assert not d["point_usable"] and "TARGET_AMBIGUOUS" in d["reasons"]


def test_gid_cross_file_definitions(tmp_path: Path) -> None:
    a = Feature(exact="unit1", controlled=True)
    b = replace(a, point=(11.0, 52.0), values=(("H", "07B"),), civic="civic-2")
    first = make((Request(1, (a,)),))
    second = make((Request(2, (b,)),), name="second.csv", source={"house": "07B"})
    for result in inspect(tmp_path, first, second):
        assert result["granularity"] == "STREET" and result["manual_review"]
        assert "IDENTITY_CONFLICT" in result["reasons"]
    other = make((Request(2, (replace(a, point=b.point),)),), name="third.csv")
    for result in inspect(tmp_path, first, other):
        assert result["granularity"] == "EXACT_ADDRESS" and result["manual_review"]
        assert not result["point_usable"] and "SPATIAL_CONFLICT" in result["reasons"]
    # One physical observation linked to an incompatible source doesn't
    # create a second address use or veto the geographically supported row.
    wrong = make(
        (Request(1, (Feature(conflict="house"),)),),
        name="other.csv",
        source={"house": "09B"},
    )
    assert wrong.raw == first.raw
    p, q = inspect(tmp_path, first, wrong)
    assert p["point_usable"] and not p["manual_review"]
    assert q["granularity"] == "STREET" and "HOUSE_CONFLICT" in q["reasons"]


@pytest.mark.parametrize("layer,fields", [("street", "CPLS"), ("locality", "CPL")])
def test_gid_parallel_postal_code(tmp_path: Path, layer: str, fields: str) -> None:
    a = Feature(fields, layer)
    b = replace(a, values=(("P", "12345"),), point=(10.135, 50.25))
    result = inspect(tmp_path, make((Request(1, (a, b)),)))[0]
    assert not result["manual_review"] and "IDENTITY_CONFLICT" not in result["reasons"]
    assert result["granularity"] == ("STREET" if layer == "street" else "LOCALITY")


@pytest.mark.parametrize(
    "source,box", [({"house": "09B"}, None), ({"house": "", "street": ""}, "007")]
)
def test_cross_source_rebinding(tmp_path: Path, source: dict[str, Any], box: str | None) -> None:
    p = make((Request(1, (Feature(exact="unit1", controlled=True),)),))
    q = make((Request(1, (Feature(),)),), source=source, box=box)
    rebound = boundary.bind(
        replace(q.row, score=p.row.score), p.raw, p.anchors, p.authority
    )
    with pytest.raises(model.Invalid, match="SOURCE_(CLAIM|FIELDS)"):
        inspect(tmp_path, rebound)


def test_unregistered_designation(tmp_path: Path) -> None:
    f = Feature(values=(("H", "not-a-number"),), exact="unit1", controlled=True)
    p = make((Request(1, (f,)),), source={"house": "not-a-number"})
    d = inspect(tmp_path, p)[0]
    assert d["granularity"] == "STREET" and not d["point_usable"]


@pytest.mark.parametrize(
    "change",
    [
        {"origin": "importer"},
        {"epoch": "1999-01-01"},
        {"boundary": "UNKNOWN"},
        {"pair_allowance_m": None},
    ],
)
@pytest.mark.parametrize("shared_row", [False, True])
def test_untrusted_control_cannot_resolve_pair(
    tmp_path: Path,
    change: dict[str, Any],
    shared_row: bool,
) -> None:
    a = Feature(exact="unit1", controlled=True)
    b = replace(a, gid="b", point=(10.125, 50.25002))
    if shared_row:
        pool = [make((Request(1, (a, b)),))]
    else:
        pool = [make((Request(1, (a,)),)), make((Request(2, (b,)),), name="other.csv")]
    assert all(r["point_usable"] for r in inspect(tmp_path, *pool))

    def revise(g: Any) -> Any:
        (ctrl,) = g.controls
        return (
            replace(g, controls=(replace(ctrl, **change),))
            if ctrl.location == b.point
            else g
        )

    for result in inspect(tmp_path, *(modify(item, revise) for item in pool)):
        assert result["granularity"] == "EXACT_ADDRESS"
        assert not result["point_usable"] and result["manual_review"]
        assert "SPATIAL_CONFLICT" in result["reasons"]
