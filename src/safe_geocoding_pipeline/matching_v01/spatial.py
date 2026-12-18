"""CRS84 comparisons. Index keys never replace the returned binary64 pair."""

from __future__ import annotations

import math
from functools import lru_cache
from itertools import combinations
from typing import Any

from ..scoring_v01.policy import CandidateScore
from .model import Geography, Point, Row, check, digest


def nonnegative(x: float) -> bool:
    return type(x) in (float, int) and math.isfinite(x) and x >= 0


def physical(p: Point) -> Point:
    x, y = p
    check(
        all(type(z) in (float, int) and math.isfinite(z) for z in p)
        and -180 <= x <= 180
        and -90 <= y <= 90,
        "COORDINATE",
    )
    return (
        0.0 if abs(y) == 90 or x == 0 else -180.0 if x == 180 else float(x),
        float(y) or 0.0,
    )


def coords(c: CandidateScore) -> Point:
    return c.feature["longitude"], c.feature["latitude"]


@lru_cache(maxsize=1)
def geod() -> Any:
    from importlib import import_module

    pyproj = import_module("pyproj")
    check(
        (pyproj.__version__, pyproj.proj_version_str) == ("3.7.2", "9.8.1"),
        "GEODESIC_RUNTIME",
    )
    return pyproj.Geod(ellps="WGS84")


def metres(a: Point, b: Point) -> float:
    distance = float(geod().inv(*physical(a), *physical(b))[2])
    check(nonnegative(distance), "GEODESIC")
    return distance


def reuse_key(c: CandidateScore, g: Geography) -> str:
    if g.coincidence:
        return "resolved:" + digest(g.coincidence).hex()
    if (
        c.feature["layer"] == "address"
        and g.reuse_target
        and g.reuse_target == g.exact_key
        and g.record == "OBSERVED"
        and g.unit in ("NONE", "RESOLVED")
    ):
        return "address:" + g.reuse_target
    return ""


def geometry(c: CandidateScore, g: Geography) -> str:
    if g.record == "CENTROID":
        return "COARSE_CENTROID"
    if g.record == "INTERPOLATED":
        return "INTERPOLATED"
    methods = {control.method for control in g.controls}
    if (
        g.record == "OBSERVED"
        and len(methods) == 1
        and c.feature["layer"] == "address"
        and all(
            control.origin in ("survey", "control-network") for control in g.controls
        )
    ):
        return next(iter(methods))
    return {"rooftop": "ROOF_CLAIM", "parcel": "PARCEL_CLAIM"}.get(
        c.feature["accuracy"], "UNKNOWN"
    )


def point_test(
    c: CandidateScore, g: Geography, epoch: str | None, basis: Row
) -> tuple[set[str], Row | None]:
    errors: set[str] = set()
    if not g.controls or geometry(c, g) not in (
        "VERIFIED_BUILDING",
        "VERIFIED_ENTRANCE",
    ):
        errors.add("METHOD_UNKNOWN")
    if len({name for ctrl in g.controls for name in ctrl.entrances}) > 1:
        errors.add("TARGET_AMBIGUOUS")
    if len({ctrl.method for ctrl in g.controls}) > 1:
        errors.add("TARGET_AMBIGUOUS")
    for ctrl in g.controls:
        if ctrl.origin not in ("survey", "control-network") or ctrl.epoch != epoch:
            errors.add("METHOD_UNKNOWN")
        if (
            ctrl.target != g.exact_key
            or len(set(ctrl.entrances)) > 1
            or (ctrl.method == "VERIFIED_ENTRANCE" and not ctrl.entrances)
        ):
            errors.add("TARGET_AMBIGUOUS")
        if ctrl.boundary == "UNCERTAIN":
            errors.add("BOUNDARY_UNCERTAIN")
        if ctrl.boundary == "UNKNOWN":
            errors.add("METHOD_UNKNOWN")
        if (
            ctrl.boundary == "OUTSIDE"
            or metres(coords(c), ctrl.location) > ctrl.allowance_m
        ):
            errors.add("SPATIAL_CONFLICT")
    u = g.uncertainty
    if (
        u is None
        or u.target != g.exact_key
        or u.origin not in ("survey", "control-network")
        or (
            u.kind == "CONDITIONAL_QUANTILE"
            and u.validation != "fixture:validated-error-domain"
        )
    ):
        errors.add("UNCERTAINTY_UNKNOWN")
        return errors, None
    if u.kind == "HARD_BOUND" and any(
        metres(coords(c), ctrl.location) > u.metres + ctrl.allowance_m
        for ctrl in g.controls
    ):
        errors.add("SPATIAL_CONFLICT")
    return errors, dict(
        kind=u.kind, metres=float(u.metres), coverage=u.coverage, basis=basis
    )


def pair_allowance(g: Geography, errors: set[str]) -> float | None:
    """Only independent, current, on-target controls license this comparison."""
    if errors - {"UNCERTAINTY_UNKNOWN"} or not g.controls:
        return None
    limits = [ctrl.pair_allowance_m for ctrl in g.controls]
    if None in limits:
        return None
    return min(x for x in limits if x is not None)


def competing(
    positions: list[tuple[CandidateScore, Geography]], epoch: str | None
) -> bool:
    """Pairwise, with no transitive merging or assumption of independent errors."""
    for (a, ga), (b, gb) in combinations(positions, 2):
        if physical(coords(a)) == physical(coords(b)):
            continue
        d = metres(coords(a), coords(b))
        limits = [
            pair_allowance(g, point_test(c, g, epoch, {})[0])
            for c, g in ((a, ga), (b, gb))
        ]
        if any(x is None or d > x for x in limits):
            return True
        u, v = ga.uncertainty, gb.uncertainty
        if u and v and u.kind == v.kind == "HARD_BOUND" and d > u.metres + v.metres:
            return True
    return False


def within(
    distance_m: float, limit_m: float, uncertainty: Row | None, endpoint_bound_m: float
) -> bool | None:
    """Synthetic screen for a fixed distance question with two hard bounds."""
    check(
        all(nonnegative(x) for x in (distance_m, limit_m, endpoint_bound_m)), "DISTANCE"
    )
    if not uncertainty or uncertainty["kind"] != "HARD_BOUND":
        return None
    check(nonnegative(uncertainty["metres"]), "DISTANCE")
    combined = float(uncertainty["metres"]) + endpoint_bound_m
    if distance_m + combined <= limit_m:
        return True
    if distance_m - combined > limit_m:
        return False
    return None
