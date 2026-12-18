"""Small closed fixture registry. Missing capabilities confer no authority."""

from __future__ import annotations

import json
import re
from datetime import date

from ..scoring_v01.policy import CandidateScore
from .model import (
    REQUIRED,
    DIRECT,
    TARGETS,
    Authority,
    Geography,
    Packet,
    Row,
    Scope,
    check,
)
from .spatial import nonnegative, physical, coords

A, S, P, L, R = TARGETS
PARENTS = {A: (S, L), S: (L,), P: (), L: (), R: ()}
SIZE = {A: 4, S: 3, P: 2, L: 2, R: 2}
FIELDS = {P: "postcode", S: "street", L: "locality", A: "house", R: "admin"}
# Bounded synthetic schemes only. No scientific country coverage is claimed.
SCHEMES = {"DE", "JP", "AT"}


def code(*parts: str) -> str:
    return json.dumps(parts, ensure_ascii=False, separators=(",", ":"))


def parts(value: str, country: str | None, target: str) -> list[str]:
    path = json.loads(value)
    check(
        type(path) is list
        and all(type(v) is str and v.strip() for v in path)
        and len(path) == SIZE[target]
        and path[0] == country
        and code(*path) == value,
        "SCOPE_NAMESPACE",
    )
    return list(path)


def parent(value: str, target: str) -> str:
    return code(*json.loads(value)[: SIZE[target]])


def entity(country: str | None, target: str, value: str) -> Row:
    return dict(
        namespace="fiction/" + str(country),
        version="v1",
        level=target,
        code=json.loads(value)[1] if target == P else value,
    )


def positive(c: CandidateScore, field: str) -> bool:
    x = c.evidence[field]
    return bool(
        x["state"] == "MATCH"
        and x["credited_assertion"]
        and x["exact_points"] > 0
        and not x["contradiction"]
        and any(
            a["pointer"] == x["credited_assertion"]
            and a["disposition"] == "SELECTED"
            and a["kind"] != "PARSER"
            and a["ancestry"]
            and a["normalized_value"] == x["normalized_candidate_value"]
            for a in x["assertions"]
        )
    )


def civic_designation(country: str | None, house: str, verified_range: bool) -> bool:
    """Closed synthetic grammar. Unregistered designations give no support."""
    if country == "JP":
        return house == "七甲"
    token = r"[0-9]+[A-Za-z]?"
    return bool(
        country in ("DE", "AT")
        and (
            re.fullmatch(token, house)
            or (verified_range and re.fullmatch(token + "[-–—]" + token, house))
        )
    )


def validate_scope(c: CandidateScore, auth: Authority, s: Scope) -> None:
    check(
        s.target in TARGETS and type(s.unique) is bool and type(s.stable) is bool,
        "SCOPE_KIND",
    )
    source_path = parts(s.source_code, auth.country, s.target)
    values = parts(s.feature_code, auth.country, s.target)
    check(
        s.components == tuple(c.values[f] for f in REQUIRED[s.target])
        and all(s.components),
        "SCOPE_COMPONENTS",
    )
    if s.target == P:
        check(
            source_path[1] == s.components[-1]
            and s.components[-1].isascii()
            and s.components[-1].isdigit()
            and len(values[1]) == 5,
            "FULL_POSTCODE",
        )
    s.current(auth.epoch)


def validate_geo(c: CandidateScore, auth: Authority, g: Geography) -> None:
    check(
        g.origin == "fixture:typed-lookup"
        and g.record in ("OBSERVED", "UNKNOWN", "INTERPOLATED", "FALLBACK", "CENTROID"),
        "METHOD",
    )
    check(
        g.unit in ("NONE", "RESOLVED", "COMMON_ONLY", "ESSENTIAL_UNRESOLVED")
        and type(g.range_verified) is bool,
        "UNIT",
    )
    scopes = {s.target: s for s in g.scopes}
    check(len(scopes) == len(g.scopes), "DUPLICATE_SCOPE")
    for s in g.scopes:
        validate_scope(c, auth, s)
    if P in scopes and scopes[P].feature_code != scopes[P].source_code:
        check(
            any(
                x.target == P and x.reason == "IDENTITY_CONFLICT" for x in g.exclusions
            ),
            "POSTAL_KEY",
        )
    for target, scope in scopes.items():
        for ancestor in PARENTS[target]:
            other = scopes.get(ancestor)
            if (
                other
                and scope.source_code == scope.feature_code
                and other.source_code == other.feature_code
            ):
                check(
                    parent(scope.feature_code, ancestor) == other.feature_code,
                    "HIERARCHY",
                )
    if g.exact_key is not None:
        check(
            A in scopes
            and g.exact_key.split("#")[-1].strip()
            and g.exact_key.startswith(scopes[A].feature_code + "#")
            and len(g.exact_key) > len(scopes[A].feature_code) + 1,
            "EXACT_KEY",
        )
    if g.reuse_target is not None:
        check(g.reuse_target == g.exact_key, "REUSE_TARGET")
    if g.coincidence:
        proof = g.coincidence
        check(
            proof.origin == "survey"
            and auth.epoch == proof.epoch
            and tuple(sorted(set(proof.targets))) == proof.targets
            and len(proof.targets) >= 2
            and physical(proof.location) == physical(coords(c))
            and (
                g.exact_key
                if c.feature["layer"] == "address"
                else c.feature["layer"] + "/" + c.feature["gid"]
            )
            in proof.targets,
            "COINCIDENCE",
        )
    if g.postal_assignment:
        value = parts(g.postal_assignment, auth.country, P)[1]
        check(
            len(value) == 5 and value.isascii() and value.isdigit(), "POSTAL_ASSIGNMENT"
        )
    if g.required_region:
        parts(g.required_region, auth.country, R)
    if g.postal_change:
        check(
            auth.epoch
            and g.postal_change == auth.epoch
            and c.evidence["postcode"]["state"] == "DISAGREEMENT",
            "POSTAL_CHANGE",
        )
    for x in g.exclusions:
        check(
            x.target in TARGETS
            and x.epoch == auth.epoch
            and x.origin == "fixture:registry"
            and x.original
            and x.incompatible
            and x.original != x.incompatible,
            "DISJOINTNESS",
        )
        if x.reason == "IDENTITY_CONFLICT":
            check(
                x.target in scopes
                and (x.original, x.incompatible)
                == (scopes[x.target].source_code, scopes[x.target].feature_code),
                "IDENTITY_PROOF",
            )
        else:
            field = FIELDS[x.target]
            ev = c.evidence[field]
            check(
                x.reason
                == {
                    A: "HOUSE_CONFLICT",
                    S: "STREET_CONFLICT",
                    P: "POSTAL_CONFLICT",
                    L: "PARENT_CONFLICT",
                    R: "PARENT_CONFLICT",
                }[x.target]
                and ev["state"] == "DISAGREEMENT"
                and ev["normalized_candidate_value"] == x.incompatible
                and any(
                    a["normalized_value"] == x.original
                    and a["kind"] != "PARSER"
                    and a["disposition"] == "CONSIDERED"
                    for a in ev["assertions"]
                ),
                "EXCLUSION_PROOF",
            )
    for ctrl in g.controls:
        physical(ctrl.location)
        check(
            ctrl.crs == "CRS84"
            and ctrl.epoch
            and date.fromisoformat(ctrl.epoch).isoformat() == ctrl.epoch
            and ctrl.target
            and all(name.strip() for name in ctrl.entrances)
            and ctrl.method in ("VERIFIED_BUILDING", "VERIFIED_ENTRANCE")
            and ctrl.boundary in ("INSIDE", "OUTSIDE", "UNCERTAIN", "UNKNOWN")
            and nonnegative(ctrl.allowance_m)
            and (ctrl.pair_allowance_m is None or nonnegative(ctrl.pair_allowance_m)),
            "POINT_CONTROL",
        )
    u = g.uncertainty
    if u:
        check(
            nonnegative(u.metres)
            and (
                (u.kind == "HARD_BOUND" and u.coverage is None)
                or (
                    u.kind == "CONDITIONAL_QUANTILE"
                    and u.coverage is not None
                    and nonnegative(u.coverage)
                    and 0 < u.coverage < 1
                )
            ),
            "UNCERTAINTY",
        )


def validate(item: Packet) -> None:
    a = item.authority
    if a.epoch:
        check(date.fromisoformat(a.epoch).isoformat() == a.epoch, "EPOCH")
    if a.country:
        check(
            a.country in SCHEMES
            and a.country == item.row.source["stage03_clean_country_iso_code"],
            "COUNTRY_BINDING",
        )
    check(
        type(a.street_supplied) is bool
        and (a.box_number is None or a.box_number.strip()),
        "BOX",
    )
    if a.by_feature or a.alternatives:
        check(a.country is not None, "COUNTRY_BINDING")
    lookup = dict(a.by_feature)
    for c in item.row.score.candidates:
        if c.key in lookup:
            check(
                a.country == c.values["country"]
                and c.feature["source"]
                == (
                    "synthetic"
                    if "fictional_geography" in item.row.binding
                    else "fiction"
                ),
                "COUNTRY_BINDING",
            )
        validate_geo(c, a, lookup.get(c.key, Geography()))
    for alt in a.alternatives:
        check(
            alt.target in TARGETS
            and alt.country == a.country
            and alt.origin in ("fixture:native", "fixture:registry")
            and alt.fork
            in ("HOMONYM", "UNIT", "SUFFIX", "PARENT", "VINTAGE", "ALIAS", "RECORD")
            and len(set(alt.codes)) >= 2,
            "ALTERNATIVE",
        )
        for value in alt.codes:
            parts(value, a.country, alt.target)
        for t, v in alt.parents:
            check(t in (*PARENTS[alt.target], P, R), "ALTERNATIVE_PARENT")
            parts(v, a.country, t)
        check(len(dict(alt.parents)) == len(alt.parents), "PARENT_DUPLICATE")


def gid_key(c: CandidateScore) -> tuple[str, str, str] | None:
    f = c.feature
    return (f["source"], f["layer"], f["gid"]) if f["gid"] else None


def defining(c: CandidateScore, g: Geography) -> dict[str, str]:
    """Only defining fields. A street or locality can cross postcodes."""
    target = next(
        (t for t, layer in DIRECT.items() if layer == c.feature["layer"]), None
    )
    if not target:
        return {}
    values = {f: c.values[f] for f in REQUIRED[target] if c.values[f]}
    if g.required_region:
        values["region"] = g.required_region
    for scope in g.scopes:
        if scope.target == target:
            values["key"] = scope.feature_code
    if target == A and g.exact_key and g.record == "OBSERVED":
        values["specific"] = g.exact_key
    return values
