"""Closed synthetic geographic lookups. The input pins precede any enrichment.

A named experiment leaves the historical score stream untouched. The full
original packet set, including every negative lookup, is verified before
the decision engine may see the resulting inventory.
"""

from __future__ import annotations

from dataclasses import replace
from collections.abc import Iterator
from ..scoring_v01 import policy
from . import boundary
from .authority import A, S, P, L, R, code
from .model import (
    Alternative,
    Authority,
    Control,
    Feed,
    Geography,
    Packet,
    Scope,
    Row,
    Uncertainty,
    check,
    digest,
)

VERSION = "FICTIONAL_GEOGRAPHY_V1"
FIELD = "fictional_geography"
EPOCH = "2026-01-01"
# Input commitments of the independently reopened, *unenriched* B2 packets.
DIRECT = "9e3f029836e784f9f016d9000c03898ece7ba571f4ddaa03b3aa52219669e770"
REUSE = "df0f0095724b576e6cbbe7be621cc70051d16384b18dc62cb868eb0bff50f865"
SURVEY = "1f834189d802e68df4b9c1c5899782e9021f219825fbd834ca34ab12e0aa79dc"
COINCIDENT = "01a238c94040bdfe128ff0c2bb34398b3d4a698e13eac1791d4915ed197ee139"
POSTAL = ("postal", "wrong-scheme", "expired", "ambiguous")
FINE = (
    "admin",
    "locality",
    "parser",
    "street",
    "numbered",
    "interpolation",
    "observed",
    "controlled",
    "competing",
)
PREFIX = "fixture:atomic-v1:"


def declaration(pin: str, mode: str) -> dict[str, str]:
    check(
        (pin in (DIRECT, REUSE) and mode in POSTAL)
        or (
            pin == SURVEY and mode in FINE or pin == COINCIDENT and mode == "controlled"
        ),
        "GEOGRAPHIC_PROFILE",
    )
    return dict(
        schema=VERSION,
        original=pin,
        mode=mode,
        epoch=EPOCH,
        postal_scheme="other" if mode == "wrong-scheme" else "fictional-DE-five",
        provider="synthetic",
        namespace="ISO_ALPHA2",
    )


def _scope(level: str, path: tuple[str, ...], fields: tuple[str, ...]) -> Scope:
    key = code("DE", *path)
    return Scope(level, key, key, ("DE", *fields))


# Independent fictional gazetteer. No lookup key comes from ranking, evaluation
# labels, company identifiers or predicted entity choices.
POST = _scope(P, ("00123",), ("00123",))
TOWN = _scope(L, ("town",), ("Exampletown",))
REGION = _scope(R, ("region",), ("Example State",))
ROAD = _scope(S, ("town", "road"), ("Exampletown", "α road"))
CIVIC = _scope(A, ("town", "road", "12"), ("Exampletown", "α road", "12"))
UNIT = CIVIC.source_code + "#unit-5"


def _registry(mode: str) -> Geography:
    if mode == "admin":
        return Geography((REGION,))
    if mode == "locality":
        return Geography((TOWN,))
    if mode in POSTAL:
        return Geography(
            (replace(POST, end="2025-12-31") if mode == "expired" else POST,)
        )
    observed = mode in ("observed", "controlled")
    control = Control(
        UNIT,
        (10.12501, 50.25),
        "VERIFIED_BUILDING",
        "survey",
        EPOCH,
        4.0,
        pair_allowance_m=8.0,
    )
    return Geography(
        (CIVIC, ROAD, POST, TOWN, REGION),
        "INTERPOLATED" if mode == "interpolation" else "OBSERVED",
        exact_key=UNIT if observed else None,
        postal_assignment=POST.source_code,
        unit="RESOLVED" if observed else "COMMON_ONLY",
        controls=(control,) if mode == "controlled" else (),
        uncertainty=Uncertainty(4.0, UNIT, "survey") if mode == "controlled" else None,
        reuse_target=UNIT if observed else None,
        required_region=REGION.source_code,
    )


def _card(p: Packet, mode: str, pin: str) -> tuple[policy.Assertion, ...]:
    """Two literal survey cards. Their atomic fields are independent of libpostal."""
    if mode not in FINE or mode in ("admin", "locality", "parser"):
        return ()
    s = p.row.source
    check(
        p.r[:2] in {("invented_0.csv", 3), ("invented_1.csv", 1)}
        and s["stage03_clean_city"] == "Exampletown"
        and s["stage03_clean_region_in_country"] == "Example State"
        and s["stage03_clean_postcode"] == "00123"
        and p.anchors.locality_aligned
        and p.anchors.admin_level == "region",
        "CARD_SCOPE",
    )
    # Standard and native point to the same fictional designation here.
    # Preserve both pointers without granting two credits for one observation.
    claims = []
    for role in ("standard", "native"):
        rep = s["stage06_" + role + "_exact_candidate_id"]
        check(isinstance(rep, bytes) and len(rep) == 32, "CARD_REPRESENTATION")
        pointer = (
            PREFIX + digest((pin, p.r, role, rep, "unit 5")).hex() + "/" + role + "/"
        )
        for field, value in (("street", "α road"), ("house", "12")):
            if mode == "street" and field == "house":
                continue
            claims.append(
                policy.Assertion(
                    field,
                    value,
                    pointer + field,
                    "atomic:" + field,
                    ("source_row",),
                    "SOURCE",
                    "DE",
                )
            )
    return tuple(claims)


def _rescore(p: Packet, anchors: policy.Evidence) -> Packet:
    if p.anchors == anchors:
        return p
    hits: dict[bytes, list[Row]] = {}
    for c in sorted(p.row.score.candidates, key=lambda v: v.key):
        hits.setdefault(c.key[0], []).append(c.feature)
    links = [link for link in p.row.links if link["query_semantic_id"] is not None]
    score = policy.score_row(p.row.source, links, hits, anchors)
    return replace(p, anchors=anchors, row=replace(p.row, score=score))


def attach(p: Packet, pin: str, mode: str) -> Packet:
    plan = declaration(pin, mode)
    row = p.row
    check(
        row.binding["projection_kind"] != boundary.FIXTURE
        and FIELD not in row.binding
        and p.authority == Authority()
        and p.attachment == p.proof()
        and all(a.kind == "PARSER" for a in p.anchors.assertions),
        "UNENRICHED_B2_REQUIRED",
    )
    auth = Authority()
    if (
        row.source["stage03_clean_country_iso_code"] == "DE"
        and row.source["stage03_clean_postcode"] == "00123"
        and mode != "wrong-scheme"
    ):
        p = _rescore(
            p, replace(p.anchors, assertions=p.anchors.assertions + _card(p, mode, pin))
        )
        lookup = []
        for c in p.row.score.candidates:
            f = c.feature
            if (f["source"], f["country_a"], f["postalcode"]) != (
                "synthetic",
                "DE",
                "00123",
            ):
                continue
            if mode in FINE:
                check(
                    (
                        f["layer"],
                        f["locality"],
                        f["region"],
                        f["street"],
                        f["housenumber"],
                    )
                    == ("address", "Exampletown", "Example State", "α road", "12"),
                    "SURVEY_LOOKUP",
                )
            lookup.append((c.key, _registry(mode)))
        forks: tuple[Alternative, ...] = ()
        if mode == "ambiguous":
            forks = (
                Alternative(
                    P,
                    "DE",
                    "ALIAS",
                    (POST.source_code, code("DE", "00998")),
                    "fixture:registry",
                ),
            )
        if mode == "competing":
            forks = (
                Alternative(
                    A,
                    "DE",
                    "SUFFIX",
                    (CIVIC.source_code, code("DE", "town", "road", "12B")),
                    "fixture:registry",
                ),
            )
        auth = Authority(
            "DE", EPOCH, tuple(lookup), forks, street_supplied=mode in FINE
        )
    return boundary.bind(
        replace(p.row, binding={**row.binding, FIELD: plan}), p.raw, p.anchors, auth
    )


def verify_attachment(p: Packet) -> bytes:
    plan = p.row.binding[FIELD]
    binding = {k: v for k, v in p.row.binding.items() if k != FIELD}
    anchors = replace(
        p.anchors,
        assertions=tuple(
            a for a in p.anchors.assertions if not a.pointer.startswith(PREFIX)
        ),
    )
    bare = _rescore(p, anchors)
    original = boundary.bind(
        replace(bare.row, binding=binding), p.raw, anchors, Authority()
    )
    expected = attach(original, plan["original"], plan["mode"])
    check(digest(expected) == digest(p), "GEOGRAPHIC_BINDING")
    return digest(original)


def experiment(base: Feed, mode: str) -> Feed:
    from .stream import fixture_feed

    pin = base.expected.input_digest.hex()
    declaration(pin, mode)

    def rows() -> Iterator[Packet]:
        for p in base.rows():
            yield attach(p, pin, mode)

    return fixture_feed(rows)
