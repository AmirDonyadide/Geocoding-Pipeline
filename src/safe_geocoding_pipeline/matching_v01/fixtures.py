"""Invented inputs for the walkthrough. No expected decisions in this module."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from typing import Any

from ..delivery_v01.model import Status
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_retrieval_contract as contract
from ..preprocessing.stages.s01_identity import stable_source_row_id_v1
from ..scoring_v01 import development, policy
from .authority import A, S, P, L, R, code
from .boundary import FIXTURE, LAYERS, bind, project
from .model import (
    REQUIRED,
    SCORER,
    Alternative,
    Authority,
    Control,
    Exclusion,
    Geography,
    Packet,
    Point,
    Row,
    Scope,
    Uncertainty,
    digest,
    identity,
    sha,
)

EPOCH = "2026-01-01"
G1 = (10.125, 50.25)
FULL = "CPLSH"
ROLE = ("STANDARD",)
FIELDS = dict(zip("CPLRSH", policy.WEIGHTS, strict=True))
DEFAULT = dict(
    country="DE",
    postcode="01234",
    locality="Luma",
    admin="",
    street="Lumen Way",
    house="07A",
)
DEFAULTS = dict(C="DEU", P="01234", L="Luma", R="Delta", S="Lumen Way", H="07A")
LIMIT = 5  # Invented response envelope only.


@dataclass(frozen=True)
class Feature:
    fields: str = FULL
    layer: str = "address"
    gid: str = "a"
    point: Point = G1
    record: str = "OBSERVED"
    exact: str = ""
    controlled: bool = False
    town: str = "town-1"
    street: str = "street-1"
    civic: str = "civic-1"
    assignment: bool = True
    values: tuple[tuple[str, str], ...] = ()
    accuracy: str | None = None
    confidence: float = 0.5
    boundary: str = "INSIDE"
    entrances: tuple[str, ...] = ()
    conflict: str = ""
    unit: str = "NONE"
    changed: bool = False

    def raw(self) -> Row:
        values = {**DEFAULTS, **dict(self.values)}
        props = {policy.CANDIDATE_FIELDS[FIELDS[k]]: values[k] for k in self.fields}
        return dict(
            type="Feature",
            geometry=dict(type="Point", coordinates=self.point),
            properties=dict(
                **props,
                source="fiction",
                gid=self.gid,
                layer=self.layer,
                accuracy=self.accuracy,
                confidence=self.confidence,
            ),
        )

    def evidence(self, c: policy.CandidateScore, country: str) -> Geography:
        civic = code(country, self.town, self.street, self.civic)
        postal = code(country, "01234")
        keys = {
            A: civic,
            S: code(country, self.town, self.street),
            L: code(country, self.town),
            P: postal,
            R: code(country, "region-1"),
        }
        scopes = []
        exclusions = []
        for t, required in REQUIRED.items():
            if not all(c.evidence[f]["state"] == "MATCH" for f in required):
                continue
            original = keys[t]
            wrong = self.conflict == "all" or (t == A and self.conflict == "identity")
            feature = (
                code(*json.loads(original)[:-1], "99999" if t == P else "different")
                if wrong
                else original
            )
            scopes.append(
                Scope(t, original, feature, tuple(c.values[k] for k in required))
            )
            if wrong:
                exclusions.append(
                    Exclusion(
                        t,
                        "IDENTITY_CONFLICT",
                        original,
                        feature,
                        "fixture:registry",
                        EPOCH,
                    )
                )
        if self.conflict in ("house", "postal", "parent", "street"):
            target, name, reason = {
                "house": (A, "house", "HOUSE_CONFLICT"),
                "postal": (P, "postcode", "POSTAL_CONFLICT"),
                "parent": (R, "admin", "PARENT_CONFLICT"),
                "street": (S, "street", "STREET_CONFLICT"),
            }[self.conflict]
            exclusions.append(
                Exclusion(
                    target,
                    reason,
                    c.evidence[name]["assertions"][0]["normalized_value"],
                    c.values[name],
                    "fixture:registry",
                    EPOCH,
                )
            )
        full = civic + "#" + (self.exact or "unit1")
        controls: tuple[Control, ...] = ()
        uncertainty = None
        if self.controlled:
            controls = (
                Control(
                    full,
                    self.point,
                    "VERIFIED_BUILDING",
                    "survey",
                    EPOCH,
                    4.0,
                    self.boundary,
                    entrances=self.entrances,
                    pair_allowance_m=8.0,
                ),
            )
            uncertainty = Uncertainty(4.0, full, "survey")
        return Geography(
            tuple(scopes),
            self.record,
            full if self.exact else None,
            tuple(exclusions),
            postal if self.assignment else None,
            EPOCH if self.changed else None,
            self.unit,
            controls=controls,
            uncertainty=uncertainty,
            reuse_target=full if self.exact else None,
        )


@dataclass(frozen=True)
class Request:
    number: int
    features: tuple[Feature, ...] = ()
    roles: tuple[str, ...] = ROLE
    status: Status | None = None


def binding(tag: str) -> Row:
    return {
        "population_scope": b2.SYNTHETIC,
        "projection_kind": FIXTURE,
        "scorer": SCORER,
        "score_version": policy.VERSION,
        "result_limit": LIMIT,
        "retrieval_policy_id": contract.policy(LIMIT)["retrieval_policy_id"].hex(),
        **{
            field: digest((FIXTURE, tag, field)).hex()
            for field in (
                "response_projection_id",
                "stage11_manifest_sha256",
                "stage12_manifest_sha256",
                "owner_freeze_sha256",
                "campaign_closure_sha256",
                "window_closure_sha256",
            )
        },
    }


def make(
    requests: tuple[Request, ...],
    *,
    tag: str = "sample",
    name: str = "fiction.csv",
    provider: str = "0007",
    metadata: Row | None = None,
    source: Row | None = None,
    parser: tuple[str, ...] = (),
    aligned: bool = True,
    extra: tuple[policy.Assertion, ...] = (),
    witness: bool | None = None,
    footprints: bool = False,
    box: str | None = None,
    alternatives: tuple[Alternative, ...] = (),
    none: bool = False,
) -> Packet:
    data = {**DEFAULT, **(source or {})}
    original = {
        "id": provider,
        "metadata": metadata or {},
        "address": data,
        "box": box,
        **{col: data[field] for field, col in policy.SOURCE_FIELDS.items()},
    }
    file_hash = digest(original)
    s = dict(
        **original,
        original=original,
        source_file=name,
        source_file_sha256=file_hash,
        source_logical_record_number=1,
        stable_source_row_id_v1=stable_source_row_id_v1(file_hash, 1),
    )
    binding_row = binding(tag)
    links = []
    raw = {}
    executions = {}
    candidates = {}
    features = {}
    origins = []
    for req in requests:
        q = request_id(tag, req.number)
        status = req.status or (
            Status.CANDIDATES_RETURNED if req.features else Status.NO_RETURNED_RESULT
        )
        eid = (
            None
            if status == Status.NOT_YET_PROCESSED
            else digest((q, binding_row["retrieval_policy_id"], FIXTURE))
        )
        for index, role in enumerate(req.roles):
            family = "Q" + str(index + 1)
            links.append(
                dict(
                    family_decision_id=digest((identity(s), role, family, q)),
                    family=family,
                    query_context_id=digest((identity(s), role)),
                    representation=role,
                    stage08_representation=role,
                    stage08_representation_ordinal=index,
                    stage08_source_row_ordinal=0,
                    stage06_exact_candidate_id=digest((role, data)),
                    stable_source_row_id_v1=s["stable_source_row_id_v1"],
                    hypothesis_id=digest((identity(s), role, q)),
                    membership_state="FIRST_MEMBER",
                    primary_reason=None,
                    reason_codes=[],
                    query_semantic_id=q,
                    request_execution_id=eid,
                    processing_status=status,
                )
            )
        if footprints:
            origins.append(
                policy.Footprint(
                    q,
                    "Lumen Way" if req.number == 1 else "光通り",
                    req.roles,
                    req.roles,
                )
            )
        if eid is None:
            continue
        execution = dict(
            query_semantic_id=q.hex(),
            request_execution_id=eid.hex(),
            terminal_state=status,
            retrieval_policy_id=binding_row["retrieval_policy_id"],
            candidate_count=None,
            reason_code=str(status),
        )
        if status in (Status.CANDIDATES_RETURNED, Status.NO_RETURNED_RESULT):
            payload = dict(
                type="FeatureCollection", features=[f.raw() for f in req.features]
            )
            body = json.dumps(
                payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ).encode()
            raw[q] = body
            execution.update(
                candidate_count=len(req.features),
                response_sha256=sha(body).hex(),
                response_bytes=len(body),
            )
            candidates[eid] = project(body, eid, LIMIT, frozenset({"fiction"}), LAYERS)
            features[eid] = req.features
        executions[q] = execution
    if none:
        links.append(
            dict(
                family_decision_id=digest((identity(s), "STANDARD", "Q0", None)),
                family="Q0",
                stable_source_row_id_v1=s["stable_source_row_id_v1"],
                stage08_representation="STANDARD",
                representation="STANDARD",
                query_semantic_id=None,
                request_execution_id=None,
                processing_status=Status.NO_ELIGIBLE_QUERY,
                membership_state="NONE",
                hypothesis_id=None,
                primary_reason="NO_APPLICABLE_FAMILY",
            )
        )
    country = data["country"] or None
    assertions = (
        tuple(
            policy.Assertion(
                f,
                data[f],
                "fixture:" + f,
                f,
                ("source_row",),
                "PARSER" if f in parser else "SOURCE",
                country,
            )
            for f in ("street", "house")
            if data[f]
        )
        + extra
    )
    witnesses = (
        ()
        if witness is None
        else (
            policy.Witness(
                "postcode",
                "01234",
                "fixture:postal",
                "postal",
                ("postal-office",) if witness else ("importer",),
                "DE",
                "SUPPORTED",
                not witness,
            ),
        )
    )
    evidence = policy.Evidence(
        assertions,
        witnesses,
        tuple(origins),
        (("fiction", ("importer",)),),
        "region" if data["admin"] else None,
        aligned,
    )
    score = policy.score_row(
        s, [link for link in links if link["query_semantic_id"]], candidates, evidence
    )
    facts = tuple(
        (c.key, features[c.key[0]][c.key[1] - 1].evidence(c, country))
        for c in score.candidates
        if country and c.values["country"] == country
    )
    a = Authority(country, EPOCH, facts, alternatives, box, bool(data["street"]))
    row = development.DevelopmentRow(
        s, tuple(links), executions, (), score, binding_row
    )
    return bind(row, raw, evidence, a)


def assertion(field: str, value: str, claim: str) -> policy.Assertion:
    return policy.Assertion(
        field,
        value,
        "fixture:" + claim + field,
        claim,
        ("fixture:reference",),
        "REFERENCE",
        "DE",
    )


def example(number: int, variant: str = "", **kwargs: Any) -> list[Packet]:
    """Build the numbered inputs. Variants change facts before scoring."""
    f = Feature()
    g = replace(f, exact="unit1", controlled=True)
    b = replace(f, gid="b", point=(11.25, 51.25))
    options: Row = {"tag": str(number), **kwargs}

    def one(*features: Feature, **changes: Any) -> list[Packet]:
        return [make((Request(1, features),), **{**options, **changes})]

    def pair(a: Feature, other: Feature, **changes: Any) -> list[Packet]:
        return [
            make(
                (Request(1, (a,)), Request(2, (other,), ("NATIVE",))),
                **{**options, **changes},
            )
        ]

    if number in (1, 22, 45, 48):
        options.setdefault(
            "metadata",
            {
                22: {"classification": "REGISTERED"},
                45: {"classification": "VIRTUAL", "activity": ["closed", "active"]},
            }.get(number, {}),
        )
        rows = one(
            replace(
                g,
                exact="" if variant == "no_E" else "unit1",
                controlled=variant != "no_G",
            )
        )
        if number == 48:
            rows.append(
                make(
                    (Request(2, status=Status.NOT_YET_PROCESSED),),
                    name="pending.csv",
                    tag="48",
                )
            )
        return rows
    if number in (2, 11):
        return one(
            replace(
                f,
                exact="" if variant == "no_E" else "unit1",
                accuracy="rooftop" if number == 2 else None,
            ),
            witness=True if number == 11 else None,
        )
    if number == 3:
        return one(Feature("CLS", "street"), source={"house": ""})
    if number == 4:
        return one(replace(f, values=(("H", "07B"),), conflict="house"))
    if number == 5:
        return one(Feature("CP", "postalcode"))
    if number == 6:
        return one(Feature("CL", "locality"))
    if number == 7:
        return one(replace(f, values=(("C", "AUT"),), confidence=0.99))
    if number == 8:
        return one(
            Feature("CLSH"),
            replace(
                b, fields="CLSH", town="town-2", street="street-2", assignment=False
            ),
        )
    if number == 9:
        return pair(
            replace(f, exact="unit1"), replace(f, exact="unit1"), footprints=True
        )
    if number == 10:
        return [
            make(
                (Request(1, (f, f), ("STANDARD", "NATIVE")),), witness=False, **options
            )
        ]
    if number == 12:
        return pair(
            Feature("CP", "postalcode", values=(("C", "JPN"),)),
            replace(b, values=(("C", "JPN"), ("S", "光通り"), ("H", "七甲"))),
            source={"country": "JP", "street": "光通り", "house": "七甲"},
        )
    if number == 13:
        return one(f, source={"country": ""})
    if number == 14:
        return [make((), none=variant == "none", **options)]
    if number == 15:
        return one()
    if number == 16:
        return [
            make(
                (
                    Request(1, (g,)),
                    Request(
                        2,
                        status=Status.UNKNOWN_DELIVERY
                        if variant == "uncertain"
                        else Status.PROCESSING_FAILURE,
                    ),
                    Request(3, status=Status.NOT_YET_PROCESSED),
                ),
                **options,
            )
        ]
    if number == 17:
        return one(
            replace(f, record="INTERPOLATED"), parser=("house",) if variant else ()
        )
    if number == 18:
        return one(
            Feature("CL", "locality", record="CENTROID")
            if variant
            else Feature("CLS", "street", record="CENTROID")
        )
    if number == 19:
        return one(Feature("CPL"), source={"house": "", "street": ""}, box="007")
    if number == 20:
        return one(
            replace(f, conflict="identity"), replace(b, fields="CLSH", exact="unit1")
        )
    if number == 21:
        shared = replace(f, conflict="house")
        return one(f) + one(shared, name="other.csv", source={"house": "09B"})
    if number == 23:
        return (
            one(Feature("C", "localadmin"))
            if variant
            else one(Feature("CR", "region"), source={"admin": "Delta"})
        )
    if number in (24, 25):
        return one(f, parser=("street", "house"), aligned=number == 25)
    if number == 26:
        return one(
            replace(
                f,
                values=(("P", "02468"),),
                conflict="" if variant else "postal",
                changed=bool(variant),
                assignment=False,
            )
        )
    if number == 27:
        return pair(
            replace(f, exact="sub1"),
            replace(
                b,
                fields="CLSH",
                exact="sub2",
                unit="ESSENTIAL_UNRESOLVED" if variant else "NONE",
                civic="civic-2" if variant else "civic-1",
            ),
        )
    if number == 28:
        return pair(f, replace(b, street="street-2"))
    if number == 29:
        return pair(g, replace(g, point=b.point))
    if number == 30:
        return one(replace(g, boundary="UNCERTAIN"))
    if number == 31:
        return one(f, replace(f, values=(("H", "07B"),)))
    if number == 32:
        return one(replace(g, entrances=("east", "west") if not variant else ("east",)))
    if number == 33:
        return one(replace(f, layer="venue", confidence=1.0))
    if number == 34:
        return one(replace(f, values=(("H", "05–09"),)))
    if number == 35:
        return one(
            Feature("CLSH"), extra=(assertion("locality", "Elsewhere", "second"),)
        )
    if number == 36:
        return one(
            replace(f, fields="CPLRSH", conflict="parent"), source={"admin": "Sigma"}
        )
    if number == 37:
        return one(
            Feature("CPL", "locality", confidence=0.99), replace(b, confidence=0.1)
        )
    if number == 38:
        return one(replace(f, exact="unit1"), replace(g, fields="CLSH", gid="b"))
    if number in (39, 49):
        p, q = G1, G1
        if number == 49:
            p, q = (
                ((15.0, 90.0), (-30.0, 90.0))
                if variant
                else ((180.0, -0.0), (-180.0, 0.0))
            )
        return one(replace(g, point=p)) + [
            make(
                (
                    Request(
                        2,
                        (
                            replace(
                                g,
                                point=q,
                                civic="civic-2",
                                gid="other",
                                values=(("H", "09B"),),
                            ),
                        ),
                    ),
                ),
                source={"house": "09B"},
                name="other.csv",
                **options,
            )
        ]
    if number == 40:
        if variant:
            options.update(
                source={"postcode": "", "locality": ""},
                extra=(
                    assertion("postcode", "01234", "same"),
                    assertion("locality", "Luma", "same"),
                ),
            )
        return [
            make(
                (
                    Request(1, (Feature("CPL" if variant else "CP", "postalcode"),)),
                    Request(2),
                ),
                **options,
            )
        ]
    if number == 41:
        return one(
            replace(f, exact="unit1"), replace(b, civic="civic-2", exact="unit2")
        )
    if number == 42:
        return pair(f, replace(b, fields="CLSH", civic="civic-2", assignment=False))
    if number == 43:
        paths = (("DE", "town-1", "street-1"), ("DE", "town-1", "street-2"))
        alts = tuple(
            Alternative(
                t,
                "DE",
                "HOMONYM",
                tuple(code(*p, *suffix) for p in paths),
                "fixture:native",
                ((P, code("DE", "01234")),),
            )
            for t, suffix in ((S, ()), (A, ("civic-1",)))
        )
        return pair(g, replace(b, fields="CPL"), alternatives=() if variant else alts)
    if number == 44:
        return one(
            replace(
                g,
                boundary="OUTSIDE",
                conflict="all" if variant else "",
                exact="" if variant else "unit1",
            )
        )
    if number == 46:
        options.update(source={"postcode": ""})
        postal = Feature("CP", "postalcode")
        return one(
            postal, name="f.csv", extra=(assertion("postcode", "01234", "only-f"),)
        ) + one(postal, name="g.csv")
    if number == 47:
        return one(
            replace(f, record="FALLBACK" if variant else "UNKNOWN", exact="unit1")
        )
    raise ValueError("NO_SUCH_EXAMPLE")


def walkthrough_registry() -> dict[tuple[bytes, int], Geography]:
    """Independent fictional survey for the integrated walkthrough only.

    Addresses, parent keys and survey locations precede the scoring stream.
    The key is a fixture semantic request and original feature ordinal.
    No provider output, company information or scoring result supplies a fact.
    """

    def scope(level: str, parts: tuple[str, ...], components: tuple[str, ...]) -> Scope:
        path = code("DE", *parts)
        return Scope(level, path, path, ("DE", *components))

    def hierarchy(town: str) -> tuple[Scope, ...]:
        return (
            scope(A, (town, "street-1", "civic-1"), ("Luma", "Lumen Way", "07A")),
            scope(S, (town, "street-1"), ("Luma", "Lumen Way")),
            scope(L, (town,), ("Luma",)),
        )

    address, street, locality = hierarchy("town-1")
    postal = scope(P, ("01234",), ("01234",))
    admin = scope(R, ("region-1",), ("Delta",))
    civic = Geography(
        (address, street, postal, locality),
        "OBSERVED",
        postal_assignment=postal.source_code,
    )
    first, second = (address.source_code + "#unit" + n for n in ("1", "2"))
    # Deliberately offset from the response. A changed coordinate must be
    # tested against this same survey location, never against itself.
    survey = Control(
        first,
        (10.12501, 50.25),
        "VERIFIED_BUILDING",
        "survey",
        EPOCH,
        4.0,
        pair_allowance_m=8.0,
    )
    facts = {
        (1, 1): replace(
            civic,
            exact_key=first,
            reuse_target=first,
            controls=(survey,),
            uncertainty=Uncertainty(4.0, first, "survey"),
        ),
        (3, 1): replace(civic, exact_key=second, reuse_target=second),
        (4, 1): civic,
        (5, 1): Geography((street, locality), "OBSERVED"),
        (6, 1): Geography((postal,), "OBSERVED", postal_assignment=postal.source_code),
        (7, 1): Geography((locality,), "OBSERVED"),
        (8, 1): Geography((admin,), "OBSERVED"),
        (10, 1): civic,
        (10, 2): Geography(hierarchy("other"), "OBSERVED"),
        (13, 1): replace(civic, record="INTERPOLATED"),
    }
    return {
        (request_id("walkthrough", n), rank): fact for (n, rank), fact in facts.items()
    }


def request_id(tag: str, number: int) -> bytes:
    return number.to_bytes(4, "big") + digest((tag, number))[4:]
