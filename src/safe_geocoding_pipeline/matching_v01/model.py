"""S14.2 types for the synthetic geographic authority and row-first boundary."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Callable, Iterable
from dataclasses import dataclass, fields, is_dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, TypeAlias

from ..preprocessing.stages import s12_retrieval_contract as contract
from ..scoring_v01 import development, policy

Row: TypeAlias = dict[str, Any]
Key: TypeAlias = tuple[bytes, int]
Occurrence: TypeAlias = tuple[str, int, bytes]
Point: TypeAlias = tuple[float, float]
VERSION = "S14.2"
PROPOSAL = "2c0d9b03f89ab0256e13641af82575fcdbcd8ccc29f2f13dd6ac2a1ea7e76add"
SCORER = "cd1af51239528373ab724404ad8a572b3c1ebf2f1ccec877b80dac0f3f660a94"
TARGETS = ("ADDRESS", "STREET", "POSTCODE", "LOCALITY", "ADMIN")
REQUIRED = {
    "ADDRESS": ("country", "locality", "street", "house"),
    "STREET": ("country", "locality", "street"),
    "POSTCODE": ("country", "postcode"),
    "LOCALITY": ("country", "locality"),
    "ADMIN": ("country", "admin"),
}
DIRECT = dict(
    zip(TARGETS, ("address", "street", "postalcode", "locality", "region"), strict=True)
)
LAYERS = {
    "address": TARGETS,
    "street": TARGETS[1:],
    "postalcode": TARGETS[2:],
    "locality": TARGETS[3:],
    "region": TARGETS[4:],
}
ORDER = """NO_ELIGIBLE_QUERY PROCESSING_FAILURE UNKNOWN_DELIVERY PENDING ZERO_RESULTS
COUNTRY_UNKNOWN SOURCE_CONFLICT COUNTRY_CONFLICT IDENTITY_CONFLICT PARENT_CONFLICT
POSTAL_CONFLICT STREET_CONFLICT HOUSE_CONFLICT UNIT_UNRESOLVED TIME_UNRESOLVED
DISTINCT_ALTERNATIVES SCOPE_UNPROVEN INELIGIBLE_LAYER INSUFFICIENT_SUPPORT
MISSING_FIELD NOT_COMPARABLE PARSER_ONLY CLAIM_REUSED DEPENDENT_EVIDENCE
SHARED_REQUEST QUERY_AGREEMENT QUERY_DIVERGENCE EVIDENCE_TIE DISAGREEMENT
INTERPOLATION CENTROID FALLBACK_METHOD BOX_ONLY CIVIC_MATCH EXACT_MATCH
STREET_MATCH POSTCODE_MATCH LOCALITY_MATCH ADMIN_MATCH FALLBACK BYPASS SAME_ENTITY
EXACT_UNPROVEN METHOD_UNKNOWN SPATIAL_CONFLICT BOUNDARY_UNCERTAIN TARGET_AMBIGUOUS
UNCERTAINTY_UNKNOWN POINT_VERIFIED""".split()
BLOCKERS = ORDER[: ORDER.index("MISSING_FIELD")]


class Invalid(ValueError):
    """Static rejection code. Never render an input value."""


def check(ok: object, reason: str) -> None:
    if not ok:
        raise Invalid(reason)


def sha(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def verify_contracts() -> None:
    stages = Path(__file__).resolve().parents[3] / "docs/stages"
    package = stages / "stage14"
    lines = "".join(
        f"{sha((package / (name + '.md')).read_bytes()).hex()}  {name}.md\n"
        for name in (
            "STAGE14_ACCEPTANCE_CASES",
            "STAGE14_OUTPUT_CONTRACT",
            "STAGE14_SCIENTIFIC_DESIGN",
            "STAGE14_VALIDATION_PLAN",
            "UPSTREAM_COMPATIBILITY",
        )
    )
    check(
        sha(lines.encode()).hex() == PROPOSAL
        and lines in (package / "OWNER_DECISION.md").read_text(),
        "PROPOSAL",
    )
    check(
        sha((stages / "STAGE13_SCORING_CONTRACT.md").read_bytes()).hex()
        == policy.CONTRACT_SHA256
        == SCORER,
        "SCORING_CONTRACT",
    )


def ordered(reasons: Iterable[str]) -> list[str]:
    codes = set(reasons)
    check(codes.issubset(ORDER), "UNKNOWN_REASON")
    return [s for s in ORDER if s in codes]


def identity(source: Row) -> Occurrence:
    return (
        source["source_file"],
        source["source_logical_record_number"],
        source["stable_source_row_id_v1"],
    )


def source_key(source: Row) -> Row:
    return dict(
        zip(
            ("source_file", "source_logical_record_number", "stable_source_row_id_v1"),
            identity(source),
            strict=True,
        )
    )


def key(k: Key) -> Row:
    return {"request_execution_id": k[0], "pelias_rank": k[1]}


def ref(
    digest: bytes, relation: str, values: tuple[Any, ...], field: str | None = None
) -> Row:
    encoded = [v.hex() if isinstance(v, bytes) else str(v) for v in values]
    return dict(
        asset_sha256=digest,
        relation=relation,
        key=contract.canonical(encoded).decode(),
        field=field,
    )


@dataclass(frozen=True)
class Scope:
    """One typed lookup result. Code includes the complete parent path."""

    target: str
    source_code: str
    feature_code: str
    components: tuple[str, ...]
    unique: bool = True
    start: str | None = "2020-01-01"
    end: str | None = "2030-12-31"
    stable: bool = False

    def current(self, epoch: str | None) -> bool:
        if self.start and self.end:
            check(self.start <= self.end, "VINTAGE_ORDER")
        for value in (self.start, self.end, epoch):
            if value is not None:
                check(date.fromisoformat(value).isoformat() == value, "VINTAGE")
        if epoch is None:
            return self.stable
        if not (self.start and self.end) and not self.stable:
            return False
        return (not self.start or self.start <= epoch) and (
            not self.end or epoch <= self.end
        )


@dataclass(frozen=True)
class Exclusion:
    target: str
    reason: str
    original: str
    incompatible: str
    origin: str
    epoch: str


@dataclass(frozen=True)
class Alternative:
    target: str
    country: str
    fork: str
    codes: tuple[str, ...]
    origin: str
    parents: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class Uncertainty:
    metres: float
    target: str
    origin: str
    kind: str = "HARD_BOUND"
    coverage: float | None = None
    validation: str | None = None


@dataclass(frozen=True)
class Control:
    target: str
    location: Point
    method: str
    origin: str
    epoch: str
    # Declared maximum comparison distance, never an inferred accuracy.
    allowance_m: float
    boundary: str = "INSIDE"
    crs: str = "CRS84"
    entrances: tuple[str, ...] = ()
    pair_allowance_m: float | None = None


@dataclass(frozen=True)
class Coincidence:
    targets: tuple[str, ...]
    location: Point
    epoch: str
    origin: str


@dataclass(frozen=True)
class Geography:
    """Fixture evidence, scoped to one occurrence and one projected feature."""

    scopes: tuple[Scope, ...] = ()
    record: str = "UNKNOWN"
    exact_key: str | None = None
    exclusions: tuple[Exclusion, ...] = ()
    postal_assignment: str | None = None
    postal_change: str | None = None
    unit: str = "NONE"
    range_verified: bool = False
    controls: tuple[Control, ...] = ()
    uncertainty: Uncertainty | None = None
    reuse_target: str | None = None
    required_region: str | None = None
    origin: str = "fixture:typed-lookup"
    # Registry of independently surveyed colocations. Each member must be
    # directly named under the same point, target set, provenance and epoch.
    coincidence: Coincidence | None = None


@dataclass(frozen=True)
class Authority:
    country: str | None = None
    epoch: str | None = None
    by_feature: tuple[tuple[Key, Geography], ...] = ()
    alternatives: tuple[Alternative, ...] = ()
    box_number: str | None = None
    street_supplied: bool = False


@dataclass(frozen=True)
class Packet:
    row: development.DevelopmentRow
    raw: dict[bytes, bytes]  # semantic request -> exact decoded response
    anchors: policy.Evidence
    authority: Authority
    attachment: bytes  # binds geographic lookups to R, domain and candidate content

    @property
    def r(self) -> Occurrence:
        return identity(self.row.source)

    def proof(self) -> bytes:
        return digest(
            (
                self.r,
                self.row.binding,
                tuple(
                    (
                        c.key,
                        c.feature["response_sha256"],
                        c.feature["raw_feature_sha256"],
                    )
                    for c in self.row.score.candidates
                ),
                self.authority,
            )
        )


@dataclass(frozen=True)
class Receipt:
    domain: str
    binding: Row
    count: int
    source_digest: bytes
    score_digest: bytes
    input_digest: bytes


@dataclass(frozen=True)
class Feed:
    expected: Receipt
    rows: Callable[[], Iterable[Packet]]
    originals: tuple[Path, ...] = ()

    def protect(self, path: Path) -> None:
        if self.originals:
            root = path.resolve()
            check(
                root == path
                and all(not root.is_relative_to(p) for p in self.originals),
                "INPUT_OVERLAP",
            )


@dataclass
class Result:
    decision: Row
    scope: list[Row]
    assessment: list[Row]


# Internal private spill codec. Closed types only, no pickle or import-by-name.
_TYPES = {
    t.__name__: t
    for t in (
        Packet,
        Authority,
        Scope,
        Alternative,
        Geography,
        Coincidence,
        Control,
        Uncertainty,
        Exclusion,
        development.DevelopmentRow,
        policy.ScoredRow,
        policy.CandidateScore,
        policy.Evidence,
        policy.Assertion,
        policy.Witness,
        policy.Footprint,
    )
}


def pack(value: Any) -> Any:
    if isinstance(value, bytes):
        return ["bytes", value.hex()]
    if isinstance(value, float):
        check(math.isfinite(value), "NONFINITE")
        return ["float", value.hex()]
    if isinstance(value, (date, datetime)):
        return [type(value).__name__, value.isoformat()]
    if isinstance(value, str):
        return str(value)
    if is_dataclass(value) and not isinstance(value, type):
        return [
            type(value).__name__,
            [pack(getattr(value, f.name)) for f in fields(value)],
        ]
    if isinstance(value, dict):
        return ["dict", [[pack(k), pack(value[k])] for k in sorted(value)]]
    if isinstance(value, (tuple, list)):
        return [type(value).__name__, [pack(v) for v in value]]
    return value


def unpack(value: Any) -> Any:
    if not isinstance(value, list):
        return value
    tag, payload = value
    if tag == "dict":
        return {unpack(k): unpack(v) for k, v in payload}
    if tag in ("bytes", "float", "datetime", "date"):
        return {
            "bytes": bytes.fromhex,
            "float": float.fromhex,
            "datetime": datetime.fromisoformat,
            "date": date.fromisoformat,
        }[tag](payload)
    args = [unpack(x) for x in payload]
    if tag == "list":
        return args
    if tag == "tuple":
        return tuple(args)
    return _TYPES[tag](*args)


def encode(value: Any) -> bytes:
    return json.dumps(
        pack(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode()


def digest(value: Any) -> bytes:
    return sha(encode(value))


def decode(data: bytes) -> Packet:
    result = unpack(json.loads(data))
    check(isinstance(result, Packet), "SPILL_TYPE")
    return result  # type: ignore[no-any-return]
