"""Provisional evidence reduction and per-row ordering."""

from __future__ import annotations

import unicodedata
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from itertools import combinations, product

from ..delivery_v01.inputs import DeliveryError, Row
from ..delivery_v01.model import Status, normalized_country

CONTRACT_SHA256 = "cd1af51239528373ab724404ad8a572b3c1ebf2f1ccec877b80dac0f3f660a94"
VERSION = "STAGE13_SYNTHETIC_EXACT_V1"
WEIGHTS = {
    "country": 2,
    "postcode": 3,
    "locality": 2,
    "admin": 1,
    "street": 4,
    "house": 5,
}
SOURCE_FIELDS = {
    "country": "stage03_clean_country_iso_code",
    "postcode": "stage03_clean_postcode",
    "locality": "stage03_clean_city",
    "admin": "stage03_clean_region_in_country",
}
CANDIDATE_FIELDS = {
    "country": "country_a",
    "postcode": "postalcode",
    "locality": "locality",
    "admin": "region",
    "street": "street",
    "house": "housenumber",
}
# The supported synthetic comparison domain, checked against the pinned
# alpha-2 registry. Unknown alpha-3 values have no comparison authority.
COUNTRY_ALPHA3 = {"AUT": "AT", "DEU": "DE", "JPN": "JP"}
SIGNATURES = {
    "address": ("country", "locality", "street", "house"),
    "street": ("country", "locality", "street"),
    "postalcode": ("country", "postcode"),
    "locality": ("country", "locality"),
    "localadmin": ("country", "admin"),
    "region": ("country", "admin"),
}
CONFLICTS = {"SOURCE_CONFLICT", "CANDIDATE_CONFLICT", "STRONG_CONTRADICTION"}
ORDER_FIELDS = (
    "strong_contradictions",
    "exact_points",
    "independent_reference",
    "convergence",
    "query_semantic_id",
    "request_execution_id",
    "pelias_rank",
)


def normalized(value: str | None) -> str | None:
    if value is None:
        return None
    return unicodedata.normalize("NFC", value).strip() or None


@dataclass(frozen=True)
class Assertion:
    field: str
    value: str
    pointer: str
    claim: str
    ancestry: tuple[str, ...]
    kind: str = "SOURCE"  # SOURCE, PARSER, or REFERENCE (an admitted anchor)
    country: str | None = None


@dataclass(frozen=True)
class Witness:
    field: str
    value: str | None
    pointer: str
    claim: str
    ancestry: tuple[str, ...]
    country: str
    state: str
    overlap: bool | None


@dataclass(frozen=True)
class Footprint:
    semantic_id: bytes
    address_text: str
    source_fields: tuple[str, ...]
    origins: tuple[str, ...]


@dataclass(frozen=True)
class Evidence:
    assertions: tuple[Assertion, ...] = ()
    witnesses: tuple[Witness, ...] = ()
    footprints: tuple[Footprint, ...] = ()
    provider_ancestry: tuple[tuple[str, tuple[str, ...]], ...] = ()
    # Absent typed admin declaration means the source region cannot be aligned.
    admin_level: str | None = None
    locality_aligned: bool = True
    # None selects the v0.1 fixture codebook. The DEVELOPMENT-shaped boundary
    # supplies explicit interpreted ISO mappings, including an empty mapping.
    candidate_country_codes: Mapping[str, str] | None = None
    resolved_source_country: str | None = None


def _context(row: Row, evidence: Evidence) -> dict[str, list[Assertion]]:
    country = (
        normalized_country(row[SOURCE_FIELDS["country"]] or "")
        if evidence.candidate_country_codes is None
        else evidence.resolved_source_country
    )
    grouped: dict[str, list[Assertion]] = {field: [] for field in WEIGHTS}
    for field, column in SOURCE_FIELDS.items():
        value = row[column]
        if normalized(value) is not None:
            grouped[field].append(
                Assertion(
                    field, value, column, column, ("source_row",), country=country
                )
            )
    for assertion in sorted(evidence.assertions, key=lambda a: a.pointer):
        grouped[assertion.field].append(assertion)
    return grouped


def _candidate_values(feature: Row, evidence: Evidence) -> tuple[Row, Row, Row]:
    fields = dict(CANDIDATE_FIELDS)
    if evidence.admin_level is not None:
        fields["admin"] = evidence.admin_level
    elif feature["layer"] in (
        "region",
        "localadmin",
        "county",
        "macrocounty",
        "macroregion",
    ):
        fields["admin"] = feature["layer"]
    raw = {field: feature[column] for field, column in fields.items()}
    values = {field: normalized(value) for field, value in raw.items()}
    codes = (
        COUNTRY_ALPHA3
        if evidence.candidate_country_codes is None
        else evidence.candidate_country_codes
    )
    values["country"] = codes.get((values["country"] or "").upper())
    return fields, raw, values


def _field_comparison(
    field: str,
    assertions: list[Assertion],
    candidate_value: str | None,
    candidate_raw: str | None,
    candidate_field: str,
    country: str | None,
    comparable_scope: bool,
    bound_iso: bool,
) -> Row:
    if field == "country":
        source_values = [
            (a, a.country if bound_iso else normalized_country(a.value))
            for a in assertions
        ]
    else:
        source_values = [(a, normalized(a.value)) for a in assertions]
    admissible = [
        (a, value)
        for a, value in source_values
        if value is not None
        and (field == "country" or (country is not None and a.country == country))
    ]
    trusted = {(a, value) for a, value in admissible if a.kind != "PARSER"}
    exact_values = {value for _, value in trusted}
    parser_values = {value for _, value in admissible}
    source_present = any(normalized(a.value) is not None for a in assertions)
    candidate_present = normalized(candidate_raw) is not None
    selected: list[Assertion] = []
    if len(exact_values) > 1:
        state, reason = "SOURCE_CONFLICT", "TRUSTED_ANCHORS_DISAGREE"
    elif not source_present:
        state, reason = "MISSING_SOURCE", "SOURCE_ASSERTION_ABSENT"
    elif not candidate_present:
        state, reason = "MISSING_CANDIDATE", "CANDIDATE_VALUE_ABSENT"
    elif not (comparable_scope and candidate_value is not None and admissible):
        state, reason = "NOT_COMPARABLE", "TYPE_COUNTRY_OR_PARENT_SCOPE_UNVERIFIED"
    elif field == "country" and exact_values and candidate_value not in exact_values:
        state, reason = "STRONG_CONTRADICTION", "EXPLICIT_VALID_COUNTRIES_DIFFER"
        selected = sorted((a for a, _ in trusted), key=lambda a: a.pointer)
    elif candidate_value in exact_values:
        state, reason = "MATCH", "TRUSTED_EXACT_COMPONENT"
        selected = sorted(
            (a for a, value in trusted if value == candidate_value),
            key=lambda a: a.pointer,
        )
    elif not trusted and parser_values == {candidate_value}:
        state, reason = "COMPATIBLE", "TYPED_PARSER_ONLY"
        selected = [a for a, _ in admissible]
    elif not trusted and len(parser_values) > 1:
        state, reason = "NOT_COMPARABLE", "AMBIGUOUS_PARSER_COMPONENT"
    else:
        state, reason = "DISAGREEMENT", "UNEQUAL_COMPARABLE_VALUES"
    return {
        "field": field,
        "state": state,
        "reason": reason,
        "source_present": source_present,
        "candidate_present": candidate_present,
        "candidate_field": candidate_field,
        "candidate_value": candidate_raw,
        "normalized_candidate_value": candidate_value,
        "normalization": "ISO_ALPHA2_ALPHA3_V1"
        if field == "country"
        else "NFC_TRIM_V1",
        "assertions": [
            {
                **asdict(a),
                "normalized_value": value,
                "disposition": "SELECTED"
                if a in selected
                else (
                    "CONSIDERED" if (a, value) in admissible else "OUTSIDE_TYPED_SCOPE"
                ),
            }
            for a, value in source_values
        ],
        "credited_assertion": None,
        "exact_points": 0,
        "contradiction": False,
        "reference_comparisons": [],
    }


def _credit_fields(fields: dict[str, Row]) -> None:
    uses: dict[str, set[str]] = defaultdict(set)
    creditable = [
        f for f in fields.values() if f["state"] in {"MATCH", "STRONG_CONTRADICTION"}
    ]
    for entry in creditable:
        for assertion in entry["assertions"]:
            if assertion["disposition"] == "SELECTED":
                uses[assertion["claim"]].add(entry["field"])
    for entry in creditable:
        choices = [
            a
            for a in entry["assertions"]
            if a["disposition"] == "SELECTED" and uses[a["claim"]] == {entry["field"]}
        ]
        if not choices:
            entry["reason"] = "POINTS_SUPPRESSED_AMBIGUOUS_CLAIM_REUSE"
            continue
        entry["credited_assertion"] = choices[0]["pointer"]
        for assertion in entry["assertions"]:
            if uses[assertion["claim"]] - {entry["field"]}:
                assertion["disposition"] = "SUPPRESSED_AMBIGUOUS_CLAIM_REUSE"
        if entry["state"] == "MATCH":
            entry["exact_points"] = WEIGHTS[entry["field"]]
        else:
            entry["contradiction"] = True


def _reference_credit(
    fields: dict[str, Row], feature: Row, evidence: Evidence, country: str | None
) -> int:
    providers = set(dict(evidence.provider_ancestry).get(feature["source"], ()))
    anchor_claims = {
        a["claim"]
        for entry in fields.values()
        for a in entry["assertions"]
        if a["kind"] == "REFERENCE" and a["pointer"] == entry["credited_assertion"]
    }
    awarded = 0
    for witness in sorted(evidence.witnesses, key=lambda a: a.pointer):
        entry = fields[witness.field]
        anchors = [a for a in entry["assertions"] if a["disposition"] == "SELECTED"]
        credited = next(
            (a for a in anchors if a["pointer"] == entry["credited_assertion"]), None
        )
        ancestry = set(witness.ancestry)
        source_origins = set(credited["ancestry"]) if credited is not None else set()
        witness_value = (
            normalized_country(witness.value or "")
            if witness.field == "country"
            else normalized(witness.value)
        )
        if witness.state != "SUPPORTED":
            why = "REFERENCE_" + witness.state
        elif not (
            entry["exact_points"]
            and credited is not None
            and witness.country == country
            and witness_value == entry["normalized_candidate_value"]
        ):
            why = "NO_COMPARABLE_EXISTING_EXACT_ANCHOR"
        elif witness.claim in anchor_claims:
            why = "WITNESS_ALREADY_USED_AS_ANCHOR"
        elif (
            witness.overlap is not False
            or not (ancestry and providers and source_origins)
            or ancestry & (providers | source_origins)
        ):
            why = "INDEPENDENT_ANCESTRY_UNVERIFIED"
        else:
            why = "INDEPENDENT_CORROBORATION" if not awarded else "CORROBORATION_CAP"
            awarded = 1
        entry["reference_comparisons"].append({**asdict(witness), "reason": why})
    return awarded


@dataclass
class CandidateScore:
    feature: Row
    semantic_id: bytes
    evidence: dict[str, Row]
    values: Row
    independent: int
    convergence: int = 0

    @property
    def key(self) -> tuple[bytes, int]:
        return self.feature["request_execution_id"], self.feature["rank"]

    @property
    def score(self) -> tuple[int, int, int, int]:
        return (
            sum(e["contradiction"] for e in self.evidence.values()),
            sum(e["exact_points"] for e in self.evidence.values()),
            self.independent,
            self.convergence,
        )

    @property
    def order(self) -> tuple[int, int, int, int, bytes, bytes, int]:
        conflicts, points, reference, convergence = self.score
        return conflicts, -points, -reference, -convergence, self.semantic_id, *self.key


def _evaluate(
    feature: Row,
    semantic_id: bytes,
    evidence: Evidence,
    anchors: dict[str, list[Assertion]],
) -> CandidateScore:
    field_names, raw, values = _candidate_values(feature, evidence)
    country = values["country"]
    bound_iso = evidence.candidate_country_codes is not None
    if bound_iso:
        source_country = evidence.resolved_source_country
    else:
        source_countries = {
            valid
            for anchor in anchors["country"]
            if anchor.kind != "PARSER"
            and (valid := normalized_country(anchor.value)) is not None
        }
        source_country = (
            next(iter(source_countries)) if len(source_countries) == 1 else None
        )
    fields: dict[str, Row] = {}
    for field in WEIGHTS:
        country_match = field == "country" or fields["country"]["state"] == "MATCH"
        parent_match = (
            field not in {"street", "house"} or fields["locality"]["state"] == "MATCH"
        ) and (field != "house" or fields["street"]["state"] == "MATCH")
        comparable = (
            country_match
            and parent_match
            and (field != "admin" or evidence.admin_level is not None)
            and (field != "locality" or evidence.locality_aligned)
        )
        fields[field] = _field_comparison(
            field,
            anchors[field],
            values[field],
            raw[field],
            field_names[field],
            source_country,
            comparable,
            bound_iso,
        )
    _credit_fields(fields)
    independent = _reference_credit(fields, feature, evidence, country)
    return CandidateScore(feature, semantic_id, fields, values, independent)


def _pair_supported(
    first: bytes, other: bytes, origins: Mapping[bytes, Footprint]
) -> bool:
    a, b = origins.get(first), origins.get(other)
    return bool(
        a
        and b
        and normalized(a.address_text)
        and normalized(b.address_text)
        and a.origins
        and b.origins
        and a.source_fields
        and b.source_fields
        and set(a.origins).isdisjoint(b.origins)
        and set(a.source_fields).isdisjoint(b.source_fields)
        and normalized(a.address_text) != normalized(b.address_text)
    )


def _convergence(
    scores: Sequence[CandidateScore], evidence: Evidence
) -> tuple[list[Row], dict[bytes, dict[tuple[bytes, int], tuple[str, ...]]]]:
    origins = {footprint.semantic_id: footprint for footprint in evidence.footprints}
    buckets: dict[tuple[str, ...], list[CandidateScore]] = defaultdict(list)
    for score in scores:
        feature = score.feature
        # The synthetic profiles declare no scoped source_id fallback.
        if feature["gid"] and feature["layer"] in SIGNATURES:
            buckets[
                (feature["source"], feature["layer"], "gid", feature["gid"])
            ].append(score)
    records = []
    certified: dict[bytes, dict[tuple[bytes, int], tuple[str, ...]]] = defaultdict(dict)
    for key, members in sorted(buckets.items()):
        required = SIGNATURES[key[1]]
        conflict = any(
            len({member.values[field] for member in members if member.values[field]})
            > 1
            for field in WEIGHTS
        )
        eligible = [
            member
            for member in members
            if not conflict
            and not any(
                item["state"] == "STRONG_CONTRADICTION"
                for item in member.evidence.values()
            )
            and all(
                member.values[field] is not None
                and (
                    field != "admin"
                    or member.evidence[field]["candidate_field"] == key[1]
                )
                and member.evidence[field]["state"] not in CONFLICTS
                for field in required
            )
        ]
        for member in eligible:
            certified[member.semantic_id][member.key] = key
        semantics = sorted({member.semantic_id for member in eligible})
        pairs = [
            (first, later)
            for first, later in combinations(semantics, 2)
            if _pair_supported(first, later, origins)
        ]
        participants = {semantic for pair in pairs for semantic in pair}
        for member in eligible:
            member.convergence = int(member.semantic_id in participants)
        records.append(
            {
                "entity_key": list(key),
                "reason": "CONFLICTING_COMPONENTS"
                if conflict
                else (
                    "DISTINCT_CERTIFIED_FOOTPRINTS"
                    if pairs
                    else "INSUFFICIENT_DISTINCT_FOOTPRINTS"
                ),
                "required_fields": list(required),
                "member_keys": [
                    _key(*member.key) for member in sorted(members, key=lambda m: m.key)
                ],
                "eligible_member_keys": [
                    _key(*member.key)
                    for member in sorted(eligible, key=lambda m: m.key)
                ],
                "qualifying_pairs": [
                    [first.hex(), second.hex()] for first, second in pairs
                ],
                "footprints": [
                    {**asdict(origins[key]), "semantic_id": key.hex()}
                    for key in semantics
                    if key in origins
                ],
                "convergence": int(bool(pairs)),
            }
        )
    return records, certified


def _key(execution: bytes, rank: int) -> Row:
    return {"request_execution_id": execution.hex(), "pelias_rank": rank}


def _representation_agreement(
    links: Sequence[Row],
    scores: Sequence[CandidateScore],
    certified: Mapping[bytes, dict[tuple[bytes, int], tuple[str, ...]]],
) -> dict[str, int]:
    roles = {
        role: sorted(
            {
                link["query_semantic_id"]
                for link in links
                if link["representation"] == role
            }
        )
        for role in ("STANDARD", "NATIVE")
    }
    counts = Counter(score.semantic_id for score in scores)
    outcomes: Counter[str] = Counter()
    for std, native in product(roles["STANDARD"], roles["NATIVE"]):
        a, b = certified.get(std, {}), certified.get(native, {})
        keys_a, keys_b = set(a.values()), set(b.values())
        if std == native:
            label = "SHARED_SEMANTIC_IDENTITY"
        elif keys_a & keys_b:
            label = "CERTIFIED_COMMON_ENTITY"
        elif (
            keys_a
            and keys_b
            and len(a) == counts[std]
            and len(b) == counts[native]
            and {key[:3] for key in keys_a} == {key[:3] for key in keys_b}
        ):
            label = "COMPARABLE_DISTINCT_ENTITIES"
        else:
            label = "INSUFFICIENT_EVIDENCE"
        outcomes[label] += 1
    return dict(sorted(outcomes.items()))


@dataclass
class ScoredRow:
    candidates: list[CandidateScore]
    convergence: list[Row]
    agreements: dict[str, int]


def score_row(
    row: Row,
    links: Sequence[Row],
    candidates: Mapping[bytes, Sequence[Row]],
    evidence: Evidence,
) -> ScoredRow:
    anchors = _context(row, evidence)
    executions: dict[bytes, bytes] = {}
    for link in links:
        execution = link["request_execution_id"]
        if link["processing_status"] == Status.CANDIDATES_RETURNED:
            semantic = link["query_semantic_id"]
            if (
                execution is None
                or executions.setdefault(execution, semantic) != semantic
            ):
                raise DeliveryError("STAGE13_ROW_EXECUTION_BINDING_INVALID")
    scores = [
        _evaluate(feature, semantic, evidence, anchors)
        for execution, semantic in sorted(executions.items())
        for feature in candidates[execution]
    ]
    convergence, certified = _convergence(scores, evidence)
    return ScoredRow(
        sorted(scores, key=lambda score: score.order),
        convergence,
        _representation_agreement(links, scores, certified),
    )
