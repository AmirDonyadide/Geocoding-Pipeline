"""An explicitly typed fictional source for fine-component controls only.

No B2 path calls this adapter. The supplied synthetic record is defined to
have separate atomic civic, unit and street columns. Free text is ineligible.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b
from safe_geocoding_pipeline.scoring_v01 import evaluation as ev, policy
from safe_geocoding_pipeline.preprocessing.stages.s01_identity import (
    stable_source_row_id_v1,
)
from stage13_handoff import Row, encode, require, validate_key


@dataclass(frozen=True)
class TypedCard:
    snapshot: str
    occurrence: ev.SourceKey
    role: Literal["STANDARD", "NATIVE"]
    representation_id: bytes
    country: str
    locality: str
    region: str
    street: str
    civic: str
    unit: str
    interpretation: Literal["CIVIC", "AMBIGUOUS_UNIT", "RANGE"]


def anchors(
    source: Row, card: TypedCard, *, snapshot: str, expected_record_sha256: str
) -> policy.Evidence:
    """Bind the complete synthetic record before using its typed, scoped assertions."""
    validate_key(card.occurrence)
    validate_key(ev._source(source))
    role = card.role.lower()
    require(
        card.role in ("STANDARD", "NATIVE")
        and card.snapshot == snapshot
        and source["scope"] == b.SYNTHETIC
        and b.sha(encode(source)).hex() == expected_record_sha256
        and card.occurrence == ev._source(source)
        and stable_source_row_id_v1(source["source_file_sha256"], card.occurrence[1])
        == card.occurrence[2]
        and source[f"stage06_{role}_exact_candidate_id"] == card.representation_id
        and type(card.representation_id) is bytes
        and len(card.representation_id) == 32
        and source["stage03_clean_country_iso_code"] == card.country == "DE"
        and source["stage03_clean_city"] == card.locality
        and bool(card.locality.strip())
        and source["stage03_clean_region_in_country"] == card.region
        and bool(card.region.strip())
        and card.interpretation in ("CIVIC", "AMBIGUOUS_UNIT", "RANGE"),
        "TYPED_SCOPE",
    )
    b.validate_type(snapshot, "D")
    typed = source[f"fictional_typed_{role}"]
    require(
        typed
        == dict(
            street=card.street,
            civic=card.civic,
            unit=card.unit,
            interpretation=card.interpretation,
        )
        and all(type(value) is str for value in typed.values())
        and b.sha(encode(typed)) == card.representation_id,
        "TYPED_SOURCE",
    )
    assertions = []
    # No number extraction, suffix stripping or equivalence with a unit.
    for field, column in (("street", "street"), ("house", "civic")):
        if not typed[column].strip() or (
            field == "house" and card.interpretation != "CIVIC"
        ):
            continue
        pointer = f"fixture:{snapshot}:{expected_record_sha256}#/fictional_typed_{role}/{column}"
        assertions.append(
            policy.Assertion(
                field,
                typed[column],
                pointer,
                column,
                ("source_row",),
                "SOURCE",
                card.country,
            )
        )
    return policy.Evidence(
        assertions=tuple(assertions), admin_level="region", locality_aligned=True
    )
