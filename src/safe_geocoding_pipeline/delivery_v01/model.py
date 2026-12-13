from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from functools import cache
from pathlib import Path
from typing import Any

import pyarrow as pa

from ..preprocessing.stages import s11_semantic_contract as semantic
from ..preprocessing.stages import s12_retrieval_contract as retrieval
from ..preprocessing.stages.s01_schema import base_staging_schema
from ..preprocessing.stages.s02_harmonization import (
    NATIVE_ADDRESS_COLUMNS,
    STANDARD_ADDRESS_COLUMNS,
)
from ..preprocessing.stages.s03_cleaning import (
    CLEAN_DERIVED_COLUMNS,
    CLEAN_SOURCE_COLUMNS,
    clean_stage03_text,
)
from ..preprocessing.stages.s04_lowercase import (
    LOWER_OUTPUT_COLUMNS,
    lower_stage04_text,
)
from ..preprocessing.stages.s05_reconstruction import (
    STAGE05_DERIVED_COLUMNS,
    reconstruct_candidate,
    stage05_schema,
)
from ..preprocessing.stages.s07_country_eligibility import (
    ELIGIBILITY_MANIFEST_RELATIVE_PATH,
    EligibilityManifest,
    load_eligibility_manifest,
)
from ..preprocessing.stages.s10_query_contract import full_intent
from .inputs import (
    STAGE1_SCOPE,
    SYNTHETIC_SCOPE,
    SYNTHETIC_STAGE1_SCOPE,
    DeliveryError,
    GeneratedParquetSource,
    Row,
    Source,
)

VERSION = "safe_geocoding_source_delivery_v0.1"
QUERY_PROFILE = "v01_full_text_standard_and_native_selected_country_v1"
SYNTHETIC_SERVICE = "synthetic_fixture_geocoder_v1"
SINGLETON_POLICY = "decoded_utf8_singleton_v1"
SINGLETON_MAX_BYTES = 16 * 1024**2


class ResponseMode(StrEnum):
    SYNTHETIC = "SYNTHETIC"
    NONE = "NONE"
    REPLAYED_REAL = "REPLAYED_REAL"
    FRESH_SERVICE_CALL = "FRESH_SERVICE_CALL"


class Status(StrEnum):
    NO_ELIGIBLE_QUERY = "NO_ELIGIBLE_QUERY"
    NO_RETURNED_RESULT = "NO_RETURNED_RESULT"
    PROCESSING_FAILURE = "PROCESSING_FAILURE"
    NOT_YET_PROCESSED = "NOT_YET_PROCESSED"
    CANDIDATES_RETURNED = "CANDIDATES_RETURNED"
    UNKNOWN_DELIVERY = "UNKNOWN_DELIVERY"


CANDIDATE_SCHEMA = pa.struct(
    [
        pa.field("rank", pa.uint16(), nullable=False),
        pa.field("longitude", pa.float64(), nullable=False),
        pa.field("latitude", pa.float64(), nullable=False),
        pa.field("layer", pa.string(), nullable=False),
        pa.field("label", pa.string(), nullable=False),
    ]
)
ROW_SCHEMA = pa.schema(
    [
        *base_staging_schema(),
        *[
            pa.field(name, pa.string(), nullable=False)
            for name in (*CLEAN_DERIVED_COLUMNS, *LOWER_OUTPUT_COLUMNS)
        ],
        pa.field("stage03_cleaning_reasons", pa.string(), nullable=False),
        *[stage05_schema().field(name) for name in STAGE05_DERIVED_COLUMNS],
        pa.field("query_count", pa.uint8(), nullable=False),
        pa.field("processing_status", pa.string(), nullable=False),
        pa.field("reason", pa.string(), nullable=False),
        pa.field("response_mode", pa.string(), nullable=False),
    ]
)
LINK_SCHEMA = pa.schema(
    [
        *[
            base_staging_schema().field(name)
            for name in (
                "source_file",
                "source_logical_record_number",
                "stable_source_row_id_v1",
            )
        ],
        pa.field("representation", pa.string(), nullable=False),
        pa.field("query_semantic_id", pa.binary(32), nullable=False),
        pa.field("request_execution_id", pa.binary(32)),
        pa.field("processing_status", pa.string(), nullable=False),
        pa.field("reason", pa.string(), nullable=False),
        pa.field("response_origin", pa.string(), nullable=False),
        pa.field("geographic_candidates", pa.list_(CANDIDATE_SCHEMA), nullable=False),
    ]
)


@cache
def country_reference() -> EligibilityManifest:
    return load_eligibility_manifest(
        Path(__file__).resolve().parents[3] / ELIGIBILITY_MANIFEST_RELATIVE_PATH
    )


def normalized_country(clean_country: str) -> str | None:
    if (
        re.fullmatch(r"[A-Za-z]{2}", clean_country) is not None
        and clean_country.lower() in country_reference().valid_iso_alpha2_codes
    ):
        return clean_country.upper()
    return None


def validate_countries(countries: Sequence[str], *, allow_empty: bool = False) -> None:
    if (not countries and not allow_empty) or any(
        normalized_country(country) != country for country in countries
    ):
        raise DeliveryError("COUNTRY_ALLOWLIST_INVALID")


@dataclass(frozen=True)
class Plan:
    sources: tuple[Source, ...]
    scope: str
    response_mode: ResponseMode
    countries: tuple[str, ...]
    chunk_rows: int = 1024
    chunk_bytes: int = 8 * 1024 * 1024
    synthetic_limit: int = 2
    target_bytes: int = 8192
    synthetic_service: str = SYNTHETIC_SERVICE
    singleton_bytes: int | None = None

    def __post_init__(self) -> None:
        if self.response_mode in (
            ResponseMode.REPLAYED_REAL,
            ResponseMode.FRESH_SERVICE_CALL,
        ):
            raise DeliveryError("REAL_RESPONSE_MODES_UNAVAILABLE_IN_V01")
        if (self.scope, self.response_mode) not in (
            (SYNTHETIC_SCOPE, ResponseMode.SYNTHETIC),
            (SYNTHETIC_SCOPE, ResponseMode.NONE),
            (SYNTHETIC_STAGE1_SCOPE, ResponseMode.NONE),
            (STAGE1_SCOPE, ResponseMode.NONE),
        ):
            raise DeliveryError("RESPONSE_MODE_DOES_NOT_MATCH_INPUT_SCOPE")
        if not self.sources or len({s.source_file for s in self.sources}) != len(
            self.sources
        ):
            raise DeliveryError("SOURCE_SELECTION_INVALID")
        if self.scope == SYNTHETIC_STAGE1_SCOPE and any(
            not isinstance(source, GeneratedParquetSource) for source in self.sources
        ):
            raise DeliveryError("SYNTHETIC_PARQUET_REQUIRES_GENERATED_BYTES")
        validate_countries(self.countries, allow_empty=self.scope == STAGE1_SCOPE)
        if (
            min(
                self.chunk_rows,
                self.chunk_bytes,
                self.synthetic_limit,
                self.target_bytes,
            )
            <= 0
        ):
            raise DeliveryError("BOUNDS_MUST_BE_POSITIVE")
        if self.singleton_bytes is not None and (
            type(self.singleton_bytes) is not int
            or not self.chunk_bytes < self.singleton_bytes <= SINGLETON_MAX_BYTES
        ):
            raise DeliveryError("SINGLETON_BYTE_CEILING_INVALID")

    def singleton_policy(self) -> Row | None:
        if self.singleton_bytes is None:
            return None
        return {"version": SINGLETON_POLICY, "ceiling_bytes": self.singleton_bytes}

    def execution_settings(self) -> Row | None:
        if self.response_mode == ResponseMode.NONE:
            return None
        return {
            "mode": self.response_mode,
            "service": self.synthetic_service,
            "result_limit": self.synthetic_limit,
            "target_bytes": self.target_bytes,
        }


def json_text(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _digest_text(value: str) -> bytes:
    return hashlib.sha256(value.encode("utf-8")).digest()


@dataclass(frozen=True)
class Request:
    representation: str
    core: Mapping[str, Any]
    core_bytes: bytes
    semantic_id: bytes


def project(row: Row, countries: Sequence[str]) -> tuple[Row, list[Request]]:
    derived = dict(row)
    reasons = {}
    for name in CLEAN_SOURCE_COLUMNS:
        result = clean_stage03_text(row[name])
        derived[f"stage03_clean_{name}"] = result.value
        derived[f"stage04_lower_{name}"] = lower_stage04_text(result.value)
        if result.reason_codes:
            reasons[name] = result.reason_codes
    derived["stage03_cleaning_reasons"] = json_text(reasons)
    raw_country = derived["stage03_clean_country_iso_code"]
    country = normalized_country(raw_country)
    requests = []
    for role, columns in (
        ("standard", STANDARD_ADDRESS_COLUMNS),
        ("native", NATIVE_ADDRESS_COLUMNS),
    ):
        clean = reconstruct_candidate(
            [derived[f"stage03_clean_{name}"] for name in columns]
        )
        lower = reconstruct_candidate(
            [derived[f"stage04_lower_{name}"] for name in columns]
        )
        prefix = f"stage05_{role}"
        derived.update(
            {
                f"{prefix}_candidate_clean": clean.candidate,
                f"{prefix}_candidate_lower": lower.candidate,
                f"{prefix}_candidate_available": clean.available,
                f"{prefix}_contributing_line_count": clean.contributing_line_count,
                f"{prefix}_contributing_line_mask": clean.contributing_line_mask,
            }
        )
        if lower.available and country is not None and country in countries:
            core = semantic.project(
                full_intent(lower.candidate, country), "ALL_ELIGIBLE_CATALOG"
            )
            payload = semantic.core_bytes(core)
            requests.append(
                Request(role.upper(), core, payload, semantic.semantic_id(payload))
            )
    if not raw_country:
        derived["reason"] = "COUNTRY_MISSING"
    elif country is None:
        derived["reason"] = "COUNTRY_INVALID"
    elif country not in countries:
        derived["reason"] = "COUNTRY_OUTSIDE_QUERY_SCOPE"
    else:
        derived["reason"] = "EMPTY_ADDRESS"
    return derived, requests


def synthetic_execution_binding(plan: Plan, request: Request) -> tuple[bytes, Row]:
    settings = plan.execution_settings()
    assert settings is not None
    policy = retrieval.policy(plan.synthetic_limit)
    binding = {
        "identity_version": retrieval.IDENTITY,
        "query_semantic_id": request.semantic_id,
        "retrieval_policy_id": policy["retrieval_policy_id"],
        "materialization_contract_sha256": _digest_text(
            json_text([retrieval.MATERIALIZATION, plan.target_bytes, "GET"])
        ),
        "pelias_deployment_fingerprint": _digest_text(
            json_text([ResponseMode.SYNTHETIC, plan.synthetic_service])
        ),
        "index_data_identity": _digest_text("synthetic_fixture_index_v1"),
        "effective_behavior_id": _digest_text(
            json_text([retrieval.CONTRACT, settings, "NO_REQUEST_LANGUAGE_OVERRIDE"])
        ),
    }
    return retrieval.execution_id(binding), {
        key: value.hex() if isinstance(value, bytes) else value
        for key, value in binding.items()
    }


def synthetic_response(plan: Plan, request: Request) -> Row:
    try:
        _, target_sha = retrieval.materialize(
            request.core,
            request.semantic_id,
            retrieval.policy(plan.synthetic_limit),
            target_limit=plan.target_bytes,
        )
    except retrieval.Stage12Error as error:
        if str(error) != "REQUEST_TARGET_TOO_LARGE":
            raise
        return {
            "status": Status.PROCESSING_FAILURE,
            "reason": "REQUEST_TARGET_TOO_LARGE",
            "origin": ResponseMode.NONE,
            "target_sha256": None,
            "candidates": [],
        }

    status = Status.CANDIDATES_RETURNED
    reason = "SYNTHETIC_FIXTURE_POINT"
    candidates = [
        {
            "rank": 1,
            "longitude": 0.25,
            "latitude": -0.5,
            "layer": "address",
            "label": "Synthetic demonstration point",
        }
    ]
    if request.core["text"] == "fixture failure":
        status, reason, candidates = (
            Status.PROCESSING_FAILURE,
            "SYNTHETIC_FIXTURE_FAILURE",
            [],
        )
    elif request.core["text"] == "fixture no result":
        status, reason, candidates = (
            Status.NO_RETURNED_RESULT,
            "SYNTHETIC_FIXTURE_EMPTY",
            [],
        )
    return {
        "status": status,
        "reason": reason,
        "origin": ResponseMode.SYNTHETIC,
        "target_sha256": target_sha.hex(),
        "candidates": candidates,
    }


def row_status(links: Sequence[Row]) -> Status:
    if not links:
        return Status.NO_ELIGIBLE_QUERY
    states = {link["processing_status"] for link in links}
    for status in (
        Status.CANDIDATES_RETURNED,
        Status.PROCESSING_FAILURE,
        Status.UNKNOWN_DELIVERY,
        Status.NOT_YET_PROCESSED,
        Status.NO_RETURNED_RESULT,
    ):
        if status in states:
            return status
    raise DeliveryError("INVALID_REQUEST_OUTCOME")
