"""Publish inspectable Stage 13 relations for a verified synthetic capture."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import fields
from pathlib import Path
from typing import Any

import pyarrow as pa

from ..delivery_v01 import run
from ..delivery_v01.inputs import (
    DeliveryError,
    Row,
    private_file,
    reject_holdout,
    source_name,
)
from ..delivery_v01.model import json_text
from ..preprocessing.stages import s11_semantic_contract as semantic
from ..preprocessing.stages import s12_retrieval_contract as c
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages.s02_harmonization import (
    NATIVE_ADDRESS_COLUMNS,
    STANDARD_ADDRESS_COLUMNS,
)
from . import artifact, policy

KEY = ("source_file", "source_logical_record_number", "stable_source_row_id_v1")
SourceKey = tuple[str, int, bytes]
ROW_KEY = [
    pa.field("source_file", pa.string(), nullable=False),
    pa.field("source_logical_record_number", pa.uint64(), nullable=False),
    pa.field("stable_source_row_id_v1", pa.binary(32), nullable=False),
]
RESULT_KEY = [
    pa.field("projection_id", pa.binary(32), nullable=False),
    pa.field("request_execution_id", pa.binary(32), nullable=False),
    pa.field("pelias_rank", pa.uint64(), nullable=False),
]
SCHEMAS = {
    "score_row": pa.schema(
        [
            *ROW_KEY,
            ("id", pa.large_string()),
            ("source_row_part", pa.string()),
            ("response_row_part", pa.string()),
            ("processing_status", pa.string()),
            ("reason", pa.string()),
            ("link_statuses_json", pa.large_string()),
            ("representation_agreement_json", pa.large_string()),
            ("candidate_count", pa.uint64()),
        ]
    ),
    "score_request_link": pa.schema(
        [
            *ROW_KEY,
            ("link_id", pa.binary(32)),
            ("representation", pa.string()),
            ("query_semantic_id", pa.binary(32)),
            ("request_execution_id", pa.binary(32)),
            ("response_sha256", pa.binary(32)),
            ("response_origin", pa.string()),
            ("processing_status", pa.string()),
            ("reason", pa.string()),
            ("attempts", pa.uint8()),
            ("response_map_part", pa.string()),
        ]
    ),
    "score_candidate": pa.schema(
        [
            *ROW_KEY,
            *RESULT_KEY,
            ("query_semantic_id", pa.binary(32)),
            ("candidate", pa.struct(list(c.schema("request_candidate")))),
            ("capture_evidence_json", pa.large_string()),
            ("response_origin", pa.string()),
            ("strong_contradictions", pa.uint8()),
            ("exact_points", pa.uint8()),
            ("independent_reference", pa.uint8()),
            ("convergence", pa.uint8()),
            ("evidence_tie_group", pa.uint64()),
            ("score_position", pa.uint64()),
            ("ordering_tuple_json", pa.string()),
            ("first_deciding_dimension", pa.string()),
        ]
    ),
    "score_candidate_link": pa.schema(
        [*ROW_KEY, *RESULT_KEY, ("link_id", pa.binary(32))]
    ),
    "score_evidence": pa.schema(
        [
            *ROW_KEY,
            *RESULT_KEY,
            ("field", pa.string()),
            ("state", pa.string()),
            ("reason", pa.string()),
            ("source_present", pa.bool_()),
            ("candidate_present", pa.bool_()),
            ("candidate_field", pa.string()),
            ("candidate_value", pa.large_string()),
            ("normalized_candidate_value", pa.large_string()),
            ("normalization", pa.string()),
            ("credited_assertion", pa.string()),
            ("exact_points", pa.uint8()),
            ("contradiction", pa.bool_()),
            ("assertions_json", pa.large_string()),
            ("reference_comparisons_json", pa.large_string()),
        ]
    ),
    "score_convergence": pa.schema(
        [
            *ROW_KEY,
            ("projection_id", pa.binary(32)),
            ("entity_key", pa.list_(pa.string())),
            ("reason", pa.string()),
            ("convergence", pa.uint8()),
            ("membership_json", pa.large_string()),
        ]
    ),
}


def _string_tuple(value: Any) -> tuple[str, ...]:
    if not isinstance(value, list) or any(
        type(text) is not str or not text for text in value
    ):
        raise DeliveryError("STAGE13_FIXTURE_EVIDENCE_SCHEMA_INVALID")
    return tuple(value)


def _entry(cls: Any, item: Row, list_fields: tuple[str, ...]) -> Any:
    if item.keys() != {field.name for field in fields(cls)}:
        raise DeliveryError("STAGE13_FIXTURE_EVIDENCE_SCHEMA_INVALID")
    return cls(
        **{k: _string_tuple(v) if k in list_fields else v for k, v in item.items()}
    )


def _source_key(row: Row) -> SourceKey:
    return (
        row["source_file"],
        row["source_logical_record_number"],
        row["stable_source_row_id_v1"],
    )


def _read_fixture_evidence(
    path: Path, expected_sha: str, offline_sha: str
) -> dict[SourceKey, policy.Evidence]:
    reject_holdout(path)
    resolved = path.resolve(strict=True)
    reject_holdout(resolved)
    private_file(path)
    raw = path.read_bytes()
    if c.sha(raw).hex() != expected_sha:
        raise DeliveryError("STAGE13_FIXTURE_EVIDENCE_HASH_MISMATCH")
    fixture = json.loads(raw)
    if (
        fixture["version"] != "STAGE13_TYPED_SYNTHETIC_EVIDENCE_V1"
        or fixture["offline_manifest_sha256"] != offline_sha
    ):
        raise DeliveryError("STAGE13_FIXTURE_EVIDENCE_BINDING_INVALID")
    entries: dict[SourceKey, policy.Evidence] = {}
    for item in fixture["rows"]:
        key = _source_key(
            {
                **item,
                "stable_source_row_id_v1": c.digest(
                    bytes.fromhex(item["stable_source_row_id_v1"])
                ),
            }
        )
        source_name(key[0])
        if type(key[1]) is not int or key[1] < 1:
            raise DeliveryError("STAGE13_FIXTURE_SOURCE_KEY_INVALID")
        if key in entries:
            raise DeliveryError("STAGE13_FIXTURE_ROW_DUPLICATE")
        assertions = tuple(
            _entry(policy.Assertion, a, ("ancestry",)) for a in item["assertions"]
        )
        witnesses = tuple(
            _entry(policy.Witness, w, ("ancestry",)) for w in item["witnesses"]
        )
        footprints = tuple(
            _entry(
                policy.Footprint,
                {**f, "semantic_id": c.digest(bytes.fromhex(f["semantic_id"]))},
                ("source_fields", "origins"),
            )
            for f in item["footprints"]
        )
        paths = [record.pointer for record in (*assertions, *witnesses)]
        admin = item["admin_level"]
        providers = item["provider_ancestry"]
        if (
            len(set(paths)) != len(paths)
            or any(not p.startswith("fixture:") for p in paths)
            or len({f.semantic_id for f in footprints}) != len(footprints)
            or any(
                a.field not in policy.WEIGHTS
                or a.kind not in {"SOURCE", "REFERENCE", "PARSER"}
                for a in assertions
            )
            or any(
                w.field not in policy.WEIGHTS
                or w.state
                not in {"SUPPORTED", "CONTRADICTED", "NOT_FOUND", "NOT_EVALUABLE"}
                for w in witnesses
            )
            or admin
            not in (
                None,
                "region",
                "county",
                "localadmin",
                "macrocounty",
                "macroregion",
            )
        ):
            raise DeliveryError("STAGE13_FIXTURE_EVIDENCE_SCHEMA_INVALID")
        entries[key] = policy.Evidence(
            assertions,
            witnesses,
            footprints,
            tuple(
                (name, _string_tuple(tokens))
                for name, tokens in sorted(providers.items())
            ),
            admin,
        )
    return entries


def _link_id(row: Row, link: Row) -> bytes:
    return c.sha(
        c.canonical(
            [
                "STAGE13_SOURCE_REPRESENTATION_LINK_V1",
                row["source_file"],
                row["source_logical_record_number"],
                row["stable_source_row_id_v1"].hex(),
                link["representation"],
                link["query_semantic_id"].hex(),
            ]
        )
    )


def _verify_footprints(
    row: Row,
    links: list[Row],
    footprints: tuple[policy.Footprint, ...],
    admitted: artifact.Admitted,
) -> None:
    if not footprints:
        return
    address_fields: dict[bytes, set[str]] = defaultdict(set)
    for link in links:
        role = link["representation"].lower()
        columns = (
            STANDARD_ADDRESS_COLUMNS if role == "standard" else NATIVE_ADDRESS_COLUMNS
        )
        mask = row[f"stage05_{role}_contributing_line_mask"]
        address_fields[link["query_semantic_id"]].update(
            column
            for column, present in zip(columns, mask, strict=True)
            if present == "1"
        )
    for footprint in footprints:
        if (
            not footprint.source_fields
            or set(footprint.source_fields) != address_fields.get(footprint.semantic_id)
            or footprint.address_text
            != semantic.decode_core(admitted.snapshot.requests[footprint.semantic_id])[
                "text"
            ]
        ):
            raise DeliveryError("STAGE13_FIXTURE_FOOTPRINT_LINK_INVALID")


def _projection(
    admitted: artifact.Admitted,
    original: Row,
    published: Row,
    rows: list[Row],
    links: list[Row],
    fixture: dict[SourceKey, policy.Evidence],
    *,
    observe: Callable[[Row, list[Row], policy.ScoredRow], None] | None = None,
) -> dict[str, list[Row]]:
    output: dict[str, list[Row]] = {name: [] for name in SCHEMAS}
    by_row: dict[SourceKey, list[Row]] = defaultdict(list)
    for link in links:
        by_row[_source_key(link)].append(link)
    projection_id = bytes.fromhex(admitted.projection["projection_id"])
    for row in rows:
        identity = {field: row[field] for field in KEY}
        source_key = _source_key(row)
        row_links = by_row.pop(source_key, [])
        row_evidence = fixture.pop(source_key, policy.Evidence())
        _verify_footprints(row, row_links, row_evidence.footprints, admitted)
        scored = policy.score_row(row, row_links, admitted.candidates, row_evidence)
        if observe is not None:
            observe(row, row_links, scored)
        by_execution: dict[bytes | None, list[bytes]] = defaultdict(list)
        output["score_row"].append(
            {
                **identity,
                "id": row["id"],
                "source_row_part": original["rows"]["path"],
                "response_row_part": published["rows"]["path"],
                "processing_status": row["processing_status"],
                "reason": row["reason"],
                "link_statuses_json": json_text(
                    dict(Counter(link["processing_status"] for link in row_links))
                ),
                "representation_agreement_json": json_text(scored.agreements),
                "candidate_count": len(scored.candidates),
            }
        )
        for link in row_links:
            link_id = _link_id(row, link)
            by_execution[link["request_execution_id"]].append(link_id)
            output["score_request_link"].append(
                {
                    **link,
                    "link_id": link_id,
                    "response_map_part": published["request_map"]["path"],
                }
            )
        previous = None
        tie_group = 0
        for position, score in enumerate(scored.candidates, 1):
            evidence_tuple = score.score
            order = score.order
            if previous is None or order[:4] != previous[:4]:
                tie_group += 1
            deciding = (
                "FIRST_IN_ROW"
                if previous is None
                else next(
                    field
                    for field, a, b in zip(
                        policy.ORDER_FIELDS, previous, order, strict=True
                    )
                    if a != b
                )
            )
            previous = order
            execution, rank = score.key
            result = {
                **identity,
                "projection_id": projection_id,
                "request_execution_id": execution,
                "pelias_rank": rank,
            }
            record = admitted.executions[score.semantic_id]
            output["score_candidate"].append(
                {
                    **result,
                    "query_semantic_id": score.semantic_id,
                    "candidate": score.feature,
                    "response_origin": admitted.projection["response_origin"],
                    "capture_evidence_json": json_text(record["evidence"]),
                    **dict(zip(policy.ORDER_FIELDS[:4], evidence_tuple, strict=True)),
                    "evidence_tie_group": tie_group,
                    "score_position": position,
                    "ordering_tuple_json": json_text(
                        [
                            *order[:4],
                            order[4].hex(),
                            order[5].hex(),
                            order[6],
                        ]
                    ),
                    "first_deciding_dimension": deciding,
                }
            )
            for link_id in sorted(by_execution[execution]):
                output["score_candidate_link"].append({**result, "link_id": link_id})
            for field_evidence in score.evidence.values():
                output["score_evidence"].append(
                    {
                        **result,
                        **field_evidence,
                        "assertions_json": json_text(field_evidence["assertions"]),
                        "reference_comparisons_json": json_text(
                            field_evidence["reference_comparisons"]
                        ),
                    }
                )
        for bucket in scored.convergence:
            output["score_convergence"].append(
                {
                    **identity,
                    "projection_id": projection_id,
                    **bucket,
                    "membership_json": json_text(bucket),
                }
            )
    expected_links = sum(
        len(admitted.candidates.get(link["request_execution_id"], ())) for link in links
    )
    if (
        by_row
        or len(output["score_row"]) != len(rows)
        or len(output["score_request_link"]) != len(links)
        or len(output["score_candidate_link"]) != expected_links
    ):
        raise DeliveryError("STAGE13_MAPBACK_COVERAGE_INVALID")
    return output


def execute(
    offline: Path,
    offline_sha: str,
    stage12: Path,
    stage12_sha: str,
    stage12_closure_sha: str,
    output: Path,
    *,
    fixture_path: Path | None = None,
    fixture_sha: str | None = None,
) -> Row:
    reject_holdout(output)
    if output.is_symlink() or output.exists():
        raise DeliveryError("STAGE13_REQUIRES_FRESH_OUTPUT_DIRECTORY")
    output = output.resolve()
    reject_holdout(output)
    for source in (offline, stage12):
        if output.is_relative_to(source.resolve()) or source.resolve().is_relative_to(
            output
        ):
            raise DeliveryError("STAGE13_REQUIRES_SEPARATE_OUTPUT")
    admitted = artifact.admit(
        offline, offline_sha, stage12, stage12_sha, stage12_closure_sha
    )
    if (fixture_path is None) != (fixture_sha is None):
        raise DeliveryError("STAGE13_FIXTURE_INPUT_REQUIRES_EXACT_BINDING")
    fixture = (
        _read_fixture_evidence(fixture_path, fixture_sha, offline_sha)
        if fixture_path is not None and fixture_sha is not None
        else {}
    )
    storage.reserve(output)
    receipts = []
    counts: Counter[str] = Counter()
    for name, original, rows, links, published in artifact.chunks(admitted):
        chunk = _projection(admitted, original, published, rows, links, fixture)
        prefix = (
            hashlib.sha256(name.encode()).hexdigest()
            + f"-{original['first_record']:016d}"
        )
        folder = output / prefix
        run._directory(folder)
        receipt: Row = {}
        for relation, schema in SCHEMAS.items():
            records = chunk[relation]
            part = folder / (relation + ".parquet")
            receipt[relation] = {
                "path": str(part.relative_to(output)),
                "sha256": run._write_parquet(part, records, schema),
                "records": len(records),
            }
            counts[relation] += len(records)
        receipts.append(
            {
                "first_record": original["first_record"],
                "source_file": name,
                "original_input_parts": {
                    key: original[key] for key in ("rows", "request_map")
                },
                "response_input_parts": {
                    key: published[key] for key in ("rows", "request_map")
                },
                "parts": receipt,
            }
        )
    if fixture:
        raise DeliveryError("STAGE13_FIXTURE_EVIDENCE_ORPHAN")
    input_binding = {
        "offline_manifest_sha256": offline_sha,
        "projection_id": admitted.projection["projection_id"],
        "stage12_closure_sha256": admitted.campaign["closure_sha256"],
        "stage12_source_manifests": admitted.source_manifest_hashes,
        "fixture_evidence_sha256": fixture_sha,
        "chunks": [
            {
                key: chunk[key]
                for key in (
                    "source_file",
                    "first_record",
                    "original_input_parts",
                    "response_input_parts",
                )
            }
            for chunk in receipts
        ],
    }
    # The manifest is the commit boundary. All six relations have been reopened.
    manifest = {
        "version": policy.VERSION,
        "scoring_contract_sha256": policy.CONTRACT_SHA256,
        "input_binding": input_binding,
        "input_binding_sha256": c.sha(c.canonical(input_binding)).hex(),
        "offline_root": str(admitted.snapshot.root),
        "offline_manifest_sha256": offline_sha,
        "stage12_root": str(admitted.root),
        "stage12_projection": admitted.projection,
        "stage12_profile": admitted.profile,
        "stage12_campaign": admitted.campaign,
        "stage12_workload_sha256": admitted.workload_sha256,
        "fixture_evidence_sha256": fixture_sha,
        "fixture_evidence_path": str(fixture_path.resolve()) if fixture_path else None,
        "policy_weights": policy.WEIGHTS,
        "parts": receipts,
        "counts": dict(counts),
    }
    run._publish_once(output / "manifest.json", manifest)
    return manifest
