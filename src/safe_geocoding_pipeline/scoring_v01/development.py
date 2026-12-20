"""Consume DEVELOPMENT-shaped Stage 12 B2 fixtures through the Stage 13 policy.

The caller supplies the existing full scientific reopener through ArtifactReader.
This entry point admits synthetic inputs only. It never uses the v0.1 fixture
sidecar or its ISO fixture codebook.
"""

from __future__ import annotations

# mypy: disallow-untyped-calls=False

from collections.abc import Generator, Iterator
from contextlib import closing
from dataclasses import dataclass
from itertools import groupby, zip_longest
from pathlib import Path
from typing import cast

import duckdb

from ..delivery_v01.inputs import DeliveryError, Row, reject_holdout
from ..delivery_v01.model import Status
from ..preprocessing.stages import s09_reference_contract as reference
from ..preprocessing.stages import s10_query_io as stage10_io
from ..preprocessing.stages.s10_query_input import AcceptedInputs
from ..preprocessing.stages import s11_semantic_contract as stage11
from ..preprocessing.stages import s11_semantic_input as stage11_input
from ..preprocessing.stages import s11_semantic_io as stage11_io
from ..preprocessing.stages import s11_semantic_publication as stage11_pub
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_b2_publication as publication
from ..preprocessing.stages import s12_retrieval_contract as retrieval
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages.s10_query_contexts import sql_rows
from ..preprocessing.stages.s12_b2_catalog import Catalog, ChannelRows
from ..preprocessing.stages.s12_b2_evidence import Records
from ..preprocessing.stages.s12_b2_lineage import LineageProjection
from . import policy


@dataclass(frozen=True)
class DevelopmentRow:
    source: Row
    links: tuple[Row, ...]
    stage12_executions: dict[bytes, Row]
    reference_attempts: tuple[Row, ...]
    score: policy.ScoredRow
    binding: Row


def synthetic_lineage_files_sha256(accepted: AcceptedInputs) -> str:
    """Bind the physical fixture relations in the transitive Stage 11 input."""
    if accepted.binding != {"SYNTHETIC_ONLY": True}:
        raise DeliveryError("STAGE13_DEVELOPMENT_FIXTURE_ONLY")
    inventory = {}
    for relation, paths in accepted.paths.items():
        digests = []
        for path in paths:
            reject_holdout(path)
            if path.resolve(strict=True) != path:
                raise DeliveryError("STAGE13_DEVELOPMENT_FIXTURE_PATH_INVALID")
            stage11_io.private(path)
            digests.append(stage11.sha256_file(path))
        inventory[relation] = digests
    return b2.digest(inventory)


def _verify_lineage_files(
    lineage: LineageProjection, stage10: stage11_input.Inputs
) -> None:
    if synthetic_lineage_files_sha256(lineage.accepted) != stage10.binding.get(
        "lineage_files_sha256"
    ):
        raise DeliveryError("STAGE13_DEVELOPMENT_LINEAGE_FILES_CHANGED")


def _verify_interpretation(lineage: LineageProjection) -> None:
    if (
        b2.digest(lineage.interpretation) != lineage.binding["interpretation_sha256"]
        or b2.digest(lineage.binding) != lineage.binding_sha256
    ):
        raise DeliveryError("STAGE13_DEVELOPMENT_INTERPRETATION_CHANGED")


def _binding(
    reader: publication.ArtifactReader,
    lineage: LineageProjection,
    stage10: stage11_input.Inputs,
    stage10_root: Path,
    stage11_root: Path,
    records: Records,
    expected_n_decision_sha256: str,
) -> Row:
    manifest = reader.manifest
    if (
        manifest["population_scope"] != b2.SYNTHETIC
        or reader.catalog.binding["population_scope"] != b2.SYNTHETIC
        or lineage.population_scope != b2.SYNTHETIC
        or stage10.binding.get("binding_version") != "SYNTHETIC_ONLY"
    ):
        raise DeliveryError("STAGE13_DEVELOPMENT_FIXTURE_ONLY")
    if manifest["kind"] != b2.SYNTHETIC + "_" + publication.FINAL:
        raise DeliveryError("STAGE13_REQUIRES_OPERATIONAL_N_PROJECTION")

    _verify_interpretation(lineage)
    _verify_lineage_files(lineage, stage10)
    reader.catalog.verify()
    catalog_binding = reader.catalog.binding
    upstream = stage11_pub.validate_terminal(
        stage11_root, catalog_binding["manifest_sha256"], True
    )
    stage11_relations = {
        relation["name"]: relation for relation in upstream["relations"]
    }
    if (
        upstream["input_binding"] != stage10.binding
        or upstream["input_binding_sha256"] != stage10.identifier.hex()
        or upstream["logical_sha256"] != catalog_binding["dataset_sha256"]
        or stage11_relations["semantic_request"]["logical_sha256"]
        != catalog_binding["semantic_sha256"]
        or stage11_relations["hypothesis_request_map"]["logical_sha256"]
        != catalog_binding["map_sha256"]
    ):
        raise DeliveryError("STAGE13_DEVELOPMENT_STAGE11_BINDING_INVALID")
    relations = {
        relation["name"]: relation for relation in stage10.binding["relations"]
    }
    if (
        stage10_io.validate_relation(stage10_root, relations["query_hypothesis"])
        != stage10.hypotheses
        or stage10_io.validate_relation(
            stage10_root, relations["query_family_decision"]
        )
        != stage10.decisions
    ):
        raise DeliveryError("STAGE13_DEVELOPMENT_STAGE10_BINDING_INVALID")
    stored = manifest["publication_bindings"]
    decision = b2.parse(
        storage.read(reader.root / "N_decision.json"), "stage12_n_decision_b2_v1"
    )
    retained = storage.metadata(storage.read(reader.root / "campaign.json"))
    window = records.get(stored["window_plan_sha256"], "window_plan")
    calibration = records.get(window["calibration_plan_sha256"], "calibration_plan")
    if (
        calibration["lineage_binding_sha256"] != lineage.binding_sha256
        or lineage.accepted.context_binding != stage10.identity_arguments[0]
        or lineage.accepted.identifier != stage10.identity_arguments[1]
    ):
        raise DeliveryError("STAGE13_DEVELOPMENT_LINEAGE_BINDING_INVALID")
    n = decision["result_limit"]
    retrieval_policy = list(publication.relation_rows(reader.root, "retrieval_policy"))
    policy_id = retrieval.policy(n)["retrieval_policy_id"].hex()
    if (
        b2.digest(decision) != stored["owner_freeze_sha256"]
        or stored["owner_freeze_sha256"] != expected_n_decision_sha256
        or records.raw(expected_n_decision_sha256) != b2.canonical(decision)
        or decision["decision"] != "SELECTED"
        or reader.observation.size != n
        or retained["plan"]["result_limit"] != n
        or decision["retrieval_policy_id"] != policy_id
        or stored["retrieval_policy_id"] != policy_id
        or retrieval_policy != [retrieval.policy(n)]
        or manifest["planned"] != reader.catalog.binding["semantic_count"]
    ):
        raise DeliveryError("STAGE13_OPERATIONAL_N_BINDING_INVALID")
    reader.validate()
    lineage.validate()
    if any(
        observed != (semantic["query_semantic_id"] if semantic else None)
        for observed, semantic in zip_longest(reader.ids(), reader.catalog.semantics())
    ):
        raise DeliveryError("STAGE13_DEVELOPMENT_REQUEST_TOTALITY")

    return {
        "population_scope": b2.SYNTHETIC,
        "projection_kind": manifest["kind"],
        "stage12_manifest_sha256": reader.expected_hash.hex(),
        "stage11_manifest_sha256": catalog_binding["manifest_sha256"],
        "result_limit": n,
        "catalog_sha256": reader.catalog.file_sha256,
        "stage10_input_sha256": stage10.identifier.hex(),
        "lineage_binding_sha256": lineage.binding_sha256,
        **{
            key: stored[key]
            for key in (
                "response_projection_id",
                "candidate_relation_sha256",
                "schema_sha256",
                "owner_freeze_sha256",
                "retrieval_policy_id",
                "profile_sha256",
                "observation_binding_id",
                "campaign_id",
                "campaign_closure_sha256",
                "window_closure_sha256",
            )
        },
    }


def _row_links(
    db: duckdb.DuckDBPyConnection,
    stage10: stage11_input.Inputs,
    catalog: Catalog,
    source: Row,
    entries: Iterator[Row],
    compact: Iterator[Row],
) -> tuple[Row, ...]:
    links = []
    fields = ("source_file", "source_logical_record_number", "id")
    for entry, retained in zip_longest(entries, compact):
        if (
            entry is None
            or retained is None
            or any(source[key] != retained.get(key) for key in fields)
            or source["source_file_sha256"].hex() != retained.get("source_file_sha256")
        ):
            raise DeliveryError("STAGE13_DEVELOPMENT_SOURCE_MAP_INVALID")
        decision = entry["decision"]
        occurrence = entry["occurrence"]
        if decision is None:
            if occurrence is not None or retained["query_context_id"] is not None:
                raise DeliveryError("STAGE13_DEVELOPMENT_OCCURRENCE_MAP_INVALID")
            continue
        stage10_io.validate_values(decision, "query_family_decision")
        stage10_io.check_identity(
            decision, "query_family_decision", *stage10.identity_arguments
        )
        if decision["stage08_representation"] != retained["representation"] or any(
            decision[key] != retained[key]
            for key in (
                "query_context_id",
                "family",
                "hypothesis_id",
            )
        ):
            raise DeliveryError("STAGE13_DEVELOPMENT_FAMILY_MAP_INVALID")
        semantic = retained["query_semantic_id"]
        # The verified Stage 11 mapping was already validated by Catalog.build
        # against the exact upstream hypothesis intent. Recheck the admitted
        # hypothesis from these Stage 10 files against the retained Stage 11 ID.
        if semantic is not None:
            hypothesis = db.execute(
                "select intent, selection_status from h where hypothesis_id=?",
                [decision["hypothesis_id"]],
            ).fetchone()
            if hypothesis is None:
                raise DeliveryError("STAGE13_DEVELOPMENT_HYPOTHESIS_MAP_INVALID")
            if stage11.project(*hypothesis) != catalog.core(semantic):
                raise DeliveryError("STAGE13_DEVELOPMENT_HYPOTHESIS_MAP_INVALID")
        links.append(
            {
                **decision,
                "representation": retained["representation"],
                "stage08_source_row_ordinal": occurrence["stage08_source_row_ordinal"],
                "stage08_representation_ordinal": occurrence[
                    "stage08_representation_ordinal"
                ],
                "query_semantic_id": semantic,
                "upstream_channels": ChannelRows(
                    catalog.db, retained["query_context_id"]
                ),
            }
        )
    return tuple(links)


def _component_evidence(
    lineage: LineageProjection,
    source: Row,
    links: tuple[Row, ...],
    candidates: list[Row],
) -> policy.Evidence:
    _verify_interpretation(lineage)
    interpretation = lineage.interpretation
    candidate_levels = interpretation["candidate_levels"]
    source_levels = interpretation["source_levels"]

    def aligned(source_field: str, candidate_field: str) -> bool:
        level = source_levels[source_field]
        return bool(level != "UNKNOWN" and level == candidate_levels[candidate_field])

    country, _ = lineage.country(source["stage03_clean_country_iso_code"])
    codes = {}
    if interpretation["country_namespace"] != "UNKNOWN":
        for candidate in candidates:
            raw = candidate["country_a"]
            if raw:
                code = reference.normalize(reference.ISO_NORM, raw)
                alpha2, bound_code = lineage.country(code)
                if alpha2 and bound_code == code:
                    codes[code] = alpha2

    parser = []
    mapped = {"PARSER_ROAD": "street", "PARSER_HOUSE_NUMBER": "house"}
    exact_ids = sorted({link["stage06_exact_candidate_id"] for link in links})
    for exact_id in exact_ids:
        for component in sql_rows(
            lineage.db,
            "select * from parser_component_evidence where stage06_exact_candidate_id=? "
            "order by stage08_component_ordinal",
            [exact_id],
        ):
            field = mapped.get(component["stage08_safe_parser_evidence_component"])
            if field and component["stage08_label_mapping_status"] == "MAPPED":
                pointer = (
                    f"stage08:{exact_id.hex()}:{component['stage08_component_ordinal']}"
                )
                parser.append(
                    policy.Assertion(
                        field,
                        component["stage08_raw_libpostal_value"],
                        pointer,
                        pointer,
                        ("source_row",),
                        "PARSER",
                        country,
                    )
                )
    return policy.Evidence(
        assertions=tuple(parser),
        admin_level="region" if aligned("region", "region") else None,
        locality_aligned=aligned("city", "locality"),
        candidate_country_codes=codes,
        resolved_source_country=country,
    )


def _reference_attempts(lineage: LineageProjection, source: Row) -> tuple[Row, ...]:
    # The compact B2 catalog's channel stream only includes actual witnesses.
    # Preserve the typed Stage 9 attempts, including missing or non-evaluable
    # records, without loading every member of an external reference match set.
    return tuple(
        sql_rows(
            lineage.db,
            """select o.stage08_representation, e.*
           from stage08_occurrence o join b2_evidence e using(stage06_exact_candidate_id)
           where o.stable_source_row_id_v1=? and (
               (e.evidence_scope='SOURCE_ROW' and e.stable_source_row_id_v1=o.stable_source_row_id_v1)
               or (e.evidence_scope='PARSER_CANDIDATE' and e.stable_source_row_id_v1 is null)
           )
           order by o.stage08_representation, e.evidence_id""",
            [source["stable_source_row_id_v1"]],
        )
    )


def _score_source(
    reader: publication.ArtifactReader,
    lineage: LineageProjection,
    source: Row,
    links: tuple[Row, ...],
    binding: Row,
) -> DevelopmentRow:
    """Score one admitted source using the unchanged evidence policy.

    This is the common transformation, not an admission API. Its caller owns
    scope/permission checks, complete upstream joins, and terminal reopening.
    Only one source's linked executions and candidates are retained at a time.
    The binding is preserved verbatim; this function never relabels provenance.
    """
    executions, candidates = {}, {}
    scoring_links = []
    for link in links:
        semantic = link["query_semantic_id"]
        if semantic is None:
            link.update(
                request_execution_id=None,
                processing_status=Status.NO_ELIGIBLE_QUERY,
            )
        else:
            if semantic not in executions:
                execution = cast(Row, reader.execution(semantic))
                projection, _ = reader.read(semantic)
                key = bytes.fromhex(execution["request_execution_id"])
                if (
                    execution["query_semantic_id"] != semantic.hex()
                    or execution["retrieval_policy_id"]
                    != binding["retrieval_policy_id"]
                    or execution["candidate_count"] != len(projection.candidates)
                    or len(projection.candidates) > binding["result_limit"]
                ):
                    raise DeliveryError("STAGE13_DEVELOPMENT_CANDIDATE_BINDING_INVALID")
                executions[semantic] = execution
                candidates[key] = projection.candidates
            key = bytes.fromhex(executions[semantic]["request_execution_id"])
            link.update(
                request_execution_id=key,
                processing_status=(
                    Status.CANDIDATES_RETURNED
                    if candidates[key]
                    else Status.NO_RETURNED_RESULT
                ),
            )
            scoring_links.append(link)
    evidence = _component_evidence(
        lineage,
        source,
        links,
        [candidate for hits in candidates.values() for candidate in hits],
    )
    return DevelopmentRow(
        source,
        links,
        executions,
        _reference_attempts(lineage, source),
        policy.score_row(source, scoring_links, candidates, evidence),
        binding,
    )


def score_development_fixture(
    reader: publication.ArtifactReader,
    *,
    lineage: LineageProjection,
    stage10: stage11_input.Inputs,
    stage10_root: Path,
    stage11_root: Path,
    records: Records,
    expected_n_decision_sha256: str,
    scratch: Path,
) -> Generator[DevelopmentRow]:
    """Stage 13 entry point for an independently pinned, synthetic B2 final artifact."""
    for path in (
        reader.root,
        reader.catalog.path,
        records.root,
        scratch,
        stage10_root,
        stage11_root,
        *stage10.hypotheses,
        *stage10.decisions,
        *(path for paths in lineage.accepted.paths.values() for path in paths),
    ):
        reject_holdout(path)
        reject_holdout(path.resolve())
    binding = _binding(
        reader,
        lineage,
        stage10,
        stage10_root,
        stage11_root,
        records,
        expected_n_decision_sha256,
    )
    storage.reserve(scratch)
    with closing(stage11_io.connect(scratch, memory="64MB", threads=1)) as db:
        lineage.accepted.register_views(db)
        stage10.register(db)
        stage11_input.validate(stage10, db)
        # Inputs.register intentionally narrows decisions for Stage 11. Read
        # the same schema-checked full relation for the additional Stage 13 FK.
        db.execute(
            "create view full_d as select * from "
            + stage11_io.parquet_sql(stage10.decisions)
        )
        rows = sql_rows(
            db,
            """
            select s as source,
                case when o.stable_source_row_id_v1 is not null then o end as occurrence,
                case when d.family_decision_id is not null then d end as decision
            from source_candidate_map s
            left join stage08_occurrence o using(stable_source_row_id_v1)
            left join full_d d on d.stable_source_row_id_v1=o.stable_source_row_id_v1
                and d.stage08_representation=o.stage08_representation
                and d.stage06_exact_candidate_id=o.stage06_exact_candidate_id
            order by s.stable_source_row_id_v1, d.query_context_id, d.family
        """,
        )
        originals = groupby(
            rows, lambda row: row["source"]["stable_source_row_id_v1"].hex()
        )
        compact = groupby(
            reader.catalog.family_mapback(), lambda row: row["stable_source_row_id_v1"]
        )
        seen_decisions = 0
        for expected, observed in zip_longest(originals, compact):
            if expected is None or observed is None or expected[0] != observed[0]:
                raise DeliveryError("STAGE13_DEVELOPMENT_SOURCE_MAP_INVALID")
            entries = list(expected[1])  # At most six decisions per representation.
            source = entries[0]["source"]
            links = _row_links(
                db, stage10, reader.catalog, source, iter(entries), observed[1]
            )
            seen_decisions += len(links)
            yield _score_source(reader, lineage, source, links, binding)
        if seen_decisions != stage10.population["decisions"]:
            raise DeliveryError("STAGE13_DEVELOPMENT_FAMILY_TOTALITY")
        reader.validate()
        lineage.validate()
        _verify_lineage_files(lineage, stage10)
        _verify_interpretation(lineage)
