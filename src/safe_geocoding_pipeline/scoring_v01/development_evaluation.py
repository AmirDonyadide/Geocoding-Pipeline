"""Paired evaluation of a verified, synthetic-only Stage 12 B2 final publication."""

from pathlib import Path

from ..delivery_v01.inputs import DeliveryError, Row
from ..delivery_v01.model import Status
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_b2_publication as publication
from ..preprocessing.stages.s10_query_input import AcceptedInputs
from ..preprocessing.stages.s11_semantic_input import Inputs
from ..preprocessing.stages.s12_b2_evidence import Records
from ..preprocessing.stages.s12_b2_lineage import LineageProjection
from . import development, evaluation, policy

VERSION = "STAGE13_SYNTHETIC_B2_PAIRED_EVALUATION_V1"
LABELS_VERSION = "STAGE13_SYNTHETIC_B2_RELEVANCE_V1"
PLAN_VERSION = "STAGE13_SYNTHETIC_B2_EVALUATION_PLAN_V1"


def _ranking(row: development.DevelopmentRow) -> evaluation.SourceRanking:
    source = evaluation._source(row.source)
    requests: dict[bytes, evaluation.Request] = {}
    for link in row.links:
        semantic = link["query_semantic_id"]
        if semantic is not None:
            execution = row.stage12_executions[semantic]
            request = evaluation.Request(
                semantic,
                link["request_execution_id"],
                link["processing_status"],
                evaluation._digest(execution["response_sha256"]),
            )
            if requests.setdefault(semantic, request) != request:
                raise DeliveryError("STAGE13_EVAL_EXECUTION_LINK_INVALID")

    tie_groups: dict[tuple[int, int, int, int], int] = {}
    hits = [
        evaluation.Hit(
            score.key,
            position,
            score.feature["raw_feature_sha256"],
            tie_groups.setdefault(score.score, len(tie_groups) + 1),
            score.score[0],
        )
        for position, score in enumerate(row.score.candidates, 1)
    ]
    status = (
        Status.CANDIDATES_RETURNED
        if hits
        else Status.NO_RETURNED_RESULT
        if requests
        else Status.NO_ELIGIBLE_QUERY
    )
    return evaluation.SourceRanking(source, status, requests, hits)


def compare_development_fixture(
    reader: publication.ArtifactReader,
    *,
    lineage: LineageProjection,
    stage10: Inputs,
    stage10_root: Path,
    stage11_root: Path,
    records: Records,
    expected_n_decision_sha256: str,
    scratch: Path,
    labels_path: Path,
    labels_sha256: str,
    plan_path: Path,
    plan_sha256: str,
) -> tuple[list[development.DevelopmentRow], Row]:
    """Run the existing B2 scorer and paired metrics using independently pinned labels.

    This finite fixture interface leaves rankings in memory for inspection. It
    consumes the entire verified scorer stream before returning any result.
    """
    if (
        reader.manifest["population_scope"] != b2.SYNTHETIC
        or reader.catalog.binding["population_scope"] != b2.SYNTHETIC
        or lineage.population_scope != b2.SYNTHETIC
        or type(lineage.accepted) is not AcceptedInputs
        or lineage.accepted.binding != {"SYNTHETIC_ONLY": True}
        or stage10.binding.get("binding_version") != "SYNTHETIC_ONLY"
    ):
        raise DeliveryError("STAGE13_DEVELOPMENT_FIXTURE_ONLY")

    expected = {
        "stage12_projection_id": reader.manifest["publication_bindings"][
            "response_projection_id"
        ],
        "stage12_manifest_sha256": reader.expected_hash.hex(),
        "stage11_manifest_sha256": reader.catalog.binding["manifest_sha256"],
        "n_decision_sha256": expected_n_decision_sha256,
    }
    labels = evaluation._read_json(labels_path, labels_sha256)
    plan = evaluation._read_json(plan_path, plan_sha256)
    for document, version in ((labels, LABELS_VERSION), (plan, PLAN_VERSION)):
        if document["version"] != version or any(
            document.get(key) != value for key, value in expected.items()
        ):
            raise DeliveryError("STAGE13_EVAL_LABEL_OR_PLAN_BINDING_INVALID")

    depths = evaluation._top_depths(plan, reader.observation.size)
    scored = list(
        development.score_development_fixture(
            reader,
            lineage=lineage,
            stage10=stage10,
            stage10_root=stage10_root,
            stage11_root=stage11_root,
            records=records,
            expected_n_decision_sha256=expected_n_decision_sha256,
            scratch=scratch,
        )
    )
    rankings: dict[evaluation.SourceKey, evaluation.SourceRanking] = {}
    for row in scored:
        ranked = _ranking(row)
        if ranked.source in rankings:
            raise DeliveryError("STAGE13_EVAL_DUPLICATE_SOURCE")
        rankings[ranked.source] = ranked
    if len(rankings) != reader.catalog.binding["source_count"]:
        raise DeliveryError("STAGE13_EVAL_RANKING_TOTALITY_INVALID")

    report = evaluation._compare_rankings(
        rankings,
        labels,
        plan,
        depths,
        {
            **expected,
            "version": VERSION,
            "population_scope": b2.SYNTHETIC,
            "fixture_result_limit": reader.observation.size,
            "scoring_contract_sha256": policy.CONTRACT_SHA256,
            "labels_sha256": labels_sha256,
            "plan_sha256": plan_sha256,
        },
    )
    return scored, report
