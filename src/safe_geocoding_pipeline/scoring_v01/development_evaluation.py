"""Paired evaluation of a verified, synthetic-only Stage 12 B2 final publication."""

from collections.abc import Callable, Iterator
import json
import os
import stat
from pathlib import Path

from ..delivery_v01.inputs import DeliveryError, Row, reject_holdout
from ..delivery_v01.model import Status
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_b2_publication as publication
from ..preprocessing.stages.s10_query_input import AcceptedInputs
from ..preprocessing.stages.s11_semantic_input import Inputs
from ..preprocessing.stages.s12_b2_evidence import Records
from ..preprocessing.stages.s12_b2_lineage import LineageProjection
from . import development, evaluation, policy, stream_evaluation
from .primary import verify_plan

VERSION = "STAGE13_SYNTHETIC_B2_PAIRED_EVALUATION_V1"
LABELS_VERSION = "STAGE13_SYNTHETIC_B2_RELEVANCE_V1"
PLAN_VERSION = "STAGE13_SYNTHETIC_B2_EVALUATION_PLAN_V1"
MAX_FIXTURE_DOCUMENT_BYTES = 8 * 2**20


def _fixture_document(path: Path, expected_sha: str) -> Row:
    """Admit each fixture label or plan file within an 8 MiB read budget."""
    reject_holdout(path)
    reject_holdout(path.resolve(strict=True))
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        if (
            not stat.S_ISREG(before.st_mode)
            or stat.S_IMODE(before.st_mode) != 0o600
            or before.st_size > MAX_FIXTURE_DOCUMENT_BYTES
        ):
            raise DeliveryError("STAGE13_EVAL_FIXTURE_DOCUMENT_LIMIT")
        with os.fdopen(fd, "rb", closefd=False) as handle:
            raw = handle.read(MAX_FIXTURE_DOCUMENT_BYTES + 1)
        after = os.fstat(fd)
        if (
            len(raw) != before.st_size
            or len(raw) > MAX_FIXTURE_DOCUMENT_BYTES
            or (
                before.st_dev,
                before.st_ino,
                before.st_size,
                before.st_mtime_ns,
                before.st_ctime_ns,
            )
            != (
                after.st_dev,
                after.st_ino,
                after.st_size,
                after.st_mtime_ns,
                after.st_ctime_ns,
            )
        ):
            raise DeliveryError("STAGE13_EVAL_FIXTURE_DOCUMENT_CHANGED")
    finally:
        os.close(fd)
    if b2.sha(raw).hex() != expected_sha:
        raise DeliveryError("STAGE13_EVAL_INPUT_HASH_MISMATCH")
    result: Row = json.loads(raw)
    return result


def _scratch_separation(
    scratch: Path, evaluation_scratch: Path, originals: tuple[Path, ...]
) -> None:
    """Refuse writes under or above pinned input roots before creating scratch."""
    targets = (scratch.resolve(), evaluation_scratch.resolve())
    for path in (scratch, evaluation_scratch):
        reject_holdout(path)
        reject_holdout(path.resolve())
    pairs = [(targets[0], targets[1])]
    for target in targets:
        pairs.extend((target, original.resolve()) for original in originals)
    if any(a == b or a in b.parents or b in a.parents for a, b in pairs):
        raise DeliveryError("STAGE13_EVAL_SCRATCH_OVERLAP")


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


def _evaluation_inputs(
    reader: publication.ArtifactReader,
    lineage: LineageProjection,
    stage10: Inputs,
    labels_path: Path,
    labels_sha256: str,
    plan_path: Path,
    plan_sha256: str,
    expected_n_decision_sha256: str,
    *,
    bounded: bool = False,
) -> tuple[Row, Row, Row, list[int]]:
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
    read = _fixture_document if bounded else evaluation._read_json
    labels = read(labels_path, labels_sha256)
    plan = read(plan_path, plan_sha256)
    for document, version in ((labels, LABELS_VERSION), (plan, PLAN_VERSION)):
        if document["version"] != version or any(
            document.get(key) != value for key, value in expected.items()
        ):
            raise DeliveryError("STAGE13_EVAL_LABEL_OR_PLAN_BINDING_INVALID")

    depths = evaluation._top_depths(plan, reader.observation.size)
    verify_plan(plan["primary_queries"], reader.catalog.family_mapback())
    return expected, labels, plan, depths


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
    expected, labels, plan, depths = _evaluation_inputs(
        reader,
        lineage,
        stage10,
        labels_path,
        labels_sha256,
        plan_path,
        plan_sha256,
        expected_n_decision_sha256,
    )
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


def compare_development_fixture_streaming(
    reader: publication.ArtifactReader,
    *,
    lineage: LineageProjection,
    stage10: Inputs,
    stage10_root: Path,
    stage11_root: Path,
    records: Records,
    expected_n_decision_sha256: str,
    scratch: Path,
    evaluation_scratch: Path,
    labels_path: Path,
    labels_sha256: str,
    plan_path: Path,
    plan_sha256: str,
    scored_writer: Callable[[development.DevelopmentRow], None],
    request_writer: Callable[[Row], None],
    source_writer: Callable[[Row], None],
) -> Row:
    """Consume verified fixture rows with the same metrics and disk-backed joins.

    Callbacks stage provisional data. Publish it only after successful return
    and the caller's independent reopening. Label and plan files retain their existing
    pinned JSON format with an 8 MiB ceiling per fixture document. The iterable
    accumulator accepts larger overall populations without monolithic JSON. This adapter does not authorize real data admission.
    """
    expected, labels, plan, depths = _evaluation_inputs(
        reader,
        lineage,
        stage10,
        labels_path,
        labels_sha256,
        plan_path,
        plan_sha256,
        expected_n_decision_sha256,
        bounded=True,
    )

    from .registered import FinalProjection

    projection = FinalProjection(
        reader,
        lineage,
        stage10,
        stage10_root,
        stage11_root,
        records,
        expected_n_decision_sha256,
        reader.expected_hash.hex(),
        reader.manifest["publication_bindings"]["profile_sha256"],
        reader.observation.size,
    )
    _scratch_separation(
        scratch,
        evaluation_scratch,
        (*projection.originals(), labels_path, plan_path),
    )

    def rankings() -> Iterator[evaluation.SourceRanking]:
        for row in development.score_development_fixture(
            reader,
            lineage=lineage,
            stage10=stage10,
            stage10_root=stage10_root,
            stage11_root=stage11_root,
            records=records,
            expected_n_decision_sha256=expected_n_decision_sha256,
            scratch=scratch,
        ):
            ranked = _ranking(row)
            scored_writer(row)
            yield ranked

    return stream_evaluation.compare_stream(
        rankings(),
        labels["labels"],
        plan["primary_queries"],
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
        scratch=evaluation_scratch,
        request_writer=request_writer,
        source_writer=source_writer,
        expected_sources=reader.catalog.binding["source_count"],
        population_scope=b2.SYNTHETIC,
    )
