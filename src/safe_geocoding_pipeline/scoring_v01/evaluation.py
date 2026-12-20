"""Descriptive paired Stage 13 evaluation from independently labelled rankings."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import (
    Callable,
    Iterable,
    Mapping,
    MutableMapping,
    MutableSet,
    Sequence,
)
from dataclasses import dataclass, field
from fractions import Fraction
from pathlib import Path
from typing import Any, cast

from ..delivery_v01 import response_capture, response_snapshot
from ..delivery_v01.inputs import DeliveryError, Row, private_file, reject_holdout
from ..delivery_v01.model import Status
from ..preprocessing.stages import s12_retrieval_contract as contract
from . import artifact, delivery, policy

VERSION = "STAGE13_SYNTHETIC_PAIRED_EVALUATION_V1"
LABELS_VERSION = "STAGE13_SYNTHETIC_RELEVANCE_V1"
PLAN_VERSION = "STAGE13_SYNTHETIC_EVALUATION_PLAN_V1"
RELEVANT = "RELEVANT"
NOT_RELEVANT = "NOT_RELEVANT"
UNKNOWN = "UNKNOWN"
AMBIGUOUS = "AMBIGUOUS"
UNJUDGED = "UNJUDGED"
COMPLETE = {Status.CANDIDATES_RETURNED, Status.NO_RETURNED_RESULT}
SourceKey = delivery.SourceKey
CandidateKey = tuple[bytes, int]


def _digest(value: str) -> bytes:
    digest = contract.digest(bytes.fromhex(value))
    if digest.hex() != value:
        raise DeliveryError("STAGE13_EVAL_DIGEST_INVALID")
    return digest


def _source(record: Row, *, json_input: bool = False) -> SourceKey:
    name = record["source_file"]
    number = record["source_logical_record_number"]
    identity = record["stable_source_row_id_v1"]
    if type(number) is not int or number < 1:
        raise DeliveryError("STAGE13_EVAL_SOURCE_KEY_INVALID")
    return name, number, _digest(identity) if json_input else identity


def _source_record(source: SourceKey) -> Row:
    return dict(zip(delivery.KEY, (source[0], source[1], source[2].hex()), strict=True))


def _read_json(path: Path, expected_sha: str) -> Row:
    reject_holdout(path)
    reject_holdout(path.resolve(strict=True))
    private_file(path)
    raw = path.read_bytes()
    if contract.sha(raw) != _digest(expected_sha):
        raise DeliveryError("STAGE13_EVAL_INPUT_HASH_MISMATCH")
    return cast(Row, json.loads(raw))


@dataclass(frozen=True)
class Request:
    semantic: bytes
    execution: bytes | None
    status: str
    response_sha: bytes | None


@dataclass(frozen=True)
class Hit:
    key: CandidateKey
    position: int
    feature_sha: bytes
    evidence_tie: int
    conflicts: int


@dataclass
class SourceRanking:
    source: SourceKey
    status: str
    requests: dict[bytes, Request]
    hits: list[Hit]

    def by_request(self) -> dict[bytes, list[Hit]]:
        results: dict[bytes, list[Hit]] = defaultdict(list)
        for hit in self.hits:
            results[hit.key[0]].append(hit)
        return results


def _ranking_part(root: Path, part: Row, projection: bytes) -> list[SourceRanking]:
    receipts = part["parts"]
    rows = artifact.read_part(
        root, receipts["score_row"], delivery.SCHEMAS["score_row"]
    )
    links = artifact.read_part(
        root, receipts["score_request_link"], delivery.SCHEMAS["score_request_link"]
    )
    hits = artifact.read_part(
        root, receipts["score_candidate"], delivery.SCHEMAS["score_candidate"]
    )
    map_back = artifact.read_part(
        root, receipts["score_candidate_link"], delivery.SCHEMAS["score_candidate_link"]
    )
    by_source: dict[SourceKey, list[Row]] = defaultdict(list)
    by_candidate_source: dict[SourceKey, list[Row]] = defaultdict(list)
    ids: set[bytes] = set()
    for link in links:
        if link["link_id"] in ids:
            raise DeliveryError("STAGE13_EVAL_DUPLICATE_LINK")
        ids.add(link["link_id"])
        by_source[_source(link)].append(link)
    for hit in hits:
        by_candidate_source[_source(hit)].append(hit)
    actual_map = Counter(
        (
            _source(link),
            link["projection_id"],
            link["request_execution_id"],
            link["pelias_rank"],
            link["link_id"],
        )
        for link in map_back
    )
    expected_map: Counter[tuple[Any, ...]] = Counter()
    result = []
    for row in rows:
        source = _source(row)
        if source[0] != part["source_file"]:
            raise DeliveryError("STAGE13_EVAL_SOURCE_PART_INVALID")
        row_links = by_source.pop(source, [])
        requests: dict[bytes, Request] = {}
        by_execution: dict[bytes, list[Row]] = defaultdict(list)
        for link in row_links:
            request = Request(
                link["query_semantic_id"],
                link["request_execution_id"],
                link["processing_status"],
                link["response_sha256"],
            )
            if (
                request.status not in set(Status) - {Status.NO_ELIGIBLE_QUERY}
                or requests.setdefault(request.semantic, request) != request
                or (
                    request.execution is None
                    and request.status != Status.NOT_YET_PROCESSED
                )
            ):
                raise DeliveryError("STAGE13_EVAL_EXECUTION_LINK_INVALID")
            if request.execution is not None:
                by_execution[request.execution].append(link)
        if (
            json.loads(row["link_statuses_json"])
            != dict(Counter(lk["processing_status"] for lk in row_links))
            or (not requests) != (row["processing_status"] == Status.NO_ELIGIBLE_QUERY)
            or any(
                len({link["query_semantic_id"] for link in group}) != 1
                for group in by_execution.values()
            )
        ):
            raise DeliveryError("STAGE13_EVAL_LINK_TOTALITY_INVALID")
        candidates = []
        ranks: dict[bytes, list[int]] = defaultdict(list)
        for entry in by_candidate_source.pop(source, []):
            execution, rank = entry["request_execution_id"], entry["pelias_rank"]
            request_links = by_execution.get(execution, [])
            feature = entry["candidate"]
            if (
                entry["projection_id"] != projection
                or not request_links
                or execution != feature["request_execution_id"]
                or rank != feature["rank"]
                or entry["query_semantic_id"] != request_links[0]["query_semantic_id"]
                or feature["response_sha256"] != request_links[0]["response_sha256"]
                or entry["response_origin"] != response_capture.FIXTURE_ORIGIN
                or request_links[0]["processing_status"] != Status.CANDIDATES_RETURNED
            ):
                raise DeliveryError("STAGE13_EVAL_CANDIDATE_BINDING_INVALID")
            ranks[execution].append(rank)
            candidates.append(
                Hit(
                    (execution, rank),
                    entry["score_position"],
                    feature["raw_feature_sha256"],
                    entry["evidence_tie_group"],
                    entry["strong_contradictions"],
                )
            )
            expected_map.update(
                (source, projection, execution, rank, link["link_id"])
                for link in request_links
            )
        if (
            row["candidate_count"] != len(candidates)
            or sorted(hit.position for hit in candidates)
            != list(range(1, len(candidates) + 1))
            or any(
                sorted(order) != list(range(1, len(order) + 1))
                for order in ranks.values()
            )
            or ranks.keys()
            != {
                request.execution
                for request in requests.values()
                if request.status == Status.CANDIDATES_RETURNED
            }
        ):
            raise DeliveryError("STAGE13_EVAL_RANK_TOTALITY_INVALID")
        result.append(
            SourceRanking(source, row["processing_status"], requests, candidates)
        )
    if by_source or by_candidate_source or expected_map != actual_map:
        raise DeliveryError("STAGE13_EVAL_MAPBACK_INVALID")
    return result


def _oracle(labels: Sequence[str], statuses: Sequence[str]) -> str:
    if RELEVANT in labels:
        return "RELEVANT_RETRIEVED"
    if not statuses:
        return "NO_QUERY"
    if not all(status in COMPLETE for status in statuses):
        return "INCOMPLETE_RETRIEVAL"
    if not labels:
        return "ZERO_RESULTS"
    if all(label == NOT_RELEVANT for label in labels):
        return "NO_RELEVANT_ADJUDICATED"
    return "RELEVANCE_UNRESOLVED"


def _first_relevant(labels: Sequence[str]) -> int | None:
    for rank, label in enumerate(labels, 1):
        if label == RELEVANT:
            return rank
        if label != NOT_RELEVANT:
            break
    return None


def _top_k(labels: Sequence[str], k: int) -> bool | None:
    head = labels[:k]
    if RELEVANT in head:
        return True
    if all(label == NOT_RELEVANT for label in head):
        return False
    return None


def _availability(counts: Counter[str]) -> Row:
    return {
        "units": counts.total(),
        "outcomes": dict(sorted(counts.items())),
        "known_relevant": counts["RELEVANT_RETRIEVED"],
        "known_availability_denominator": (
            counts["RELEVANT_RETRIEVED"]
            + counts["NO_RELEVANT_ADJUDICATED"]
            + counts["ZERO_RESULTS"]
        ),
    }


@dataclass
class PairMetric:
    baseline: Fraction = Fraction()
    stage13: Fraction = Fraction()
    improved: int = 0
    demoted: int = 0
    tied: int = 0
    unresolved: int = 0

    def add(
        self, baseline: Fraction | bool | None, stage13: Fraction | bool | None
    ) -> None:
        if baseline is None or stage13 is None:
            self.unresolved += 1
            return
        self.baseline += baseline
        self.stage13 += stage13
        self.improved += stage13 > baseline
        self.demoted += stage13 < baseline
        self.tied += stage13 == baseline

    def report(self) -> Row:
        n = self.improved + self.demoted + self.tied
        return {
            "paired_denominator": n,
            "unresolved_pairs": self.unresolved,
            "pelias_sum": str(self.baseline),
            "stage13_sum": str(self.stage13),
            "pelias_mean": str(self.baseline / n) if n else None,
            "stage13_mean": str(self.stage13 / n) if n else None,
            "mean_paired_change": str((self.stage13 - self.baseline) / n)
            if n
            else None,
            "improved": self.improved,
            "demoted": self.demoted,
            "tied": self.tied,
        }


@dataclass(frozen=True)
class UnitMetrics:
    source: SourceKey
    semantic: bytes | None
    status: str
    pelias_oracle: str
    stage13_oracle: str
    labels: tuple[str, ...]
    ranking_eligible: bool
    pairs: dict[str, tuple[Fraction | bool | None, Fraction | bool | None]]


@dataclass
class Results:
    baseline_oracles: Counter[str] = field(default_factory=Counter)
    stage13_oracles: Counter[str] = field(default_factory=Counter)
    labels: Counter[str] = field(default_factory=Counter)
    pair_outcomes: Counter[str] = field(default_factory=Counter)
    reciprocal: PairMetric = field(default_factory=PairMetric)
    top: dict[int, PairMetric] = field(default_factory=dict)
    diagnostics: Counter[str] = field(default_factory=Counter)
    pairs: list[Row] = field(default_factory=list)
    unit_metrics: list[UnitMetrics] | None = None
    pair_writer: Callable[[Row], None] | None = None

    def add(
        self,
        identity: Row,
        stage13: list[Hit],
        baseline: list[Hit] | None,
        stage13_statuses: list[str],
        baseline_statuses: list[str],
        label: Callable[[Hit], str],
        status: str = "",
    ) -> None:
        staged = [label(hit) for hit in stage13]
        original = [label(hit) for hit in baseline or []]
        self.labels.update(staged)
        stage13_oracle = _oracle(staged, stage13_statuses)
        baseline_oracle = (
            _oracle(original, baseline_statuses)
            if baseline is not None
            else "NO_PRIMARY_QUERY"
        )
        self.stage13_oracles[stage13_oracle] += 1
        self.baseline_oracles[baseline_oracle] += 1
        if stage13:
            self.diagnostics["nonempty_units"] += 1
            self.diagnostics["units_with_strong_contradiction"] += any(
                h.conflicts for h in stage13
            )
            self.diagnostics["stage13_top1_with_strong_contradiction"] += bool(
                stage13[0].conflicts
            )
            self.diagnostics["stage13_top1_evidence_tie"] += (
                sum(h.evidence_tie == stage13[0].evidence_tie for h in stage13) > 1
            )
        if baseline:
            self.diagnostics["pelias_nonempty_units"] += 1
            self.diagnostics["pelias_top1_with_strong_contradiction"] += bool(
                baseline[0].conflicts
            )
        reference_rank = stage13_rank = None
        metrics: dict[str, tuple[Fraction | bool | None, Fraction | bool | None]] = {}
        eligible = baseline_oracle == stage13_oracle == "RELEVANT_RETRIEVED" and all(
            status in COMPLETE for status in [*stage13_statuses, *baseline_statuses]
        )
        if eligible:
            self.pair_outcomes["RELEVANT_IN_BOTH_COMPLETE"] += 1
            reference_rank, stage13_rank = (
                _first_relevant(original),
                _first_relevant(staged),
            )
            reciprocal = (
                Fraction(1, reference_rank) if reference_rank is not None else None,
                Fraction(1, stage13_rank) if stage13_rank is not None else None,
            )
            self.reciprocal.add(*reciprocal)
            metrics["reciprocal_rank"] = reciprocal
            for k, metric in self.top.items():
                values = _top_k(original, k), _top_k(staged, k)
                metric.add(*values)
                metrics[f"top_{k}"] = values
        else:
            self.pair_outcomes["OUTSIDE_CONDITIONAL_PAIR_COHORT"] += 1
        if self.unit_metrics is not None:
            semantic = identity.get("query_semantic_id")
            self.unit_metrics.append(
                UnitMetrics(
                    _source(identity, json_input=True),
                    _digest(semantic) if semantic is not None else None,
                    status,
                    baseline_oracle,
                    stage13_oracle,
                    tuple(staged),
                    eligible,
                    metrics,
                )
            )
        (self.pair_writer if self.pair_writer is not None else self.pairs.append)(
            {
                **identity,
                "pelias_oracle": baseline_oracle,
                "stage13_oracle": stage13_oracle,
                "pelias_candidate_count": len(original),
                "stage13_candidate_count": len(staged),
                "pelias_first_relevant_rank": reference_rank,
                "stage13_first_relevant_rank": stage13_rank,
            }
        )

    def report(self) -> Row:
        return {
            "pelias_retrieval": _availability(self.baseline_oracles),
            "stage13_retrieval": _availability(self.stage13_oracles),
            "label_counts": {
                key: self.labels[key]
                for key in (RELEVANT, NOT_RELEVANT, UNKNOWN, AMBIGUOUS, UNJUDGED)
            },
            "pair_cohorts": dict(sorted(self.pair_outcomes.items())),
            "paired_first_relevant_reciprocal_rank": self.reciprocal.report(),
            "paired_top_k": {
                str(k): metric.report() for k, metric in sorted(self.top.items())
            },
            "ranking_diagnostics": dict(sorted(self.diagnostics.items())),
            "units": self.pairs,
        }


def compare(
    ranking: Path,
    ranking_sha: str,
    labels_path: Path,
    labels_sha: str,
    plan_path: Path,
    plan_sha: str,
) -> Row:
    root = artifact.directory(ranking)
    manifest = json.loads(
        response_snapshot.read_checked(root, "manifest.json", ranking_sha)
    )
    projection = manifest["stage12_projection"]
    if (
        projection["response_origin"] != response_capture.FIXTURE_ORIGIN
        or manifest["version"] != policy.VERSION
        or manifest["scoring_contract_sha256"] != policy.CONTRACT_SHA256
    ):
        raise DeliveryError("STAGE13_EVAL_REQUIRES_BOUND_SYNTHETIC_RANKING")
    labels = _read_json(labels_path, labels_sha)
    plan = _read_json(plan_path, plan_sha)
    if (
        contract.sha(
            contract.canonical(
                {
                    key: value
                    for key, value in projection.items()
                    if key != "projection_id"
                }
            )
        ).hex()
        != projection["projection_id"]
        or contract.sha(contract.canonical(manifest["input_binding"])).hex()
        != manifest["input_binding_sha256"]
        or manifest["input_binding"]["projection_id"] != projection["projection_id"]
        or manifest["input_binding"]["offline_manifest_sha256"]
        != manifest["offline_manifest_sha256"]
    ):
        raise DeliveryError("STAGE13_EVAL_RANKING_BINDING_INVALID")
    for document, version in ((labels, LABELS_VERSION), (plan, PLAN_VERSION)):
        if (
            document["version"] != version
            or document["stage12_projection_id"] != projection["projection_id"]
            or document["offline_manifest_sha256"]
            != manifest["offline_manifest_sha256"]
        ):
            raise DeliveryError("STAGE13_EVAL_LABEL_OR_PLAN_BINDING_INVALID")

    depths = _top_depths(plan)
    source_rankings = {}
    counts: Counter[str] = Counter()
    for part in manifest["parts"]:
        for ranking_row in _ranking_part(
            root, part, _digest(projection["projection_id"])
        ):
            if ranking_row.source in source_rankings:
                raise DeliveryError("STAGE13_EVAL_DUPLICATE_SOURCE")
            source_rankings[ranking_row.source] = ranking_row
        counts.update(
            {name: receipt["records"] for name, receipt in part["parts"].items()}
        )
    if dict(counts) != manifest["counts"]:
        raise DeliveryError("STAGE13_EVAL_RANKING_TOTALITY_INVALID")

    return _compare_rankings(
        source_rankings,
        labels,
        plan,
        depths,
        {
            "version": VERSION,
            "ranking_manifest_sha256": ranking_sha,
            "labels_sha256": labels_sha,
            "plan_sha256": plan_sha,
            "stage12_projection_id": projection["projection_id"],
        },
    )


def _top_depths(plan: Row, max_k: int | None = None) -> list[int]:
    depths = plan["top_k"]
    if (
        type(depths) is not list
        or any(
            type(k) is not int or k <= 1 or (max_k is not None and k > max_k)
            for k in depths
        )
        or depths != sorted(set(depths))
    ):
        raise DeliveryError("STAGE13_EVAL_TOP_K_INVALID")
    return cast(list[int], depths)


def _compare_rankings(
    source_rankings: dict[SourceKey, SourceRanking],
    labels: Row,
    plan: Row,
    depths: list[int],
    binding: Row,
    *,
    unit_metrics: tuple[list[UnitMetrics], list[UnitMetrics]] | None = None,
) -> Row:
    universe = {
        (source, hit.key): hit
        for source, row in source_rankings.items()
        for hit in row.hits
    }
    truth: dict[tuple[SourceKey, CandidateKey], str] = {}
    for entry in labels["labels"]:
        rank = entry["pelias_rank"]
        label_key = (
            _source(entry, json_input=True),
            (_digest(entry["request_execution_id"]), rank),
        )
        hit = universe.get(label_key)
        if (
            type(rank) is not int
            or rank < 1
            or label_key in truth
            or hit is None
            or _digest(entry["raw_feature_sha256"]) != hit.feature_sha
            or entry["relevance"] not in (RELEVANT, NOT_RELEVANT, UNKNOWN, AMBIGUOUS)
        ):
            raise DeliveryError("STAGE13_EVAL_LABEL_KEY_INVALID")
        truth[label_key] = entry["relevance"]
    primary = {}
    for entry in plan["primary_queries"]:
        source = _source(entry, json_input=True)
        semantic = _digest(entry["query_semantic_id"])
        if (
            source in primary
            or source not in source_rankings
            or semantic not in source_rankings[source].requests
        ):
            raise DeliveryError("STAGE13_EVAL_PRIMARY_QUERY_INVALID")
        primary[source] = semantic

    return _accumulate_rankings(
        (row for _, row in sorted(source_rankings.items())),
        truth,
        primary,
        depths,
        binding,
        unit_metrics=unit_metrics,
    )


def _accumulate_rankings(
    source_rankings: Iterable[SourceRanking],
    truth: Mapping[tuple[SourceKey, CandidateKey], str],
    primary: Mapping[SourceKey, bytes],
    depths: Sequence[int],
    binding: Row,
    *,
    unit_metrics: tuple[list[UnitMetrics], list[UnitMetrics]] | None = None,
    executions: MutableMapping[bytes, tuple[Request, tuple[tuple[int, bytes], ...]]]
    | None = None,
    semantics: MutableSet[bytes] | None = None,
    request_writer: Callable[[Row], None] | None = None,
    source_writer: Callable[[Row], None] | None = None,
) -> Row:
    """Share exact metric arithmetic across in-memory and disk-backed readers."""
    requests = Results(
        top={k: PairMetric() for k in (1, *depths)},
        unit_metrics=unit_metrics[0] if unit_metrics is not None else None,
        pair_writer=request_writer,
    )
    rows = Results(
        top={k: PairMetric() for k in (1, *depths)},
        unit_metrics=unit_metrics[1] if unit_metrics is not None else None,
        pair_writer=source_writer,
    )
    request_status: Counter[str] = Counter()
    row_status: Counter[str] = Counter()
    if executions is None:
        executions = {}
    if semantics is None:
        semantics = set()
    for row in source_rankings:
        source = row.source
        row_status[row.status] += 1
        grouped = row.by_request()

        def label(hit: Hit) -> str:
            return truth.get((row.source, hit.key), UNJUDGED)

        baseline = None
        baseline_statuses: list[str] = []
        for semantic, request in sorted(row.requests.items()):
            request_status[request.status] += 1
            semantics.add(semantic)
            found = (
                grouped.get(request.execution, [])
                if request.execution is not None
                else []
            )
            original = sorted(found, key=lambda hit: hit.key[1])
            staged = sorted(found, key=lambda hit: hit.position)
            if request.execution is not None:
                execution_binding = (
                    request,
                    tuple((hit.key[1], hit.feature_sha) for hit in original),
                )
                if (
                    executions.setdefault(request.execution, execution_binding)
                    != execution_binding
                ):
                    raise DeliveryError("STAGE13_EVAL_SHARED_EXECUTION_BINDING_INVALID")
            requests.add(
                {
                    **_source_record(source),
                    "query_semantic_id": semantic.hex(),
                    "request_execution_id": request.execution.hex()
                    if request.execution
                    else None,
                },
                staged,
                original,
                [request.status],
                [request.status],
                label,
                request.status,
            )
            if primary.get(source) == semantic:
                baseline, baseline_statuses = original, [request.status]
        if not row.requests:
            baseline = []  # Both universes are empty for a preserved no-query row.
        rows.add(
            {
                **_source_record(source),
                "primary_query_semantic_id": primary[source].hex()
                if source in primary
                else None,
            },
            sorted(row.hits, key=lambda hit: hit.position),
            baseline,
            [request.status for request in row.requests.values()],
            baseline_statuses,
            label,
            row.status,
        )
    return {
        **binding,
        "request_level": {
            "unit": "SOURCE_ROW_X_SEMANTIC_REQUEST",
            "unique_request_executions": len(executions),
            "unique_semantic_requests": len(semantics),
            "processing_status_counts": dict(sorted(request_status.items())),
            **requests.report(),
        },
        "source_row_level": {
            "unit": "SOURCE_ROW",
            "pelias_baseline": "SUPPLIED_PRIMARY_QUERY",
            "processing_status_counts": dict(sorted(row_status.items())),
            **rows.report(),
        },
    }
