"""Experimental, synthetic-only clustering, partitioning and paired resampling."""

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from fractions import Fraction
from math import ceil
from random import Random

from ..delivery_v01.inputs import DeliveryError, Row
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages.s01_identity import stable_source_row_id_v1
from .evaluation import SourceKey, UnitMetrics, _digest, _source_record

VERSION = "STAGE13_SYNTHETIC_CONNECTED_GROUPS_V1"
EDGE_TYPES = ("ORIGINAL_SOURCE_FILE", "SHARED_SEMANTIC_REQUEST", "DECLARED_ENTITY")
KNOWN = {"RELEVANT_RETRIEVED", "NO_RELEVANT_ADJUDICATED", "ZERO_RESULTS"}


@dataclass(frozen=True)
class Groups:
    population_sha256: str
    membership_sha256: str
    membership: dict[SourceKey, str]
    information_complete: bool
    file_content_bound: bool = False

    def record(self) -> Row:
        sizes = Counter(self.membership.values())
        return {
            "version": VERSION,
            "population_scope": b2.SYNTHETIC,
            "population_sha256": self.population_sha256,
            "membership_sha256": self.membership_sha256,
            "edge_types": list(EDGE_TYPES)
            + (["FILE_CONTENT"] if self.file_content_bound else []),
            "information_complete": self.information_complete,
            "group_count": len(sizes),
            "largest_group_rows": max(sizes.values(), default=0),
            "source_rows": len(self.membership),
            "membership": [
                {**_source_record(source), "group": group}
                for source, group in sorted(self.membership.items())
            ],
        }


def connect_groups(
    requests: Mapping[SourceKey, Sequence[bytes]],
    entities: Mapping[SourceKey, Sequence[str] | None],
    *,
    scope: str,
    population_sha256: str,
    file_digests: Mapping[str, bytes] | None = None,
) -> Groups:
    """None marks incomplete declared entity membership for a source occurrence."""
    if scope != b2.SYNTHETIC:
        raise DeliveryError("STAGE13_GROUPS_SYNTHETIC_ONLY")
    _digest(population_sha256)
    if set(requests) != set(entities) or not requests:
        raise DeliveryError("STAGE13_GROUPS_MEMBERSHIP_TOTALITY")
    if len({source[:2] for source in requests}) != len(requests):
        raise DeliveryError("STAGE13_GROUPS_DUPLICATE_SOURCE")
    if file_digests is None:
        if len({source[2] for source in requests}) != len(requests):
            raise DeliveryError("STAGE13_GROUPS_DUPLICATE_SOURCE")
    elif set(file_digests) != {source[0] for source in requests}:
        raise DeliveryError("STAGE13_GROUPS_FILE_INVENTORY")

    parent = {source: source for source in requests}
    first: dict[tuple[str, str | bytes], SourceKey] = {}

    def root(source: SourceKey) -> SourceKey:
        while parent[source] != source:
            parent[source] = parent[parent[source]]
            source = parent[source]
        return source

    for source in sorted(requests):
        if not source[0] or type(source[1]) is not int or source[1] < 1:
            raise DeliveryError("STAGE13_GROUPS_INVALID_SOURCE")
        _digest(source[2].hex())
        edges: list[tuple[str, str | bytes]] = [(EDGE_TYPES[0], source[0])]
        if file_digests is not None:
            file_sha = file_digests[source[0]]
            if (
                type(file_sha) is not bytes
                or len(file_sha) != 32
                or source[1] >= 2**64
                or stable_source_row_id_v1(file_sha, source[1]) != source[2]
            ):
                raise DeliveryError("STAGE13_GROUPS_FILE_IDENTITY")
            # A separate namespace keeps repeated file bytes together even
            # when the rows have no eligible request or declared entity.
            edges.append(("FILE_CONTENT", file_sha))
        for semantic in set(requests[source]):
            _digest(semantic.hex())
            edges.append((EDGE_TYPES[1], semantic))
        for entity in set(entities[source] or []):
            if type(entity) is not str or not entity.strip():
                raise DeliveryError("STAGE13_GROUPS_INVALID_ENTITY")
            edges.append((EDGE_TYPES[2], entity))
        for edge in edges:
            left, right = sorted((root(source), root(first.setdefault(edge, source))))
            parent[right] = left

    components: dict[SourceKey, list[SourceKey]] = defaultdict(list)
    for source in sorted(requests):
        components[root(source)].append(source)
    membership = {}
    for component in components.values():
        group = b2.digest([_source_record(source) for source in component])
        membership.update(dict.fromkeys(component, group))
    complete = all(value is not None for value in entities.values())
    graph = [
        {
            **_source_record(source),
            **(
                {"file_sha256": file_digests[source[0]].hex()}
                if file_digests is not None
                else {}
            ),
            "queries": sorted(q.hex() for q in set(requests[source])),
            "entities": sorted(set(entities[source] or ()))
            if entities[source] is not None
            else None,
            "group": membership[source],
        }
        for source in sorted(requests)
    ]
    return Groups(
        population_sha256,
        b2.digest(
            {
                "version": VERSION,
                "population_sha256": population_sha256,
                "graph": graph,
            }
        ),
        membership,
        complete,
        file_digests is not None,
    )


def partition(groups: Groups, *, seed: int, validation_groups: int) -> Row:
    group_ids = sorted(set(groups.membership.values()))
    if (
        type(seed) is not int
        or type(validation_groups) is not int
        or validation_groups < 1
    ):
        raise DeliveryError("STAGE13_GROUPS_PARTITION_PARAMETERS")
    if not groups.information_complete or validation_groups >= len(group_ids):
        raise DeliveryError("STAGE13_GROUPS_INSUFFICIENT_PARTITION_INFORMATION")
    Random(seed).shuffle(group_ids)
    assignments = {
        group: "VALIDATION" if i < validation_groups else "TUNING"
        for i, group in enumerate(group_ids)
    }
    record = {
        "version": VERSION,
        "population_sha256": groups.population_sha256,
        "membership_sha256": groups.membership_sha256,
        "seed": seed,
        "validation_groups": validation_groups,
        "assignments": dict(sorted(assignments.items())),
    }
    return {**record, "partition_sha256": b2.digest(record)}


def verify_partition(
    groups: Groups,
    record: Row,
    *,
    seed: int,
    validation_groups: int,
) -> None:
    expected = partition(groups, seed=seed, validation_groups=validation_groups)
    if b2.canonical(record) != b2.canonical(expected):
        raise DeliveryError("STAGE13_GROUPS_PARTITION_MISMATCH")


@dataclass(frozen=True)
class Resampling:
    seed: int
    replicates: int
    confidence: Fraction
    min_groups: int
    min_usable_replicates: int

    def __post_init__(self) -> None:
        if (
            any(
                type(n) is not int
                for n in (
                    self.seed,
                    self.replicates,
                    self.min_groups,
                    self.min_usable_replicates,
                )
            )
            or type(self.confidence) is not Fraction
            or not 0 < self.confidence < 1
            or self.min_groups < 2
            or not 1 <= self.min_usable_replicates <= self.replicates
        ):
            raise DeliveryError("STAGE13_GROUPS_INVALID_RESAMPLING_PLAN")


def availability(unit: UnitMetrics) -> tuple[bool, bool] | None:
    if unit.pelias_oracle in KNOWN and unit.stage13_oracle in KNOWN:
        return (
            unit.pelias_oracle == "RELEVANT_RETRIEVED",
            unit.stage13_oracle == "RELEVANT_RETRIEVED",
        )
    return None


def _estimate(
    totals: dict[str, tuple[Fraction, int]],
    groups: Groups,
    plan: Resampling,
) -> Row:
    total = sum((value for value, _ in totals.values()), Fraction())
    denominator = sum(n for _, n in totals.values())
    contributing = sum(n > 0 for _, n in totals.values())
    result: Row = {
        "paired_denominator": denominator,
        "contributing_groups": contributing,
        "largest_group_pairs": max((n for _, n in totals.values()), default=0),
        "mean_paired_change": str(total / denominator) if denominator else None,
        "interval": None,
        "usable_replicates": 0,
        "leave_one_group_out": {},
    }
    if not groups.information_complete:
        result["status"] = "GROUPING_INCOMPLETE"
        return result
    if contributing < 2:
        result["status"] = "INSUFFICIENT_GROUPS"
        return result
    result["leave_one_group_out"] = {
        group: str((total - value) / (denominator - n))
        for group, (value, n) in totals.items()
        if n
    }
    if contributing < plan.min_groups:
        result["status"] = "INSUFFICIENT_GROUPS"
        return result

    rng = Random(plan.seed)
    values = list(totals.values())
    sampled: list[Fraction] = []
    for _ in range(plan.replicates):
        draw = rng.choices(values, k=len(values))
        count = sum(n for _, n in draw)
        if count:
            sampled.append(sum((value for value, _ in draw), Fraction()) / count)
    result["usable_replicates"] = len(sampled)
    if len(sampled) < plan.min_usable_replicates:
        result["status"] = "INSUFFICIENT_USABLE_REPLICATES"
        return result
    sampled.sort()
    tail = (1 - plan.confidence) / 2
    result["interval"] = [
        str(sampled[ceil(p * len(sampled)) - 1]) for p in (tail, 1 - tail)
    ]
    result["status"] = "ESTIMATED"
    return result


def summarize(
    units: Sequence[UnitMetrics],
    groups: Groups,
    plan: Resampling,
    *,
    depths: Sequence[int],
) -> Row:
    """Unweighted unit-mean differences, retaining dependence with whole-cluster draws."""
    if len({(unit.source, unit.semantic) for unit in units}) != len(units):
        raise DeliveryError("STAGE13_GROUPS_DUPLICATE_UNIT")
    if any(unit.source not in groups.membership for unit in units):
        raise DeliveryError("STAGE13_GROUPS_UNKNOWN_UNIT")
    metrics = {}
    observed_groups = sorted({groups.membership[u.source] for u in units})
    for metric in ("availability", "reciprocal_rank", *(f"top_{k}" for k in depths)):
        totals = dict.fromkeys(observed_groups, (Fraction(), 0))
        unresolved = outside = 0
        for unit in units:
            pair = (
                availability(unit)
                if metric == "availability"
                else unit.pairs.get(metric)
            )
            if pair is None:
                if (
                    metric == "availability"
                    and "RELEVANCE_UNRESOLVED"
                    in (unit.pelias_oracle, unit.stage13_oracle)
                    and {unit.pelias_oracle, unit.stage13_oracle}
                    <= KNOWN | {"RELEVANCE_UNRESOLVED"}
                ):
                    unresolved += 1
                else:
                    outside += 1
            elif pair[0] is None or pair[1] is None:
                unresolved += 1
            else:
                group = groups.membership[unit.source]
                delta, count = totals[group]
                totals[group] = (
                    delta + Fraction(pair[1]) - Fraction(pair[0]),
                    count + 1,
                )
        metrics[metric] = {
            **_estimate(totals, groups, plan),
            "outside_cohort": outside,
            "unresolved_pairs": unresolved,
        }
    return {
        "units": len(units),
        "groups": len(observed_groups),
        "ranking_eligible": sum(unit.ranking_eligible for unit in units),
        "processing_status_counts": dict(
            sorted(Counter(str(u.status) for u in units).items())
        ),
        "stage13_oracles": dict(
            sorted(Counter(u.stage13_oracle for u in units).items())
        ),
        "label_counts": dict(
            sorted(Counter(label for u in units for label in u.labels).items())
        ),
        "metrics": metrics,
    }
