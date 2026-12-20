"""Synthetic, label-free rehearsal of the joint Stage 13 and 14 evaluation reserve."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from random import Random

from ..delivery_v01.inputs import DeliveryError, Row
from ..preprocessing.stages import s12_b2_contract as b2
from . import grouped
from .evaluation import SourceKey, _digest, _source_record


def reserve(
    requests: Mapping[SourceKey, Sequence[bytes]],
    *,
    file_digests: Mapping[str, bytes],
    links: Mapping[SourceKey, Sequence[str] | None],
    exposure: Mapping[SourceKey, str],
    scope: str,
    population_sha256: str,
    protocol_sha256: str,
    expected_rows: int,
    seed: int,
    validation_groups: int,
) -> Row:
    """Bind the whole fixture and exclude entire previously exposed components.

    Links are prespecified opaque identifiers for shared addresses, entities,
    positions, controls or truth records. An empty list means checked and none.
    Unknown linkage prevents a split. No scores, decisions or labels are inputs.
    """
    if scope != b2.SYNTHETIC:
        raise DeliveryError("RESERVE_SYNTHETIC_ONLY")
    if (
        type(expected_rows) is not int
        or expected_rows != len(requests)
        or type(seed) is not int
        or type(validation_groups) is not int
        or validation_groups <= 0
        or set(exposure) != set(requests)
        or any(
            state not in ("UNEXPOSED", "EXPOSED", "UNKNOWN")
            for state in exposure.values()
        )
    ):
        raise DeliveryError("RESERVE_INVALID_FRAME")
    for tokens in links.values():
        if isinstance(tokens, (str, bytes)) or (
            tokens is not None
            and any(
                type(token) is not str
                or token != token.strip()
                or not all(part.strip() for part in token.partition(":")[::2])
                for token in tokens
            )
        ):
            raise DeliveryError("RESERVE_LINK_NAMESPACE")
    _digest(protocol_sha256)
    groups = grouped.connect_groups(
        requests,
        links,
        scope=scope,
        population_sha256=population_sha256,
        file_digests=file_digests,
    )
    if not groups.information_complete:
        raise DeliveryError("RESERVE_INCOMPLETE_LINKAGE")
    # Do not let an uncertain exposure become a fresh validation case.
    excluded = {g for r, g in groups.membership.items() if exposure[r] != "UNEXPOSED"}
    sizes = Counter(groups.membership.values())
    available = sorted(set(sizes) - excluded)
    if validation_groups > len(available) or validation_groups >= len(sizes):
        raise DeliveryError("RESERVE_INSUFFICIENT_GROUPS")
    Random(seed).shuffle(available)
    validation = set(available[:validation_groups])
    assignment = {
        g: "VALIDATION" if g in validation else "TUNING" for g in sorted(sizes)
    }
    ledger = [
        {
            **_source_record(r),
            "exposure": exposure[r],
            "group": g,
            "partition": assignment[g],
        }
        for r, g in sorted(groups.membership.items())
    ]
    record = dict(
        version="JOINT_SYNTHETIC_RESERVE_V1",
        scope=scope,
        population_sha256=population_sha256,
        protocol_sha256=protocol_sha256,
        linkage_sha256=groups.membership_sha256,
        seed=seed,
        validation_groups=validation_groups,
        excluded_from_validation=sorted(excluded),
        validation_rows=sum(sizes[g] for g in validation),
        total_rows=expected_rows,
        assignment=assignment,
        ledger=ledger,
    )
    return {**record, "reserve_sha256": b2.digest(record)}


def separate_reserves(
    requests: Mapping[SourceKey, Sequence[bytes]],
    *,
    file_digests: Mapping[str, bytes],
    links: Mapping[SourceKey, Sequence[str] | None],
    exposure: Mapping[SourceKey, str],
    scope: str,
    population_sha256: str,
    protocol_sha256: str,
    expected_rows: int,
    seed: int,
    stage13_groups: int,
    stage14_groups: int,
) -> Row:
    """Prepare disjoint, label-free synthetic reserves before any stage tuning.

    This is an additive rehearsal, not a migration of previously used validation
    rows. Caller-supplied group counts and seed require separate protocol review.
    """
    if any(type(n) is not int or n <= 0 for n in (stage13_groups, stage14_groups)):
        raise DeliveryError("RESERVE_SEPARATE_GROUP_COUNTS")
    frame = reserve(
        requests,
        file_digests=file_digests,
        links=links,
        exposure=exposure,
        scope=scope,
        population_sha256=population_sha256,
        protocol_sha256=protocol_sha256,
        expected_rows=expected_rows,
        seed=seed,
        validation_groups=stage13_groups + stage14_groups,
    )
    excluded = set(frame["excluded_from_validation"])
    eligible = sorted(set(frame["assignment"]) - excluded)
    if stage13_groups + stage14_groups >= len(eligible):
        raise DeliveryError("RESERVE_NO_UNEXPOSED_TUNING_GROUP")
    # Reuse the existing allocator's exact seeded component order. The first
    # holdback is Stage 13; the next is Stage 14, never another occurrence of it.
    Random(seed).shuffle(eligible)
    first = set(eligible[:stage13_groups])
    second = set(eligible[stage13_groups : stage13_groups + stage14_groups])
    assignments = {
        group: (
            "EXCLUDED"
            if group in excluded
            else "STAGE13_VALIDATION"
            if group in first
            else "STAGE14_RESERVE"
            if group in second
            else "TUNING"
        )
        for group in sorted(frame["assignment"])
    }
    ledger = [
        {**row, "partition": assignments[row["group"]]} for row in frame["ledger"]
    ]
    partitions = ("TUNING", "STAGE13_VALIDATION", "STAGE14_RESERVE", "EXCLUDED")
    sizes = Counter(row["group"] for row in ledger)
    group_counts = Counter(assignments.values())
    row_counts = Counter(row["partition"] for row in ledger)
    record = dict(
        version="SEPARATE_SYNTHETIC_RESERVES_V1",
        scope=scope,
        population_sha256=population_sha256,
        protocol_sha256=protocol_sha256,
        linkage_sha256=frame["linkage_sha256"],
        allocation_frame_sha256=frame["reserve_sha256"],
        seed=seed,
        stage13_groups=stage13_groups,
        stage14_groups=stage14_groups,
        excluded_from_validation=sorted(excluded),
        total_groups=len(sizes),
        total_rows=expected_rows,
        largest_group_rows=max(sizes.values()),
        group_counts={partition: group_counts[partition] for partition in partitions},
        row_counts={partition: row_counts[partition] for partition in partitions},
        assignment=assignments,
        ledger=ledger,
    )
    return {**record, "reserve_sha256": b2.digest(record)}


def verify_reserve(saved: Row, rebuilt: Row, *, expected_sha256: str) -> None:
    """Compare against an independently rebuilt reserve and the original external pin."""
    _digest(expected_sha256)
    if (
        saved.get("reserve_sha256") != expected_sha256
        or b2.digest({k: v for k, v in saved.items() if k != "reserve_sha256"})
        != expected_sha256
        or b2.canonical(saved) != b2.canonical(rebuilt)
    ):
        raise DeliveryError("RESERVE_CHANGED")
