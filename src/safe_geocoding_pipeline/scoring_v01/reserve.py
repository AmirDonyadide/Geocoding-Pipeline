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
