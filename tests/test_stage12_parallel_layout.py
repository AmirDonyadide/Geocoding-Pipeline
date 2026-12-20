"""Invented map-back rehearsal for the proposed 1/2/4-way workload comparison.

No parallel scheduler, service, candidate data or timing measurements are used.
"""

from __future__ import annotations

from collections import Counter
from itertools import permutations

import pytest

from safe_geocoding_pipeline.scoring_v01.evaluation import SourceKey
from stage12_workload_rehearsal import Frame, Link, fixture, rehearse

# One entry per occurrence, including those with no eligible links.
Entry = tuple[int, SourceKey, tuple[Link, ...]]


def partitions(frame: Frame, count: int) -> list[list[Entry]]:
    weights = Counter(row[0] for row in frame)
    owners: dict[str, int] = {}
    sizes = [0] * count
    for name in sorted(weights, key=lambda f: (-weights[f], f)):
        owner = min(range(count), key=lambda i: (sizes[i], i))
        owners[name] = owner
        sizes[owner] += weights[name]
    parts: list[list[Entry]] = [[] for _ in sizes]
    for ordinal, (row, links) in enumerate(frame.items()):
        parts[owners[row[0]]].append((ordinal, row, tuple(links)))
    return parts


def reconcile(frame: Frame, parts: tuple[list[Entry], ...]) -> tuple[int, int]:
    unique: set[bytes] = set()
    local_count = 0
    restored: dict[int, tuple[SourceKey, tuple[Link, ...]]] = {}
    for part in parts:
        local: set[bytes] = set()
        for ordinal, row, links in part:
            if ordinal in restored:
                raise ValueError("duplicate ordinal")
            restored[ordinal] = (row, links)
            local.update(query for _, _, query in links)
        local_count += len(local)
        unique.update(local)
    expected = [(row, tuple(links)) for row, links in frame.items()]
    if sorted(restored.items()) != list(enumerate(expected)):
        raise ValueError("map-back mismatch")
    return len(unique), local_count


@pytest.mark.parametrize("workers", [1, 2, 4])
def test_all_completion_orders_preserve_the_same_workload(workers: int) -> None:
    frame, _ = fixture()
    reference = rehearse()
    parts = partitions(frame, workers)
    assert len(parts) == workers and all(parts)
    assert sum(len(p) for p in parts) == reference["sources"] == 8
    assert (
        sum(len(links) for p in parts for _, _, links in p)
        == reference["family_links"]
        == 20
    )
    counts = {reconcile(frame, order) for order in permutations(parts)}
    assert len(counts) == 1
    global_count, local_count = counts.pop()
    assert global_count == reference["distinct_requests"] == 7
    assert local_count == {1: 7, 2: 8, 4: 10}[workers]
    assert global_count <= local_count <= reference["file_request_pairs"]
    print(
        f"partitions={workers} sizes={[len(p) for p in parts]} local={local_count} global={global_count}"
    )


@pytest.mark.parametrize(
    "damage", ["lost_no_query", "duplicate", "changed_family", "swapped"]
)
def test_accounting_rejects_damaged_links(damage: str) -> None:
    frame, _ = fixture()
    parts = partitions(frame, 2)
    ordinal, row, links = parts[0][0]
    if damage == "lost_no_query":
        for part in parts:
            part[:] = [entry for entry in part if entry[2]]
    elif damage == "duplicate":
        parts[1].append(parts[0][0])
    elif damage == "changed_family":
        # The same request remains present, so a unique-count check alone would miss this.
        parts[0][0] = (ordinal, row, links[1:])
    else:
        other, second_row, second_links = parts[0][1]
        parts[0][:2] = [(other, row, links), (ordinal, second_row, second_links)]
    with pytest.raises(ValueError, match="duplicate ordinal|map-back mismatch"):
        reconcile(frame, tuple(parts))
