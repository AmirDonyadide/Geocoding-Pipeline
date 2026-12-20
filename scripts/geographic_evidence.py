"""Rehearse declared reference ancestry with a fixed synthetic register.

No input files, network, geographic decision or real-evidence admission.
Disjoint declared families do not prove independence or suitability.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json


@dataclass(frozen=True)
class SyntheticReference:
    reference_id: str
    family_ids: tuple[str, ...] | None
    parent_reference_ids: tuple[str, ...] = ()


def _identifiers(values: tuple[str, ...], *, empty: bool = True) -> None:
    if (
        type(values) is not tuple
        or len(values) > 100
        or (not empty and not values)
        or any(
            type(value) is not str
            or not value.startswith("synthetic-")
            or len(value) <= len("synthetic-")
            or len(value) > 160
            or value != value.strip()
            for value in values
        )
        or len(set(values)) != len(values)
    ):
        raise ValueError("INVALID_SYNTHETIC_IDENTIFIERS")


def _audit(
    references: tuple[SyntheticReference, ...],
    pipeline_reference_ids: tuple[str, ...],
    evaluation_reference_ids: tuple[str, ...],
) -> dict[str, str]:
    """Check a small fictional dependency graph without endorsing its claims."""
    if type(references) is not tuple or not 1 <= len(references) <= 100:
        raise ValueError("INVALID_SYNTHETIC_REGISTER")
    if any(type(reference) is not SyntheticReference for reference in references):
        raise ValueError("INVALID_SYNTHETIC_REFERENCE")
    _identifiers(tuple(reference.reference_id for reference in references), empty=False)
    _identifiers(pipeline_reference_ids, empty=False)
    _identifiers(evaluation_reference_ids, empty=False)
    by_id = {reference.reference_id: reference for reference in references}
    for reference in references:
        _identifiers(reference.parent_reference_ids)
        if reference.family_ids is not None:
            _identifiers(reference.family_ids, empty=False)
        if any(parent not in by_id for parent in reference.parent_reference_ids):
            raise ValueError("UNRESOLVED_PARENT_REFERENCE")
    if any(
        reference_id not in by_id
        for reference_id in pipeline_reference_ids + evaluation_reference_ids
    ):
        raise ValueError("UNRESOLVED_ROLE_REFERENCE")

    cache: dict[str, tuple[frozenset[str], frozenset[str], bool]] = {}

    def ancestry(
        reference_id: str, visiting: frozenset[str]
    ) -> tuple[frozenset[str], frozenset[str], bool]:
        if reference_id in visiting:
            raise ValueError("CYCLIC_REFERENCE_ANCESTRY")
        if reference_id in cache:
            return cache[reference_id]
        reference = by_id[reference_id]
        families = set(reference.family_ids or ())
        reference_ids = {reference_id}
        unknown = reference.family_ids is None
        for parent in reference.parent_reference_ids:
            parent_families, parent_ids, parent_unknown = ancestry(
                parent, visiting | {reference_id}
            )
            families.update(parent_families)
            reference_ids.update(parent_ids)
            unknown = unknown or parent_unknown
        result = frozenset(families), frozenset(reference_ids), unknown
        cache[reference_id] = result
        return result

    # Validate every registered component, including currently unused entries.
    for reference_id in sorted(by_id):
        ancestry(reference_id, frozenset())
    pipeline_families: set[str] = set()
    pipeline_ancestry_ids: set[str] = set()
    pipeline_unknown = False
    for reference_id in pipeline_reference_ids:
        families, reference_ids, unknown = cache[reference_id]
        pipeline_families.update(families)
        pipeline_ancestry_ids.update(reference_ids)
        pipeline_unknown = pipeline_unknown or unknown
    findings = {}
    for reference_id in sorted(evaluation_reference_ids):
        families, reference_ids, unknown = cache[reference_id]
        if families & pipeline_families or reference_ids & pipeline_ancestry_ids:
            status = "SHARED_ANCESTRY"
        elif unknown or pipeline_unknown:
            status = "UNKNOWN_ANCESTRY"
        else:
            status = "DISJOINT_DECLARED_ANCESTRY"
        findings[reference_id] = status
    return findings


def demonstration() -> dict[str, object]:
    """Return the exact fictional register and its reproducible findings."""
    references = (
        SyntheticReference("synthetic-provider-v1", ("synthetic-map-family",)),
        SyntheticReference(
            "synthetic-mirror-v1",
            ("synthetic-mirror-family",),
            ("synthetic-provider-v1",),
        ),
        SyntheticReference("synthetic-unknown-v1", None),
        SyntheticReference("synthetic-civic-v1", ("synthetic-civic-family",)),
    )
    pipeline = ("synthetic-provider-v1",)
    evaluation = (
        "synthetic-mirror-v1",
        "synthetic-unknown-v1",
        "synthetic-civic-v1",
    )
    return {
        "scope": "SYNTHETIC_PLANNING_ONLY",
        "scientific_acceptance": "UNASSESSED",
        "reference_count": len(references),
        "references": [
            {
                "reference_id": reference.reference_id,
                "family_ids": reference.family_ids,
                "parent_reference_ids": reference.parent_reference_ids,
            }
            for reference in references
        ],
        "pipeline_reference_ids": pipeline,
        "evaluation_reference_ids": evaluation,
        "findings": _audit(references, pipeline, evaluation),
        "limitation": "Declared ancestry only. No source qualifies as real truth.",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", action="store_true", required=True)
    parser.parse_args()
    print(json.dumps(demonstration(), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
