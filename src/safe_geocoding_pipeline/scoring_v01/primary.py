"""Proposed full-address baseline for offline evaluation, independent of outcomes."""

from collections.abc import Iterable, Sequence
from itertools import groupby

from ..delivery_v01.inputs import DeliveryError, Row
from . import evaluation as ev


def primary(links: Sequence[Row], native_first: bool = False) -> bytes | None:
    """Pick from eligible family links only. Never replace a failed or empty result."""
    families = (("STANDARD", "Q1"), ("NATIVE", "Q2"))
    selected = None
    for role, family in reversed(families) if native_first else families:
        found = None
        for link in links:
            if link["representation"] != role or link["family"] != family:
                continue
            q = link["query_semantic_id"]
            if q is None:
                continue
            if (
                type(q) is not bytes
                or len(q) != 32
                or (found is not None and found != q)
            ):
                raise DeliveryError("STAGE13_EVAL_PRIMARY_FAMILY_INVALID")
            found = q
        if selected is None:
            selected = found
    return selected


def verify_plan(entries: list[Row], catalogue_links: Iterable[Row]) -> None:
    """Reconstruct the frozen choice from the source-ordered family map, one row at a time."""
    declared: dict[ev.SourceKey, bytes] = {}
    for entry in entries:
        source = ev._source(entry, json_input=True)
        if source in declared:
            raise DeliveryError("STAGE13_EVAL_PRIMARY_DUPLICATE")
        declared[source] = ev._digest(entry["query_semantic_id"])
    for source, links in groupby(
        catalogue_links, lambda x: ev._source(x, json_input=True)
    ):
        if declared.pop(source, None) != primary(list(links)):
            raise DeliveryError("STAGE13_EVAL_PRIMARY_LINEAGE_MISMATCH")
    if declared:
        raise DeliveryError("STAGE13_EVAL_PRIMARY_UNBOUND")
