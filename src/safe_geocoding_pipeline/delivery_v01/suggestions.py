"""Opt-in synthetic suggestions read the finished ranking. No effect on S14.2."""

from __future__ import annotations

import re
from collections import defaultdict

import pyarrow as pa

from ..matching_v01.spatial import physical
from ..matching_v01.model import Row, check, identity, sha
from ..matching_v01.publication import B, D, T, U, fields
from . import alignment
from .model import json_text

VERSION = "EXPERIMENTAL_RETURNED_POOL_LITERAL_V1"
SCHEMA = pa.schema(
    fields(
        source_file=T,
        source_logical_record_number=U,
        stable_source_row_id_v1=D,
        version=T,
        experimental=B,
        resolution=T,
        ambiguous=B,
        request_execution_id_=D,
        pelias_rank_=U,
        score_position_=U,
        query_semantic_id_=D,
        raw_feature_sha256_=D,
        method_=T,
        supported=pa.list_(T),
        blocked=pa.list_(T),
        reasons=pa.list_(T),
        alignment_json=T,
        alignment_sha256=D,
    )
)


def decide(row: Row, links: list[Row], ranked: list[Row], parser: str) -> Row:
    """DE fixture only. Equal text is not an authoritative entity or a point."""
    traces = []
    for role in ("standard", "native"):
        text = row["stage05_" + role + "_candidate_lower"]
        if text:
            trace = alignment.align(row, role, parser, alignment.parse(text, parser))
            traces.append(trace)
    reasons = {r for t in traces for r in t["reasons"]}
    roads = {t["road"] for t in traces}
    civic = {t["civic"] for t in traces}
    stop: set[str] = set()
    if not links:
        stop.add("NO_QUERY")
    elif not ranked:
        stop.add("EMPTY")
    if len(roads) != 1 or None in roads:
        stop.add("REPRESENTATION_CONFLICT" if len(roads) > 1 else "NO_ALIGNED_ROAD")
    if len(civic) > 1:
        reasons.add("CIVIC_CONFLICT")
    country = row["country_iso_code"]
    city = row["city"]
    region = row["region_in_country"]
    postal = row["postcode"]
    if (
        country != "DE"
        or not city
        or not region
        or not re.fullmatch("[0-9]{5}", postal or "")
    ):
        stop.add("UNSUPPORTED_SOURCE_SCOPE")
    hits: list[Row] = []
    numbers = set()
    entities = set()
    observations = defaultdict(set)
    # Check every alternative, even a lower-ranked incompatible parent.
    for candidate in ranked:
        f = candidate["candidate"]
        if candidate["strong_contradictions"]:
            stop.add("STRONG_CONTRADICTION")
        for field, want in (
            ("country_a", "DEU"),
            ("region", region),
            ("locality", city),
            ("postalcode", postal),
        ):
            if f[field] and f[field] != want:
                stop.add("CONFLICT_" + field.upper())
        if f["layer"] not in ("address", "street"):
            continue
        if f["street"] and None not in roads and f["street"].lower() not in roads:
            stop.add("COMPETING_STREET")
        if (
            f["source"] != "synthetic"
            or f["match_type"] != "exact"
            or f["accuracy"] not in ("point", "interpolated")
        ):
            stop.add("UNSUPPORTED_METHOD")
        if not all(
            f[field]
            for field in ("country_a", "region", "locality", "postalcode", "street")
        ):
            stop.add("INCOMPLETE_SCOPE")
        # Two locations for the very same literal claim cannot be
        # disambiguated by display order or missing provider identifiers.
        key = (
            f["layer"],
            (f["street"] or "").lower(),
            (f["housenumber"] or "").lower(),
        )
        observations[key].add(
            (
                f["gid"],
                f["source_id"],
                f["feature_id"],
                physical((f["longitude"], f["latitude"])),
            )
        )
        if f["gid"] or f["source_id"] or f["feature_id"]:
            entities.add((f["source"], f["gid"], f["source_id"], f["feature_id"]))
        if f["accuracy"] == "interpolated":
            reasons.add("INTERPOLATION")
        if f["layer"] == "address":
            numbers.add((f["housenumber"] or "").lower())
        else:
            reasons.add("STREET_LAYER")
        hits.append(candidate)
    if len(entities) > 1 or any(len(values) > 1 for values in observations.values()):
        stop.add("COMPETING_ENTITIES")
    if not hits:
        stop.add("NO_SUPPORTED_ALTERNATIVE")
    if len(numbers) > 1:
        reasons.add("COMPETING_CIVICS")
    if numbers and None not in civic and numbers != civic:
        reasons.add("CIVIC_NOT_CONFIRMED")
    resolution = "WITHHELD"
    supports = []
    witness: Row = {}
    if not stop:
        # Only equivalent witnesses can choose a tie representative. A street
        # witness is never an endorsement of that feature's civic designation.
        witness = min(hits, key=lambda r: r["score_position"])
        resolution = "STREET"
        supports = ["country", "region", "locality", "postcode", "road"]
        if not reasons and len(numbers) == 1 and numbers == civic:
            resolution = "NUMBERED_ADDRESS"
            supports.append("house_number")
    reasons.update(stop)
    ambiguous = any(
        r.startswith(("COMPETING_", "CONFLICT_", "AMBIGUOUS_"))
        or r in ("REPRESENTATION_CONFLICT", "CIVIC_CONFLICT", "OVERLAPPING_ASSERTIONS")
        for r in reasons
    )
    trace_json = json_text(traces)
    return dict(
        source_file=row["source_file"],
        source_logical_record_number=row["source_logical_record_number"],
        stable_source_row_id_v1=row["stable_source_row_id_v1"],
        version=VERSION,
        experimental=True,
        resolution=resolution,
        ambiguous=ambiguous,
        **{
            key: witness.get(key)
            for key in (
                "request_execution_id",
                "pelias_rank",
                "score_position",
                "query_semantic_id",
            )
        },
        raw_feature_sha256=witness.get("candidate", {}).get("raw_feature_sha256"),
        method=witness.get("candidate", {}).get("accuracy"),
        supported=supports,
        blocked=sorted(reasons),
        reasons=sorted(
            reasons | ({"LITERAL_RETURNED_POOL_ONLY"} if witness else set())
        ),
        alignment_json=trace_json,
        alignment_sha256=sha(trace_json.encode()),
    )


def project(rows: list[Row], chunk: dict[str, list[Row]], parser: str) -> list[Row]:
    groups = defaultdict(list)
    links = defaultdict(list)
    for link in chunk["score_request_link"]:
        links[identity(link)].append(link)
    for result in chunk["score_candidate"]:
        groups[identity(result)].append(result)
    out = [
        decide(r, links.pop(identity(r), []), groups.pop(identity(r), []), parser)
        for r in rows
    ]
    check(not links and not groups, "SUGGESTION_ORPHAN")
    return out
