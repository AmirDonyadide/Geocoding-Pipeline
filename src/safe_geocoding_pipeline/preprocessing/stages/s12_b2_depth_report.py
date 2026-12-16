"""Descriptive depth evidence over sealed synthetic B2 calibration publications."""

# mypy: disallow-untyped-calls=False

from collections import Counter, defaultdict
from collections.abc import Sequence
from typing import Any

from . import s12_b2_calibration as calibration
from . import s12_b2_contract as b
from . import s12_b2_publication as publication
from . import s12_storage as storage
from .s12_b2_catalog import Catalog

VERSION = "stage12_b2_synthetic_depth_report_v1"
MAX_FIXTURE_POPULATION = 4096
Intent = tuple[str, int, int]
Record = dict[str, Any]


def _intent(key: Intent) -> Record:
    kind, depth, repetition = key
    return {"role": kind, "depth": depth, "repetition": repetition}


def _histogram(counter: Counter[int] | Counter[str]) -> list[Record]:
    return [{"value": key, "count": value} for key, value in sorted(counter.items())]


def _publication_counts(catalog: Catalog, reader: publication.ArtifactReader) -> Record:
    observation = reader.observation
    counts: Counter[int] = Counter()
    ranks: Counter[int] = Counter()
    layers: Counter[str] = Counter()
    providers: Counter[str] = Counter()
    strata: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    sources = set()
    sources_with_candidates = set()
    for q in reader.ids():
        execution = reader.execution(q)
        n = execution["candidate_count"]
        counts[n] += 1
        cells: set[tuple[str, str]] = set()
        for context in catalog.contexts(q):
            source_id = context["stable_source_row_id_v1"]
            sources.add(source_id)
            if n:
                sources_with_candidates.add(source_id)
            cells.update(
                (field, context[field])
                for field in ("country", "script", "representation")
            )
        # A request appears only once per cell, though it may belong to several cells.
        for cell in cells:
            strata[cell]["observed_requests"] += 1
            strata[cell]["requests_with_candidates"] += n > 0
            strata[cell]["candidate_positions"] += n
    for hit in publication.relation_rows(reader.root, "request_candidate"):
        ranks[hit["rank"]] += 1
        layers[hit["layer"]] += 1
        providers[hit["source"]] += 1
    summary = storage.metadata(storage.read(reader.root / "summary.json"))[
        "operational"
    ]
    return {
        **_intent((observation.kind, observation.size, observation.repetition)),
        "manifest_sha256": observation.publication_sha256,
        "distinct_observed_source_rows": len(sources),
        "observed_source_rows_with_candidates": len(sources_with_candidates),
        "observed_source_rows_with_only_empty_responses": len(
            sources - sources_with_candidates
        ),
        "requests_expected_in_observation": observation.semantic_count,
        "requests_observed": counts.total(),
        "valid_empty_requests": counts[0],
        "returned_positions": ranks.total(),
        "candidate_count_per_request": _histogram(counts),
        "candidate_positions_by_rank": _histogram(ranks),
        "candidate_positions_by_layer": _histogram(layers),
        "candidate_positions_by_provider": _histogram(providers),
        "request_availability_by_stratum": [
            {"dimension": field, "value": label, **strata[(field, label)]}
            for field, label in sorted(strata)
        ],
        "operational_counts": summary["counts"],
        "attempt_categories": summary["attempt_categories_and_bytes"]["by_kind"][
            "DATA"
        ],
    }


def summarize(
    catalog: Catalog,
    selection: Record,
    readers: Sequence[publication.ArtifactReader],
    *,
    window_hash: str,
    selection_hash: str,
    authority: Any,
) -> Record:
    """Reuse the frozen adequacy calculation and summarize verified fixture availability.

    Requires concrete synthetic calibration readers. Incomplete evidence returns
    a diagnostic rather than running selection, and there is no label or
    protected-data input path. The publication and calibration readers retain
    their existing revalidation responsibilities.
    """
    b.require(
        catalog.binding["population_scope"]
        == selection["population_scope"]
        == b.SYNTHETIC,
        "B2_SYNTHETIC_DEPTH_REPORT_ONLY",
    )
    b.require(
        all(
            catalog.binding[key] <= MAX_FIXTURE_POPULATION
            for key in ("source_count", "semantic_count", "map_count")
        ),
        "B2_SYNTHETIC_DEPTH_REPORT_LIMIT",
    )
    authority.require("calibration_selection", selection_hash, selection)
    catalog.verify()
    expected = {
        (item["kind"], item["size"], item["repetition"])
        for item in selection["intents"]
    }
    present: dict[Intent, publication.ArtifactReader] = {}
    for reader in readers:
        b.require(
            type(reader) is publication.ArtifactReader
            and reader.catalog is catalog
            and reader.manifest["kind"] == b.SYNTHETIC + "_" + publication.CALIBRATION
            and reader.observation.population_scope == b.SYNTHETIC
            and reader.observation.window_plan_sha256 == window_hash,
            "B2_DEPTH_REPORT_CALIBRATION_READER_REQUIRED",
        )
        obs = reader.observation
        key = (obs.kind, obs.size, obs.repetition)
        b.require(key in expected and key not in present, "B2_CALIBRATION_TOTALITY")
        present[key] = reader
    missing = expected - present.keys()
    with_requests = {
        row["stable_source_row_id_v1"]
        for row in catalog.population_mapback()
        if row["query_semantic_id"] is not None
    }
    report = {
        "version": VERSION,
        "population_scope": b.SYNTHETIC,
        "selection_sha256": selection_hash,
        "window_plan_sha256": window_hash,
        "fixture_C": selection["C"],
        "fixture_T": selection["T"],
        "catalog_semantic_requests": catalog.binding["semantic_count"],
        "catalog_source_rows": catalog.binding["source_count"],
        "source_rows_with_requests": len(with_requests),
        "source_rows_without_requests": catalog.binding["source_count"]
        - len(with_requests),
        "planned_tail_stratum_coverage": selection["coverage"],
        "independent_relevance": "UNAVAILABLE_WITHOUT_INDEPENDENT_LABELS",
        "scientific_N_selected": False,
        "missing_observations": [_intent(key) for key in sorted(missing)],
        "adequacy": None,
        "depth_requirements": [],
    }
    if missing:
        return {**report, "status": "INCOMPLETE_CALIBRATION", "observations": None}
    if any(
        cell["selected_sources"] < cell["required_sources"]
        for cell in selection["coverage"]
    ):
        return {
            **report,
            "status": "INSUFFICIENT_CALIBRATION_COVERAGE",
            "observations": None,
        }

    comparison_counts: dict[tuple[str, int], Counter[str]] = defaultdict(Counter)

    def comparison(row: Record) -> None:
        if row.get("comparison"):
            key = (row["comparison"], row["size"])
            counts = comparison_counts[key]
            counts["context_comparisons"] += 1
            counts["context_evidence_losses"] += not row["preserved"]
            if "repeats_equal" in row:
                counts["repeat_disagreements"] += not row["repeats_equal"]
            if "within_T_no_novelty_beyond_C" in row:
                counts["contexts_with_new_witness_beyond_C"] += not row[
                    "within_T_no_novelty_beyond_C"
                ]
        if row.get("diagnostic") == "ADJACENT_RANK":
            key = (row["observation"] + "_MARGINAL", row["rank"])
            counts = comparison_counts[key]
            counts["context_candidate_positions"] += 1
            for field in (
                "new_compatible_tokens",
                "new_unresolved_tokens",
                "new_opaque_tokens",
            ):
                counts[field] += row[field]

    adequacy = calibration.evaluate(
        catalog,
        selection,
        tuple(reader.observation for reader in present.values()),
        window_hash=window_hash,
        selection_hash=selection_hash,
        authority=authority,
        comparison_writer=comparison,
    )
    observations = []
    for key in sorted(present):
        reader = present[key]
        observations.append(_publication_counts(catalog, reader))
        reader.validate()
    catalog.verify()
    return {
        **report,
        "status": adequacy["disposition"],
        "observations": observations,
        "adequacy": adequacy,
        "context_evidence_counts": [
            {"comparison": comparison_kind, "rank_or_limit": depth, **counts}
            for (comparison_kind, depth), counts in sorted(comparison_counts.items())
        ],
        "depth_requirements": [
            {
                "depth": depth,
                "disposition": (
                    "REUSE_EXACT_FULL_C_AFTER_OWNER_DECISION"
                    if depth == selection["C"]
                    else "COMPLETE_DIRECT_N_REQUIRED_AFTER_OWNER_DECISION"
                )
                if depth in adequacy["eligible_limits"]
                else (
                    adequacy["disposition"]
                    if not adequacy["eligible_limits"]
                    else "FAILED_PREFIX_OR_DIRECT_PAIR_PRESERVATION"
                ),
            }
            for depth in selection["grid"]
        ],
    }
