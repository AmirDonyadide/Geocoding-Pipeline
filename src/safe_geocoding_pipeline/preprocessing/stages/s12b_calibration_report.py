"""Bounded descriptive reporting alongside the authoritative B2 evaluator.

No input loader, execution permission, N decision, or scientific threshold is
introduced here. The caller supplies the existing admitted catalogue, selection,
closed observation readers and phase writer. Counts describe query/context
associations, not independent source rows or judged geographic correctness.
"""

from __future__ import annotations

import hashlib
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from . import s12_b2_calibration as calibration
from . import s12_b2_contract as b

if TYPE_CHECKING:
    from .s12_b2_catalog import Catalog
    from .s12_public_operations import Authority

VERSION = "stage12b_calibration_descriptive_report_v1"
Record = dict[str, Any]
_TOKEN_FIELDS = (
    "new_compatible_tokens", "new_unresolved_tokens", "new_opaque_tokens"
)


class _Counts:
    """Finite counters over existing ordered evaluator output; no row retention."""

    def __init__(self, selection: Record, writer: Callable[[Record], Any]) -> None:
        self.C, self.T = selection["C"], selection["T"]
        self.grid = tuple(selection["grid"])
        self.writer = writer
        self.digest = hashlib.sha256(b"[")
        self.rows = 0
        self.last_context: tuple[str, str] | None = None
        self.coverage = 0
        self.comparisons: dict[tuple[str, int], Counter[str]] = defaultdict(Counter)
        self.ranks: dict[tuple[str, int, int], Counter[str]] = defaultdict(Counter)

    def append(self, row: Record) -> None:
        encoded = b.canonical(row)
        diagnostic = row.get("diagnostic")
        comparison = row.get("comparison")
        if diagnostic == "COVERAGE":
            b.require(self.last_context is None, "B2_REPORT_COVERAGE_ORDER")
            self.coverage += 1
        else:
            key = row["semantic"], row["context"]
            b.require(
                all(type(x) is str and len(x) == 64 for x in key)
                and (self.last_context is None or key >= self.last_context),
                "B2_REPORT_CONTEXT_ORDER",
            )
            self.last_context = key
            if comparison is not None:
                b.require(
                    comparison in ("FULL_C_PREFIX", "TAIL", "PAIRED")
                    and row["size"] in (
                        (self.T,) if comparison == "TAIL" else self.grid
                    ),
                    "B2_REPORT_COMPARISON_KIND",
                )
                counter = self.comparisons[(comparison, row["size"])]
                counter["context_comparisons"] += 1
                for field, output in (
                    ("preserved", "context_evidence_losses"),
                    ("repeats_equal", "repeat_disagreements"),
                    ("within_T_no_novelty_beyond_C", "contexts_with_new_tail_witness"),
                    ("whole_T_preserved_by_C", "contexts_with_cross_depth_loss"),
                ):
                    if field in row:
                        b.require(type(row[field]) is bool, "B2_REPORT_BOOLEAN")
                        counter[output] += not row[field]
            elif diagnostic == "ADJACENT_RANK":
                role = row["observation"]
                repeat = row.get("repetition", 0)
                rank = b.uint(row["rank"], True)
                b.require(
                    (role == "FULL_C" and repeat == 0 and rank <= self.C)
                    or (role == "TAIL" and repeat in (0, 1) and rank <= self.T),
                    "B2_REPORT_RANK",
                )
                counter = self.ranks[(role, repeat, rank)]
                counter["context_candidate_positions"] += 1
                for field in _TOKEN_FIELDS:
                    counter[field] += b.uint(row[field])
                for field in ("coarse", "duplicate_K", "duplicate_full_feature"):
                    b.require(type(row[field]) is bool, "B2_REPORT_BOOLEAN")
                    counter[field] += row[field]
            else:
                b.require(
                    diagnostic in ("GRID_TRANSITION", "TAIL_PREFIX_POLICY", "DIRECT_POLICY"),
                    "B2_REPORT_DIAGNOSTIC_KIND",
                )
        # The authoritative phase writer sees the exact original evaluator row.
        # Failure or mutation prevents a successful report, with no retry here.
        self.writer(row)
        b.require(b.canonical(row) == encoded, "B2_REPORT_WRITER_MUTATED_ROW")
        if self.rows:
            self.digest.update(b",")
        self.digest.update(encoded[:-1])
        self.rows += 1

    def finish(self, result: Record, selection: Record) -> Record:
        digest = self.digest.copy()
        digest.update(b"]\n")
        b.require(
            digest.hexdigest() == result["comparison_inventory_sha256"]
            and self.coverage == len(selection["coverage"]),
            "B2_REPORT_COMPARISON_BINDING",
        )
        denominators = [
            self.comparisons[("FULL_C_PREFIX", n)]["context_comparisons"]
            for n in self.grid
        ]
        b.require(len(set(denominators)) == 1, "B2_REPORT_CONTEXT_TOTALITY")
        contexts = denominators[0]
        with_candidates = self.ranks[("FULL_C", 0, 1)]["context_candidate_positions"]
        b.require(0 <= with_candidates <= contexts, "B2_REPORT_AVAILABILITY_TOTALITY")
        return {
            "comparison_rows": self.rows,
            "coverage_rows": self.coverage,
            "availability_unit": "QUERY_CONTEXT_ASSOCIATION",
            "full_C_contexts": contexts,
            "full_C_contexts_with_candidates": with_candidates,
            "full_C_contexts_with_valid_empty_response": contexts - with_candidates,
            "context_evidence_counts": [
                {"comparison": kind, "limit": n, **counter}
                for (kind, n), counter in sorted(self.comparisons.items())
            ],
            "context_rank_counts": [
                {"observation": kind, "repetition": repeat, "rank": rank, **counter}
                for (kind, repeat, rank), counter in sorted(self.ranks.items())
            ],
        }


def evaluate_with_report(
    catalog: Catalog,
    selection: Record,
    observations: Iterable[calibration.Observation],
    *,
    window_hash: str,
    selection_hash: str,
    authority: Authority,
    comparison_writer: Callable[[Record], Any],
) -> tuple[Record, Record]:
    """Return the unchanged scientific result and a bounded descriptive report.

    The existing evaluator enforces DEVELOPMENT counts, authority, exact ordered
    workload totality, publication reopening, coverage and window bindings. A
    missing, rejected, or failed observation raises; it never becomes a valid
    empty response. Existing CLI admission and phase publication remain required.
    No additional catalogue hash or observation read is performed by this adapter.
    """
    C, T = b.uint(selection["C"], True), b.uint(selection["T"], True)
    b.require(
        5 <= C < T <= 40 and T > 10
        and selection["grid"] == sorted({1, 3, 5, C}),
        "B2_CALIBRATION_LIMITS",
    )
    b.require(
        selection["population_scope"] in (b.SYNTHETIC, b.DEVELOPMENT),
        "B2_POPULATION_SCOPE",
    )
    selection_content = b.digest(selection)
    catalog_binding = b.digest(catalog.binding)
    counts = _Counts(selection, comparison_writer)
    result: Record = calibration.evaluate(
        catalog, selection, observations,
        window_hash=window_hash, selection_hash=selection_hash,
        authority=authority, comparison_writer=counts.append,
    )
    b.require(
        b.digest(selection) == selection_content
        and b.digest(catalog.binding) == catalog_binding,
        "B2_REPORT_INPUT_CHANGED",
    )
    summary = counts.finish(result, selection)
    report = {
        "schema_version": VERSION,
        "population_scope": result["population_scope"],
        "catalog_binding_sha256": catalog_binding,
        "selection_sha256": selection_hash,
        "selection_content_sha256": selection_content,
        "window_plan_sha256": window_hash,
        "adequacy_result_sha256": b.digest(result),
        "comparison_inventory_sha256": result["comparison_inventory_sha256"],
        "calibration_inventory_sha256": result["calibration_inventory_sha256"],
        "catalog_source_rows": catalog.binding["source_count"],
        "catalog_semantic_requests": catalog.binding["semantic_count"],
        "C": C, "T": T, "grid": list(counts.grid),
        "disposition": result["disposition"],
        "scientific_N_selected": False,
        "independent_relevance": "UNAVAILABLE_WITHOUT_INDEPENDENT_LABELS",
        "no_query_rows": "RETAINED_IN_CATALOGUE_NOT_IN_COMPARISON_DENOMINATOR",
        **summary,
        "depth_requirements": [
            {
                "depth": n,
                "eligible_for_owner_review": n in result["eligible_limits"],
                "after_owner_selection": (
                    "VERIFY_FULL_C_REUSE" if n == C else "COMPLETE_DIRECT_N_REQUIRED"
                ),
            }
            for n in counts.grid
        ],
    }
    return result, report
