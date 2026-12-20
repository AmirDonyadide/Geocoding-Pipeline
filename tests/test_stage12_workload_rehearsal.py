"""Cross-check the Stage 12 planning arithmetic with independent small counts."""

from __future__ import annotations

from itertools import product
import json

import pytest

import stage12_workload_rehearsal as review
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2


def test_accepted_total_checks() -> None:
    result = review.development()
    # Independent context histogram and request multiplicity totals from the reports.
    assert result["hypotheses"] == 14_831 + 2 * 31_948 + 3 * 21_250 + 4 * 50
    assert result["hypotheses"] == 68_983 + 73_606 + 56 + 32
    assert result["distinct_requests"] == 68_983 + 36_803 + 14 + 5 == 81_773 + 24_032
    assert result["eligible_family_links"] == 172_112
    assert result["within_context_reduction"] == 14_694 + 14_741
    assert result["semantic_reduction"] == 36_872
    assert result["q1_only"] == 53 and result["q2_only"] == 178
    assert result["both_full_roles"] == 33_924
    assert result["eligible_sources"] == 34_155
    assert result["no_query_sources"] == 845
    assert result["sources"] == 35_000
    assert result["source_request_pairs_min"] == 105_838
    assert result["source_request_pairs_max"] == 105_871
    assert result["extra_per_file_requests_min"] == 0
    assert result["extra_per_file_requests_max"] == 66


def test_sharing_bounds_cover_every_two_role_assignment() -> None:
    # Three rows in two files, each role absent or contributing one of two requests.
    for values in product((0, 1, 2), repeat=6):
        if not any(values):
            continue
        links = [(i // 2, q) for i, q in enumerate(values) if q]
        pairs = set(links)
        requests = {q for _, q in pairs}
        shared = sum(sum(key == q for _, key in pairs) > 1 for q in requests)
        both = {a for a, b in zip(values[::2], values[1::2]) if a == b and a}
        bounds = review.sharing_bounds(len(links), len(requests), len(both), shared)
        extra = len({(r // 2, q) for r, q in pairs}) - len(requests)
        assert (
            bounds["source_request_pairs_min"]
            <= len(pairs)
            <= bounds["source_request_pairs_max"]
        )
        assert (
            bounds["extra_per_file_requests_min"]
            <= extra
            <= bounds["extra_per_file_requests_max"]
        )


@pytest.mark.parametrize(
    "counts", [(4, 3, 1, 1), (10, 2, 0, 3), (2, 3, 0, 0), (1, 1, -1, 0)]
)
def test_impossible_counts_rejected(counts: tuple[int, int, int, int]) -> None:
    with pytest.raises(ValueError):
        review.sharing_bounds(*counts)


def test_occurrences_survive_sharing_and_replay() -> None:
    result = review.rehearse()
    assert result == review.rehearse()
    assert result["scope"] == b2.SYNTHETIC
    assert result["sources"] == 8 and result["no_query_sources"] == 1
    assert result["family_links"] == 20
    assert result["source_request_pairs"] == 12
    assert result["file_request_pairs"] == 10
    assert result["distinct_requests"] == 7
    assert result["multi_source_requests"] == 4
    assert result["multi_file_requests"] == 3
    assert result["extra_per_file_requests"] == 3
    assert result["connected_groups"] == 3
    assert result["excluded_rows"] == 5
    assert result["validation_rows"] == 2
    assert result["reserve_sha256"] == (
        "41306d7594cbe79abae998dcbaf0704669a24a19e4d4e29274d335d743c980ef"
    )
    assert "ledger" not in json.dumps(result)
    assert "source_file" not in json.dumps(result)


def test_omit_only_the_family_link_and_keep_the_original_primary() -> None:
    arms = review.rehearse()["omit_one_family"]
    assert set(arms) == {"Q1", "Q2", "Q3", "Q4", "Q5", "Q6"}
    assert all(arm["sources_losing_all_queries"] == 0 for arm in arms.values())
    # Q3 retains all Q1 requests. B loses its Q2 primary but A still needs the request.
    assert not any(arms["Q1"].values())
    assert arms["Q2"]["sources_losing_primary"] == 1
    assert arms["Q2"]["global_requests_saved"] == 0
    assert arms["Q3"]["source_request_pairs_lost"] == 1
    assert arms["Q3"]["global_requests_saved"] == 0
    assert arms["Q4"]["source_request_pairs_lost"] == 2
    assert arms["Q4"]["global_requests_saved"] == 1
    for family in ("Q5", "Q6"):
        assert arms[family]["source_request_pairs_lost"] == 1
        assert arms[family]["global_requests_saved"] == 1
