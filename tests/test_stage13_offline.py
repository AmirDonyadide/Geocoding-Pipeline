"""Bounded fictional controls for the checkout-only scoring and inspection path."""

# ruff: noqa: E402
# mypy: disallow-untyped-calls=False
from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from typing import Any
import sys

import pytest
from test_stage13_scoring import _source, _features, _link

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_storage as io,
)
from safe_geocoding_pipeline.preprocessing.stages.s01_identity import (
    stable_source_row_id_v1,
)
from safe_geocoding_pipeline.scoring_v01 import (
    development,
    evaluation as ev,
    experiments,
    policy,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
try:
    import stage13_handoff as hand
    import stage13_anchors as fine
    import stage13_offline as cli
    import stage13_study as study
finally:
    sys.path.pop(0)


def fixture(
    metadata: dict[str, str] | None = None,
    interpretation: Any = "CIVIC",
    role: Any = "NATIVE",
) -> tuple[hand.Row, fine.TypedCard]:
    typed = dict(
        street="Prüfweg", civic="007A", unit="B", interpretation=interpretation
    )
    contents = dict(**_source("DE", "01234", "Luma"), id="A", scope=b.SYNTHETIC)
    contents["stage03_clean_region_in_country"] = "Testland"
    contents.update(metadata or {})
    contents["fictional_typed_" + role.lower()] = typed
    digest = b.sha(hand.encode(contents))
    representation = b.sha(hand.encode(typed))
    source = dict(
        contents,
        source_file="invented_0.csv",
        source_logical_record_number=1,
        source_file_sha256=digest,
        stable_source_row_id_v1=stable_source_row_id_v1(digest, 1),
        stage06_native_exact_candidate_id=representation if role == "NATIVE" else None,
        stage06_standard_exact_candidate_id=representation
        if role == "STANDARD"
        else None,
    )
    card = fine.TypedCard(
        "a" * 64,
        ev._source(source),
        role,
        representation,
        "DE",
        "Luma",
        "Testland",
        **typed,
    )
    return source, card


def bind(source: hand.Row, card: fine.TypedCard) -> policy.Evidence:
    return fine.anchors(
        source,
        card,
        snapshot="a" * 64,
        expected_record_sha256=b.sha(hand.encode(source)).hex(),
    )


def content(source: hand.Row, card: fine.TypedCard) -> development.DevelopmentRow:
    props = dict(
        country_a="DEU",
        postalcode="01234",
        locality="Luma",
        region="Testland",
        street="Prüfweg",
    )
    hits = _features(
        "q1",
        [
            {**props, "housenumber": "007"},
            {**props, "housenumber": "007A"},
            {**props, "housenumber": "007A", "country_a": "AUT"},
        ],
    )
    link = dict(
        _link(role=card.role, family=b"d" * 32),
        stable_source_row_id_v1=card.occurrence[2],
        upstream_channels=[],
        family="Q2" if card.role == "NATIVE" else "Q1",
    )
    q = link["query_semantic_id"]
    ex = link["request_execution_id"]
    execution = dict(
        candidate_count=len(hits),
        request_execution_id=ex.hex(),
        response_sha256=hits[0]["response_sha256"].hex(),
    )
    score = policy.score_row(source, [link], {ex: hits}, bind(source, card))
    return development.DevelopmentRow(source, (link,), {q: execution}, (), score, {})


@pytest.mark.parametrize("role", ["STANDARD", "NATIVE"])
def test_scoped_anchor_and_geographic_negative(role: str) -> None:
    source, card = fixture(role=role)
    row = content(source, card)
    winner, near, wrong = row.score.candidates
    assert winner.score == (0, 17, 0, 0) and winner.key[1] == 2
    assert near.score == (0, 12, 0, 0)
    assert near.evidence["house"]["state"] == "DISAGREEMENT"
    assert wrong.score == (1, 0, 0, 0)
    assert role.lower() in winner.evidence["house"]["credited_assertion"]
    for change in (
        dict(street="parser"),
        dict(occurrence=("other.csv", *card.occurrence[1:])),
        dict(country="JP"),
        dict(region="elsewhere"),
        dict(representation_id=b"x" * 32),
    ):
        with pytest.raises(ValueError):
            bind(source, replace(card, **change))
    with pytest.raises(ValueError):
        bind({**source, "scope": "DEVELOPMENT"}, card)


@pytest.mark.parametrize("meaning", ["AMBIGUOUS_UNIT", "RANGE"])
def test_unit_and_range_are_never_civic(meaning: str) -> None:
    row = content(*fixture(interpretation=meaning))
    assert not any(c.evidence["house"]["exact_points"] for c in row.score.candidates)


@pytest.mark.parametrize(
    "attribute",
    [
        "name",
        "id",
        "business_status",
        "registration",
        "occupancy",
        "business_dates",
        "office_type",
    ],
)
def test_address_only_invariance_with_rebound_snapshot(attribute: str) -> None:
    original = content(*fixture())
    changed = content(*fixture({attribute: "changed"}))
    assert ev._source(original.source) != ev._source(changed.source)

    def outcomes(row: development.DevelopmentRow) -> list[Any]:
        return [
            (
                s.order,
                s.score,
                s.values,
                s.feature,
                [(k, d["state"], d["reason"]) for k, d in s.evidence.items()],
            )
            for s in row.score.candidates
        ]

    assert outcomes(changed) == outcomes(original)
    assert (
        original.score.candidates[0].evidence["house"]["credited_assertion"]
        != changed.score.candidates[0].evidence["house"]["credited_assertion"]
    )


def test_occurrence_and_evidence() -> None:
    row = content(*fixture())
    item = hand.occurrence(row, row.source)
    assert [r["position"] for r in item["ranking"]] == [1, 2, 3]
    assert [r["first_deciding_dimension"] for r in item["ranking"]] == [
        "FIRST_IN_ROW",
        "exact_points",
        "strong_contradictions",
    ]
    assert item["ranking"][0]["feature"]["rank"] == 2
    with pytest.raises(ValueError, match="DECISION"):
        hand.occurrence(replace(row, links=row.links * 2), row.source)
    with pytest.raises(ValueError, match="SOURCE_PREIMAGE"):
        hand.occurrence(
            replace(row, source={**row.source, "source_file_sha256": b"x" * 32}),
            row.source,
        )
    row.score.candidates.pop()
    with pytest.raises(ValueError, match="RANK_TOTALITY"):
        hand.occurrence(row, row.source)


def test_same_features_separate_occurrences_and_ambiguous_evidence() -> None:
    row = content(*fixture())
    other = replace(row, source={**row.source, "source_file": "invented_1.csv"})
    records = [hand.occurrence(r, r.source) for r in (row, other)]
    assert (
        records[0]["source"]["stable_source_row_id_v1"]
        == records[1]["source"]["stable_source_row_id_v1"]
    )
    assert len({ev._source(r["source"]) for r in records}) == 2
    assert (
        study.fixed_pool([row, other], {"labels": []})["union_by_semantic_then_pelias"][
            "label_counts"
        ]["UNJUDGED"]
        == 6
    )


def test_truth_permutation_and_missing_key() -> None:
    case = {
        "source_address": "DE/A",
        "case_id": "case-000001",
        "candidate_address": "synthetic:address:invented-site",
    }
    assert study._judge(case, "A")["relevance"] == ev.RELEVANT
    assert (
        study._judge({**case, "source_address": "US/A"}, "A")["relevance"]
        == ev.NOT_RELEVANT
    )
    assert (
        study._judge({**case, "candidate_address": "unknown"}, "B")["relevance"]
        == ev.UNKNOWN
    )
    assert (
        study._judge({**case, "rank": 100, "score": 0, "case_id": "case-000099"}, "B")[
            "relevance"
        ]
        == ev.RELEVANT
    )


def test_interrupted_seal_retains_partial_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "interrupted"
    io.reserve(folder)
    for name in hand.FILES:
        io.write(folder / name, b"{}")
    manifest = {"files": hand._inventory(folder)[0]}
    real = io.write

    def crash(path: Path, raw: bytes) -> None:
        if path.name == "_COMMITTED":
            raise InterruptedError
        real(path, raw)

    monkeypatch.setattr(io, "write", crash)
    with pytest.raises(InterruptedError):
        cli.publish(folder, manifest)
    with pytest.raises(ValueError, match="MEMBERSHIP"):
        hand.reopen(
            folder,
            next(iter(hand.CASES)),
            hashlib.sha256(hand.encode(manifest)).hexdigest(),
        )
    assert (folder / "manifest.json").is_file()
    with pytest.raises(FileExistsError):
        cli.publish(folder, manifest)


def test_reader_rejects_unsupported_input_before_open(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="INPUT"):
        hand.reopen(tmp_path / "absent", "0" * 64, "a" * 64)
    with pytest.raises(ValueError, match="INPUT"):
        hand.reopen(tmp_path / "holdout-forbidden", next(iter(hand.CASES)), "a" * 64)


def test_atime_and_replacement(tmp_path: Path) -> None:
    p = tmp_path / "sample"
    io.write(p, hand.encode({"raw": "sample"}))
    assert hand._scan(p) == hand._scan(p)
    assert json.loads(p.read_bytes()) == {"raw": "sample"}
    link = tmp_path / "link"
    link.symlink_to(p)
    with pytest.raises(ValueError, match="FILE"):
        hand._scan(link)


@pytest.mark.parametrize(
    "bad", ["empty", "bool", "float", "zero", "overflow", "mutable", "short"]
)
def test_typed_occurrence_required_before_io(tmp_path: Path, bad: str) -> None:
    source, card = fixture()
    name, _, stable = card.occurrence
    invalid: Any = {
        "empty": ("", 1, stable),
        "bool": (name, True, stable),
        "float": (name, 1.0, stable),
        "zero": (name, 0, stable),
        "overflow": (name, 2**64, stable),
        "mutable": (name, 1, bytearray(stable)),
        "short": (name, 1, stable[:-1]),
    }[bad]
    with pytest.raises(ValueError, match="OCCURRENCE_KEY"):
        hand.read_occurrence(
            tmp_path / "absent", next(iter(hand.CASES)), "a" * 64, invalid
        )
    with pytest.raises(ValueError, match="OCCURRENCE_KEY"):
        bind(source, replace(card, occurrence=invalid))


def test_incomplete_execution_policy_and_cross_profile() -> None:
    checkpoint = next(iter(hand.CASES))
    manifest, n_pin = hand.FINAL_INPUTS[3]
    counts = dict(
        manifest=manifest,
        mapped_sources=6,
        mapped_candidates=28,
        raw_candidates=14,
        unique_requests=8,
        fixture_n=3,
    )
    binding = dict(
        population_scope=b.SYNTHETIC,
        projection_kind="SYNTHETIC_TEST_ONLY_STAGE12_DEVELOPMENT_OBSERVATIONAL_PELIAS_CANDIDATE",
        stage12_manifest_sha256=manifest,
        owner_freeze_sha256=n_pin,
        result_limit=3,
    )
    hand.check_binding(checkpoint, binding, counts)
    for field, value in (
        ("projection_kind", "CALIBRATION_ONLY"),
        ("population_scope", "DEVELOPMENT"),
        ("result_limit", 5),
        ("owner_freeze_sha256", "b" * 64),
        ("stage12_manifest_sha256", "a" * 64),
    ):
        with pytest.raises(ValueError, match="PROFILE"):
            hand.check_binding(checkpoint, {**binding, field: value}, counts)


def test_study_rechecks_the_primary_before_reading_labels(tmp_path: Path) -> None:
    row = content(*fixture())
    row.binding.update(
        {name: "a" * 64 for name in experiments.BINDINGS.values()},
        result_limit=3,
    )
    raw = hand.encode({"primary_queries": []})
    io.write(tmp_path / "plan.json", raw)
    with pytest.raises(ValueError, match="PRIMARY_LINEAGE_MISMATCH"):
        study.evaluate([row], tmp_path, {}, {"plan": hashlib.sha256(raw).hexdigest()})


def test_primary_plan_and_footprint_are_order_independent() -> None:
    native = dict(representation="NATIVE", family="Q2", query_semantic_id=b"a" * 32)
    standard = dict(representation="STANDARD", family="Q1", query_semantic_id=b"z" * 32)
    for links in ([standard, native], [native, standard]):
        assert study.primary(links) == b"z" * 32
        assert study.primary(links, True) == b"a" * 32
    assert study.primary([native]) == b"a" * 32
    assert study.primary([{**native, "family": "Q3"}]) is None
