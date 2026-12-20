"""Rehearse fixed invented reviewer packets in a fresh private temporary directory.

No input files, output paths, operational data or credentials are accepted.
Scripted judgments exercise interfaces without establishing independent truth.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile

from safe_geocoding_pipeline.matching_v01 import engine, model
from safe_geocoding_pipeline.matching_v01 import review_evaluation as review
from safe_geocoding_pipeline.matching_v01.fixtures import example
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.scoring_v01 import blinded_labels as blind


@dataclass(frozen=True)
class RehearsalResult:
    output_directory: Path
    stage13_outcomes: dict[str, int]
    stage13_disagreements: int
    stage14_population: int
    stage14_accepted: int
    stage14_no_query: int
    stage14_precision: float | None
    stage14_label_coverage: float | None
    stage14_positional_errors: int
    scientific_acceptance: str


def _save(root: Path, name: str, value: object) -> None:
    path = root / name
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with os.fdopen(
        os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
    ) as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def _text_digest(text: str) -> str:
    return sha256(text.encode()).hexdigest()


def _model_digest(value: object) -> str:
    return model.digest(value).hex()


def _stage13(root: Path) -> model.Row:
    root.mkdir(mode=0o700)
    binding = {
        field: _text_digest("invented-" + field) for field in blind.BINDING_FIELDS
    }
    cases = [
        dict(
            source_file="invented.csv",
            source_logical_record_number=i,
            stable_source_row_id_v1=_text_digest(f"invented-row-{i}"),
            request_execution_id=_text_digest("invented-execution"),
            pelias_rank=i,
            raw_feature_sha256=_text_digest(f"invented-feature-{i}"),
            source_address=f"Invented source address {i}",
            candidate_address=f"Invented candidate address {i}",
        )
        for i in range(1, 5)
    ]
    presentation, private_map = blind.prepare(
        cases, binding=binding, population_scope=b2.SYNTHETIC, seed=152
    )
    template = [
        dict(
            case_id=case["case_id"], relevance=None, reference_id="",
            reference_date="", reference_independence=None, reason="",
        )
        for case in presentation["cases"]
    ]
    for who in ("reviewer-a", "reviewer-b"):
        _save(root, f"{who}/presentation.json", presentation)
        _save(root, f"{who}/blank-judgments.json", template)
    _save(root, "custodian/private-map.json", private_map)
    pinned_presentation = b2.digest(presentation)
    pinned_map = b2.digest(private_map)

    def vote(case: model.Row, value: str) -> model.Row:
        return dict(
            case_id=case["case_id"], relevance=value,
            reference_id="invented-independent-register-1",
            reference_date="2026-01-01", reference_independence="INDEPENDENT",
            reason="Invented fixture judgment, not empirical truth.",
        )

    # Anonymous positions exercise branches without providing actual truth.
    left_votes = [
        vote(presentation["cases"][0], "RELEVANT"),
        vote(presentation["cases"][1], "NOT_RELEVANT"),
        vote(presentation["cases"][2], "AMBIGUOUS"),
    ]
    right_votes = deepcopy(left_votes)
    right_votes[0]["relevance"] = "NOT_RELEVANT"
    right_votes[1]["reference_independence"] = "UNKNOWN"
    left = blind.review(presentation, "reviewer-a", left_votes)
    right = blind.review(presentation, "reviewer-b", right_votes)
    review_hashes = [b2.digest(left), b2.digest(right)]

    def resolve13(third: model.Row | None = None) -> tuple[model.Row, model.Row]:
        return blind.resolve(
            presentation, private_map, [left, right], binding=binding,
            expected_presentation_sha256=pinned_presentation,
            expected_map_sha256=pinned_map, expected_review_sha256=review_hashes,
            adjudication=third,
            expected_adjudication_sha256=b2.digest(third) if third else None,
        )

    _, before = resolve13()
    assert before["outcome_counts"] == {
        "UNKNOWN": 2, "AMBIGUOUS": 1, "UNJUDGED": 1
    }
    third = blind.review(
        presentation, "reviewer-c", [vote(presentation["cases"][0], "RELEVANT")],
        prior_reviews=review_hashes,
    )
    labels, report = resolve13(third)
    assert report["outcome_counts"] == {
        "RELEVANT": 1, "UNKNOWN": 1, "AMBIGUOUS": 1, "UNJUDGED": 1
    }
    assert len(labels["labels"]) == 3
    for name, doc in {
        "presentation": presentation, "left": left, "right": right, "third": third,
        "labels": labels, "before": before, "report": report,
    }.items():
        _save(root, f"checks/{name}.json", doc)
    _save(root, "custodian/pinned-digests.json", dict(
        presentation=pinned_presentation, private_map=pinned_map,
        reviews=review_hashes, adjudication=b2.digest(third), labels=b2.digest(labels),
    ))
    return report


def _stage14(root: Path) -> model.Row:
    root.mkdir(mode=0o700)
    packets = [*example(1), *example(14, name="invented-no-query.csv")]
    assert all(packet.proof() == packet.attachment for packet in packets)
    decisions = {
        packet.r: engine.decide(
            packet, "SYNTHETIC", lambda _: (False, {}), b"a" * 32, b"b" * 32,
            lambda _: False,
        ).decision
        for packet in packets
    }
    presentation, private_map = review.prepare(
        packets, decisions, protocol_sha256="a" * 64, seed=4,
        point_targets={packets[0].r: dict(
            target="invented-building", epoch="2026-01-01", crs="OGC:CRS84"
        )},
    )
    template = [
        dict(
            question=question, value=None, reference_id="", reference_date="",
            reference_independence=None, reason="",
        )
        for question in presentation["questions"]
    ]
    for who in ("reviewer-a", "reviewer-b"):
        _save(root, f"{who}/identity-phase.json", presentation["identity_cases"])
        _save(root, f"{who}/blank-identity-judgments.json", [
            item for item in template
            if not item["question"].startswith(("method|", "control|"))
        ])
        # Phase two stays with the custodian until identity reviews are sealed.
        _save(root, f"custodian/{who}-geometry-phase.json", presentation["geometry_cases"])
        _save(root, f"custodian/{who}-blank-geometry-judgments.json", [
            item for item in template
            if item["question"].startswith(("method|", "control|"))
        ])
    _save(root, "custodian/full-presentation.json", presentation)
    _save(root, "custodian/private-map.json", model.pack(private_map))
    pinned_presentation, pinned_map = _model_digest(presentation), _model_digest(private_map)
    # Preserve occurrence tuples and binary identities using the existing codec.
    private_map = model.unpack(json.loads((root / "custodian/private-map.json").read_text()))
    assert _model_digest(private_map) == pinned_map

    case = next(case for case in presentation["identity_cases"] if case["candidates"])
    cid = case["case_id"]
    aid = next(iter(case["candidates"]))
    question = f"identity|{cid}|{aid}|ADDRESS"

    def vote(question: str, value: object) -> model.Row:
        return dict(
            question=question, value=value,
            reference_id="invented-independent-register-1",
            reference_date="2026-01-01", reference_independence="INDEPENDENT",
            reason="Invented fixture answer card, not empirical truth.",
        )

    # Fixed fixture truth never copies the model's selected entity or coordinate.
    answer_card = dict(
        namespace="fiction/DE", version="v1", level="ADDRESS",
        code='["DE","town-1","street-1","civic-1"]#unit1',
    )
    left_votes = [
        vote(question, "TRUE"),
        vote(f"entity|{cid}|{aid}|ADDRESS", answer_card),
        vote(f"tier|{cid}|ADDRESS", "EXACT_ADDRESS"),
        vote(f"method|{cid}|{aid}", "VERIFIED_BUILDING"),
        *[vote(f"opportunity|{case['case_id']}", "TRUE" if case["candidates"] else "FALSE")
          for case in presentation["identity_cases"]],
    ]
    right_votes = deepcopy(left_votes)
    right_votes[0]["value"] = "FALSE"
    left = review.review(presentation, "reviewer-a", left_votes)
    right = review.review(presentation, "reviewer-b", right_votes)
    review_hashes = [_model_digest(left), _model_digest(right)]

    def resolve14(third: model.Row | None = None) -> model.Row:
        return review.resolve(
            presentation, private_map, [left, right],
            expected_presentation_sha256=pinned_presentation,
            expected_map_sha256=pinned_map, expected_review_sha256=review_hashes,
            adjudication=third,
            expected_adjudication_sha256=_model_digest(third) if third else None,
        )

    before = resolve14()
    assert before["endpoints"][question]["status"] == "DISPUTED"
    third = review.review(
        presentation, "reviewer-c", [vote(question, "TRUE")], prior_reviews=review_hashes
    )
    resolved = resolve14(third)
    report = review.evaluate(
        packets, decisions, private_map, resolved,
        expected_resolved_sha256=_model_digest(resolved),
    )
    assert resolved["endpoints"][question]["status"] == "ADJUDICATED"
    assert resolved["endpoints"][f"control|{cid}"]["status"] == "MISSING"
    assert report["counts"]["population"] == 2
    assert report["counts"]["ACCEPTED"] == report["counts"]["NO_QUERY"] == 1
    assert report["accepted_precision"] == report["accepted_label_coverage"] == 1
    assert report["positional_errors"] == []
    assert report["scientific_acceptance"] == "OPEN"
    for name, doc in {
        "left": left, "right": right, "third": third, "before": before,
        "resolved": resolved, "report": report,
    }.items():
        _save(root, f"checks/{name}.json", doc)
    _save(root, "custodian/pinned-digests.json", dict(
        presentation=pinned_presentation, private_map=pinned_map, reviews=review_hashes,
        adjudication=_model_digest(third), resolved=_model_digest(resolved),
    ))
    return report


def rehearse() -> RehearsalResult:
    """Use only fixed invented inputs and preserve fresh private inspection files."""
    os.environ["PROJ_NETWORK"] = "OFF"
    root = Path(tempfile.mkdtemp(prefix="safe-reviewer-rehearsal-"))
    root.chmod(0o700)
    stage13 = _stage13(root / "stage13")
    stage14 = _stage14(root / "stage14")
    return RehearsalResult(
        output_directory=root,
        stage13_outcomes=stage13["outcome_counts"],
        stage13_disagreements=stage13["disagreements"],
        stage14_population=stage14["counts"]["population"],
        stage14_accepted=stage14["counts"]["ACCEPTED"],
        stage14_no_query=stage14["counts"]["NO_QUERY"],
        stage14_precision=stage14["accepted_precision"],
        stage14_label_coverage=stage14["accepted_label_coverage"],
        stage14_positional_errors=len(stage14["positional_errors"]),
        scientific_acceptance=stage14["scientific_acceptance"],
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.parse_args(argv)
    result = rehearse()
    print("Synthetic reviewer rehearsal completed.")
    print(f"Private output directory {result.output_directory}")
    print("Stage 13 outcomes " + ", ".join(
        f"{outcome}={count}" for outcome, count in sorted(result.stage13_outcomes.items())
    ))
    print(f"Stage 13 original disagreements {result.stage13_disagreements}")
    print(
        f"Stage 14 population {result.stage14_population}, accepted {result.stage14_accepted}, "
        f"no query {result.stage14_no_query}"
    )
    print(
        f"Stage 14 accepted precision {result.stage14_precision}, "
        f"label coverage {result.stage14_label_coverage}"
    )
    print(f"Stage 14 comparable positional errors {result.stage14_positional_errors}")
    print(f"Scientific acceptance {result.scientific_acceptance}")
    print("Keep custodian and checks directories away from reviewer workspaces.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
