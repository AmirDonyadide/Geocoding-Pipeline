"""Private synthetic geographic experiments and downstream integrity."""

from __future__ import annotations
from pathlib import Path
from typing import Any
from dataclasses import replace
import json

import pytest
import stage14_geography as cli
from safe_geocoding_pipeline.matching_v01 import geographic_validation
from stage14_occurrences import controls
from safe_geocoding_pipeline.matching_v01 import (
    boundary,
    fixtures,
    geographic as geo,
    model,
    publication,
    stream,
)
from safe_geocoding_pipeline.matching_v01.final_input import DEVELOPMENT, FinalInput


def test_read_only_inspection_and_partial_attempt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = tmp_path / "interrupted"
    seal = publication.seal

    def interrupt(path: Path) -> None:
        if path == folder:
            raise OSError("interrupted")
        seal(path)

    monkeypatch.setattr(publication, "seal", interrupt)
    with pytest.raises(OSError, match="interrupted"):
        cli.run(folder, "controls", None)
    assert (folder / "original" / "_COMMITTED").exists() and not (
        folder / "_COMMITTED"
    ).exists()
    with pytest.raises((OSError, ValueError)):
        cli.run(
            folder,
            "controls",
            None,
            model.sha((folder / "receipt.json").read_bytes()).hex(),
        )
    with pytest.raises(FileExistsError):
        cli.run(folder, "controls", None)
    completed = tmp_path / "successor"
    pin, counts = cli.run(completed, "controls", None)
    assert counts["original"]["counts"]["decision"] == 15
    for name in ("10-ambiguous-top-score.csv", "03-exact-withheld.csv"):
        _, view = cli.run(completed, "controls", None, pin, ("original", name, 1))
        assert view["ranked_alternatives"][0]["audit_only_lon_lat"]
        assert view["simulated_lon_lat"] is None and not view["research_export"]
        if name.startswith("10"):
            assert (
                len(view["ranked_alternatives"]) == 2 and view["status"] == "ABSTAINED"
            )
    (completed / "original.evidence.json").write_bytes(b"[]")
    with pytest.raises(ValueError, match="CHANGED"):
        cli.run(completed, "controls", None, pin)


def test_closed_registry_and_scope(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="GEOGRAPHIC_PROFILE"):
        geo.declaration(geo.DIRECT, "controlled")
    with pytest.raises(ValueError, match="GEOGRAPHIC_PROFILE"):
        geo.declaration("00" * 32, "postal")
    p = next(iter(controls()))
    with pytest.raises(ValueError, match="UNENRICHED"):
        geo.attach(p, geo.DIRECT, "postal")
    altered = tmp_path / "verified.rows"
    altered.write_bytes(model.encode(p))
    altered.chmod(0o600)
    with pytest.raises(ValueError, match="REPLAY_PIN"):
        cli.run(tmp_path / "denied", "direct", altered)
    assert not (tmp_path / "denied").exists()
    base = stream.fixture_feed(controls).expected
    for accepted in (DEVELOPMENT, (*DEVELOPMENT[:2], 35_000, 105_804)):
        with pytest.raises(
            ValueError, match="DEVELOPMENT_READER_DISABLED|ACCEPTED_12A_REQUIRED"
        ):
            FinalInput("DEVELOPMENT", accepted, b"", b"", b"").verify(base, 8, {})
    with pytest.raises(ValueError, match="B2_FINAL_ONLY"):
        FinalInput(base.binding["population_scope"], DEVELOPMENT, b"", b"", b"").verify(
            base, 8, {}
        )


def test_d094_metadata_only(tmp_path: Path) -> None:
    def outcome(provider: Any, metadata: Any, root: Any) -> tuple[Any, Any, dict[Any, Any], dict[Any, Any]]:
        p = fixtures.make(
            (fixtures.Request(1, (fixtures.Feature(exact="unit1", controlled=True),)),),
            provider=provider,
            metadata=metadata,
        )
        with stream.admitted(stream.fixture_feed(lambda: [p]), root) as inv:
            ((_, result),) = list(inv.results())
        return (
            p.r,
            p.row.score.candidates[0].score,
            {k: v for k, v in result.decision["uncertainty"].items() if k != "basis"},
            {
                k: v
                for k, v in result.decision.items()
                if k
                not in (
                    "id",
                    "stable_source_row_id_v1",
                    "source_file_sha256",
                    "uncertainty",
                )
            },
        )

    a = outcome("01", {}, tmp_path)
    b = outcome(
        "02",
        dict(
            company="B",
            registration="X",
            business_dates="other",
            occupancy="unknown",
            office="virtual",
        ),
        tmp_path,
    )
    assert a[0] != b[0] and a[1:] == b[1:]


def challenge(packets: Any, tmp_path: Path) -> None:
    """Run after the B2 producer has drained, with a genuine synthetic receipt."""
    base = stream.fixture_feed(lambda: packets)
    receipt = base.expected
    b = receipt.binding
    plan = geo.declaration(geo.SURVEY, "controlled")
    expected = FinalInput(
        b["population_scope"],
        (b["catalog_sha256"], b["lineage_binding_sha256"], 6, 8),
        model.digest(b),
        bytes.fromhex(cli.RECEIPTS["survey"]),
        model.digest(plan),
    )
    expected.verify(receipt, 8, plan)
    for k, value in (
        ("projection_kind", "CALIBRATION"),
        ("window_plan_sha256", "aa" * 32),
        ("profile_sha256", "aa" * 32),
        ("result_limit", 2),
        ("lineage_binding_sha256", "aa" * 32),
    ):
        with pytest.raises(ValueError):
            expected.verify(replace(receipt, binding={**b, k: value}), 8, plan)
    with pytest.raises(ValueError, match="INCOMPLETE"):
        expected.verify(receipt, 7, plan)
    with pytest.raises(ValueError, match="CAPABILITY"):
        expected.verify(receipt, 8, {**plan, "epoch": "2025-01-01"})
    current = list(geo.experiment(base, "controlled").rows())
    p = next(p for p in current if p.authority.by_feature)
    bad = boundary.bind(
        p.row, p.raw, p.anchors, replace(p.authority, epoch="2027-01-01")
    )
    with pytest.raises(ValueError, match="GEOGRAPHIC_BINDING"):
        boundary.validate(bad, bad.row.binding)
    first, *other = p.anchors.assertions
    claims = replace(p.anchors, assertions=(replace(first, value="other"), *other))
    with pytest.raises(ValueError, match="SCORE_REPLAY|GEOGRAPHIC_BINDING"):
        boundary.validate(
            boundary.bind(p.row, p.raw, claims, p.authority), p.row.binding
        )
    # Even a locally self-consistent rebind must still recover the full original.
    with pytest.raises(ValueError, match="ORIGINAL_INVENTORY"):
        publication.publish(
            tmp_path / "truncated", stream.fixture_feed(lambda: current[:-1])
        )
    assert not (tmp_path / "truncated" / "_COMMITTED").exists()
    outcome = json.loads((tmp_path / "study" / "receipt.json").read_bytes())[
        "experiments"
    ]["controlled"]["validation"]
    assert (
        outcome["groups"] == 1
        and outcome["ranking"]["metrics"]["top_1"]["status"] == "INSUFFICIENT_GROUPS"
    )
    assert outcome["identity_and_point"]["within_declared_uncertainty"] == 2
    assert outcome["identity_and_point"]["labeled_with_ranking_choice"] == 0
    assert outcome["request_labels"]["UNJUDGED"] == 8
    assert outcome["request_labels"]["RELEVANT"] == 8
    # Overlapping fictional file/row names alone must never recover a label.
    with pytest.raises(ValueError, match="LABEL_PROJECTION"):
        geographic_validation.evaluate(
            [
                replace(
                    p,
                    row=replace(
                        p.row,
                        binding={**p.row.binding, "stage12_manifest_sha256": "ab" * 32},
                    ),
                )
                for p in packets
            ],
            {p.r: {} for p in packets},
            survey=True,
        )


def test_pinned_survey(tmp_path: Path) -> None:
    packets = cli.load("survey", None)
    pin, results = cli.run(tmp_path / "study", "survey", None)
    assert results["controlled"]["simulated_points"] == 2
    assert results["observed"]["simulated_points"] == 0
    assert results["parser"]["classes"]["POSTCODE"] == 2
    for mode, tier in (
        ("admin", "ADMIN"),
        ("locality", "LOCALITY"),
        ("street", "STREET"),
        ("competing", "STREET"),
        ("numbered", "STREET_ADDRESS"),
        ("interpolation", "STREET_ADDRESS"),
        ("observed", "EXACT_ADDRESS"),
    ):
        assert results[mode]["classes"][tier] == 2
    assert cli.run(tmp_path / "study", "survey", None, pin) == (
        pin,
        results,
    )
    challenge(packets, tmp_path)
