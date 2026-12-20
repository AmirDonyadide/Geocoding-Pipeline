"""Invented metadata and denial-order tests; no protected paths are opened."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.execution_policy import ExecutionPolicyError
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_catalog as catalog
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_publication as publication,
)
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_retrieval_contract as retrieval,
)
from safe_geocoding_pipeline.scoring_v01 import controlled_input as controlled


def metadata(
    scope: str = b2.SYNTHETIC,
) -> tuple[controlled.FinalMetadataPins, dict[str, Any]]:
    pins = controlled.FinalMetadataPins(scope, "a" * 64, "b" * 64, "c" * 64, 3)
    lineage = {
        "accepted_input_sha256": "d" * 64,
        "interpretation_sha256": "e" * 64,
        "algorithm": "stage12_accepted_lineage_projection_b2_v1",
    }
    binding = {**catalog.ACCEPTED, "population_scope": scope}
    if scope == b2.SYNTHETIC:
        binding.update(source_count=3, semantic_count=8, map_count=14)
    manifest = {
        "population_scope": scope,
        "kind": (b2.SYNTHETIC + "_" if scope == b2.SYNTHETIC else "")
        + publication.FINAL,
        "publication_bindings": {
            "stage12_input_binding_sha256": b2.digest(binding),
            "owner_freeze_sha256": pins.n_decision_sha256,
            "profile_sha256": pins.profile_sha256,
            "retrieval_policy_id": retrieval.policy(3)["retrieval_policy_id"].hex(),
        },
        "planned": binding["semantic_count"],
        "completed": binding["semantic_count"],
        "failures": 0,
        "unprocessed": 0,
    }
    return pins, dict(
        manifest=manifest,
        observed_manifest_sha256=pins.manifest_sha256,
        catalog_binding=binding,
        lineage_scope=scope,
        lineage_binding=lineage,
        lineage_binding_sha256=b2.digest(lineage),
        observed_limit=3,
    )


@pytest.mark.parametrize("scope", [b2.SYNTHETIC, b2.DEVELOPMENT])
def test_shared_metadata_validation(scope: str) -> None:
    pins, args = metadata(scope)
    before = b2.canonical(args)
    controlled.validate_final_metadata(pins, **args)
    controlled.validate_final_metadata(pins, **args)
    assert b2.canonical(args) == before


@pytest.mark.parametrize(
    "field,value",
    [
        ("kind", publication.CALIBRATION),
        ("population_scope", "HOLDOUT"),
        ("planned", 7),
        ("completed", 7),
        ("failures", 1),
        ("unprocessed", 1),
        ("failures", False),
        ("completed", 8.0),
    ],
)
def test_manifest_mismatch(field: str, value: object) -> None:
    pins, args = metadata()
    args["manifest"][field] = value
    with pytest.raises(DeliveryError):
        controlled.validate_final_metadata(pins, **args)


@pytest.mark.parametrize(
    "field,value",
    [
        ("observed_manifest_sha256", "f" * 64),
        ("observed_limit", 4),
        ("observed_limit", True),
        ("lineage_scope", b2.DEVELOPMENT),
        ("lineage_binding_sha256", "0" * 64),
    ],
)
def test_observed_mismatch(field: str, value: object) -> None:
    pins, args = metadata()
    args[field] = value
    with pytest.raises(DeliveryError):
        controlled.validate_final_metadata(pins, **args)


@pytest.mark.parametrize(
    "field", ["owner_freeze_sha256", "profile_sha256", "retrieval_policy_id"]
)
def test_owner_and_n_pins(field: str) -> None:
    pins, args = metadata()
    args["manifest"]["publication_bindings"][field] = "f" * 64
    with pytest.raises(DeliveryError):
        controlled.validate_final_metadata(pins, **args)


@pytest.mark.parametrize("field", list(catalog.ACCEPTED))
def test_accepted_catalogue_cannot_be_substituted(field: str) -> None:
    pins, args = metadata(b2.DEVELOPMENT)
    original = args["catalog_binding"][field]
    args["catalog_binding"][field] = (
        original + 1 if isinstance(original, int) else "f" * 64
    )
    args["manifest"]["publication_bindings"]["stage12_input_binding_sha256"] = (
        b2.digest(args["catalog_binding"])
    )
    with pytest.raises(DeliveryError):
        controlled.validate_final_metadata(pins, **args)


def test_same_counts_do_not_bind_a_different_catalogue() -> None:
    pins, args = metadata()
    args["catalog_binding"]["different_catalogue"] = True
    with pytest.raises(DeliveryError, match="CATALOG_PIN"):
        controlled.validate_final_metadata(pins, **args)


def test_lineage_tamper() -> None:
    pins, args = metadata()
    args["lineage_binding"]["accepted_input_sha256"] = "0" * 64
    with pytest.raises(DeliveryError, match="LINEAGE"):
        controlled.validate_final_metadata(pins, **args)


@pytest.mark.parametrize("limit", [True, 0, -1, 1.5, 2**64])
def test_invalid_limit(limit: Any) -> None:
    pins, args = metadata()
    with pytest.raises(DeliveryError, match="_N"):
        controlled.validate_final_metadata(replace(pins, result_limit=limit), **args)


def test_stage12a_acceptance_tamper_and_replay() -> None:
    completion = {
        "verified_result": {
            "verification": "COMPLETION_EVIDENCE_VERIFIED",
            "population_scope": b2.SYNTHETIC,
            "catalog_sha256": "a" * 64,
        }
    }
    completion_hash = b2.digest(completion)
    acceptance = {
        "schema_version": "stage12a_owner_acceptance_v1",
        "scope": b2.SYNTHETIC,
        "completion_sha256": completion_hash,
        "decision": "ACCEPTED",
    }
    args: dict[str, Any] = dict(
        acceptance=acceptance,
        completion=completion,
        expected_acceptance_sha256=b2.digest(acceptance),
        expected_completion_sha256=completion_hash,
        expected_catalog_sha256="a" * 64,
        population_scope=b2.SYNTHETIC,
    )
    controlled.validate_stage12a_acceptance(**args)
    controlled.validate_stage12a_acceptance(**args)
    completion["verified_result"]["catalog_sha256"] = "b" * 64
    with pytest.raises(DeliveryError, match="OWNER_PINS"):
        controlled.validate_stage12a_acceptance(**args)


def test_guard_precedes_even_invalid_pins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    pins, _ = metadata()
    with pytest.raises(ExecutionPolicyError):
        controlled.pre_admit_controlled_input(replace(pins, result_limit=-1))


def test_guard_success_never_issues_release(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(controlled, "require_goethe_nhr_slurm", calls.append)
    pins, _ = metadata(b2.DEVELOPMENT)
    with pytest.raises(DeliveryError, match="RELEASE_UNISSUED"):
        controlled.pre_admit_controlled_input(pins)
    assert calls == ["stage13_controlled_input"]
    with pytest.raises(DeliveryError, match="DEVELOPMENT_REQUIRED"):
        controlled.pre_admit_controlled_input(
            replace(pins, population_scope=b2.SYNTHETIC)
        )


@pytest.mark.parametrize("scope", [b2.SYNTHETIC, b2.DEVELOPMENT])
def test_handoff_requires_independent_catalogue_and_lineage(scope: str) -> None:
    final, _ = metadata(scope)
    pins = controlled.FinalHandoffPins(final, "d" * 64, "e" * 64)
    observed = dict(catalog_sha256="d" * 64, lineage_binding_sha256="e" * 64)
    pins.verify(final, **observed)
    pins.verify(final, **observed)
    for field in observed:
        with pytest.raises(DeliveryError, match="HANDOFF_"):
            pins.verify(final, **{**observed, field: "f" * 64})
    with pytest.raises(DeliveryError, match="HANDOFF_FINAL_PINS"):
        pins.verify(replace(final, result_limit=4), **observed)
    with pytest.raises(DeliveryError, match="DIGEST"):
        replace(pins, catalog_sha256="").verify(final, **observed)


def test_handoff_development_never_inspects_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pathlib import Path
    from typing import cast

    from safe_geocoding_pipeline.scoring_v01 import registered

    final, _ = metadata(b2.DEVELOPMENT)
    pins = controlled.FinalHandoffPins(final, "d" * 64, "e" * 64)
    calls: list[str] = []
    monkeypatch.setattr(controlled, "require_goethe_nhr_slurm", calls.append)
    # No reader, lineage, catalogue or filesystem access is possible here.
    with pytest.raises(DeliveryError, match="RELEASE_UNISSUED"):
        registered.FinalProjection.from_handoff(
            pins=pins,
            reader=cast(Any, None),
            lineage=cast(Any, None),
            stage10=cast(Any, None),
            stage10_root=Path("unused"),
            stage11_root=Path("unused"),
            records=cast(Any, None),
        )
    assert calls == ["stage13_controlled_input"]
