"""Shared final-projection prechecks; no protected reader release is issued.

These pure checks operate on already available metadata. They do not replace
B2 scientific reopening, Stage 12A permission checking, or source-row joins.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, NoReturn

from ..delivery_v01.inputs import DeliveryError
from ..execution_policy import require_goethe_nhr_slurm
from ..preprocessing.stages import s12_b2_catalog as catalog
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_b2_publication as publication
from ..preprocessing.stages import s12_retrieval_contract as retrieval


def _check(value: object, reason: str) -> None:
    if not value:
        raise DeliveryError("STAGE13_CONTROLLED_" + reason)


def _digest(value: object) -> None:
    _check(
        isinstance(value, str)
        and len(value) == 64
        and all(c in "0123456789abcdef" for c in value),
        "DIGEST",
    )


@dataclass(frozen=True)
class FinalMetadataPins:
    """Independent caller pins; never inferred from a manifest being checked."""

    population_scope: str
    manifest_sha256: str
    n_decision_sha256: str
    profile_sha256: str
    result_limit: int

    def validate(self) -> None:
        _check(self.population_scope in (b2.SYNTHETIC, b2.DEVELOPMENT), "SCOPE")
        for value in (
            self.manifest_sha256,
            self.n_decision_sha256,
            self.profile_sha256,
        ):
            _digest(value)
        _check(type(self.result_limit) is int and 0 < self.result_limit < 2**64, "N")


@dataclass(frozen=True)
class FinalHandoffPins:
    """Independent retrieval, physical catalogue and accepted-lineage identities.

    This is metadata, never input authority. Keep these pins outside the
    publication being verified; every traversal compares them again.
    """

    final: FinalMetadataPins
    catalog_sha256: str
    lineage_binding_sha256: str

    def validate(self) -> None:
        self.final.validate()
        _digest(self.catalog_sha256)
        _digest(self.lineage_binding_sha256)

    def verify(
        self,
        final: FinalMetadataPins,
        *,
        catalog_sha256: str | None,
        lineage_binding_sha256: str,
    ) -> None:
        self.validate()
        final.validate()
        _check(self.final == final, "HANDOFF_FINAL_PINS")
        _check(self.catalog_sha256 == catalog_sha256, "HANDOFF_CATALOG_PIN")
        _check(
            self.lineage_binding_sha256 == lineage_binding_sha256,
            "HANDOFF_LINEAGE_PIN",
        )


def validate_final_metadata(
    pins: FinalMetadataPins,
    *,
    manifest: Mapping[str, Any],
    observed_manifest_sha256: str,
    catalog_binding: Mapping[str, Any],
    lineage_scope: str,
    lineage_binding: Mapping[str, Any],
    lineage_binding_sha256: str,
    observed_limit: int,
) -> None:
    """Validate common synthetic/DEVELOPMENT metadata without opening a path.

    The observed manifest digest must come from the full B2 reopener's raw-byte
    check. A successful call is not a permission token or a verified dataset.
    Counts are logical records/requests, not physical CSV lines. N is an integer
    candidate limit; this helper selects no value and changes no scoring rule.
    """
    pins.validate()
    scope = pins.population_scope
    _check(
        manifest.get("population_scope")
        == catalog_binding.get("population_scope")
        == lineage_scope
        == scope,
        "SCOPE",
    )
    kind = (b2.SYNTHETIC + "_" if scope == b2.SYNTHETIC else "") + publication.FINAL
    _check(manifest.get("kind") == kind, "FINAL_ROLE")
    _check(observed_manifest_sha256 == pins.manifest_sha256, "MANIFEST_PIN")
    binding = manifest.get("publication_bindings")
    _check(isinstance(binding, Mapping), "BINDING")
    assert isinstance(binding, Mapping)
    _check(
        binding.get("owner_freeze_sha256") == pins.n_decision_sha256
        and binding.get("profile_sha256") == pins.profile_sha256,
        "OWNER_PINS",
    )
    _check(
        type(observed_limit) is int
        and observed_limit == pins.result_limit
        and binding.get("retrieval_policy_id")
        == retrieval.policy(pins.result_limit)["retrieval_policy_id"].hex(),
        "N_BINDING",
    )
    for key in ("planned", "completed", "failures", "unprocessed"):
        _check(type(manifest.get(key)) is int and manifest[key] >= 0, "COUNTS")
    for key in ("source_count", "semantic_count", "map_count"):
        _check(
            type(catalog_binding.get(key)) is int and catalog_binding[key] >= 0,
            "COUNTS",
        )
    _check(
        manifest["planned"]
        == manifest["completed"]
        == catalog_binding["semantic_count"]
        and manifest["failures"] == manifest["unprocessed"] == 0,
        "TOTALITY",
    )
    _check(
        binding.get("stage12_input_binding_sha256") == b2.digest(dict(catalog_binding)),
        "CATALOG_PIN",
    )
    _digest(lineage_binding_sha256)
    for key in ("accepted_input_sha256", "interpretation_sha256"):
        _digest(lineage_binding.get(key))
    _check(
        set(lineage_binding)
        == {"accepted_input_sha256", "interpretation_sha256", "algorithm"}
        and lineage_binding["algorithm"] == "stage12_accepted_lineage_projection_b2_v1"
        and b2.digest(dict(lineage_binding)) == lineage_binding_sha256,
        "LINEAGE",
    )
    if scope == b2.DEVELOPMENT:
        _check(
            all(catalog_binding.get(k) == v for k, v in catalog.ACCEPTED.items()),
            "ACCEPTED_POPULATION",
        )


def validate_stage12a_acceptance(
    *,
    acceptance: Mapping[str, Any],
    completion: Mapping[str, Any],
    expected_acceptance_sha256: str,
    expected_completion_sha256: str,
    expected_catalog_sha256: str,
    population_scope: str,
) -> None:
    """Check externally pinned owner/completion records, not grant authority.

    Uses the existing stage12a_owner_acceptance_v1 and verified_result shapes.
    Stage 12A's registered-original reader still owns permission, physical
    registration, resource limits and the completion evidence verification.
    """
    for value in (
        expected_acceptance_sha256,
        expected_completion_sha256,
        expected_catalog_sha256,
    ):
        _digest(value)
    _check(population_scope in (b2.SYNTHETIC, b2.DEVELOPMENT), "SCOPE")
    _check(
        set(acceptance) == {"schema_version", "scope", "completion_sha256", "decision"}
        and acceptance["schema_version"] == "stage12a_owner_acceptance_v1"
        and acceptance["scope"] == population_scope
        and acceptance["decision"] == "ACCEPTED"
        and acceptance["completion_sha256"] == expected_completion_sha256
        and b2.digest(dict(acceptance)) == expected_acceptance_sha256
        and b2.digest(dict(completion)) == expected_completion_sha256,
        "STAGE12A_OWNER_PINS",
    )
    result = completion.get("verified_result")
    _check(isinstance(result, Mapping), "STAGE12A_COMPLETION")
    assert isinstance(result, Mapping)
    _check(
        result.get("verification") == "COMPLETION_EVIDENCE_VERIFIED"
        and result.get("population_scope") == population_scope
        and result.get("catalog_sha256") == expected_catalog_sha256,
        "STAGE12A_COMPLETION",
    )


def pre_admit_controlled_input(pins: FinalMetadataPins) -> NoReturn:
    """Fail before any input access, even if a caller supplies synthetic pins.

    No path, callback or environment override is accepted. A future release
    must independently authorize Stage 12A and final B2 readers before opening
    either; passing the site guard alone cannot activate them.
    """
    require_goethe_nhr_slurm("stage13_controlled_input")
    pins.validate()
    _check(pins.population_scope == b2.DEVELOPMENT, "DEVELOPMENT_REQUIRED")
    raise DeliveryError("STAGE13_DEVELOPMENT_RELEASE_UNISSUED")
