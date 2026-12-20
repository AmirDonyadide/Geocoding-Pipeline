"""Cross-check synthetic-only paths with invented, unopenable inputs."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.matching_v01 import boundary, final_input
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.scoring_v01 import registered, trace_join


def _forbidden() -> Iterator[Any]:
    pytest.fail("A synthetic adapter consumed an ineligible record")
    yield


@pytest.mark.parametrize("scope", [b2.DEVELOPMENT, "PRODUCTION", "HOLDOUT", "UNKNOWN"])
def test_synthetic_adapters_reject_before_iteration(tmp_path: Path, scope: str) -> None:
    scratch = tmp_path / "unused"
    manifest = {"population_scope": scope}
    reader: Any = SimpleNamespace(manifest=manifest)
    lineage: Any = SimpleNamespace(population_scope=scope)
    with pytest.raises(DeliveryError, match="TRACE_JOIN_SYNTHETIC_ONLY"):
        next(trace_join.attach(lineage, _forbidden(), scratch))
    with pytest.raises(ValueError, match="SYNTHETIC_ONLY"):
        next(boundary.b2_packets(reader, lineage=lineage))
    with pytest.raises(ValueError, match="SYNTHETIC_ONLY"):
        next(boundary.attach_b2(reader, _forbidden(), lineage, "a" * 64))
    # A real-looking pin must not be enough to open input or reserve scratch.
    stub: Any = object()
    scores = registered.VerifiedScores(
        tmp_path / "absent", stub, b2.digest(manifest), manifest
    )
    with pytest.raises(ValueError, match="SYNTHETIC_ONLY"):
        final_input.registered_feed(scores, scratch)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("entry", ["rows", "review_addresses"])
def test_direct_scoring_paths_keep_site_and_release_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    manifest = {"population_scope": b2.DEVELOPMENT}
    reader: Any = SimpleNamespace(manifest=manifest)
    unused: Any = object()
    projection = registered.FinalProjection(
        reader,
        unused,
        unused,
        tmp_path,
        tmp_path,
        unused,
        "a" * 64,
        "b" * 64,
        "c" * 64,
        3,
    )
    scores = registered.VerifiedScores(
        tmp_path / "absent", projection, b2.digest(manifest), manifest
    )
    calls: list[str] = []
    # Simulate the site check succeeding without creating any site marker.
    monkeypatch.setattr(registered, "require_goethe_nhr_slurm", calls.append)
    with pytest.raises(DeliveryError, match="STAGE13_DEVELOPMENT_RELEASE_UNISSUED"):
        if entry == "rows":
            next(scores.rows(tmp_path / "unused"))
        else:
            scores.review_addresses(tmp_path / "unused")
    assert calls == ["stage13_registered_input"]
    assert not list(tmp_path.iterdir())
