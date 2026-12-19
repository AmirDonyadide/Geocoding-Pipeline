"""A new B2 publication, never an edit to a historical scoring stream."""

from __future__ import annotations
from pathlib import Path
from typing import Any
from contextlib import closing
from dataclasses import replace

import pytest
from stage12_b2_synthetic import Authority, offline as offline
from stage12_synthetic import feature, body
from test_stage12_b2_lineage import interpretation
from test_stage13_development_handoff import _stage10, synthetic_world, synthetic_final_publication, synthetic_inputs as synthetic_inputs, reference_view as reference_view, workspace as workspace
from test_stage11_pipeline import run as publish_stage11
from safe_geocoding_pipeline.matching_v01 import boundary, model, stream
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_lineage as lineage,
    s12_b2_contract as b2,
    s12_storage as storage,
)


@pytest.mark.parametrize(
    "synthetic_inputs",
    [{"complete_source_identity": True, "offline_rows": 6}],
    indirect=True,
)
def test_fresh_geographic_b2(tmp_path: Path, workspace: Any) -> None:
    stage10 = _stage10(tmp_path, workspace)
    stage11 = publish_stage11(tmp_path / "stage11", stage10)
    path = tmp_path / "b2"
    path.mkdir(mode=0o700)
    profile = interpretation("ISO_ALPHA2")
    for a, b in (("city", "locality"), ("region", "region")):
        profile["source_levels"][a] = profile["candidate_levels"][b] = b
    with closing(
        lineage.LineageProjection.synthetic(
            workspace.accepted,
            scratch=tmp_path / "projection",
            memory_bytes=64 * 1024 * 1024,
            reload_accepted=lambda: workspace.accepted,
            authority=Authority(),
            interpretation=profile,
            interpretation_sha256=b2.digest(profile),
        )
    ) as projection:
        world = synthetic_world(path, stage10, stage11, projection)
        dispatch = world.dispatch

        def respond(work: Any, target: Any, hooks: Any) -> Any:
            # A correctly declared two-letter code also tests an explicit
            # contradiction for the US source contexts.
            hit = feature()
            hit["properties"].update(
                country_a="DE",
                postalcode="00123",
                locality="Exampletown",
                region="Example State",
                street="α road",
                housenumber="12",
            )
            if (
                world.catalog.core(work["query_semantic_id"])["boundary_country"]
                == "DE"
            ):
                hit["geometry"]["coordinates"] = [10.125, 50.25]
            else:
                hit["properties"].update(
                    source_id="other", gid="synthetic:address:other"
                )
                hit["geometry"]["coordinates"] = [11.25, 51.25]
            return dispatch(work, target, hooks, raw=body([hit]))

        world.dispatch = respond
        packets: list[model.Packet] = []

        def check(reader: Any, expected_n: Any, calibration: Any) -> None:
            packets.extend(
                boundary.b2_packets(
                    reader,
                    expected_n_decision_sha256=expected_n,
                    scratch=tmp_path / "scoring",
                    stage10_root=tmp_path / "stage10-relations",
                    stage11_root=stage11.path,
                    lineage=projection,
                    stage10=stage10,
                    records=world.records,
                )
            )

        try:
            synthetic_final_publication(
                path, world, check_final=check, check_depth=lambda r: None, fixture_n=3
            )
        finally:
            world.catalog.close()
    assert len(packets) == 6
    base = stream.fixture_feed(lambda: packets)
    with stream.admitted(base, tmp_path) as inv:
        assert len(list(inv.results())) == 6
    storage.write(
        tmp_path / "geographic.rows", b"".join(model.encode(p) + b"\n" for p in packets)
    )

    # B2 commits operational_root. A fresh publication must retain its own
    # manifest and decision pins. Compare payloads only after both checks.
    from stage14_geography import load

    frozen = load("survey", None)
    root_bound = {
        "campaign_manifest_sha256",
        "expected_n_decision_sha256",
        "owner_freeze_sha256",
        "stage12_manifest_sha256",
    }
    for current, reference in zip(packets, frozen, strict=True):
        assert current.anchors == reference.anchors
        assert current.raw == reference.raw
        assert model.digest(replace(current.row, binding={})) == model.digest(
            replace(reference.row, binding={})
        )
        assert current.row.binding.keys() == reference.row.binding.keys()
        assert {
            k
            for k in current.row.binding
            if current.row.binding[k] != reference.row.binding[k]
        } <= root_bound
    with pytest.raises(ValueError, match="REPLAY_PIN"):
        load("survey", tmp_path / "geographic.rows")
    for p in packets:
        if p.row.source["stage03_clean_country_iso_code"] == "US":
            assert all(
                c.evidence["country"]["state"] == "STRONG_CONTRADICTION"
                for c in p.row.score.candidates
            )
