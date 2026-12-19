"""Exercise the sealed synthetic B2 reader and real Stage 13 row stream."""

from __future__ import annotations
from pathlib import Path
from typing import Any
from contextlib import closing
from dataclasses import replace

import pytest
from test_stage13_development_handoff import _stage10, install_responses, synthetic_world, project, synthetic_final_publication, offline as offline, synthetic_inputs as synthetic_inputs, reference_view as reference_view, workspace as workspace
from test_stage11_pipeline import run as publish_stage11
from safe_geocoding_pipeline.matching_v01 import boundary, publication, stream


@pytest.mark.parametrize(
    "synthetic_inputs", [{"complete_source_identity": True}], indirect=True
)
def test_stage14_b2(tmp_path: Path, workspace: Any) -> None:
    stage10 = _stage10(tmp_path, workspace)
    stage11 = publish_stage11(tmp_path / "stage11", stage10)
    path = tmp_path / "b2"
    path.mkdir(mode=0o700)
    captured = []
    with closing(
        project(workspace.accepted, tmp_path, namespace="ISO_ALPHA2")
    ) as lineage:
        world = synthetic_world(path, stage10, stage11, lineage)
        install_responses(world)

        def verify(reader: Any, expected_n: Any, calibration: Any) -> None:
            packets = list(
                boundary.b2_packets(
                    reader,
                    expected_n_decision_sha256=expected_n,
                    scratch=tmp_path / "scoring",
                    stage10_root=tmp_path / "stage10-relations",
                    stage11_root=stage11.path,
                    lineage=lineage,
                    stage10=stage10,
                    records=world.records,
                )
            )
            feed = stream.fixture_feed(lambda: packets)
            with stream.admitted(feed, tmp_path) as inv:
                results = [r for _, r in inv.results()]
                assert len(results) == len(packets) > 1
                assert not any(r.scope or r.decision["point_usable"] for r in results)
                assert any(r.decision["decision_status"] == "NO_QUERY" for r in results)
                assert (
                    sum(len(r.assessment) for r in results)
                    == sum(len(p.row.score.candidates) for p in packets)
                    > 0
                )
                assert any(view == "evidence" for view, _ in inv.views())
            captured.append(publication.publish(tmp_path / "matched", feed))
            p = next(p for p in packets if p.row.score.candidates)
            q = p.row.score.candidates[0].semantic_id
            for field in (
                "materialization_contract_sha256",
                "campaign_id",
                "observation_binding_id",
            ):
                bad = {**p.row.stage12_executions[q], field: "00" * 32}
                row = replace(
                    p.row, stage12_executions={**p.row.stage12_executions, q: bad}
                )
                with pytest.raises(ValueError, match="B2_EXECUTION"):
                    boundary.validate(replace(p, row=row), row.binding)
            with pytest.raises(ValueError, match="N_BINDING"):
                boundary.check_binding(
                    {**p.row.binding, "expected_n_decision_sha256": "00" * 32}
                )

        try:
            synthetic_final_publication(
                path, world, check_final=verify, check_depth=lambda r: None, fixture_n=3
            )
        finally:
            world.catalog.close()
    assert len(captured) == 1
