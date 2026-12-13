"""Stage 8 through Stage 13 with actual Stage 10, 11 and B2 producer formats."""

from __future__ import annotations

import socket
from collections import Counter
from contextlib import closing

import pytest
from stage12_b2_synthetic import H, World
from test_stage10_context_pipeline import reference_view as reference_view
from test_stage10_context_pipeline import synthetic_inputs as synthetic_inputs
from test_stage10_context_pipeline import workspace as workspace
from test_stage10_query_families import SyntheticTransform
from test_stage11_pipeline import run as publish_stage11
from test_stage12_b2_calibration import synthetic_final_publication
from test_stage12_b2_lineage import project

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.delivery_v01.model import Status
from safe_geocoding_pipeline.preprocessing.stages import s10_query_io as s10io
from safe_geocoding_pipeline.preprocessing.stages import s10_query_families as families
from safe_geocoding_pipeline.preprocessing.stages import s11_semantic_input as s11_input
from safe_geocoding_pipeline.preprocessing.stages import s11_semantic_io as s11io
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_catalog as catalogs
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_publication as pub
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_retrieval_contract as retrieval,
)
from safe_geocoding_pipeline.preprocessing.stages import s12_transport as transport
from safe_geocoding_pipeline.scoring_v01 import development


def _stage10(tmp_path, workspace):
    populations = Counter()
    part_paths = {}
    records = {}
    published = tmp_path / "stage10-relations"
    published.mkdir(mode=0o700)
    writers = {
        name: s10io.RelationWriter(
            tmp_path / ("unordered_" + name), s10io.output_schema(name)
        )
        for name in ("query_hypothesis", "query_family_decision")
    }
    for context in workspace.contexts():
        hypotheses, decisions = families.generate(context, SyntheticTransform())
        populations["contexts"] += 1
        populations[context.role.lower() + "_contexts"] += 1
        populations["zero_hypothesis_contexts"] += not hypotheses
        populations["eligible_family_links"] += sum(
            d["hypothesis_id"] is not None for d in decisions
        )
        populations["hypotheses"] += len(hypotheses)
        populations["decisions"] += len(decisions)
        for writer, rows in zip(writers.values(), (hypotheses, decisions), strict=True):
            for row in rows:
                writer.append(row)
    for name, writer in writers.items():
        writer.close()
        records[name] = s10io.canonicalize(
            workspace.db, name, writer.paths, published / name
        )
        part_paths[name] = s10io.validate_relation(published, records[name])
    populations["sources"] = workspace.db.execute(
        "select count(distinct stable_source_row_id_v1) from stage08_occurrence"
    ).fetchone()[0]
    return s11_input.Inputs(
        part_paths["query_hypothesis"],
        part_paths["query_family_decision"],
        {
            "binding_version": "SYNTHETIC_ONLY",
            "relations": list(records.values()),
            "lineage_files_sha256": development.synthetic_lineage_files_sha256(
                workspace.accepted
            ),
        },
        dict(populations),
        records["query_hypothesis"]["logical_sha256"],
        (
            workspace.accepted.context_binding,
            workspace.accepted.identifier,
            workspace.science,
        ),
    )


@pytest.mark.parametrize(
    "synthetic_inputs", [{"complete_source_identity": True}], indirect=True
)
def test_checked_stage12_projection_to_stage13(tmp_path, workspace, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("fixture entered a network or credential port")

    for obj, name in (
        (socket.socket, "connect"),
        (socket, "create_connection"),
        (transport, "send"),
        (transport.Secret, "runtime"),
    ):
        monkeypatch.setattr(obj, name, forbidden)
    stage10 = _stage10(tmp_path, workspace)
    stage11 = publish_stage11(tmp_path / "stage11", stage10)
    path = tmp_path / "b2"
    path.mkdir(mode=0o700)
    with closing(project(workspace.accepted, tmp_path)) as lineage:
        records = {record["name"]: record for record in stage11.manifest["relations"]}
        paths = {
            name: tuple(
                s11io.verify_file(stage11.path, item) for item in record["files"]
            )
            for name, record in records.items()
        }
        binding = {
            "schema_version": "stage12_stage11_input_binding_b2_v1",
            "population_scope": b2.SYNTHETIC,
            "manifest_sha256": stage11.manifest_sha256,
            "dataset_sha256": stage11.manifest["logical_sha256"],
            "semantic_sha256": records["semantic_request"]["logical_sha256"],
            "map_sha256": records["hypothesis_request_map"]["logical_sha256"],
            "semantic_count": records["semantic_request"]["row_count"],
            "map_count": records["hypothesis_request_map"]["row_count"],
            "source_count": len(list(lineage.source_rows())),
            "upstream_acceptance_sha256": H,
        }

        def make_catalog(location, authority):
            return catalogs.Catalog.build(
                location,
                binding,
                semantics=lambda: s11io.parquet_rows(paths["semantic_request"]),
                mapping=lambda: s11io.parquet_rows(paths["hypothesis_request_map"]),
                hypotheses=lambda: s11io.parquet_rows(stage10.hypotheses),
                families=lambda: s11io.parquet_rows(stage10.decisions),
                contexts=lineage.rows,
                sources=lineage.source_rows,
                authority=authority,
            )

        world = World(
            path, catalog_factory=make_catalog, lineage_hash=lineage.binding_sha256
        )

        assert world.put(lineage.binding) == lineage.binding_sha256

        def check(reader, expected_n, calibration):
            kwargs = {
                "stage10_root": tmp_path / "stage10-relations",
                "stage11_root": stage11.path,
                "lineage": lineage,
                "stage10": stage10,
                "records": world.records,
            }
            with pytest.raises(
                DeliveryError, match="REQUIRES_OPERATIONAL_N_PROJECTION"
            ):
                list(
                    development.score_development_fixture(
                        calibration,
                        expected_n_decision_sha256=expected_n,
                        scratch=tmp_path / "bad_calibration",
                        **kwargs,
                    )
                )
            with pytest.raises(DeliveryError, match="N_BINDING_INVALID"):
                list(
                    development.score_development_fixture(
                        reader,
                        expected_n_decision_sha256=H,
                        scratch=tmp_path / "bad_n",
                        **kwargs,
                    )
                )
            rows = list(
                development.score_development_fixture(
                    reader,
                    expected_n_decision_sha256=expected_n,
                    scratch=tmp_path / "stage13_workspace",
                    **kwargs,
                )
            )
            assert reader.manifest["kind"] == b2.SYNTHETIC + "_" + pub.FINAL
            published = {
                (r["request_execution_id"], r["rank"]): r
                for r in pub.relation_rows(reader.root, "request_candidate")
            }
            assert len(rows) == binding["source_count"] == 3
            assert len([r for r in rows if not r.links]) == 1
            assert (
                sum(len(row.links) for row in rows) == stage10.population["decisions"]
            )
            assert {row.binding["result_limit"] for row in rows} == {1}
            assert {row.binding["retrieval_policy_id"] for row in rows} == {
                retrieval.policy(1)["retrieval_policy_id"].hex()
            }
            assert {row.binding["stage12_manifest_sha256"] for row in rows} == {
                reader.expected_hash.hex()
            }
            assert {row.binding["response_projection_id"] for row in rows} == {
                reader.manifest["publication_bindings"]["response_projection_id"]
            }
            found = set()
            statuses = set()
            for row in rows:
                for link in row.links:
                    statuses.add(link["processing_status"])
                    assert (
                        link["stable_source_row_id_v1"]
                        == row.source["stable_source_row_id_v1"]
                    )
                    assert (
                        link["family_decision_id"]
                        and link["stage06_exact_candidate_id"]
                    )
                for score in row.score.candidates:
                    found.add(score.key)
                    execution = row.stage12_executions[score.semantic_id]
                    assert score.feature == published[score.key]
                    assert (
                        execution["response_sha256"]
                        == score.feature["response_sha256"].hex()
                    )
                    assert (
                        execution["raw_pack_key"] and execution["raw_frame_length"] > 0
                    )
                    assert score.key[1] == 1
                    assert any(
                        link["query_semantic_id"] == score.semantic_id
                        and link["request_execution_id"] == score.key[0]
                        for link in row.links
                    )
                    assert score.independent == score.convergence == 0
                    assert score.evidence["house"]["exact_points"] == 0
                    assert score.evidence["locality"]["exact_points"] == 0
                    if row.source["stage03_clean_country_iso_code"] == "US":
                        assert score.evidence["country"]["state"] != "MATCH"
            assert statuses == {Status.CANDIDATES_RETURNED, Status.NO_ELIGIBLE_QUERY}
            assert found == set(published)
            assert any(row.reference_attempts for row in rows if row.links)
            source_part = lineage.accepted.paths["source_candidate_map"][0]
            accepted_bytes = source_part.read_bytes()
            try:
                source_part.write_bytes(accepted_bytes + b"changed synthetic bytes")
                with pytest.raises(DeliveryError, match="LINEAGE_FILES_CHANGED"):
                    list(
                        development.score_development_fixture(
                            reader,
                            expected_n_decision_sha256=expected_n,
                            scratch=tmp_path / "changed_upstream",
                            **kwargs,
                        )
                    )
            finally:
                source_part.write_bytes(accepted_bytes)

        try:
            synthetic_final_publication(path, world, check_final=check)
        finally:
            world.catalog.close()
