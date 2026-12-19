"""Stage 8 through Stage 13 with actual Stage 10, 11 and B2 producer formats."""

from __future__ import annotations

from pathlib import Path
from typing import Any
import csv
import json
import socket
from collections import Counter
from contextlib import closing
from fractions import Fraction

import pytest
from stage12_b2_synthetic import H, World, offline as offline
from stage12_synthetic import body, feature
from test_stage10_context_pipeline import reference_view as reference_view
from test_stage10_context_pipeline import synthetic_inputs as synthetic_inputs
from test_stage10_context_pipeline import workspace as workspace
from test_stage10_query_families import SyntheticTransform
from test_stage11_pipeline import run as publish_stage11
from test_stage12_b2_calibration import synthetic_final_publication as synthetic_final_publication
from test_stage12_b2_lineage import project as project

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
from safe_geocoding_pipeline.scoring_v01 import (
    blinded_labels,
    development,
    experiments,
    grouped,
)
from safe_geocoding_pipeline.scoring_v01 import development_evaluation as paired


def _stage10(tmp_path: Path, workspace: Any) -> Any:
    populations: dict[str, Any] = Counter()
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


def _source_key(row: Any) -> dict[Any, Any]:
    return {
        key: row[key].hex() if isinstance(row[key], bytes) else row[key]
        for key in (
            "source_file",
            "source_logical_record_number",
            "stable_source_row_id_v1",
        )
    }


def _documents(reader: Any, expected_n: Any, tmp_path: Path) -> tuple[Any, ...]:
    """Fixture labels come from the invented entity identities, independent of order."""
    binding = {
        "stage12_projection_id": reader.manifest["publication_bindings"][
            "response_projection_id"
        ],
        "stage12_manifest_sha256": reader.expected_hash.hex(),
        "stage11_manifest_sha256": reader.catalog.binding["manifest_sha256"],
        "n_decision_sha256": expected_n,
    }
    source_requests: dict[tuple[Any, ...], set[bytes]] = {}
    for link in reader.catalog.family_mapback():
        semantic = link["query_semantic_id"]
        if semantic is not None:
            key = tuple(_source_key(link).values())
            source_requests.setdefault(key, set()).add(semantic)
    candidates = {}
    for q in reader.ids():
        projection, _receipt = reader.read(q)
        candidates[q] = projection.candidates
    cases, primary = [], []
    for key, requests in sorted(source_requests.items()):
        source = _source_key(
            dict(
                zip(
                    (
                        "source_file",
                        "source_logical_record_number",
                        "stable_source_row_id_v1",
                    ),
                    key,
                    strict=True,
                )
            )
        )
        # The fixture's declared primary is the first semantic ID, selected without scores.
        primary.append({**source, "query_semantic_id": min(requests).hex()})
        for q in sorted(requests):
            for hit in candidates[q]:
                cases.append(
                    {
                        **source,
                        "request_execution_id": hit["request_execution_id"].hex(),
                        "pelias_rank": hit["rank"],
                        "raw_feature_sha256": hit["raw_feature_sha256"].hex(),
                        "source_address": f"Invented source occurrence {source['source_logical_record_number']}",
                        "candidate_address": hit["label"],
                    }
                )

    presentation, mapping = blinded_labels.prepare(
        cases,
        binding=binding,
        population_scope=b2.SYNTHETIC,
        seed=19,
    )
    judgments = [
        {
            "case_id": item["case_id"],
            "relevance": "RELEVANT"
            if item["candidate_address"].endswith("invented-site")
            else "NOT_RELEVANT",
            "reference_id": "invented independent address dossier A",
            "reference_date": "2025-01-01",
            "reference_independence": "INDEPENDENT",
            "reason": "Predeclared fixture entity identity",
        }
        for item in presentation["cases"]
    ]
    other = [
        {**item, "reference_id": "invented independent address dossier B"}
        for item in judgments
    ]
    other[0]["relevance"] = "UNKNOWN"
    reviews = [
        blinded_labels.review(presentation, "invented reviewer A", judgments),
        blinded_labels.review(presentation, "invented reviewer B", other),
    ]
    review_shas = [b2.digest(review) for review in reviews]
    adjudication = blinded_labels.review(
        presentation,
        "invented adjudicator",
        [{**judgments[0], "reference_id": "invented independent adjudication dossier"}],
        prior_reviews=review_shas,
    )
    resolution: dict[str, Any] = dict(
        binding=binding,
        expected_presentation_sha256=b2.digest(presentation),
        expected_map_sha256=b2.digest(mapping),
        expected_review_sha256=review_shas,
    )
    # Round-trip the blinded sheet and independent review envelopes before resolution.
    docs = {
        "blinded-presentation": presentation,
        "private-case-map": mapping,
        "review-a": reviews[0],
        "review-b": reviews[1],
        "review-adjudication": adjudication,
    }
    restored = {
        name: json.loads(
            _write(tmp_path, f"synthetic-{name}.json", doc)[0].read_bytes()
        )
        for name, doc in docs.items()
    }
    imported_reviews = [restored["review-a"], restored["review-b"]]
    _, before = blinded_labels.resolve(
        restored["blinded-presentation"],
        restored["private-case-map"],
        imported_reviews,
        **resolution,
    )
    assert before["outcome_counts"]["UNKNOWN"] == 1
    labels, outcome = blinded_labels.resolve(
        restored["blinded-presentation"],
        restored["private-case-map"],
        imported_reviews,
        **resolution,
        adjudication=restored["review-adjudication"],
        expected_adjudication_sha256=b2.digest(adjudication),
    )
    assert outcome["disagreements"] == 1 and "UNKNOWN" not in outcome["outcome_counts"]
    _write(
        tmp_path, "synthetic-adjudication.json", {"before": before, "after": outcome}
    )
    return (
        *_write(tmp_path, "synthetic-labels.json", labels),
        *_write(
            tmp_path,
            "synthetic-plan.json",
            {
                **binding,
                "version": paired.PLAN_VERSION,
                "top_k": [3],
                "primary_queries": primary,
            },
        ),
    )


def _write(tmp_path: Path, name: str, value: Any) -> tuple[Path, Any]:
    path = tmp_path / name
    raw = b2.canonical(value)
    with path.open("xb") as file:
        file.write(raw)
    path.chmod(0o600)
    return path, b2.sha(raw).hex()


def _export(tmp_path: Path, rows: Any, report: Any) -> None:
    prefix = {
        "population_scope": b2.SYNTHETIC,
        "stage12_projection_id": report["stage12_projection_id"],
    }
    fields: dict[str, Any] = {
        "source_rows": [],
        "request_links": [],
        "ranked_candidates": [],
    }
    for row in rows:
        identity = {**prefix, **_source_key(row.source)}
        statuses = sorted({str(link["processing_status"]) for link in row.links})
        fields["source_rows"].append(
            {
                **identity,
                "postcode_text": row.source["stage03_clean_postcode"],
                "link_statuses": "|".join(statuses or [Status.NO_ELIGIBLE_QUERY]),
                "candidate_count": len(row.score.candidates),
            }
        )
        for link in row.links:
            fields["request_links"].append(
                {
                    **identity,
                    "representation": link["representation"],
                    "family": link["family"],
                    "query_context_id": link["query_context_id"].hex(),
                    "family_decision_id": link["family_decision_id"].hex(),
                    "query_semantic_id": (link["query_semantic_id"] or b"").hex(),
                    "request_execution_id": (link["request_execution_id"] or b"").hex(),
                    "processing_status": link["processing_status"],
                }
            )
        for position, score in enumerate(row.score.candidates, 1):
            evidence = {
                key: {
                    "state": detail["state"],
                    "points": detail["exact_points"],
                    "contradiction": detail["contradiction"],
                }
                for key, detail in score.evidence.items()
            }
            fields["ranked_candidates"].append(
                {
                    **identity,
                    "query_semantic_id": score.semantic_id.hex(),
                    "request_execution_id": score.key[0].hex(),
                    "pelias_rank": score.key[1],
                    "stage13_position": position,
                    "candidate_label": score.feature["label"],
                    "postcode_text": score.feature["postalcode"],
                    "raw_feature_sha256": score.feature["raw_feature_sha256"].hex(),
                    "response_sha256": score.feature["response_sha256"].hex(),
                    "evidence_json": json.dumps(
                        evidence, ensure_ascii=False, sort_keys=True
                    ),
                }
            )
    for name, items in fields.items():
        path = tmp_path / f"synthetic-{name}.csv"
        with path.open("x", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, items[0])
            writer.writeheader()
            writer.writerows(items)
        path.chmod(0o600)
    path = tmp_path / "synthetic-paired-report.json"
    with path.open("x", encoding="utf-8") as file:
        json.dump(report, file, ensure_ascii=False, sort_keys=True, indent=2)
    path.chmod(0o600)


def synthetic_world(path: Path, stage10: Any, stage11: Any, lineage: Any) -> Any:
    records = {record["name"]: record for record in stage11.manifest["relations"]}
    paths = {
        name: tuple(s11io.verify_file(stage11.path, item) for item in record["files"])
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
        "source_count": sum(1 for _ in lineage.source_rows()),
        "upstream_acceptance_sha256": H,
    }

    def make_catalog(location: Any, authority: Any) -> Any:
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

    b2.require(world.put(lineage.binding) == lineage.binding_sha256, "FIXTURE_LINEAGE")
    return world


def install_responses(world: Any) -> None:
    empty_query = min(
        row["query_semantic_id"].hex() for row in world.catalog.semantics()
    )
    capture = world.dispatch

    def fixture_dispatch(work: Any, target: Any, hooks: Any) -> Any:
        candidates = []
        country = world.catalog.core(work["query_semantic_id"])["boundary_country"]
        if work["query_semantic_id"] != empty_query:
            for site, postcode in (
                ("invented-other", "00999"),
                ("invented-site", "00123"),
            ):
                hit = feature()
                hit["properties"].update(
                    source_id=site,
                    gid=f"synthetic:address:{site}",
                    postalcode=postcode,
                    country_a="DE" if country == "DE" else "DEU",
                    label=f"Invented Café {site}",
                )
                candidates.append(hit)
        return capture(
            work, target, hooks, raw=body(candidates[: work["result_limit"]])
        )

    world.dispatch = fixture_dispatch


@pytest.mark.parametrize(
    "synthetic_inputs", [{"complete_source_identity": True}], indirect=True
)
@pytest.mark.parametrize("fixture_n", [3, 5], ids=["direct-n", "reuse-c"])
def test_checked_stage12_projection_to_stage13(
    tmp_path: Path, workspace: Any, monkeypatch: pytest.MonkeyPatch, fixture_n: int
) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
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
    with closing(
        project(workspace.accepted, tmp_path, namespace="ISO_ALPHA2")
    ) as lineage:
        world = synthetic_world(path, stage10, stage11, lineage)
        install_responses(world)

        verified = []

        def check(reader: Any, expected_n: Any, calibration: Any) -> None:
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
            labels, labels_sha, plan, plan_sha = _documents(
                reader, expected_n, tmp_path
            )
            eval_options = dict(
                expected_n_decision_sha256=expected_n,
                labels_path=labels,
                labels_sha256=labels_sha,
                plan_path=plan,
                plan_sha256=plan_sha,
                **kwargs,
            )
            with pytest.raises(DeliveryError, match="INPUT_HASH_MISMATCH"):
                paired.compare_development_fixture(
                    reader,
                    scratch=tmp_path / "wrong_labels_hash",
                    **{**eval_options, "labels_sha256": H},
                )
            plan_value = json.loads(plan.read_bytes())
            plan_value["stage12_manifest_sha256"] = H
            wrong_plan = tmp_path / "synthetic-wrong-bound-plan.json"
            wrong_raw = b2.canonical(plan_value)
            wrong_plan.write_bytes(wrong_raw)
            wrong_plan.chmod(0o600)
            with pytest.raises(DeliveryError, match="LABEL_OR_PLAN_BINDING_INVALID"):
                paired.compare_development_fixture(
                    reader,
                    scratch=tmp_path / "wrong_plan_binding",
                    **{
                        **eval_options,
                        "plan_path": wrong_plan,
                        "plan_sha256": b2.sha(wrong_raw).hex(),
                    },
                )
            wrong_depth = tmp_path / "synthetic-wrong-depth-plan.json"
            wrong_raw = b2.canonical(
                {**json.loads(plan.read_bytes()), "top_k": [fixture_n + 1]}
            )
            wrong_depth.write_bytes(wrong_raw)
            wrong_depth.chmod(0o600)
            with pytest.raises(DeliveryError, match="TOP_K_INVALID"):
                paired.compare_development_fixture(
                    reader,
                    scratch=tmp_path / "wrong_top_k",
                    **{
                        **eval_options,
                        "plan_path": wrong_depth,
                        "plan_sha256": b2.sha(wrong_raw).hex(),
                    },
                )
            rows, report = paired.compare_development_fixture(
                reader,
                scratch=tmp_path / "stage13_workspace",
                **eval_options,
            )
            streamed_rows: list[development.DevelopmentRow] = []
            request_units: list[dict[str, Any]] = []
            source_units: list[dict[str, Any]] = []
            streamed_report = paired.compare_development_fixture_streaming(
                reader,
                scratch=tmp_path / "stage13_stream_workspace",
                evaluation_scratch=tmp_path / "stage13_evaluation.sqlite",
                scored_writer=streamed_rows.append,
                request_writer=request_units.append,
                source_writer=source_units.append,
                **eval_options,
            )
            assert len(streamed_rows) == len(rows)
            for streamed, retained in zip(streamed_rows, rows, strict=True):
                assert streamed.source == retained.source
                assert streamed.binding == retained.binding
                assert streamed.score == retained.score
                assert streamed.reference_attempts == retained.reference_attempts
                assert streamed.stage12_executions == retained.stage12_executions
                assert [
                    {**link, "upstream_channels": tuple(link["upstream_channels"])}
                    for link in streamed.links
                ] == [
                    {**link, "upstream_channels": tuple(link["upstream_channels"])}
                    for link in retained.links
                ]
            assert streamed_report["request_level"]["units"] == []
            assert streamed_report["source_row_level"]["units"] == []
            streamed_report["request_level"]["units"] = request_units
            streamed_report["source_row_level"]["units"] = source_units
            assert streamed_report == report
            assert report["population_scope"] == b2.SYNTHETIC
            assert report["fixture_result_limit"] == fixture_n
            assert report["request_level"]["stage13_retrieval"]["outcomes"] == {
                "RELEVANT_RETRIEVED": 7,
                "ZERO_RESULTS": 1,
            }
            assert report["source_row_level"]["stage13_retrieval"]["outcomes"] == {
                "NO_QUERY": 1,
                "RELEVANT_RETRIEVED": 2,
            }
            assert report["request_level"]["paired_first_relevant_reciprocal_rank"] == {
                "paired_denominator": 7,
                "unresolved_pairs": 0,
                "pelias_sum": "7/2",
                "stage13_sum": "11/2",
                "pelias_mean": "1/2",
                "stage13_mean": "11/14",
                "mean_paired_change": "2/7",
                "improved": 4,
                "demoted": 0,
                "tied": 3,
            }
            assert (
                report["source_row_level"]["paired_first_relevant_reciprocal_rank"][
                    "paired_denominator"
                ]
                == 1
            )
            assert (
                report["source_row_level"]["paired_first_relevant_reciprocal_rank"][
                    "improved"
                ]
                == 1
            )
            assert reader.manifest["kind"] == b2.SYNTHETIC + "_" + pub.FINAL
            published = {
                (r["request_execution_id"], r["rank"]): r
                for r in pub.relation_rows(reader.root, "request_candidate")
            }
            assert len(rows) == world.catalog.binding["source_count"] == 3
            assert len([r for r in rows if not r.links]) == 1
            assert (
                sum(len(row.links) for row in rows) == stage10.population["decisions"]
            )
            assert {row.binding["result_limit"] for row in rows} == {fixture_n}
            assert {row.binding["retrieval_policy_id"] for row in rows} == {
                retrieval.policy(fixture_n)["retrieval_policy_id"].hex()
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
                    assert score.key[1] in (1, 2)
                    assert any(
                        link["query_semantic_id"] == score.semantic_id
                        and link["request_execution_id"] == score.key[0]
                        for link in row.links
                    )
                    assert score.independent == score.convergence == 0
                    assert score.evidence["house"]["exact_points"] == 0
                    assert score.evidence["locality"]["exact_points"] == 0
                    if row.source["stage03_clean_country_iso_code"] == "US":
                        assert score.evidence["country"]["state"] == "NOT_COMPARABLE"
                        assert score.evidence["postcode"]["exact_points"] == 0
                    else:
                        assert score.evidence["country"]["state"] == "MATCH"
                        assert score.evidence["postcode"]["state"] == (
                            "MATCH" if score.key[1] == 2 else "DISAGREEMENT"
                        )
            assert statuses == {
                Status.CANDIDATES_RETURNED,
                Status.NO_ELIGIBLE_QUERY,
                Status.NO_RETURNED_RESULT,
            }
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
            from safe_geocoding_pipeline.scoring_v01 import evaluation

            contexts: dict[str, Any] = {}
            for context in lineage.rows():
                contexts.setdefault(context["stable_source_row_id_v1"], []).append(
                    context
                )
            attrs = {}
            for row in rows:
                key = evaluation._source(row.source)
                matching = contexts.get(key[2].hex(), [])
                attrs[key] = {
                    "script": "+".join(sorted({entry["script"] for entry in matching}))
                    or "UNAVAILABLE",
                    "address_completeness": (
                        "ALL_FOUR_FIELDS_OR_TEXT_PRESENT"
                        if all(all(entry["completeness"]) for entry in matching)
                        else "SOME_FIELDS_MISSING"
                    )
                    if matching
                    else "NO_REPRESENTATION",
                }
            experiment_inputs = dict(
                labels_path=labels,
                plan_path=plan,
                entities=dict.fromkeys(attrs, ()),
                source_attributes=attrs,
                resampling=grouped.Resampling(37, 100, Fraction(9, 10), 2, 80),
                partition_seed=23,
                validation_groups=1,
                variants=sorted(experiments.VARIANTS),
                parser_points=1,
            )
            with pytest.raises(DeliveryError, match="REQUIRES_SYNTHETIC_B2_RANKING"):
                experiments.study(
                    rows, {**report, "scoring_contract_sha256": H}, **experiment_inputs
                )
            study = experiments.study(rows, report, **experiment_inputs)
            request = study["grouped"]["request_level"]
            assert request["metrics"]["top_1"]["status"] == "INSUFFICIENT_GROUPS"
            assert request["metrics"]["top_1"]["mean_paired_change"] == "4/7"
            assert (
                study["partition_demonstration"]["status"]
                == "INSUFFICIENT_PARTITION_INFORMATION"
            )
            assert study["grouping"]["largest_group_rows"] == 3
            sensitivity = study["sensitivity_order_only"]["without_address_points"][
                "request_level"
            ]
            assert sensitivity["top_1"]["intersection_denominator"] == 7
            assert sensitivity["top_1"]["mean_variant_minus_adopted"] == "-4/7"
            verified.append((rows, report, study))

        depth_reports: list[Any] = []
        try:
            synthetic_final_publication(
                path,
                world,
                check_final=check,
                check_depth=depth_reports.append,
                fixture_n=fixture_n,
            )
        finally:
            world.catalog.close()
        rows, report, study = verified[0]
        _export(tmp_path, rows, report)
        _write(tmp_path, "synthetic-experiments.json", study)
        _write(tmp_path, "synthetic-depth-report.json", depth_reports[0])
