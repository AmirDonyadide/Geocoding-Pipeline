from __future__ import annotations
from pathlib import Path
from typing import Any
from dataclasses import replace
import pytest
from stage12_b2_synthetic import World, H, offline as offline
from test_stage12_b2_publication import publish_world
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_calibration as cal
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_publication as pub
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_operations as o
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_recovery as recovery
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_audit as audit
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as io
from safe_geocoding_pipeline.preprocessing.stages import s12_retrieval_contract as c


def fixture_decision(
    world: World,
    observations: Any,
    report: Any,
    fixture_n: Any,
) -> tuple[list[Any], dict[str, Any]]:
    inventory = sorted(
        [
            {
                "workload_kind": x.kind,
                "publication_sha256": x.publication_sha256,
                "campaign_closure_sha256": x.campaign_closure_sha256,
                "window_plan_sha256": x.window_plan_sha256,
                "workload_sha256": x.workload_sha256,
            }
            for x in observations
        ],
        key=lambda x: (x["workload_kind"], x["publication_sha256"]),
    )
    decision = {
        "schema_version": "stage12_n_decision_b2_v1",
        "window_plan_sha256": world.window_hash,
        "calibration_inventory_sha256": b.digest(inventory),
        "adequacy_report_sha256": b.digest(report),
        "owner_delegation_sha256": H,
        "result_limit": fixture_n,
        "retrieval_policy_id": c.policy(fixture_n)["retrieval_policy_id"].hex(),
        "decision": "SELECTED",
        "decided_utc": world.clock.utc(),
    }
    # This record is tied only to the synthetic window; no actual N is selected.
    return inventory, decision


def close_window(world: World, campaigns: Any, reuse: Any, closure: Any) -> Any:
    window = world.put(
        {
            "schema_version": "stage12_window_closure_b2_v1",
            "window_plan_sha256": world.window_hash,
            "ordered_campaign_closure_hashes": campaigns
            if reuse
            else campaigns + [closure],
            "operator_campaign_account_sha256": H,
            "account_status": "NO_KNOWN_INTERVENTION",
            "disposition": "CLOSED_OBSERVATIONAL",
            "reviewed_utc": world.clock.utc(),
            "review_decision_sha256": H,
        }
    )

    return window


def synthetic_final_publication(
    tmp_path: Path, world: World, *, check_final: Any=None, fixture_n: int=1,
    check_depth: Any=None, selected_plan: dict[str, Any] | None = None,
) -> Any:
    selection = selected_plan if selected_plan is not None else cal.select(
        world.catalog,
        tmp_path / "selection.sqlite",
        C=5,
        T=12,
        supported=40,
        authority=world.gate,
        decision_hash=H,
    )
    readers = []
    campaigns = []
    publication_specs = []
    full_inputs = None
    for i, intent in enumerate(selection["intents"]):
        inputs = world.inputs(
            size=intent["size"],
            kind=intent["kind"],
            repetition=intent["repetition"],
            subset=intent["subset"],
        )
        world.run("segment_" + str(i), inputs=inputs)
        segment = tmp_path / ("segment_" + str(i))
        root = tmp_path / ("published_" + str(i))
        expected, validate, closure = publish_world(world, inputs, segment, root)
        if intent["kind"] == "FULL_C":
            full_inputs = (segment, inputs, closure)
        readers.append(
            pub.ArtifactReader(
                root,
                expected,
                scratch=tmp_path / ("reader_" + str(i) + ".sqlite"),
                catalog=world.catalog,
                rules=world.rules,
                validate_artifact=validate,
            )
        )
        campaigns.append(closure)
        publication_specs.append({"path": str(root), "manifest_sha256": expected.hex()})
    observations = [r.observation for r in readers]

    def evaluate() -> Any:
        return cal.evaluate(
            world.catalog,
            selection,
            observations,
            window_hash=world.window_hash,
            selection_hash=world.selection_hash,
            authority=world.gate,
            comparison_writer=lambda row: None,
        )

    if check_depth is not None:
        from safe_geocoding_pipeline.preprocessing.stages import s12_b2_depth_report

        depth_report = s12_b2_depth_report.summarize(
            world.catalog,
            selection,
            readers,
            window_hash=world.window_hash,
            selection_hash=world.selection_hash,
            authority=world.gate,
        )
        check_depth(depth_report)
        report = depth_report["adequacy"]
    else:
        report = evaluate()
    assert (
        fixture_n in report["eligible_limits"]
        and report["scientific_N_selected"] is False
    )
    if fixture_n == 1:
        assert report["eligible_limits"] == [1, 3, 5] and report["proposed_limit"] == 1
    inventory, decision = fixture_decision(world, observations, report, fixture_n)
    reuse = fixture_n == selection["C"]
    assert full_inputs is not None
    if reuse:
        segment, inputs, closure = full_inputs
        profile, plan, start, science, admission, rows = inputs
    else:
        segment = tmp_path / "direct"
        inputs = world.inputs(size=fixture_n, kind="DIRECT_N")
        world.run("direct", inputs=inputs)
        profile, plan, start, science, admission, rows = inputs
        snap = b.parse(io.read(segment / "snapshot.json"), o.SNAPSHOT)
        closure = world.put(
            {
                "schema_version": "stage12_campaign_closure_b2_v1",
                "window_plan_sha256": world.window_hash,
                "campaign_start_sha256": b.digest(science),
                "ordered_segment_closure_hashes": [snap["segment_closure_sha256"]],
                "workload_sha256": b.digest(plan),
                "workload_kind": "DIRECT_N",
                "operator_campaign_account_sha256": H,
                "account_status": "NO_KNOWN_INTERVENTION",
                "disposition": "CLOSED_OBSERVATIONAL",
                "reviewed_utc": world.clock.utc(),
                "review_decision_sha256": H,
            }
        )
    window = close_window(world, campaigns, reuse, closure)

    def verify() -> Any:
        def receipt(work: Any, event: Any) -> Any:
            return audit.reopen(
                segment / "attempts" / f"{work['work_id']:020d}_{event['attempt']:02d}",
                **world.rules.kwargs(),
            )[0]

        return recovery.reopen(
            segment,
            start,
            profile,
            plan,
            works=lambda: iter(rows),
            verify_receipt=receipt,
            scratch=tmp_path / ("final_verify_" + world.nonce() + ".sqlite"),
            authority=world.gate,
        )

    from safe_geocoding_pipeline.preprocessing.stages import s12_b2_phase_io as phase_io

    (full_reader,) = [
        reader for reader in readers if reader.observation.kind == "FULL_C"
    ]
    campaign_reader = phase_io.CampaignReader(
        segment,
        catalog=world.catalog,
        rules=world.rules,
        gate=world.gate,
        closure_hash=closure,
        scratch=tmp_path / "actual_final_campaign_reader",
        control_adapters={},
    )

    def retention() -> Any:
        if reuse:
            return full_reader.validate()
        return cal.direct_n(
            world.catalog,
            full_reader.observation,
            campaign_reader.observation,
            N=fixture_n,
            decision=decision,
            authority=world.gate,
            comparison_writer=lambda row: None,
        )

    expected = pub.publish_campaign(
        tmp_path / "final",
        tmp_path / "final_work",
        segment=segment,
        start=start,
        scientific_start=science,
        profile=profile,
        plan=plan,
        catalog=world.catalog,
        rules=world.rules,
        gate=world.gate,
        campaign_closure_hash=closure,
        verify_campaign=verify,
        memory_bytes=64 * 1024 * 1024,
        window_closure_hash=window,
        calibration_inventory=inventory,
        n_decision=decision,
        verify_calibration=evaluate,
        verify_final_retention=retention,
    )
    assert (tmp_path / "final/_COMMITTED").exists()
    assert (
        io.metadata(io.read(tmp_path / "final/manifest.json"))["kind"]
        == b.SYNTHETIC + "_" + pub.FINAL
    )
    from types import SimpleNamespace
    from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli

    world.gate.selection_hash = world.selection_hash
    port = SimpleNamespace(
        test_only=True,
        population_scope=b.SYNTHETIC,
        authority=world.gate.authority,
        records=world.records,
        gate=world.gate,
        segment=segment,
        response_rules=world.rules,
        control_adapters={},
        open_catalog=lambda: world.catalog,
        verify_campaign=verify,
    )
    config = {
        "N_decision_sha256": world.put(decision),
        "campaign_closure_sha256": closure,
        "publication_path": str(tmp_path / "final"),
        "manifest_sha256": expected.hex(),
        "calibration_publications": publication_specs,
        "external_sort_memory_bytes": 64 * 1024 * 1024,
    }
    reopened = cli.execute(
        "reopen",
        cli.Session(
            port, config, tmp_path / "unused_output", tmp_path / "cli_final_reopen", H
        ),
    )
    assert reopened["service_evidence_state"] == "CLOSED_OBSERVATIONAL"
    if check_final is not None:
        reopen_ordinal = 0

        def reopen_final() -> Any:
            nonlocal reopen_ordinal
            reopen_ordinal += 1
            return cli.execute(
                "reopen",
                cli.Session(
                    port,
                    config,
                    tmp_path / "unused_output",
                    tmp_path / f"stage13_final_reopen_{reopen_ordinal}",
                    H,
                ),
            )

        final_reader = pub.ArtifactReader(
            tmp_path / "final",
            expected,
            scratch=tmp_path / "stage13_reader.sqlite",
            catalog=world.catalog,
            rules=world.rules,
            validate_artifact=reopen_final,
        )
        try:
            assert list(final_reader.ids()) == list(full_reader.ids())
            assert final_reader.root != full_reader.root
            if reuse:
                assert (
                    final_reader.manifest["publication_bindings"][
                        "campaign_closure_sha256"
                    ]
                    == full_reader.manifest["publication_bindings"][
                        "campaign_closure_sha256"
                    ]
                )
                for key in (
                    "profile_sha256",
                    "retrieval_policy_id",
                    "campaign_id",
                    "observation_binding_id",
                    "workload_sha256",
                ):
                    assert (
                        final_reader.manifest["publication_bindings"][key]
                        == (full_reader.manifest["publication_bindings"][key])
                    )
                assert (
                    final_reader.manifest["raw_response_set_sha256"]
                    == (full_reader.manifest["raw_response_set_sha256"])
                )
                for q in full_reader.ids():
                    assert final_reader.read(q) == full_reader.read(q)
                    assert final_reader.execution(q) == full_reader.execution(q)
                assert [*pub.relation_rows(final_reader.root, "request_attempt")] == (
                    [*pub.relation_rows(full_reader.root, "request_attempt")]
                )
            else:
                for q in full_reader.ids():
                    assert (
                        final_reader.execution(q)["request_execution_id"]
                        != (full_reader.execution(q)["request_execution_id"])
                    )
                    assert (
                        final_reader.execution(q)["retrieval_policy_id"]
                        == (decision["retrieval_policy_id"])
                    )
            full_reader.validate()
            assert full_reader.manifest["kind"] == b.SYNTHETIC + "_" + pub.CALIBRATION
            check_final(final_reader, config["N_decision_sha256"], full_reader)
        finally:
            final_reader.close()
    campaign_reader.close()
    changed = replace(observations[1], window_plan_sha256=H)
    with pytest.raises(c.Stage12Error, match="WINDOW_TRANSFER_FORBIDDEN"):
        cal.evaluate(
            world.catalog,
            selection,
            [observations[0], changed, *observations[2:]],
            window_hash=world.window_hash,
            selection_hash=b.digest(selection),
            authority=world.gate,
            comparison_writer=lambda row: None,
        )
    for reader in readers:
        reader.close()
    return selection


def test_full_synthetic_calibration_direct_N_and_final_publication(tmp_path: Path) -> None:
    def assert_report(report: Any) -> None:
        assert report["status"] == "ELIGIBLE_FOR_OWNER_REVIEW"
        assert not report["scientific_N_selected"]
        assert (
            report["independent_relevance"] == "UNAVAILABLE_WITHOUT_INDEPENDENT_LABELS"
        )
        assert report["catalog_semantic_requests"] == 2
        (full,) = [item for item in report["observations"] if item["role"] == "FULL_C"]
        assert full["candidate_count_per_request"] == [{"value": 2, "count": 2}]
        assert full["distinct_observed_source_rows"] == 2
        assert full["observed_source_rows_with_candidates"] == 2
        assert full["observed_source_rows_with_only_empty_responses"] == 0
        assert full["candidate_positions_by_rank"] == [
            {"value": 1, "count": 2},
            {"value": 2, "count": 2},
        ]
        assert full["candidate_positions_by_layer"] == [
            {"value": "address", "count": 4}
        ]
        assert full["candidate_positions_by_provider"] == [
            {"value": "synthetic", "count": 4}
        ]
        assert {
            item["dimension"]: item["value"]
            for item in full["request_availability_by_stratum"]
        } == {
            "country": "DE",
            "representation": "STANDARD",
            "script": "Latin",
        }
        assert report["depth_requirements"][-1] == {
            "depth": 5,
            "disposition": "REUSE_EXACT_FULL_C_AFTER_OWNER_DECISION",
        }
        assert report["depth_requirements"][0] == {
            "depth": 1,
            "disposition": "COMPLETE_DIRECT_N_REQUIRED_AFTER_OWNER_DECISION",
        }

    selection = synthetic_final_publication(
        tmp_path, World(tmp_path), check_depth=assert_report
    )
    assert selection["ordinary_observations"] == 16


def test_depth_report_when_calibration_publications_are_missing(tmp_path: Path) -> None:
    from safe_geocoding_pipeline.preprocessing.stages import s12_b2_depth_report

    world = World(tmp_path)
    report = s12_b2_depth_report.summarize(
        world.catalog,
        world.selection,
        [],
        window_hash=world.window_hash,
        selection_hash=world.selection_hash,
        authority=world.gate,
    )
    assert report["status"] == "INCOMPLETE_CALIBRATION"
    assert report["observations"] is None
    assert report["adequacy"] is None
    assert report["depth_requirements"] == []
    assert len(report["missing_observations"]) == len(world.selection["intents"])


def memory_observations(world: World, selection: dict[str, Any], mutation: str | None=None) -> list[Any]:
    """Actual v1 projection on tiny invented bytes; no publication/capacity claim."""
    from stage12_synthetic import body, feature
    from safe_geocoding_pipeline.preprocessing.stages import s12_response as response

    observations = []
    for i, intent in enumerate(selection["intents"]):
        identifiers = (
            sorted(intent["subset"])
            if intent["subset"] is not None
            else [r["query_semantic_id"].hex() for r in world.catalog.semantics()]
        )

        def read(q: Any, intent: Any=intent, i: Any=i) -> tuple[Any, Any]:
            features = [feature()] * min(2, intent["size"])
            if mutation == "tail_novel" and intent["kind"] == "TAIL":
                features = [feature() for _ in range(2)] + [feature()]
                features[-1]["properties"]["name"] = "invented novel tail"
            if mutation == "tail_beyond_C" and intent["kind"] == "TAIL":
                features = [feature() for _ in range(selection["C"] + 1)]
                features[-1]["properties"]["source_id"] = "invented-site-beyond-C"
            if (
                mutation == "repeat_difference"
                and intent["kind"] == "TAIL"
                and intent["repetition"] == 1
            ):
                features[0] = feature()
                features[0]["properties"]["confidence"] = 0.123
            if (
                mutation == "paired_loss"
                and intent["kind"] == "PAIRED"
                and intent["size"] == 1
            ):
                features[0] = feature()
                features[0]["properties"]["name"] = "different paired response"
            raw = body(features)
            projection = response.extract(
                raw,
                b.sha(q + str(i).encode()),
                size=intent["size"],
                layers=world.rules.layers,
                sources=world.rules.sources,
                expected_echo={},
                http_status=200,
                content_type="application/json",
                encoding="absent",
            )
            return projection, raw

        observations.append(
            cal.Observation(
                intent["kind"],
                intent["size"],
                intent["repetition"],
                b.SYNTHETIC,
                world.window_hash,
                len(identifiers),
                o.manifest_digest(identifiers),
                b.sha(str(i).encode()).hex(),
                H,
                H,
                read,
                lambda identifiers=identifiers: (bytes.fromhex(q) for q in identifiers),
                lambda: None,
            )
        )
    return observations


@pytest.mark.parametrize(
    "mutation,disposition",
    [
        ("tail_novel", "INSUFFICIENT_CALIBRATION_DEPTH"),
        ("repeat_difference", "REPEAT_DISAGREEMENT"),
        ("paired_loss", "ELIGIBLE_FOR_OWNER_REVIEW"),
    ],
)
def test_full_population_tail_and_pair_failures(tmp_path: Path, mutation: str, disposition: str) -> None:
    world = World(tmp_path)
    selection = world.selection
    result = cal.evaluate(
        world.catalog,
        selection,
        memory_observations(world, selection, mutation),
        window_hash=world.window_hash,
        selection_hash=world.selection_hash,
        authority=world.gate,
        comparison_writer=lambda row: None,
    )
    assert result["disposition"] == disposition
    assert result["scientific_N_selected"] is False
    if mutation == "paired_loss":
        assert 1 not in result["eligible_limits"]
    else:
        assert result["eligible_limits"] == []


@pytest.mark.parametrize(
    "mutation",
    ["missing_repeat", "partial_population", "changed_window", "missing_context"],
)
def test_calibration_rejects_missing_population_and_other_window(tmp_path: Path, mutation: str) -> None:
    world = World(tmp_path)
    selection = world.selection
    observations = memory_observations(world, selection)
    if mutation == "missing_repeat":
        observations = observations[:-1]
    elif mutation == "partial_population":
        observations[0] = replace(
            observations[0], semantic_ids=lambda: iter([]), semantic_count=0
        )
    elif mutation == "changed_window":
        observations[0] = replace(observations[0], window_plan_sha256=H)
    else:
        world.catalog.db.execute(
            "update context set metadata=?",
            (b.canonical({"synthetic_tampering": True}),),
        )
        world.catalog.db.commit()
    with pytest.raises(c.Stage12Error):
        cal.evaluate(
            world.catalog,
            selection,
            observations,
            window_hash=world.window_hash,
            selection_hash=world.selection_hash,
            authority=world.gate,
            comparison_writer=lambda row: None,
        )


def test_novel_candidate_first_beyond_c_stops_adequacy(tmp_path: Path) -> None:
    world = World(tmp_path)
    selection = world.selection
    evidence: list[Any] = []
    result = cal.evaluate(
        world.catalog,
        selection,
        memory_observations(world, selection, "tail_beyond_C"),
        window_hash=world.window_hash,
        selection_hash=world.selection_hash,
        authority=world.gate,
        comparison_writer=evidence.append,
    )
    assert result["disposition"] == "INSUFFICIENT_CALIBRATION_DEPTH"
    assert result["eligible_limits"] == [] and result["proposed_limit"] is None
    assert result["repeats_stable"] and not result["tail_adequate"]
    tail_rows = [row for row in evidence if row.get("comparison") == "TAIL"]
    assert tail_rows and not any(
        row["within_T_no_novelty_beyond_C"] for row in tail_rows
    )
    marginals = [
        row
        for row in evidence
        if row.get("observation") == "TAIL"
        and row.get("diagnostic") == "ADJACENT_RANK"
        and row["new_unresolved_tokens"]
    ]
    assert {row["rank"] for row in marginals} == {1, selection["C"] + 1}


@pytest.mark.parametrize(
    "kind,complete", [("FULL_C", True), ("TAIL", True), ("DIRECT_N", False)]
)
def test_direct_n_cannot_relabel_calibration_or_use_an_incomplete_population(
    tmp_path: Path, kind: str, complete: bool
) -> None:
    world = World(tmp_path)
    full = memory_observations(world, world.selection)[0]
    depth = 3
    decision = {
        "schema_version": "stage12_n_decision_b2_v1",
        "window_plan_sha256": world.window_hash,
        "calibration_inventory_sha256": H,
        "adequacy_report_sha256": H,
        "owner_delegation_sha256": H,
        "result_limit": depth,
        "retrieval_policy_id": c.policy(depth)["retrieval_policy_id"].hex(),
        "decision": "SELECTED",
        "decided_utc": world.clock.utc(),
    }
    candidate = replace(
        full,
        kind=kind,
        size=depth,
        semantic_count=full.semantic_count if complete else full.semantic_count - 1,
    )
    with pytest.raises(c.Stage12Error, match="B2_DIRECT_N_TOTALITY"):
        cal.direct_n(
            world.catalog,
            full,
            candidate,
            N=depth,
            decision=decision,
            authority=world.gate,
            comparison_writer=lambda row: None,
        )


def test_witness_unknown_opaque_and_confidence_semantics(tmp_path: Path) -> None:
    from stage12_synthetic import body, feature
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_response as response,
        s09_reference_contract as s9,
    )

    world = World(tmp_path)
    context = next(
        world.catalog.contexts(next(world.catalog.semantics())["query_semantic_id"])
    )

    def project(f: Any) -> Any:
        return response.extract(
            body([f]),
            bytes.fromhex(H),
            size=5,
            layers=world.rules.layers,
            sources=world.rules.sources,
            expected_echo={},
            http_status=200,
            content_type="application/json",
            encoding="absent",
        ).candidates[0]

    f = feature()
    candidate = project(f)
    original = cal.tokens(candidate, f, context)
    changed = feature()
    changed["properties"]["confidence"] = 0.125
    assert cal.tokens(project(changed), changed, context) == original
    changed["properties"]["unknown_synthetic_extension"] = {"digits": "01"}
    assert cal.tokens(project(changed), changed, context) != original
    channel = {
        "kind": "SOURCE_POSTCODE",
        "candidate_field": "postalcode",
        "comparison_method": s9.EXACT_NORM,
        "source_value": "",
        "granularity": "FULL_POSTCODE",
        "candidate_granularity": "FULL_POSTCODE",
        "origin_claim_key": "synthetic original claim",
        "ancestry_group": "synthetic common source",
        "dependence_class": "SELF/DERIVED_FROM",
        "positive_reference": False,
        "origin_record_sha256": H,
    }
    assert cal.tokens(candidate, f, {**context, "channels": [channel]}) == original
    channel["source_value"] = "different"
    assert cal.tokens(candidate, f, {**context, "channels": [channel]}) == original


def test_all_context_joint_strata_and_zero_query_mapback(tmp_path: Path) -> None:
    import json
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12_b2_catalog as cat,
        s11_semantic_contract as s11,
        s10_query_contract as s10,
    )

    world = World(tmp_path)
    semantic = next(world.catalog.semantics())
    core = semantic["core"]
    q = semantic["query_semantic_id"]
    intent = (
        s10.full_intent(core["text"], "DE")
        if core["search_mode"] == "FULL_TEXT"
        else {
            "endpoint": core["endpoint"],
            "search_mode": core["search_mode"],
            "text": None,
            "address": core["address"],
            "postalcode": core["postalcode"],
            "locality": core["locality"],
            "boundary_country": "DE",
        }
    )
    # Use a full-text invented core to keep the fixture's lineage unambiguous.
    intent = s10.full_intent("One shared invented request", "DE")
    core = s11.project(intent, s10.MODE)
    q = s11.semantic_id(s11.core_bytes(core))
    semantic = {"query_semantic_id": q, "core": core}
    contexts = []
    hypotheses = []
    mapping = []
    families = []
    for i in range(3):
        u = b.sha(f"joint context{i}".encode())
        source = b.sha(f"joint source{i}".encode())
        h = b.sha(f"joint hypothesis{i}".encode())
        contexts.append(
            {
                "query_context_id": u.hex(),
                "stable_source_row_id_v1": source.hex(),
                "country": "DE",
                "script": "Latin" if i != 1 else "Cyrillic",
                "capability": "SYNTHETIC_NONE",
                "completeness": [True, False, False, False],
                "representation": "STANDARD" if i != 1 else "NATIVE",
                "channels": [],
                "origin_sha256": H,
            }
        )
        if i < 2:
            hypotheses.append(
                {
                    "hypothesis_id": h,
                    "query_context_id": u,
                    "stable_source_row_id_v1": source,
                    "stage08_representation": contexts[-1]["representation"],
                    "intent": intent,
                    "selection_status": s10.MODE,
                }
            )
            mapping.append({"hypothesis_id": h, "query_semantic_id": q})
            families.append(
                {
                    "query_context_id": u,
                    "hypothesis_id": h,
                    "family": "Q1" if i == 0 else "Q6",
                }
            )
    mapping.sort(key=lambda x: x["hypothesis_id"])
    binding = {
        **world.catalog.binding,
        "semantic_count": 1,
        "map_count": 2,
        "source_count": 3,
        "semantic_sha256": s11.relation_digest("semantic_request", 1, [semantic]).hex(),
        "map_sha256": s11.relation_digest("hypothesis_request_map", 2, mapping).hex(),
    }
    catalog = cat.Catalog.build(
        tmp_path / "joint.sqlite",
        binding,
        semantics=lambda: iter([semantic]),
        mapping=lambda: iter(mapping),
        hypotheses=lambda: iter(hypotheses),
        contexts=lambda: iter(contexts),
        families=lambda: iter(families),
        authority=world.gate.authority,
    )
    stratum = json.loads(catalog.db.execute("select body from stratum").fetchone()[0])
    assert len(stratum[2]) == 2 and {tuple((x[0], x[3], x[4])) for x in stratum[2]} == {
        ("Latin", "STANDARD", "Q1"),
        ("Cyrillic", "NATIVE", "Q6"),
    }
    result = cal.select(
        catalog,
        tmp_path / "joint_selection.sqlite",
        C=5,
        T=12,
        supported=40,
        authority=world.gate,
        decision_hash=H,
    )
    assert result["tail"] == [q.hex()] and all(
        x["selected_sources"] >= x["required_sources"] for x in result["coverage"]
    )
    back = list(catalog.mapback())
    assert len(back) == 3 and sum(x["query_semantic_id"] is None for x in back) == 1
