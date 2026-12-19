"""Registered fictional 12A planning bound to both sealed retrieval branches."""
# ruff: noqa: F811 -- imported pytest fixture

from __future__ import annotations

from copy import deepcopy
import json
from typing import Any

import pytest
import pyarrow.parquet as pq

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_planning as planning,
    s10_query_contract as s10,
    s12a_local_preparation as local,
    s12_storage as storage,
)
from test_stage12_b2_calibration import synthetic_final_publication
from test_stage12a_catalog_handoff import FixtureWorld, snapshot, world  # noqa: F401
from test_stage12b_integrated_plan import exercise


def _bind_planned_window(world: FixtureWorld, core_hash: str) -> dict[str, Any]:
    """New synthetic window uses the reopened plan, never the default C=5 core."""
    core = world.records.get(core_hash, "calibration_plan")
    provenance = storage.metadata(storage.read(world.root / "fixture-producer/fixture-run/artifact/accepted_inputs.json"))
    lineage = {
        "accepted_input_sha256": s10.identity(
            "stage10-input:v1", s10.canonical(provenance["lineage_binding"])
        ).hex(),
        "interpretation_sha256": b.digest(local.INTERPRETATION),
        "algorithm": "stage12_accepted_lineage_projection_b2_v1",
    }
    assert world.put(lineage) == core["lineage_binding_sha256"]
    old_window = world.records.get(world.window_hash, "window_plan")
    old_segments = world.records.get(old_window["planned_segment_plan_sha256"], "window_segment_plan")
    intents = json.loads(world.records.raw(core["workload_inventory_sha256"]))
    template = old_segments["planned_campaigns"][0]
    campaigns = []
    for i, intent in enumerate(intents, 1):
        entry = deepcopy(template)
        entry.update(
            intent_id=i, workload_kind=intent["workload_kind"],
            repetition=intent["repetition"], result_limit=intent["result_limit"],
            candidate_limits=[intent["result_limit"]],
            subset_inventory_sha256=intent["subset_inventory_sha256"],
            planned_data=intent["planned_data"], conditional_on="REQUIRED",
        )
        for slot in entry["segment_slots"]:
            slot["max_attempts"] = 5 * intent["planned_data"]
        campaigns.append(entry)
    final = deepcopy(campaigns[0])
    final.update(intent_id=len(campaigns) + 1, workload_kind="DIRECT_N",
                 result_limit=None, candidate_limits=core["grid"],
                 conditional_on="ONLY_IF_SELECTED_N_DIFFERS_FROM_C")
    campaigns.append(final)
    segments = world.put({**old_segments, "calibration_plan_sha256": core_hash,
                          "planned_campaigns": campaigns})
    world.window_hash = world.put({**old_window, "window_nonce": world.nonce(),
                                  "calibration_plan_sha256": core_hash,
                                  "planned_segment_plan_sha256": segments})
    world.selection_hash = planning.bind_window(
        world.records, core_hash, world.window_hash,
        owner=lambda: None, secret_guard=lambda raw: None,
    )
    selected, bound = planning.load_selection(
        world.records, world.selection_hash, world.catalog,
        authority=world.gate.authority, scratch=world.root / "bridge-selection.sqlite",
    )
    assert bound["calibration_plan_sha256"] == core_hash
    world.selection = selected
    result: dict[str, Any] = selected
    return result


@pytest.mark.parametrize("fixture_n", [6, 3])
def test_registered_plan_to_closed_final_branch(
    world: FixtureWorld, monkeypatch: pytest.MonkeyPatch, fixture_n: int,
) -> None:
    state: dict[str, Any] = {}
    synthetic_clock = world.clock
    with monkeypatch.context() as planning_patch:
        terminal = exercise(world, planning_patch, state)
    world.clock = synthetic_clock
    world.gate.clock = synthetic_clock
    plan_report = storage.metadata(storage.read(state["report"]))
    assert terminal["report_sha256"] == b.digest(plan_report)
    core_hash = plan_report["calibration_plan_sha256"]
    core = world.records.get(core_hash, "calibration_plan")
    assert core["stage11_input_binding_sha256"] == b.digest(world.catalog.binding)
    assert core["lineage_binding_sha256"] == world.lineage_digest
    assert state["path"].read_bytes() == world.catalog.path.read_bytes()
    before_registered = snapshot(state["path"].parent)
    selection = _bind_planned_window(world, core_hash)
    assert selection["C"] == 6 and selection["T"] == 12
    assert selection["grid"] == [1, 3, 5, 6]
    calls: list[str] = []
    dispatches = 0
    original_run = world.run
    original_dispatch = world.dispatch

    def dispatch(*args: Any, **kwargs: Any) -> Any:
        nonlocal dispatches
        dispatches += 1
        return original_dispatch(*args, **kwargs)

    def run(name: str = "segment", **options: Any) -> Any:
        calls.append(name)
        return original_run(name, **options)

    monkeypatch.setattr(world, "run", run)
    monkeypatch.setattr(world, "dispatch", dispatch)
    observed: list[dict[str, Any]] = []

    def final_check(reader: Any, decision_hash: str, calibration_reader: Any) -> None:
        before_calls = list(calls)
        before_dispatches = dispatches
        reader.validate()
        reader.validate()
        assert calls == before_calls
        assert dispatches == before_dispatches
        decision = world.records.get(decision_hash, "n_decision")
        assert decision["result_limit"] == fixture_n
        assert decision["window_plan_sha256"] == world.window_hash
        ids = list(reader.ids())
        assert len(ids) == world.catalog.binding["semantic_count"] == 1
        links = [row for part in sorted((reader.root / "mapback").glob("*.parquet"))
                 for row in pq.read_table(part).to_pylist()]
        assert links == list(world.catalog.mapback())
        assert sum(row["query_semantic_id"] is not None for row in links) == 2
        assert sum(row["query_semantic_id"] is None for row in links) == 1
        observed.append({"ids": len(ids), "links": len(links)})
        assert all(reader.read(q)[0].candidates for q in ids)
        assert calibration_reader.observation.size == 6
        if fixture_n == 6:
            assert "direct" not in calls
        else:
            assert calls.count("direct") == 1

    returned = synthetic_final_publication(
        world.root, world, fixture_n=fixture_n, selected_plan=selection,
        check_final=final_check,
    )
    assert returned == selection and observed
    assert len(calls) == len(selection["intents"]) + (fixture_n != 6)
    assert dispatches == selection["ordinary_observations"] + (fixture_n != 6)
    assert snapshot(state["path"].parent) == before_registered
