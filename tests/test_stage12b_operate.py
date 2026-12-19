"""Offline operator metadata checks use fictional paths and no scientific input."""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
from typing import Any

import pytest
import stage12b_operate as operate
from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as storage

H = "a" * 64


def plan() -> dict[str, Any]:
    p = operate.template(
        "/fictional/private/operator", "/fictional/env/bin/python", "b" * 40
    )
    # Retain one segment and one campaign in the inexpensive mutation tests.
    p["steps"] = p["steps"][:6] + [
        step
        for step in p["steps"]
        if step["id"]
        in {"full-c-close", "full-c-publish", "full-c-reopen", "evaluation"}
    ]
    for i, step in enumerate(p["steps"]):
        step["depends"] = [] if not i else [p["steps"][i - 1]["id"]]
    p["depths"].update(C=10, T=40)
    p["calibration_inventory_sha256"] = H
    p["site_requirements"] = dict.fromkeys(operate.REQUIREMENTS, H)
    for s in p["steps"]:
        s["configuration"]["sha256"] = H
        s["runtime_port"]["sha256"] = H
        s["authorization_sha256"] = H
        s["budget"] = dict(
            application_seconds=100,
            scheduler_seconds=120,
            logical_read_bytes=1000000,
            generated_bytes=100000,
            creations=100,
        )
    p["steps"][0]["budget"].update(
        logical_read_bytes=500_000_000_000,
        generated_bytes=2**30,
        creations=100_000,
    )
    return p


def final(p: dict[str, Any], n: int) -> None:
    p["depths"]["N"] = n
    p["n_decision_sha256"] = H
    p["branch"] = "REUSE_C" if n == p["depths"]["C"] else "DIRECT_N"
    phases = (
        [
            "build-workload",
            "offline-preflight",
            "prepare-bootstrap",
            "preflight",
            "run-direct-n",
            "close-campaign",
        ]
        if p["branch"] == "DIRECT_N"
        else []
    )
    phases += ["close-window", "publish", "reopen", "reopen"]
    for i, phase in enumerate(phases):
        s = deepcopy(p["steps"][-1])
        role = (
            "WORKLOAD"
            if phase in ("build-workload", "offline-preflight")
            else "WINDOW"
            if phase == "close-window"
            else "FINAL"
        )
        s.update(
            id=f"final-{i}",
            phase=phase,
            role=role,
            campaign=None if role in ("WORKLOAD", "WINDOW") else "final-campaign",
            depends=[p["steps"][-1]["id"]],
            output=f"{p['run_root']}/out/final-{i}",
            scratch=f"{p['run_root']}/scratch/final-{i}",
        )
        p["steps"].append(s)


def test_template_is_inactive_and_does_not_inspect_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def denied(*a: Any, **kw: Any) -> Any:
        raise AssertionError("REFERENCED_PATH_MUST_NOT_BE_OPENED")

    monkeypatch.setattr(Path, "open", denied)
    p = operate.template("/fictional/missing", "/unavailable/python", "b" * 40)
    result = operate.prepare(p)
    assert result["depths"] == dict(C=None, T=None, N=None)
    assert not result["execution_authorized"]
    assert all(s["argv"] is None and s["missing"] for s in result["steps"])


@pytest.mark.parametrize("n", [10, 3])
def test_both_n_branches_and_actual_parser(
    monkeypatch: pytest.MonkeyPatch, n: int
) -> None:
    p = plan()
    final(p, n)
    result = operate.prepare(p)
    assert result["execution_authorized"] is False
    captured = []

    def stop_read(*args: Any, **kw: Any) -> Any:
        raise RuntimeError("REACHED_EXISTING_PARSER")

    monkeypatch.setattr(storage, "read", stop_read)

    # The existing CLI parses every exact argv before any fixture input is read.
    # cli.main masks exceptions and returns 2, so the input boundary records the call.
    def observed(*args: Any, **kw: Any) -> Any:
        captured.append(args[0])
        return stop_read(*args, **kw)

    monkeypatch.setattr(storage, "read", observed)
    for step in result["steps"]:
        argv = step["argv"]
        assert argv[:4] == [
            p["python"],
            "-B",
            "-m",
            "safe_geocoding_pipeline.preprocessing.stage12_development_cli",
        ]
        assert cli.main(argv[4:]) == 2
    assert len(captured) == len(result["steps"])
    if n == 10:
        assert not any(s["phase"] == "run-direct-n" for s in result["steps"])
    else:
        assert sum(s["phase"] == "run-direct-n" for s in result["steps"]) == 1


@pytest.mark.parametrize(
    "damage,expected",
    [
        ("missing-preflight", "PREDECESSOR_REQUIRED"),
        ("forward", "DEPENDENCY_ORDER"),
        ("cycle", "DEPENDENCY_ORDER"),
        ("changed-owner", "ACCEPTED_12A_REQUIRED"),
        ("low-tail", "CALIBRATION_DEPTHS"),
        ("boolean-depth", "DEPTH_RANGE"),
        ("same-target", "DISJOINT_OUTPUTS"),
        ("input-output", "INPUT_OUTPUT_OVERLAP"),
        ("traversal", "CANONICAL_ABSOLUTE_PATH"),
        ("newline", "CANONICAL_ABSOLUTE_PATH"),
        ("no-headroom", "CLOSURE_HEADROOM"),
        ("unknown-phase", "PHASE"),
        ("completion-gap", "COMPLETION_CHAIN"),
        ("unknown-field", "STEP_FIELDS"),
    ],
)
def test_malformed_or_misordered_metadata(damage: str, expected: str) -> None:
    p = plan()
    if damage == "missing-preflight":
        p["steps"][5]["depends"] = [p["steps"][3]["id"]]
    elif damage == "forward":
        p["steps"][0]["depends"] = ["work"]
    elif damage == "cycle":
        p["steps"][1]["depends"] = ["work"]
    elif damage == "changed-owner":
        p["accepted_12a_owner_sha256"] = "c" * 64
    elif damage == "low-tail":
        p["depths"]["T"] = 10
    elif damage == "boolean-depth":
        p["depths"]["C"] = True
    elif damage == "same-target":
        p["steps"][1]["output"] = p["steps"][0]["output"]
    elif damage == "input-output":
        p["steps"][0]["configuration"]["path"] = p["steps"][0]["output"]
    elif damage == "traversal":
        p["steps"][0]["output"] = p["run_root"] + "/out/../escape"
    elif damage == "newline":
        p["python"] = "/env/python\nsecret"
    elif damage == "no-headroom":
        p["steps"][0]["budget"]["scheduler_seconds"] = 100
    elif damage == "unknown-phase":
        p["steps"][1]["phase"] = "run-local-anything"
    elif damage == "completion-gap":
        p["steps"][1].update(state="COMPLETE", receipt_sha256=H)
    else:
        p["steps"][1]["api_key"] = "never-a-valid-field"
    with pytest.raises(ValueError, match=expected):
        operate.prepare(p)


@pytest.mark.parametrize("state", ["FAILED", "UNCERTAIN"])
def test_uncertain_or_failed_history_never_generates_retry(state: str) -> None:
    p = plan()
    p["steps"][0]["state"] = state
    result = operate.prepare(p)
    assert all(s["argv"] is None for s in result["steps"])
    assert "reconcile_predecessors" in result["steps"][-1]["missing"]


def test_verified_history_is_still_only_caller_metadata() -> None:
    p = plan()
    p["steps"][0].update(state="COMPLETE", receipt_sha256=H)
    result = operate.prepare(p)
    assert result["steps"][0]["argv"] is None
    assert result["steps"][1]["prerequisite_recorded_complete"]
    assert "not opened" in result["receipt_status"]


@pytest.mark.parametrize("n,branch", [(10, "DIRECT_N"), (3, "REUSE_C")])
def test_mislabelled_n_branch_rejected(n: int, branch: str) -> None:
    p = plan()
    final(p, n)
    p["branch"] = branch
    with pytest.raises(ValueError, match="N_BRANCH"):
        operate.prepare(p)


def test_final_before_decision_and_reused_dispatch_rejected() -> None:
    p = plan()
    final(p, 10)
    p["steps"][-2]["depends"] = ["full-c-reopen"]
    with pytest.raises(ValueError):
        operate.prepare(p)
    p = plan()
    final(p, 3)
    p["branch"] = "REUSE_C"
    p["depths"]["N"] = 10
    with pytest.raises(ValueError, match="OPERATION_ORDER"):
        operate.prepare(p)


def test_cli_and_safe_json(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    p = tmp_path / "plan.json"
    p.write_text(json.dumps(plan()))
    assert operate.main(["check", "--plan", str(p)]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "COMMAND_METADATA_ONLY"
    p.write_text('{"version":1,"version":2}')
    assert operate.main(["check", "--plan", str(p)]) == 2
    assert "INVALID_OPERATOR_METADATA" in capsys.readouterr().err
    p.unlink()
    p.symlink_to(tmp_path / "missing")
    assert operate.main(["check", "--plan", str(p)]) == 2


def test_argv_preserves_literal_spaces_and_shell_characters() -> None:
    p = plan()
    p["python"] = "/fictional env/$(must-not-run)/python"
    result = operate.prepare(p)
    assert result["steps"][0]["argv"][0] == p["python"]


def test_multiple_campaigns_and_segments_share_workload_and_final_window() -> None:
    p = plan()
    # Two real segment triples of the first campaign, then another campaign.
    triples = deepcopy(p["steps"][3:6])
    for i, segment in enumerate(triples):
        segment.update(
            id=f"continuation-{i}",
            depends=[p["steps"][5]["id"]] if i == 0 else [f"continuation-{i - 1}"],
            output=f"{p['run_root']}/out/continuation-{i}",
            scratch=f"{p['run_root']}/scratch/continuation-{i}",
        )
    p["steps"][6]["depends"] = [triples[-1]["id"]]
    p["steps"][6:6] = triples
    stages = p["steps"]
    extra = deepcopy(stages[3:6] + stages[9:12])
    for i, s in enumerate(extra):
        s.update(
            id=f"second-{i}",
            campaign="calibration-02",
            depends=[stages[-2]["id"]] if i == 0 else [f"second-{i - 1}"],
            output=f"{p['run_root']}/out/second-{i}",
            scratch=f"{p['run_root']}/scratch/second-{i}",
        )
    stages[-1]["depends"] = [extra[-1]["id"]]
    p["steps"] = stages[:-1] + extra + stages[-1:]
    final(p, 3)
    assert all(s["argv"] for s in operate.prepare(p)["steps"])
    # The scientific graph accepts this exact active DIRECT_N order.
    from safe_geocoding_pipeline.preprocessing.stages import (
        s12b_integrated_plan as integrated,
    )

    members = [
        dict(member_id=1, workload_kind="FULL_C", data_works=1300),
        dict(member_id=2, workload_kind="TAIL", data_works=1),
        dict(member_id=3, workload_kind="DIRECT_N", data_works=1),
    ]
    slots = []
    for s in p["steps"]:
        campaign = s["campaign"]
        member = {"full-c": 1, "calibration-02": 2, "final-campaign": 3}.get(campaign)
        selected_final = s["role"] == "FINAL" and s["phase"] in ("publish", "reopen")
        direct = s["id"].startswith("final-") and s["phase"] not in (
            "close-window",
            "publish",
            "reopen",
        )
        slots.append(
            dict(
                phase=s["phase"],
                member_id=None if selected_final else member,
                member_role="SELECTED_FINAL"
                if selected_final
                else "FIXED_MEMBER"
                if member
                else "NONE",
                condition="CONTINUATION_CAPACITY"
                if s["id"].startswith("continuation-")
                else "DIRECT_N_BRANCH"
                if direct
                else "REQUIRED",
            )
        )
    integrated.command_order(dict(slots=slots, member_envelopes=members))
    # The evaluation cannot skip any campaign closing and reopening.
    p["steps"] = [s for s in p["steps"] if s["id"] not in {"second-4", "second-5"}]
    with pytest.raises(ValueError):
        operate.prepare(p)


def test_direct_n_cannot_reuse_calibration_identity_or_preflight() -> None:
    p = plan()
    final(p, 3)
    p["steps"] = [
        s for s in p["steps"] if s["id"] not in {f"final-{i}" for i in range(4)}
    ]
    for s in p["steps"]:
        if s["role"] == "FINAL":
            s["campaign"] = "full-c"
            if s["phase"] == "run-direct-n":
                s["depends"] = ["evaluation"]
    with pytest.raises(ValueError, match="CAMPAIGN_ROLE_REUSE"):
        operate.prepare(p)
    # A fresh campaign ID also cannot inherit another campaign's preflight.
    for s in p["steps"]:
        if s["role"] == "FINAL":
            s["campaign"] = "new-final"
    with pytest.raises(ValueError, match="OPERATION_ORDER"):
        operate.prepare(p)


def test_reuse_final_identity_cannot_alias_calibration_publication() -> None:
    p = plan()
    final(p, 10)
    for s in p["steps"]:
        if s["role"] == "FINAL":
            s["campaign"] = "full-c"
    with pytest.raises(ValueError, match="CAMPAIGN_ROLE_REUSE"):
        operate.prepare(p)


def test_evaluation_cannot_omit_declared_uncaptured_campaign() -> None:
    p = plan()
    additional = deepcopy(p["steps"][3])
    additional.update(
        id="unfinished",
        campaign="not-captured",
        depends=["full-c-reopen"],
        output=f"{p['run_root']}/out/unfinished",
        scratch=f"{p['run_root']}/scratch/unfinished",
    )
    p["steps"][-1]["depends"] = ["unfinished"]
    p["steps"].insert(-1, additional)
    with pytest.raises(ValueError, match="OPERATION_ORDER"):
        operate.prepare(p)


@pytest.mark.parametrize("n", [2, 7, 40])
def test_n_outside_calibration_grid_rejected(n: int) -> None:
    p = plan()
    final(p, n)
    with pytest.raises(ValueError, match="N_CALIBRATION_GRID"):
        operate.prepare(p)


@pytest.mark.parametrize("c,t", [(5, 40), (10, 10), (6, 10), (20, 12)])
def test_registered_planner_depth_policy(c: int, t: int) -> None:
    p = plan()
    p["depths"].update(C=c, T=t)
    with pytest.raises(ValueError, match="CALIBRATION_DEPTHS"):
        operate.prepare(p)


@pytest.mark.parametrize("n", [1, 5])
def test_other_permitted_direct_depths(n: int) -> None:
    p = plan()
    final(p, n)
    assert operate.prepare(p)["branch"] == "DIRECT_N"


@pytest.mark.parametrize(
    "branch,depth,count",
    [("UNSELECTED", None, 334), ("REUSE_C", 10, 338), ("DIRECT_N", 3, 608)],
)
def test_complete_development_layout(
    tmp_path: Path, branch: str, depth: int | None, count: int
) -> None:
    p = operate.template("/invented/run", "/invented/python", "1" * 40, branch)
    assert p["depths"] == dict(C=None, T=None, N=None)
    assert p["n_decision_sha256"] is None
    if depth is not None:
        p["depths"].update(C=10, T=40, N=depth)
        p["n_decision_sha256"] = H
    path = tmp_path / "layout.json"
    path.write_text(json.dumps(p))
    result = operate.prepare(operate.read_plan(path))
    assert result["execution_authorized"] is False
    assert result["planning_full_hash_bytes"] == 436_166_443_008
    steps = result["steps"]
    assert len(steps) == count
    assert all(step["argv"] is None for step in steps)
    assert sum(step["phase"] == "run-campaign" for step in steps) == 100
    assert sum(step["phase"] == "run-direct-n" for step in steps) == (
        89 if depth == 3 else 0
    )
    assert sum(step["phase"] == "close-window" for step in steps) == (depth is not None)
    assert sum(
        step["role"] == "FINAL" and step["phase"] == "reopen" for step in steps
    ) == (2 if depth else 0)


def test_offline_planning_never_depends_on_future_service_outcomes() -> None:
    p = plan()
    p["calibration_inventory_sha256"] = None
    p["site_requirements"]["transfer_and_logging_permission"] = None
    p["site_requirements"]["postflight_closure_and_independent_reopen"] = None
    report = operate.prepare(p)
    assert report["steps"][0]["argv"]
    assert report["steps"][5]["argv"] is None
    assert "calibration_inventory" in report["steps"][-1]["missing"]
    p["steps"][5]["receipt_sha256"] = H
    with pytest.raises(ValueError, match="RECONCILE_EXISTING_RECEIPT"):
        operate.prepare(p)


@pytest.mark.parametrize(
    "name,bad",
    [
        ("logical_read_bytes", operate.PLAN_HASH_BYTES),
        ("generated_bytes", 256 * 2**20),
        ("creations", 4096),
        ("application_seconds", 7201),
        ("scheduler_seconds", 7441),
    ],
)
def test_reservations_need_closure_and_nonhash_headroom(name: str, bad: int) -> None:
    p = plan()
    p["steps"][0]["budget"].update(application_seconds=7200, scheduler_seconds=7440)
    p["steps"][0]["budget"][name] = bad
    with pytest.raises(ValueError, match="PLANNING"):
        operate.prepare(p)
