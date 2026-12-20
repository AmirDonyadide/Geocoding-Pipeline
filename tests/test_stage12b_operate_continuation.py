"""Pinned, metadata-only continuation preserves completed calibration history."""

from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
import stage12b_operate as operate
from test_stage12b_operate import H, plan


def completed_plan() -> dict[str, Any]:
    configured = plan()
    expanded = operate.template(
        configured["run_root"], configured["python"], configured["source_sha"]
    )
    budgets = configured["steps"][1]["budget"]
    for i, step in enumerate(expanded["steps"]):
        step["configuration"]["sha256"] = H
        step["runtime_port"]["sha256"] = H
        step["authorization_sha256"] = H
        step["budget"] = deepcopy(
            configured["steps"][0]["budget"] if not i else budgets
        )
        step.update(state="COMPLETE", receipt_sha256=f"{i + 1:064x}")
    configured["steps"] = expanded["steps"]
    return configured


@pytest.mark.parametrize("n,branch,extra", [(10, "REUSE_C", 4), (3, "DIRECT_N", 274)])
def test_full_calibration_history_preserved_and_no_old_commands(
    monkeypatch: pytest.MonkeyPatch, n: int, branch: str, extra: int
) -> None:
    prior = completed_plan()
    original = deepcopy(prior)

    def denied(*a: Any, **kw: Any) -> Any:
        raise AssertionError("DECLARED_PATH_MUST_NOT_BE_OPENED")

    monkeypatch.setattr(Path, "open", denied)
    next_plan = operate.continue_plan(prior, n, H, prior["steps"][-1]["receipt_sha256"])
    assert prior == original
    assert next_plan["steps"][:334] == prior["steps"]
    assert len(next_plan["steps"]) == 334 + extra
    assert next_plan["branch"] == branch and next_plan["depths"]["N"] == n
    checked = operate.prepare(next_plan)
    assert checked["execution_authorized"] is False
    assert all(step["argv"] is None for step in checked["steps"])
    assert all(
        step["prerequisite_recorded_complete"] for step in checked["steps"][:335]
    )
    assert (
        sum(
            step["campaign"] in ("tail-0", "tail-1")
            for step in next_plan["steps"][:334]
        )
        == 18
    )
    for step in next_plan["steps"][334:]:
        assert step["state"] == "PENDING" and step["receipt_sha256"] is None
        assert step["authorization_sha256"] is None
        assert step["configuration"]["sha256"] is None
        assert all(value is None for value in step["budget"].values())
    next_plan["steps"][0]["receipt_sha256"] = H
    assert prior == original  # No mutable prefix aliasing.


@pytest.mark.parametrize("state", ["PENDING", "FAILED", "UNCERTAIN"])
def test_unsettled_evaluation_cannot_be_advanced(state: str) -> None:
    prior = completed_plan()
    receipt = prior["steps"][-1]["receipt_sha256"]
    prior["steps"][-1].update(state=state, receipt_sha256=None)
    with pytest.raises(ValueError, match="CONTINUATION_INCOMPLETE"):
        operate.continue_plan(prior, 3, H, receipt)


@pytest.mark.parametrize(
    "damage,code",
    [
        ("receipt", "EVALUATION_RECEIPT"),
        ("decision", "N_DECISION"),
        ("inventory", "CONTINUATION_INCOMPLETE"),
        ("inputs", "CONTINUATION_INCOMPLETE"),
        ("n", "N_CALIBRATION_GRID"),
        ("collision", "DISJOINT_OUTPUTS"),
    ],
)
def test_continuation_requires_bound_evidence_and_disjoint_new_steps(
    damage: str, code: str
) -> None:
    prior = completed_plan()
    receipt, decision, n = prior["steps"][-1]["receipt_sha256"], H, 3
    if damage == "receipt":
        receipt = H
    elif damage == "decision":
        decision = "not-a-digest"
    elif damage == "inventory":
        prior["calibration_inventory_sha256"] = None
    elif damage == "inputs":
        prior["steps"][-1]["configuration"]["sha256"] = None
    elif damage == "n":
        n = True
    else:
        prior["steps"][0]["output"] = prior["run_root"] + "/outputs/final-publish"
    before = deepcopy(prior)
    with pytest.raises(ValueError, match=code):
        operate.continue_plan(prior, n, decision, receipt)
    assert prior == before


def test_selected_branch_cannot_be_extended_again() -> None:
    prior = completed_plan()
    receipt = prior["steps"][-1]["receipt_sha256"]
    selected = operate.continue_plan(prior, 3, H, receipt)
    with pytest.raises(ValueError, match="CONTINUATION_BRANCH"):
        operate.continue_plan(selected, 10, H, receipt)


def test_custom_evaluation_identity_is_preserved_in_new_dependency() -> None:
    prior = completed_plan()
    prior["steps"][-1]["id"] = "reviewed-evaluation"
    selected = operate.continue_plan(prior, 10, H, prior["steps"][-1]["receipt_sha256"])
    assert selected["steps"][334]["depends"] == ["reviewed-evaluation"]


def test_pinned_cli_continuation_and_changed_plan_rejected(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    prior = completed_plan()
    path = tmp_path / "calibration.json"
    raw = json.dumps(prior).encode()
    path.write_bytes(raw)
    args = [
        "continue",
        "--plan",
        str(path),
        "--plan-sha256",
        hashlib.sha256(raw).hexdigest(),
        "--n",
        "3",
        "--n-decision-sha256",
        H,
        "--evaluation-receipt-sha256",
        prior["steps"][-1]["receipt_sha256"],
    ]
    assert operate.main(args) == 0
    continued = json.loads(capsys.readouterr().out)
    assert continued["steps"][:334] == prior["steps"]
    assert continued["branch"] == "DIRECT_N"
    assert path.read_bytes() == raw
    path.write_bytes(
        raw + b"\n"
    )  # Equal parsed object; different externally pinned bytes.
    assert operate.main(args) == 2
    result = capsys.readouterr()
    assert result.out == ""
    assert json.loads(result.err) == {"status": "INVALID_OPERATOR_METADATA"}
