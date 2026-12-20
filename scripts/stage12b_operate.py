"""Prepare Stage 12B command metadata locally without reading scientific inputs."""

from __future__ import annotations

import argparse
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import sys
from typing import Any

from safe_geocoding_pipeline.preprocessing.stage12_development_cli import PHASES

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_catalog as catalog,
    s12b_integrated_plan as integrated,
    s12b_native_plan as native,
)

VERSION = "stage12b_operator_preparation_v1"
OWNER = native.OWNER
PLAN_HASH_BYTES = 9 * native.CATALOG_BYTES
BRANCHES = ("UNSELECTED", "REUSE_C", "DIRECT_N")
Step = tuple[str, str, str, str | None]
REQUIREMENTS = (
    "registered_12a_original",
    "source_use_permission",
    "current_site_and_runtime",
    "release_and_monitor_binding",
    "public_capability",
    "frozen_C_T_policy",
    "exact_phase_and_workload_grants",
    "transfer_and_logging_permission",
    "postflight_closure_and_independent_reopen",
)
RECOVERY = {
    "COMPLETE": "Verify the original receipt and reopen the immutable output before reuse.",
    "FAILED": "Preserve the attempt. Diagnose the recorded boundary before a separately bound replacement.",
    "UNCERTAIN": "Reconcile original attempt and receipt. Do not redispatch or retry this operation.",
    "PENDING": "Prepare exact inputs and authority. Dispatch requires separate runtime admission.",
}


def require(value: object, code: str) -> None:
    if not value:
        raise ValueError(code)


def identity(value: Any, length: int = 64) -> bool:
    return (
        isinstance(value, str)
        and re.fullmatch("[0-9a-f]{" + str(length) + "}", value) is not None
    )


def absolute(value: Any) -> str:
    require(isinstance(value, str) and bool(value), "PATH_REQUIRED")
    p = PurePosixPath(value)
    require(
        p.is_absolute()
        and str(p) == value
        and p.anchor == "/"
        and ".." not in p.parts
        and all(ord(c) >= 32 and ord(c) != 127 for c in value),
        "CANONICAL_ABSOLUTE_PATH",
    )
    require(not p.is_relative_to("/scratch"), "SCRATCH_FORBIDDEN")
    return str(p)


def _operations(branch: str) -> list[Step]:
    """Expand the accepted workload into the minimum planned segment roster."""
    require(branch in BRANCHES, "BRANCH")
    full = catalog.ACCEPTED["semantic_count"]
    if type(full) is not int or full <= 0:
        raise ValueError("ACCEPTED_12A_REQUIRED")
    chain: list[Step] = [("selection", "plan-calibration", "PLANNING", None)]

    def workload(prefix: str) -> None:
        chain.append((prefix + "work", "build-workload", "WORKLOAD", None))
        chain.append((prefix + "offline", "offline-preflight", "WORKLOAD", None))

    def campaign(name: str, count: int, direct: bool = False) -> None:
        capture = "run-direct-n" if direct else "run-campaign"
        role = "FINAL" if direct else "CALIBRATION"
        for segment in range(1, (count + 1199) // 1200 + 1):
            for phase in ("prepare-bootstrap", "preflight", capture):
                chain.append((f"{name}-{segment}-{phase}", phase, role, name))
        chain.append((name + "-close", "close-campaign", role, name))
        if not direct:
            for phase in ("publish", "reopen"):
                chain.append((name + "-" + phase, phase, role, name))

    workload("")
    campaign("full-c", full)
    for repeat in (0, 1):
        campaign(f"tail-{repeat}", min(full, 2000))
    for depth in ("1", "3", "5", "c"):
        for repeat in (1,) if depth == "c" else (0, 1):
            campaign(f"paired-{depth}-{repeat}", min(full, 400))
    chain.append(("evaluation", "evaluate-calibration", "EVALUATION", None))
    if branch == "DIRECT_N":
        workload("direct-")
        campaign("direct-n", full, direct=True)
    if branch != "UNSELECTED":
        chain.append(("window-close", "close-window", "WINDOW", None))
        for key, phase in (
            ("publish", "publish"),
            ("reopen", "reopen"),
            ("verify", "reopen"),
        ):
            chain.append(("final-" + key, phase, "FINAL", "selected-final"))
    return chain


def template(
    run_root: str,
    python: str,
    source_sha: str,
    branch: str = "UNSELECTED",
) -> dict[str, Any]:
    """Produce the full prospective layout without selecting any real depth."""
    run_root, python = absolute(run_root), absolute(python)
    require(identity(source_sha, 40), "SOURCE_SHA")
    chain = _operations(branch)
    steps: list[dict[str, Any]] = []
    for key, phase, role, campaign in chain:
        steps.append(
            dict(
                id=key,
                phase=phase,
                role=role,
                campaign=campaign,
                depends=[steps[-1]["id"]] if steps else [],
                configuration=dict(path=f"{run_root}/inputs/{key}.json", sha256=None),
                runtime_port=dict(
                    path=f"{run_root}/inputs/runtime_port.py", sha256=None
                ),
                authorization_sha256=None,
                output=f"{run_root}/outputs/{key}",
                scratch=f"{run_root}/temporary/{key}",
                budget=dict(
                    application_seconds=None,
                    scheduler_seconds=None,
                    logical_read_bytes=None,
                    generated_bytes=None,
                    creations=None,
                ),
                state="PENDING",
                receipt_sha256=None,
            )
        )
    return dict(
        version=VERSION,
        population="DEVELOPMENT",
        source_sha=source_sha,
        accepted_12a_owner_sha256=OWNER,
        python=python,
        run_root=run_root,
        depths=dict(C=None, T=None, N=None),
        n_decision_sha256=None,
        branch=branch,
        calibration_inventory_sha256=None,
        site_requirements={name: None for name in REQUIREMENTS},
        steps=steps,
    )


def validate_order(steps: list[dict[str, Any]], branch: str) -> None:
    """Active operations of the frozen integrated graph, without skipped arms."""
    at = 0

    def take(phase: str, role: str, campaign: str | None = None) -> None:
        nonlocal at
        require(at < len(steps), "OPERATION_ORDER")
        s = steps[at]
        require(
            (s["phase"], s["role"], s["campaign"]) == (phase, role, campaign),
            "OPERATION_ORDER",
        )
        at += 1

    def campaigns(direct: bool) -> int:
        role = "FINAL" if direct else "CALIBRATION"
        run = "run-direct-n" if direct else "run-campaign"
        count = 0
        finished: set[str] = set()
        while at < len(steps) and steps[at]["phase"] == "prepare-bootstrap":
            campaign = steps[at]["campaign"]
            require(
                isinstance(campaign, str) and campaign not in finished,
                "CAMPAIGN_REPEATED",
            )
            while at < len(steps) and steps[at]["phase"] == "prepare-bootstrap":
                take("prepare-bootstrap", role, campaign)
                take("preflight", role, campaign)
                take(run, role, campaign)
            take("close-campaign", role, campaign)
            if not direct:
                take("publish", role, campaign)
                take("reopen", role, campaign)
            finished.add(campaign)
            count += 1
        return count

    take("plan-calibration", "PLANNING")
    take("build-workload", "WORKLOAD")
    take("offline-preflight", "WORKLOAD")
    require(campaigns(False) > 0, "CALIBRATION_REQUIRED")
    take("evaluate-calibration", "EVALUATION")
    if branch == "UNSELECTED":
        require(at == len(steps), "FINAL_AFTER_N")
        return
    if branch == "DIRECT_N":
        take("build-workload", "WORKLOAD")
        take("offline-preflight", "WORKLOAD")
        require(campaigns(True) > 0, "DIRECT_REQUIRED")
    take("close-window", "WINDOW")
    require(at < len(steps), "OPERATION_ORDER")
    selected = steps[at]["campaign"]
    require(isinstance(selected, str), "FINAL_CAMPAIGN")
    take("publish", "FINAL", selected)
    take("reopen", "FINAL", selected)
    take("reopen", "FINAL", selected)
    if at < len(steps):
        take("reopen", "FINAL", selected)
    require(at == len(steps), "OPERATION_ORDER")


def prepare(plan: dict[str, Any]) -> dict[str, Any]:
    """Check metadata and dependencies only. No declared path is opened."""
    require(
        set(plan)
        == {
            "version",
            "population",
            "source_sha",
            "accepted_12a_owner_sha256",
            "python",
            "run_root",
            "depths",
            "n_decision_sha256",
            "branch",
            "calibration_inventory_sha256",
            "site_requirements",
            "steps",
        },
        "PLAN_FIELDS",
    )
    require(
        plan["version"] == VERSION
        and plan["population"] == "DEVELOPMENT"
        and plan["accepted_12a_owner_sha256"] == OWNER,
        "ACCEPTED_12A_REQUIRED",
    )
    require(identity(plan["source_sha"], 40), "SOURCE_SHA")
    python, root = absolute(plan["python"]), PurePosixPath(absolute(plan["run_root"]))
    require(
        str(root) != "/" and not root.is_relative_to("/work/footprint/public"),
        "RUN_ROOT",
    )
    require(isinstance(plan["depths"], dict), "DEPTH_FIELDS")
    require(set(plan["depths"]) == {"C", "T", "N"}, "DEPTH_FIELDS")
    C, T, N = (plan["depths"][k] for k in ("C", "T", "N"))
    require(
        all(v is None or type(v) is int and 1 <= v <= 40 for v in (C, T, N)),
        "DEPTH_RANGE",
    )
    require((C is None) == (T is None), "DEPTH_PAIR")
    if C is not None:
        require(5 < C < T <= 40 and T > 10, "CALIBRATION_DEPTHS")
    branch = plan["branch"]
    require(branch in BRANCHES, "BRANCH")
    require(
        plan["n_decision_sha256"] is None or identity(plan["n_decision_sha256"]),
        "N_DECISION",
    )
    if branch == "UNSELECTED":
        require(N is None and plan["n_decision_sha256"] is None, "UNSELECTED_N")
    else:
        require(
            C is not None and type(N) is int and identity(plan["n_decision_sha256"]),
            "N_DECISION",
        )
        require((N == C) == (branch == "REUSE_C"), "N_BRANCH")
        require(N in (1, 3, 5, C), "N_CALIBRATION_GRID")
    inventory = plan["calibration_inventory_sha256"]
    require(inventory is None or identity(inventory), "INVENTORY_HASH")
    require(isinstance(plan["site_requirements"], dict), "SITE_FIELDS")
    require(set(plan["site_requirements"]) == set(REQUIREMENTS), "SITE_FIELDS")
    require(
        all(v is None or identity(v) for v in plan["site_requirements"].values()),
        "SITE_HASH",
    )
    steps = plan["steps"]
    require(isinstance(steps, list) and 0 < len(steps) <= 642, "STEP_COUNT")
    seen: dict[str, dict[str, Any]] = {}
    campaign_roles: dict[str, str] = {}
    ancestors: dict[str, set[str]] = {}
    targets: set[PurePosixPath] = set()
    target_parents: set[PurePosixPath] = set()
    inputs = {PurePosixPath(python)}
    results = []
    expected_fields = {
        "id",
        "phase",
        "role",
        "campaign",
        "depends",
        "configuration",
        "runtime_port",
        "authorization_sha256",
        "output",
        "scratch",
        "budget",
        "state",
        "receipt_sha256",
    }
    for step in steps:
        require(isinstance(step, dict) and set(step) == expected_fields, "STEP_FIELDS")
        key, phase, role, campaign = (
            step[k] for k in ("id", "phase", "role", "campaign")
        )
        require(
            isinstance(key, str)
            and re.fullmatch(r"[a-z][a-z0-9-]{0,63}", key) is not None
            and key not in seen,
            "STEP_ID",
        )
        require(phase in PHASES and phase != "build-catalog", "PHASE")
        require(
            role
            in ("PLANNING", "WORKLOAD", "CALIBRATION", "EVALUATION", "FINAL", "WINDOW"),
            "ROLE",
        )
        require(
            campaign is None
            or isinstance(campaign, str)
            and re.fullmatch(r"[a-z][a-z0-9-]{0,63}", campaign) is not None,
            "CAMPAIGN",
        )
        require(
            (campaign is None)
            == (role in ("PLANNING", "WORKLOAD", "EVALUATION", "WINDOW")),
            "CAMPAIGN_SCOPE",
        )
        if campaign is not None:
            require(campaign_roles.get(campaign, role) == role, "CAMPAIGN_ROLE_REUSE")
            campaign_roles[campaign] = role
        require(
            isinstance(step["depends"], list)
            and all(isinstance(d, str) for d in step["depends"])
            and len(set(step["depends"])) == len(step["depends"])
            and all(d in seen for d in step["depends"]),
            "DEPENDENCY_ORDER",
        )
        prior = set(step["depends"])
        for d in step["depends"]:
            prior.update(ancestors[d])
        ancestors[key] = prior

        # Dependencies retain the same sequence as the frozen operation graph.
        if seen:
            require(next(reversed(seen)) in prior, "PREDECESSOR_REQUIRED")
        if role == "FINAL":
            require(branch != "UNSELECTED", "FINAL_AFTER_N")
        if phase in ("run-campaign", "run-direct-n"):
            require((phase == "run-direct-n") == (role == "FINAL"), "CAPTURE_ROLE")
        require(step["state"] in RECOVERY, "STATE")
        require(
            step["receipt_sha256"] is None or identity(step["receipt_sha256"]),
            "RECEIPT_HASH",
        )
        if step["state"] == "PENDING":
            require(step["receipt_sha256"] is None, "RECONCILE_EXISTING_RECEIPT")
        if step["state"] == "COMPLETE":
            require(
                identity(step["receipt_sha256"])
                and all(seen[d]["state"] == "COMPLETE" for d in step["depends"]),
                "COMPLETION_CHAIN",
            )
        missing = []
        for record in ("configuration", "runtime_port"):
            value = step[record]
            require(
                isinstance(value, dict) and set(value) == {"path", "sha256"},
                "INPUT_FIELDS",
            )
            inputs.add(PurePosixPath(absolute(value["path"])))
            require(value["sha256"] is None or identity(value["sha256"]), "INPUT_HASH")
            if value["sha256"] is None:
                missing.append(record + "_sha256")
        require(
            step["authorization_sha256"] is None
            or identity(step["authorization_sha256"]),
            "AUTHORIZATION_HASH",
        )
        if step["authorization_sha256"] is None:
            missing.append("authorization_sha256")
        for name in ("output", "scratch"):
            p = PurePosixPath(absolute(step[name]))
            require(p != root and p.is_relative_to(root), "OUTPUT_SCOPE")
            require(
                p not in targets
                and p not in target_parents
                and targets.isdisjoint(p.parents),
                "DISJOINT_OUTPUTS",
            )
            targets.add(p)
            target_parents.update(p.parents)
        budgets = step["budget"]
        require(
            isinstance(budgets, dict)
            and set(budgets)
            == {
                "application_seconds",
                "scheduler_seconds",
                "logical_read_bytes",
                "generated_bytes",
                "creations",
            },
            "BUDGET_FIELDS",
        )
        require(
            all(v is None or type(v) is int and v > 0 for v in budgets.values()),
            "BUDGET_VALUE",
        )
        if any(v is None for v in budgets.values()):
            missing.append("resource_budget")
        if (
            budgets["application_seconds"] is not None
            and budgets["scheduler_seconds"] is not None
        ):
            require(
                budgets["application_seconds"] < budgets["scheduler_seconds"],
                "CLOSURE_HEADROOM",
            )
        if phase == "plan-calibration":
            require(
                (budgets["application_seconds"] or 0) <= 7200
                and (budgets["scheduler_seconds"] or 0) <= 7440,
                "PLANNING_DEADLINE",
            )
            for field, floor in (
                ("logical_read_bytes", PLAN_HASH_BYTES),
                ("generated_bytes", integrated.CLOSURE_BYTES),
                ("creations", integrated.CLOSURE_CREATIONS),
            ):
                require(
                    budgets[field] is None or budgets[field] > floor, "PLANNING_BUDGET"
                )
        if C is None:
            missing.append("C_T_decision")
        # No later campaign evidence is a prerequisite for sealing the selection.
        if phase in ("evaluate-calibration", "close-window") or role == "FINAL":
            if inventory is None:
                missing.append("calibration_inventory")
        for requirement, digest in plan["site_requirements"].items():
            if requirement in (
                "transfer_and_logging_permission",
                "postflight_closure_and_independent_reopen",
            ):
                if role in ("PLANNING", "WORKLOAD") or phase == "prepare-bootstrap":
                    continue
            if digest is None:
                missing.append(requirement)
        argv = None
        blocked = [p for p in prior if seen[p]["state"] in ("FAILED", "UNCERTAIN")]
        if blocked:
            missing.append("reconcile_predecessors")
        if step["state"] != "PENDING":
            missing.append("preserve_existing_attempt")
        if not missing:
            argv = [
                python,
                "-B",
                "-m",
                "safe_geocoding_pipeline.preprocessing.stage12_development_cli",
                phase,
                "--configuration",
                step["configuration"]["path"],
                "--configuration-sha256",
                step["configuration"]["sha256"],
                "--runtime-port",
                step["runtime_port"]["path"],
                "--runtime-port-sha256",
                step["runtime_port"]["sha256"],
                "--authorization-sha256",
                step["authorization_sha256"],
                "--output",
                step["output"],
                "--scratch",
                step["scratch"],
            ]
        results.append(
            dict(
                id=key,
                output=step["output"],
                budget=budgets,
                receipt_sha256=step["receipt_sha256"],
                phase=phase,
                role=role,
                campaign=campaign,
                depends=step["depends"],
                state=step["state"],
                missing=missing,
                argv=argv,
                recovery=RECOVERY[step["state"]],
                prerequisite_recorded_complete=all(
                    seen[d]["state"] == "COMPLETE" for d in step["depends"]
                ),
            )
        )
        seen[key] = step
    validate_order(steps, branch)
    require(
        inputs.isdisjoint(targets)
        and inputs.isdisjoint(target_parents)
        and all(targets.isdisjoint(p.parents) for p in inputs),
        "INPUT_OUTPUT_OVERLAP",
    )
    return dict(
        version=VERSION,
        status="COMMAND_METADATA_ONLY",
        execution_authorized=False,
        planning_full_hash_bytes=PLAN_HASH_BYTES,
        source_sha=plan["source_sha"],
        branch=branch,
        depths=plan["depths"],
        steps=results,
        inventory_completeness="Must be independently reconciled against the sealed calibration selection; not established here.",
        receipt_status="Caller-declared history only; receipts and their originals are not opened or authenticated here.",
    )


def continue_plan(
    plan: dict[str, Any],
    n: int,
    decision_sha256: str,
    evaluation_receipt_sha256: str,
) -> dict[str, Any]:
    """Append an inactive final arm; retain caller-declared calibration history."""
    report = prepare(plan)
    require(plan["branch"] == "UNSELECTED", "CONTINUATION_BRANCH")
    require(
        all(
            step["state"] == "COMPLETE"
            and step["missing"] == ["preserve_existing_attempt"]
            for step in report["steps"]
        ),
        "CONTINUATION_INCOMPLETE",
    )
    require(identity(plan["calibration_inventory_sha256"]), "INVENTORY_HASH")
    require(
        identity(evaluation_receipt_sha256)
        and plan["steps"][-1]["receipt_sha256"] == evaluation_receipt_sha256,
        "EVALUATION_RECEIPT",
    )
    require(identity(decision_sha256), "N_DECISION")
    require(type(n) is int and n in (1, 3, 5, plan["depths"]["C"]), "N_CALIBRATION_GRID")
    branch = "REUSE_C" if n == plan["depths"]["C"] else "DIRECT_N"
    next_plan = deepcopy(plan)
    next_plan.update(branch=branch, n_decision_sha256=decision_sha256)
    next_plan["depths"]["N"] = n
    fresh = template(plan["run_root"], plan["python"], plan["source_sha"], branch)
    evaluation = next(
        i
        for i, step in enumerate(fresh["steps"])
        if step["phase"] == "evaluate-calibration"
    )
    suffix = fresh["steps"][evaluation + 1 :]
    suffix[0]["depends"] = [plan["steps"][-1]["id"]]
    next_plan["steps"].extend(suffix)
    # Detect collisions with customized prefix identities and paths. New inputs,
    # grants and resource bounds stay unset even if earlier phases used them.
    prepare(next_plan)
    return next_plan


def read_plan(path: Path, expected_sha256: str | None = None) -> dict[str, Any]:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        require(
            stat.S_ISREG(before.st_mode) and before.st_size <= 4 * 2**20, "PLAN_FILE"
        )
        with os.fdopen(fd, "rb", closefd=False) as stream:
            raw = stream.read(4 * 2**20 + 1)
        after = os.fstat(fd)

        def file_id(s: os.stat_result) -> tuple[int, ...]:
            return (
                s.st_dev,
                s.st_ino,
                s.st_mode,
                s.st_size,
                s.st_mtime_ns,
                s.st_ctime_ns,
            )

        require(
            file_id(before) == file_id(after) and len(raw) == before.st_size,
            "PLAN_CHANGED",
        )
    finally:
        os.close(fd)

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, value in items:
            require(key not in out, "DUPLICATE_FIELD")
            out[key] = value
        return out

    if expected_sha256 is not None:
        require(
            identity(expected_sha256)
            and hashlib.sha256(raw).hexdigest() == expected_sha256,
            "PLAN_SHA256",
        )
    value = json.loads(raw, object_pairs_hook=pairs)
    require(isinstance(value, dict), "PLAN_OBJECT")
    return dict(value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    example = sub.add_parser("template")
    example.add_argument("--run-root", required=True)
    example.add_argument("--python", required=True)
    example.add_argument("--source-sha", required=True)
    example.add_argument("--branch", choices=BRANCHES, default="UNSELECTED")
    check = sub.add_parser("check")
    check.add_argument("--plan", type=Path, required=True)
    continuation = sub.add_parser("continue")
    continuation.add_argument("--plan", type=Path, required=True)
    continuation.add_argument("--plan-sha256", required=True)
    continuation.add_argument("--n", type=int, required=True)
    continuation.add_argument("--n-decision-sha256", required=True)
    continuation.add_argument("--evaluation-receipt-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "template":
            value = template(args.run_root, args.python, args.source_sha, args.branch)
        elif args.command == "continue":
            value = continue_plan(
                read_plan(args.plan, args.plan_sha256),
                args.n,
                args.n_decision_sha256,
                args.evaluation_receipt_sha256,
            )
        else:
            value = prepare(read_plan(args.plan))
    except (ValueError, OSError, TypeError, KeyError, RecursionError):
        print(json.dumps({"status": "INVALID_OPERATOR_METADATA"}), file=sys.stderr)
        return 2
    print(json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
