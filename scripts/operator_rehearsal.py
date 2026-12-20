"""One fixed Mac rehearsal on invented data. Run via per_file_offline.sh."""

from __future__ import annotations

import hashlib
import json
import multiprocessing
import os
import platform
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from importlib import import_module
from importlib.metadata import version
from pathlib import Path
from typing import Any

import pyarrow as pa
import stage12b_operate as operate
from cluster.goethe_nhr import per_file_trial as trial
from operational_reconciliation import reconcile
from safe_geocoding_pipeline.delivery_v01 import file_publication, files
from safe_geocoding_pipeline.delivery_v01.inputs import reject_holdout
from safe_geocoding_pipeline.delivery_v01.response_snapshot import read_checked
from safe_geocoding_pipeline.matching_v01 import publication
from safe_geocoding_pipeline.matching_v01.model import Invalid, check

EXPECTED = {
    **trial.CASES,
    "equivalence": dict(
        rows=2080,
        eligible=1820,
        request_links=2600,
        distinct_requests=32,
        shared_across_files=16,
        partitions=1,
        features=62,
        associations=4160,
    ),
}
PHASES = {
    "mixed": ("interrupt", "resume", "verify"),
    "uncertain": ("interrupt", "refuse"),
    "equivalence": ("produce", "verify"),
    "diverse": ("produce", "verify"),
}


def layouts(revision: str) -> dict[str, int]:
    """Exercise the real planner. Fixture depths never become decisions or grants."""
    result = {}
    for branch, depth in (("UNSELECTED", None), ("REUSE_C", 10), ("DIRECT_N", 3)):
        plan = operate.template("/invented/run", "/invented/python", revision, branch)
        if depth is not None:
            plan["depths"].update(C=10, T=40, N=depth)
            plan["n_decision_sha256"] = "1" * 64
        report = operate.prepare(plan)
        check(
            report["execution_authorized"] is False
            and all(step["argv"] is None for step in report["steps"]),
            "ACTIVE_COMMAND",
        )
        result[branch] = len(report["steps"])
    check(result == dict(UNSELECTED=334, REUSE_C=338, DIRECT_N=608), "LAYOUT_CHANGED")
    return result


class _PlannedStop(Exception):
    pass


def interrupt(root: Path, case: str) -> dict[str, Any]:
    uncertain = case == "uncertain"
    boundary, count = ("dispatch", 129) if uncertain else ("file", 3)
    events: Counter[str] = Counter()

    def stop(event: str) -> None:
        events[event] += 1
        if events[boundary] == count:
            raise _PlannedStop

    try:
        files.execute(
            root,
            33 if uncertain else 150,
            stop,
            workload="diverse" if uncertain else "mixed",
            suggestions=not uncertain,
        )
    except _PlannedStop:
        check(not (root / "_COMMITTED").exists(), "PREMATURE_SEAL")
        check(events["dispatch"] == (129 if uncertain else 283), "INTERRUPTION_COUNTS")
        return dict(
            status="INTERRUPTED",
            events=dict(events),
            ledger_sha256=hashlib.sha256(
                read_checked(root, "dispatch.log")
            ).hexdigest(),
        )
    raise RuntimeError("INTERRUPTION_NOT_OBSERVED")


def no_retry(event: str) -> None:
    check(event != "dispatch", "UNEXPECTED_REDISPATCH")


def exercise(
    root: Path, case: str, phase: str, prior: dict[str, Any]
) -> dict[str, Any]:
    check(case in PHASES and phase in PHASES[case], "UNKNOWN_REHEARSAL_PHASE")
    if phase == "interrupt":
        return interrupt(root, case)
    if phase == "verify":
        pin = prior["manifest_sha256"]
        counts = reconcile(root, pin)
        check(all(counts[k] == v for k, v in EXPECTED[case].items()), "REOPEN_COUNTS")
        check(
            counts["repeated_coordinates"] > 0
            and counts["empty_requests"] > 0
            and counts["no_query_rows"] > 0
            and counts["empty_rows"] > 0
            and counts["repeated_file_copies"] == int(case != "diverse"),
            "FIXTURE_COVERAGE",
        )
        return dict(status="VERIFIED", manifest_sha256=pin, counts=counts)
    if phase == "produce":
        result = files.execute(
            root,
            EXPECTED[case]["rows"] // 4,
            workload=case,
            suggestions=case == "diverse",
        )
        check(
            result["events"]["dispatch"] == EXPECTED[case]["distinct_requests"],
            "DISPATCH_COUNT",
        )
    else:
        check(prior["status"] == "INTERRUPTED", "MISSING_STOP")
        ledger = prior["ledger_sha256"]
        read_checked(root, "dispatch.log", ledger)
        try:
            result = files.execute(root, None, no_retry)
        except Invalid as error:
            if phase != "refuse" or str(error) != "UNSETTLED_PARTITION_NO_REDISPATCH":
                raise
            read_checked(root, "dispatch.log", ledger)
            check(not (root / "_COMMITTED").exists(), "PREMATURE_SEAL")
            return dict(
                status="INCOMPLETE",
                reason=str(error),
                redispatches=0,
                ledger_sha256=ledger,
            )
        read_checked(root, "dispatch.log", ledger)
        check(phase == "resume" and result["events"]["reused"] == 6, "RESTART_MISMATCH")
    pin = result["manifest_sha256"]
    if case in trial.CASES:
        trial.check_result(result, EXPECTED[case])
    check(
        result["verified"] and not result["totals"]["statuses"].get("ACCEPTED"),
        "OUTCOME",
    )
    return dict(
        status="PUBLISHED",
        manifest_sha256=pin,
        events=result["events"],
        statuses=result["totals"]["statuses"],
    )


def program_hashes() -> dict[str, str]:
    repo = Path(__file__).resolve().parents[1]
    return {
        str(path.relative_to(repo)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in (
            Path(__file__).resolve(),
            repo / "scripts/operational_reconciliation.py",
            repo / "scripts/stage12b_operate.py",
            repo / "cluster/goethe_nhr/per_file_trial.py",
            repo / "scripts/per_file_offline.sh",
        )
    }


def worker(
    base: Path, case: str, phase: str, prior: dict[str, Any], programs: dict[str, str]
) -> None:
    check(program_hashes() == programs, "REHEARSAL_CODE_CHANGED")
    check(
        Path(tempfile.gettempdir()).resolve() == base / "temporary", "UNEXPECTED_TMPDIR"
    )
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    root = base / "run"
    result = exercise(root, case, phase, prior)
    check(program_hashes() == programs, "REHEARSAL_CODE_CHANGED")
    cfg = files.existing(root)
    files.limits(base)
    result.update(
        program_sha256=programs,
        revision=cfg["revision"],
        software_sha256=cfg["software_sha256"],
        runtime=cfg["runtime"],
        peak_rss_bytes=files.peak(),
    )
    file_publication.record(base, phase + ".json", result, True)


def allocated(path: Path) -> int:
    """Visible allocated blocks at sample time. Unlinked files are outside this metric."""
    total = 0
    for parent, directories, names in os.walk(path):
        for name in directories + names:
            try:
                total += (Path(parent) / name).lstat().st_blocks * 512
            except FileNotFoundError:
                continue  # Work files can disappear between enumeration and stat.
    return total


def measure(
    base: Path, case: str, phase: str, prior: dict[str, Any], programs: dict[str, str]
) -> dict[str, Any]:
    start = time.monotonic()
    proc = multiprocessing.get_context("spawn").Process(
        target=worker, args=(base, case, phase, prior, programs)
    )
    proc.start()
    peak = temp_peak = 0
    try:
        while proc.is_alive():
            peak = max(peak, allocated(base))
            temp_peak = max(temp_peak, allocated(base / "temporary"))
            check(time.monotonic() - start < 900, "LOCAL_PHASE_TIMEOUT")
            proc.join(0.2)
        check(proc.exitcode == 0, "REHEARSAL_PHASE_FAILED")
    finally:
        if proc.is_alive():
            proc.kill()
            proc.join()
        proc.close()
    elapsed = time.monotonic() - start
    retained = allocated(base)
    raw = read_checked(base, phase + ".json")
    result: dict[str, Any] = json.loads(raw)
    check(result["program_sha256"] == programs, "REHEARSAL_CODE_CHANGED")
    result.update(
        wall_ms=round(elapsed * 1000),
        retained_bytes=retained,
        sampled_tmpdir_bytes=max(temp_peak, allocated(base / "temporary")),
        sampled_peak_bytes=max(peak, retained),
        receipt_sha256=hashlib.sha256(raw).hexdigest(),
    )
    return result


def identities() -> dict[str, Any]:
    pyproj = import_module("pyproj")

    database = Path(pyproj.datadir.get_data_dir()) / "proj.db"
    return dict(
        revision=publication.executable(),
        program_sha256=program_hashes(),
        system=platform.platform(),
        python=platform.python_version(),
        sqlite=sqlite3.sqlite_version,
        packages={
            name: version(name) for name in ("pyarrow", "duckdb", "ftfy", "pyproj")
        },
        proj=pyproj.proj_version_str,
        proj_db_sha256=hashlib.sha256(database.read_bytes()).hexdigest(),
    )


def main() -> None:
    os.umask(0o077)
    check(
        sys.platform == "darwin"
        and sys.flags.no_site
        and sys.flags.safe_path
        and os.environ.get("PROJ_NETWORK") == "OFF"
        and len(sys.argv) == 1,
        "MAC_WRAPPER_REQUIRED",
    )
    parent = Path(os.environ["TMPDIR"])
    reject_holdout(parent)
    parent = parent.resolve(strict=True)
    reject_holdout(parent)
    check(
        not parent.is_relative_to(Path(__file__).resolve().parents[1]),
        "OUTSIDE_CHECKOUT_REQUIRED",
    )
    files.limits(parent)
    out = Path(tempfile.mkdtemp(prefix="safe-rehearsal-", dir=parent))
    print(out, flush=True)
    env = identities()
    report: dict[str, Any] = dict(
        scope="SYNTHETIC_ONLY",
        environment=env,
        inactive_layouts=layouts(env["revision"]),
        phases={},
    )
    bindings = set()
    for case, phases in PHASES.items():
        base = out / case
        base.mkdir(mode=0o700)
        (base / "temporary").mkdir(mode=0o700)
        os.environ["TMPDIR"] = str(base / "temporary")
        prior: dict[str, Any] = {}
        for phase in phases:
            prior = measure(base, case, phase, prior, env["program_sha256"])
            check(prior["revision"] == env["revision"], "REVISION_CHANGED")
            bindings.add((prior["software_sha256"], prior["runtime"]))
            check(len(bindings) == 1, "BINDING_CHANGED")
            report["phases"][case + "/" + phase] = prior
            print(case, phase, prior["status"], prior["wall_ms"], "ms", flush=True)
    check(identities() == env, "ENVIRONMENT_CHANGED")
    pin = file_publication.record(out, "summary.json", report, True)
    print("summary.json", pin)


if __name__ == "__main__":
    main()
