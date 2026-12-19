"""Fixed synthetic checks for the inactive Linux trial. No submission interface."""

from __future__ import annotations

import json
import os
import platform
import re
import shutil
import stat
import sys
from collections.abc import Callable
from importlib import import_module
from pathlib import Path
from typing import Any

# Columns are counts from the reviewed scripted Mac runs.
CASES = {
    "mixed": dict(
        rows=600,
        eligible=596,
        request_links=604,
        distinct_requests=283,
        shared_across_files=149,
        partitions=3,
        features=564,
        associations=1192,
    ),
    "diverse": dict(
        rows=10000,
        eligible=9999,
        request_links=10001,
        distinct_requests=9999,
        shared_across_files=0,
        partitions=79,
        features=19996,
        associations=19998,
    ),
}


def require(ok: bool, code: str) -> None:
    if not ok:
        raise RuntimeError(code)


def check_result(result: dict[str, Any], expected: dict[str, int]) -> str:
    pin, totals = result["manifest_sha256"], result["totals"]
    require(
        result["verified"] is True and bool(re.fullmatch("[a-f0-9]{64}", pin)),
        "RECEIPT",
    )
    require(all(totals[k] == v for k, v in expected.items()), "TRIAL_COUNTS")
    counts = totals["counts"]
    require(
        totals["executions"] == expected["distinct_requests"]
        and counts["score_row"]
        == counts["decision"]
        == counts["suggestion"]
        == expected["rows"]
        and counts["assessment"]
        == counts["score_candidate"]
        == expected["associations"]
        and counts["score_evidence"] == 6 * expected["associations"]
        and sum(totals["statuses"].values()) == expected["rows"]
        and not totals["statuses"].get("ACCEPTED", 0),
        "TRIAL_RECONCILIATION",
    )
    return str(pin)


def mixed_recovery(root: Path, per_file: int) -> dict[str, Any]:
    """Interrupt the real offline publisher once, after three file receipts."""
    from safe_geocoding_pipeline.delivery_v01 import files

    class PlannedStop(Exception):
        pass

    finished = 0

    def stop(event: str) -> None:
        nonlocal finished
        if event == "file":
            finished += 1
            if finished == 3:
                raise PlannedStop

    try:
        files.execute(root, per_file, stop, workload="mixed", suggestions=True)
    except PlannedStop:
        require(not (root / "_COMMITTED").exists(), "PREMATURE_SEAL")
    else:
        raise RuntimeError("INTERRUPTION_NOT_OBSERVED")
    result = files.execute(root, None)
    events = result["events"]
    require(
        events.get("dispatch", 0) == 0
        and events.get("reused") == 3 * ((per_file + 127) // 128),
        "RESTART_MISMATCH",
    )
    return result


def phase(mode: str, revision: str, job: Path, runtime: Path) -> None:
    """Called only inside the reviewed site envelope in a future launcher."""
    require(sys.platform == "linux" and platform.machine() == "x86_64", "LINUX_ABI")
    require(
        all((sys.flags.isolated, sys.flags.no_site, sys.flags.dont_write_bytecode)),
        "PYTHON_FLAGS",
    )
    require(mode in ("produce", "verify"), "PHASE")
    repo = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(repo / "scripts"))
    from stage12_scale120_diagnostic import deny_linux_network

    install_filter: Callable[[], str] = deny_linux_network
    require(
        install_filter() == "LINUX_X86_64_SECCOMP_NETWORK_ERRNO_PLUS_PYTHON_AUDIT",
        "NO_KERNEL_DENIAL",
    )

    def deny(event: str, _: tuple[object, ...]) -> None:
        if event.startswith("socket.") or event in ("subprocess.Popen", "os.system"):
            raise RuntimeError("OFFLINE_ONLY")

    sys.addaudithook(deny)
    sys.path.insert(0, str(repo / "src"))
    from safe_geocoding_pipeline.execution_policy import require_goethe_nhr_slurm

    require_goethe_nhr_slurm("per-file synthetic portability")
    require(
        job.is_absolute()
        and job.resolve(strict=True) == job
        and job.stat().st_uid == os.getuid()
        and stat.S_IMODE(job.stat().st_mode) == 0o700
        and shutil.disk_usage(job).free >= 34 * 2**30
        and os.statvfs(job).f_favail >= 8192,
        "PRIVATE_SPACE",
    )
    require(
        os.environ["PROJ_NETWORK"] == "OFF" and platform.python_version() == "3.14.7",
        "RUNTIME",
    )
    sys.path.append(str(runtime / "lib/python3.14/site-packages"))
    import duckdb
    import ftfy
    import pyarrow
    from safe_geocoding_pipeline.delivery_v01 import files
    from safe_geocoding_pipeline.matching_v01 import publication, spatial

    pyproj = import_module("pyproj")
    require(
        (duckdb.__version__, ftfy.__version__, pyarrow.__version__)
        == ("1.5.5", "6.3.1", "25.0.0")
        and not pyproj.network.is_network_enabled()
        and (Path(pyproj.datadir.get_data_dir()) / "proj.db").is_file()
        and publication.executable() == revision,
        "TRIAL_RUNTIME_OR_SOURCE",
    )
    spatial.geod()
    pyarrow.set_cpu_count(1)
    pyarrow.set_io_thread_count(1)
    for name, expected in CASES.items():
        root = job / name
        receipt = job / (name + ".sha256")
        if mode == "produce":
            size = expected["rows"] // 4
            result = (
                mixed_recovery(root, size)
                if name == "mixed"
                else files.execute(root, size, workload=name, suggestions=True)
            )
            pin = check_result(result, expected)
            with receipt.open("x", encoding="ascii") as output:
                output.write(pin + "\n")
                output.flush()
                os.fsync(output.fileno())
        else:
            pin = receipt.read_text(encoding="ascii").strip()
            result = files.verify(root, pin)
            require(check_result(result, expected) == pin, "TRIAL_PIN")
        print(
            json.dumps(
                dict(
                    phase=mode,
                    case=name,
                    revision=revision,
                    pin=pin,
                    totals=result["totals"],
                    events=result.get("events", {}),
                    peak_bytes=files.peak(),
                ),
                sort_keys=True,
            ),
            flush=True,
        )


if __name__ == "__main__":
    if sys.argv[1:] != ["--check-plan"]:
        raise SystemExit("INACTIVE_SYNTHETIC_TRIAL")
    print(json.dumps(dict(active=False, cases=CASES), sort_keys=True))
