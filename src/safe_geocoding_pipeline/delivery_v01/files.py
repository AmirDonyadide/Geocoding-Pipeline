"""Network-free whole-file delivery. Inputs are generated here, never supplied."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import resource
import shutil
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

import pyarrow as pa

from ..matching_v01 import model as geo, publication
from ..matching_v01.model import Row, check
from . import file_adapter as adapter
from . import file_fixture as fixture
from . import file_publication as output
from . import response_snapshot as snapshot
from . import run, diversity, partitions, alignment
from .inputs import DeliveryError, reject_holdout

GIB = 1 << 30


def peak() -> int:
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * (
        1 if sys.platform == "darwin" else 1024
    )


def limits(path: Path) -> None:
    check(peak() < 4 * GIB, "MEMORY_STOP")
    check(shutil.disk_usage(path).free >= 31 * GIB, "DISK_STOP")


def usage(root: Path) -> int:
    return sum(p.lstat().st_blocks * 512 for p in root.rglob("*"))


def settings(
    root: Path,
    count: int,
    workload: str = "legacy",
    suggestions: bool = False,
    window: str | None = None,
    local_parser: bool = False,
) -> Row:
    geo.verify_contracts()
    code = {
        str(p.relative_to(run.PACKAGE)): run._sha(p)
        for p in sorted(run.PACKAGE.rglob("*.py"))
    }
    config: Row = dict(
        version=adapter.VERSION,
        rows_per_file=count,
        root=str(root),
        revision=publication.executable(),
        software_sha256=geo.digest(code).hex(),
        runtime=publication.runtime().hex(),
        scorer=geo.SCORER,
        matcher=geo.PROPOSAL,
        profile=fixture.PROFILE.binding(),
    )

    check(
        type(count) is int
        and 8 <= count <= 2500
        and workload in ("legacy", "equivalence", "mixed", "diverse")
        and type(suggestions) is bool,
        "WORKLOAD",
    )
    check(not suggestions or workload in ("mixed", "diverse"), "EXPERIMENT_SCOPE")
    check(
        not local_parser or suggestions and count <= 25, "SMALL_PARSER_EXPERIMENT_ONLY"
    )
    if suggestions:
        config["alignment"] = (
            alignment.local_binding() if local_parser else dict(parser=alignment.SCRIPT)
        )
    if workload != "legacy":
        window = uuid.uuid4().hex if window is None else window
        check(uuid.UUID(window).hex == window, "INVALID_WINDOW")
        config.update(
            version=partitions.VERSION,
            workload=workload,
            suggestions=suggestions,
            window=window,
            profile=(
                fixture.PROFILE if workload == "equivalence" else diversity.PROFILE
            ).binding(),
        )
    return config


def existing(root: Path) -> Row:
    output.private_directory(root)
    cfg = json.loads(snapshot.read_checked(root, "run.json"))
    current = settings(
        root,
        cfg["rows_per_file"],
        cfg.get("workload", "legacy"),
        cfg.get("suggestions", False),
        cfg.get("window"),
        cfg.get("alignment", {}).get("parser") == alignment.LOCAL,
    )
    output.record(root, "run.json", current, False)
    return current


class Progress:
    """Small advisory cursor. Only independent replay can establish success."""

    def __init__(self, root: Path, count: int, hit: adapter.Hit) -> None:
        self.root = root
        self.count = count
        self.inject = hit
        self.events: Counter[str] = Counter()
        self.state: Row = {}
        self.started = time.monotonic()
        self.attempt = uuid.uuid4().hex

    def hit(self, event: str) -> None:
        self.events[event] += 1
        self.state["boundary"] = event
        if event in (
            "partition",
            "checked-partition",
            "after-commit",
            "mapping",
            "publication",
            "verification",
        ):
            limits(self.root)
        if event in ("partition", "checked-partition"):
            self.update(
                "checking_partitions"
                if event == "checked-partition"
                else "capturing_partitions"
            )
        if event == "after-commit":
            pieces = (self.count + 127) // 128
            done, partial = divmod(self.events[event], pieces)
            self.update("registering", done, partial * 128)
        self.inject(event)

    def update(self, phase: str, done: int = 0, partial: int = 0) -> None:
        files = fixture.FILES
        self.state.setdefault("peak_by_phase", {})[phase] = peak()
        self.state.update(
            phase=phase,
            completed_files=files[:done],
            pending_files=files[done:],
            rows_checked_in_phase=done * self.count + partial,
            remaining_in_phase=(len(files) - done) * self.count - partial,
            events=dict(self.events),
            elapsed_s=round(time.monotonic() - self.started, 3),
            peak_bytes=peak(),
        )
        tmp = self.root / (".status-" + uuid.uuid4().hex)
        with os.fdopen(run._create(tmp, os.O_EXCL), "wb") as stream:
            stream.write(output.encoded(self.state))
        os.replace(tmp, self.root / "status.json")

    def snapshot(self, phase: str) -> None:
        limits(self.root)
        check(usage(self.root) < 9 * GIB, "WORKING_SPACE_STOP")
        self.update(phase)


def prepare(progress: Progress, config: Row) -> None:
    root = progress.root
    progress.snapshot("preparing")
    if config["version"] == partitions.VERSION:
        plan = diversity.plan(
            root, progress.count, True, progress.hit, config["workload"]
        )
        progress.update("registering")
        if not (root / "offline/manifest.json").exists():
            check(not (root / "intent.json").exists(), "LOST_INPUT")
            run.execute(plan, root / "offline", hook=progress.hit)
        progress.snapshot("indexing")
        output.project(root, plan, config, True, progress.hit, progress.update)
        return
    plan = fixture.plan(root, progress.count, True, progress.hit)
    progress.update("registering")
    offline = root / "offline"
    capture = root / "capture"
    if not (root / "closed.json").exists():
        if not (offline / "manifest.json").exists():
            run.execute(plan, offline, hook=progress.hit)
        raw = snapshot.read_checked(offline, "manifest.json")
        budget = json.loads(raw)["summary"]["unique_semantic_requests"]
        check(0 < budget <= fixture.MAX_KEYS, "FIXTURE_WORKLOAD")
        progress.snapshot("capturing")
        intent = dict(
            offline=geo.sha(raw).hex(), config=geo.digest(config).hex(), budget=budget
        )
        if (root / "intent.json").exists():
            output.record(root, "intent.json", intent, False)
            check(
                (capture / "campaign/closure.json").is_file(),
                "UNSETTLED_CAPTURE_NO_REDISPATCH",
            )
        else:
            check(not capture.exists(), "UNBOUND_CAPTURE")
            output.record(root, "intent.json", intent, True)
        if not (capture / "manifest.json").exists():
            fixture.capture(
                offline,
                intent["offline"],
                capture,
                budget,
                progress.hit,
                config["revision"],
                geo.digest(config),
            )
        progress.hit("captured")
    progress.snapshot("indexing")
    output.project(root, plan, config, True, progress.hit, progress.update)


def replay(
    root: Path, config: Row, hit: adapter.Hit, progress: output.Progress
) -> tuple[Row, str]:
    limits(root)
    output.private_tree(root)
    if config["version"] == partitions.VERSION:
        plan = diversity.plan(
            root, config["rows_per_file"], False, hit, config["workload"]
        )
        return output.project(root, plan, config, False, hit, progress)
    plan = fixture.plan(root, config["rows_per_file"], False, hit)
    totals, pin = output.project(root, plan, config, False, hit, progress)
    output.record(
        root,
        "intent.json",
        dict(
            offline=run._sha(root / "offline/manifest.json"),
            config=geo.digest(config).hex(),
            budget=totals["distinct_requests"],
        ),
        False,
    )
    return totals, pin


def quiet(*_: object) -> None:
    pass


def verify(root: Path, pin: str, hit: adapter.Hit = quiet) -> Row:
    config = existing(root)
    output.sealed(root, pin)
    totals, actual = replay(root, config, hit, quiet)
    check(actual == pin, "REPLAY_CHANGED")
    output.sealed(root, pin)
    return dict(manifest_sha256=actual, verified=True, totals=totals)


def execute(
    root: Path,
    count: int | None,
    hit: adapter.Hit = quiet,
    *,
    workload: str = "legacy",
    suggestions: bool = False,
    local_parser: bool = False,
) -> Row:
    if count is not None:
        check(type(count) is int and 8 <= count <= 2500, "ROWS_PER_FILE")
        limits(root.parent)
        config = settings(root, count, workload, suggestions, local_parser=local_parser)
        root.mkdir(mode=0o700)
        run._fsync_dir(root.parent)
        output.record(root, "run.json", config, True)
    else:
        config = existing(root)
        output.private_tree(root)
    with os.fdopen(run._create(root / "delivery.lock"), "r+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        check(not (root / "_COMMITTED").exists(), "ALREADY_SEALED_USE_VERIFY_WITH_PIN")
        p = Progress(root, config["rows_per_file"], hit)
        try:
            prepare(p, config)
            p.snapshot("reopening")
            totals, pin = replay(root, config, p.hit, p.update)
            p.hit("closure")
            check(config == existing(root), "RUN_BINDING_CHANGED")
            output.record(root, "_COMMITTED", dict(manifest_sha256=pin), True)
            output.sealed(root, pin)
            p.update("sealed", len(fixture.FILES))
            return dict(
                manifest_sha256=pin, verified=True, totals=totals, events=dict(p.events)
            )
        except BaseException as exc:
            p.state.update(
                error_type=type(exc).__name__,
                failed_phase=p.state.get("phase"),
                reason=str(exc)
                if isinstance(exc, (DeliveryError, geo.Invalid))
                else "INTERRUPTED_OR_IO",
            )
            try:
                output.record(root, "failure-" + p.attempt + ".json", p.state, True)
                done, partial = divmod(p.state.get("rows_checked_in_phase", 0), p.count)
                p.update("stopped", done, partial)
            except Exception:
                pass  # Preserve the initiating exception even on a full disk.
            raise


def main() -> None:
    import shlex

    os.umask(0o077)
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    for action in ("demo", "resume", "status", "verify", "inspect"):
        sub = subs.add_parser(action)
        sub.add_argument("--run-dir", required=True, type=Path)
        if action == "demo":
            sub.add_argument(
                "--workload",
                choices=("legacy", "diverse", "mixed", "equivalence"),
                default="legacy",
            )
            sub.add_argument("--local-parser", action="store_true")
            sub.add_argument("--suggestions", action="store_true")
            sub.add_argument("--rows-per-file", default=8, type=int)
        if action in ("verify", "inspect"):
            sub.add_argument("--sha256", required=True)
        if action == "inspect":
            sub.add_argument("--file", choices=fixture.FILES, required=True)
            sub.add_argument("--record", type=int, required=True)
            sub.add_argument("--audit-candidates", action="store_true")
    args = parser.parse_args()
    check(os.environ.get("PROJ_NETWORK") == "OFF", "PROJ_NETWORK_MUST_BE_OFF")
    reject_holdout(args.run_dir)
    root = args.run_dir.parent.resolve(strict=True) / args.run_dir.name
    reject_holdout(root.resolve())
    check(
        not root.is_symlink()
        and root == root.resolve()
        and not root.is_relative_to(run.PACKAGE.parents[1]),
        "OUTSIDE_CHECKOUT_REQUIRED",
    )
    started = time.monotonic()
    if args.action == "status":
        config = existing(root)
        report = json.loads(snapshot.read_checked(root, "status.json"))
        action = (
            'verify --sha256 "$pin"' if (root / "_COMMITTED").exists() else "resume"
        )
        report["next"] = (
            f"bash scripts/per_file_offline.sh {action} --run-dir {shlex.quote(str(root))}"
            if sys.platform == "darwin"
            else "Use the reviewed isolated launcher for this platform."
        )
        if (
            (
                config["version"] == adapter.VERSION
                and (root / "intent.json").exists()
                and not (root / "capture/campaign/closure.json").exists()
            )
            or report.get("boundary") == "dispatch"
            and report["phase"] == "stopped"
            or report.get("reason") == "UNSETTLED_PARTITION_NO_REDISPATCH"
        ):
            report["next"] = (
                "Preserve the uncertain campaign. No redispatch or automatic recovery."
            )
    elif args.action == "inspect":
        existing(root)
        report = output.inspect(
            root, args.sha256, args.file, args.record, args.audit_candidates
        )
    elif args.action == "verify":
        report = verify(root, args.sha256)
    else:
        report = execute(
            root,
            getattr(args, "rows_per_file", None),
            workload=getattr(args, "workload", "legacy"),
            suggestions=getattr(args, "suggestions", False),
            local_parser=getattr(args, "local_parser", False),
        )
    if args.action in ("demo", "resume", "verify"):
        t = report["totals"]
        report["summary"] = (
            f"Verified {t['rows']} synthetic decisions and {t['associations']} associations from "
            f"{t['distinct_requests']} distinct requests. No research export. "
            + (
                "Experimental suggestions are separate from strict decisions."
                if "suggestions" in t
                else "Suggestions disabled."
            )
        )
        report.update(
            elapsed_s=round(time.monotonic() - started, 3),
            peak_bytes=peak(),
            allocated_bytes=usage(root),
        )
    print(
        json.dumps(
            report,
            ensure_ascii=False,
            sort_keys=True,
            allow_nan=False,
            default=bytes.hex,
        )
    )


if __name__ == "__main__":
    main()
