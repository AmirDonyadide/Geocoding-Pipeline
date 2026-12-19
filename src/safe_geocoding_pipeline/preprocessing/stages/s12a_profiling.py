"""Explicit private 12A build-prefix measurement, never a scientific artifact.

Only fixed scalar aggregates cross the recording boundary. Default production
callers do not construct this recorder or acquire its wrappers or thread.
"""

from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import stat
import sys
import threading
import time

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable, Generator
    from . import s12_b2_lineage as lineage_module
    from . import s12a_profiling as profiling_module

from ...execution_policy import require_goethe_nhr_slurm
from . import s12_b2_contract as b
from . import s12_storage as io
from . import s12a_local_preparation as local


VERSION = "stage12a_controlled_build_profile_v1"
OPERATION = "PROFILE_ACCEPTED_BUILD_PREFIX"
LIMITS = {
    "application_seconds": 14400,
    "scheduler_seconds": 15300,
    "context_seconds": 1800,
    "max_contexts": 256,
    "max_operations": 2000000,
    "snapshot_interval_seconds": 180,
    "max_snapshot_records": 128,
    "max_snapshot_bytes": 1048576,
    "stop_grace_seconds": 30,
}
CATEGORIES = (
    "GUARD",
    "RESOURCE_SCAN",
    "TREE_SCAN",
    "CATALOG_SOURCE",
    "CATALOG_SEMANTIC",
    "CONTEXT_PROJECT",
    "CONTEXT_CONSUME",
    "CONTEXT_VALIDATE",
    "COUNTRY",
    "CAPABILITY",
    "CHANNEL_PROJECT",
    "WITNESS_ACCESS",
    "OCCURRENCE_SQL",
    "COUNTRY_SQL",
    "CAPABILITY_SQL",
    "EVIDENCE_SQL",
    "WITNESS_SQL",
    "SQLITE_SETUP",
    "SQLITE_INSERT",
    "SQLITE_SELECT",
    "SQLITE_OTHER",
)
REASONS = {
    "CONTEXT_CAP",
    "OPERATION_CAP",
    "CONTEXT_DEADLINE",
    "APPLICATION_DEADLINE",
    "SNAPSHOT_CAP",
    "DIAGNOSTIC_FAILURE",
    "SOURCE_FAILURE",
    "UNEXPECTED_COMPLETION",
}
BOUNDARIES = set(local.PROGRESS_LABELS) | {
    "SOURCE_INSERT_BEGIN",
    "SOURCE_INSERT_END",
    "SEMANTIC_INSERT_BEGIN",
    "SEMANTIC_INSERT_END",
}


class ProfileStop(Exception):
    """Intentional incomplete measurement stop, not scientific success."""


def validate_profile_config(value: Any) -> dict[str, Any]:
    """Pure exact schema/path/limit check; opens no files and starts no work."""
    b.require(
        type(value) is dict
        and set(value)
        == {
            "schema_version",
            "operation",
            "build_configuration",
            "limits",
            "decision_record_path",
            "decision_record_sha256",
            "profile_record_path",
        }
        | ({"disk_attribution"} if "disk_attribution" in value else set())
        | ({"work_attribution"} if "work_attribution" in value else set())
        and value["schema_version"] == VERSION
        and value["operation"] == OPERATION
        and type(value["limits"]) is dict
        and value["limits"] == LIMITS
        and all(type(x) is int for x in value["limits"].values()),
        "S12A_PROFILE_CONFIGURATION",
    )
    config = local.validate_config(value["build_configuration"])
    b.require(
        local.selected_operating_policy(config) is not None,
        "S12A_PROFILE_CONFIGURATION",
    )
    parent = Path(config["authorization_record_path"]).parent
    for field in ("decision_record_path", "profile_record_path"):
        raw = value[field]
        b.require(
            type(raw) is str
            and str(Path(raw)) == raw
            and ".." not in Path(raw).parts
            and Path(raw).parent == parent,
            "S12A_PROFILE_CONFIGURATION",
        )
    b.require(
        Path(value["profile_record_path"]).name == "profile.jsonl"
        and value["profile_record_path"] != value["decision_record_path"],
        "S12A_PROFILE_CONFIGURATION",
    )
    b.validate_type(value["decision_record_sha256"], "D")
    if "disk_attribution" in value:
        from . import s12a_disk_attribution

        s12a_disk_attribution.validate(value["disk_attribution"], parent)
    if "work_attribution" in value:
        # V1 describes the original two body encodings, not the new hot path.
        b.require("hot_path" not in config, "S12A_PROFILE_CONFIGURATION")
        from .s12a_work_attribution import VERSION as work_version

        b.require(
            value["work_attribution"] == work_version
            and "disk_attribution" in value
            and config.get("reference_lookup") == local.REFERENCE_LOOKUP
            and config.get("catalog_layout") == local.CATALOG_LAYOUT,
            "S12A_PROFILE_CONFIGURATION",
        )
    validated_result: dict[str, Any] = (value)
    return validated_result


class Recorder:
    """One main measurement stack and a scalar-only durable deadline thread.

    Times are nested inclusive wall time and exclusive main-stack wall time,
    not CPU time. An active operation is right censored at each snapshot. The
    thread can persist while native work releases the GIL; the outer GNU
    timeout covers work that prevents Python/thread scheduling altogether.
    """

    def __init__(
        self,
        path: Path,
        *,
        started: float,
        limits: Any=LIMITS,
        clock: Callable[[], float]=time.monotonic,
        terminate: Callable[..., Any]=lambda: os.kill(os.getpid(), signal.SIGTERM),
        disk_attribution: Any=None,
        work_attribution: Any=None,
    ) -> None:
        self.path, self.started, self.limits = Path(path), started, dict(limits)
        self.clock, self.terminate = clock, terminate
        self.lock = threading.RLock()
        self.done = threading.Event()
        self.thread: Any = None
        self.stack: list[list[Any]] = []
        self.metrics = {
            name: {
                "entered": 0,
                "returned": 0,
                "failed": 0,
                "inclusive_ns": 0,
                "exclusive_ns": 0,
                "max_ns": 0,
                "execute_calls": 0,
                "fetch_calls": 0,
                "arrow_batches": 0,
                "arrow_rows": 0,
            }
            for name in CATEGORIES
        }
        self.phase = "PROFILE_ENTRY"
        self.reason: str | None = None
        self.stop_at: float | None = None
        self.context_started: float | None = None
        self.contexts_drained = self.operations = self.guard_max_depth = 0
        self.tree_entries = self.scan_batches = self.consecutive_scans = 0
        self.scan_started: float | None = None
        self.scan_returned: float | None = None
        self.last_scan_duration = 0.0
        self.records = self.bytes = self.write_ns = self.write_calls = 0
        self.snapshot_ns = self.bookkeeping_ns = 0
        self.first_categories: set[str] = set()
        self.source_failure: Any = None
        self.sqlite_connections: list[Any] = []
        self.sqlite_connections_closed = 0
        self.work = None
        if work_attribution is not None:
            from .s12a_work_attribution import VERSION as work_version, Work

            b.require(
                work_attribution == work_version and disk_attribution is not None,
                "S12A_PROFILE_CONFIGURATION",
            )
            assert disk_attribution is not None
            self.work = Work(self)
        self.disk = None
        if disk_attribution is not None:
            from .s12a_disk_attribution import Attribution

            self.disk = Attribution(disk_attribution, self)
        io.private_directory(self.path.parent)
        self.fd = os.open(
            self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600
        )
        self.identity = self._identity()
        io.fsync_directory(self.path.parent)
        self.snapshot()

    def _identity(self) -> tuple[Any, ...]:
        info = os.fstat(self.fd)
        b.require(
            stat.S_ISREG(info.st_mode)
            and info.st_nlink == 1
            and info.st_uid == os.geteuid()
            and stat.S_IMODE(info.st_mode) == 0o600,
            "S12A_PROFILE_IDENTITY",
        )
        return info.st_dev, info.st_ino, info.st_uid, info.st_mode

    def elapsed_ns(self, now: float | None=None) -> int:
        return max(
            0, int(((self.clock() if now is None else now) - self.started) * 1e9)
        )

    def request_stop(self, reason: str) -> None:
        b.require(reason in REASONS, "S12A_PROFILE_CATEGORY")
        with self.lock:
            if self.reason is None:
                self.reason, self.stop_at = reason, self.clock()

    def check(self) -> None:
        now = self.clock()
        if now - self.started >= self.limits["application_seconds"]:
            self.request_stop("APPLICATION_DEADLINE")
        if (
            self.context_started is not None
            and now - self.context_started >= self.limits["context_seconds"]
        ):
            self.request_stop("CONTEXT_DEADLINE")
        if self.reason is not None:
            raise ProfileStop(self.reason)

    @contextmanager
    def span(self, category: str) -> Generator[Any, None, None]:
        bookkeeping_started = time.perf_counter_ns()
        b.require(category in self.metrics, "S12A_PROFILE_CATEGORY")
        self.check()
        now = self.clock()
        with self.lock:
            b.require(len(self.stack) < 64, "S12A_PROFILE_SIZE")
            if self.context_started is not None:
                if self.operations >= self.limits["max_operations"]:
                    self.request_stop("OPERATION_CAP")
                    raise ProfileStop(self.reason)
                self.operations += 1
            entry: list[Any] = [category, now, 0]
            self.stack.append(entry)
            self.metrics[category]["entered"] += 1
            if category == "GUARD":
                self.guard_max_depth = max(
                    self.guard_max_depth, sum(x[0] == "GUARD" for x in self.stack)
                )
            first = category not in self.first_categories
            self.first_categories.add(category)
            self.bookkeeping_ns += time.perf_counter_ns() - bookkeeping_started
        # First-entry persistence exposes a first operation that never returns.
        failed = True
        try:
            if first:
                self.snapshot()
            yield
            failed = False
        finally:
            bookkeeping_started = time.perf_counter_ns()
            duration = max(0, int((self.clock() - now) * 1e9))
            with self.lock:
                assert self.stack.pop() is entry
                metric = self.metrics[category]
                metric["failed" if failed else "returned"] += 1
                metric["inclusive_ns"] += duration
                metric["exclusive_ns"] += max(0, duration - entry[2])
                metric["max_ns"] = max(metric["max_ns"], duration)
                if self.stack:
                    self.stack[-1][2] += duration
                self.bookkeeping_ns += time.perf_counter_ns() - bookkeeping_started

    def boundary(self, label: str) -> None:
        b.require(label in BOUNDARIES, "S12A_PROFILE_CATEGORY")
        with self.lock:
            self.phase = label
            if label == "LINEAGE_CONTEXT_PROJECTION_BEGIN":
                b.require(self.context_started is None, "S12A_PROFILE_ORIGIN")
                self.context_started = self.clock()
        if label.startswith("ACCEPTED_INPUT_PASS_") or label in {
            "LINEAGE_CONTEXT_PROJECTION_BEGIN",
            "SOURCE_INSERT_BEGIN",
            "SOURCE_INSERT_END",
            "SEMANTIC_INSERT_BEGIN",
            "SEMANTIC_INSERT_END",
        }:
            self.snapshot()

    def scan_begin(self) -> None:
        with self.lock:
            now = self.clock()
            if (
                self.scan_returned is not None
                and now - self.scan_returned < 10
                and self.last_scan_duration >= 10
            ):
                self.consecutive_scans += 1
            self.scan_batches += 1
            self.scan_started = now

    def scan_end(self) -> None:
        with self.lock:
            self.scan_returned = self.clock()
            assert self.scan_started is not None
            self.last_scan_duration = self.scan_returned - self.scan_started

    def tree_entry(self) -> None:
        self.tree_entries += 1
        self.check()

    def snapshot(self) -> None:
        snapshot_started = time.perf_counter_ns()
        with self.lock:
            if self.records >= self.limits["max_snapshot_records"] - 1:
                self.request_stop("SNAPSHOT_CAP")
            if self.records >= self.limits["max_snapshot_records"]:
                return
            now = self.clock()
            record = {
                "schema_version": VERSION,
                "sequence": self.records,
                "timing": "NESTED_MAIN_WALL_INCLUDES_DIAGNOSTIC_PAUSES",
                "elapsed_ns": self.elapsed_ns(now),
                "phase": self.phase,
                "status": "STOP_REQUESTED" if self.reason else "MEASURING",
                "stop_reason": self.reason,
                "scientific_completion": False,
                "contexts_drained": self.contexts_drained,
                "context_elapsed_ns": None
                if self.context_started is None
                else max(0, int((now - self.context_started) * 1e9)),
                "operations": self.operations,
                "metrics": self.metrics,
                "active": [
                    {"category": name, "elapsed_ns": max(0, int((now - begin) * 1e9))}
                    for name, begin, _ in self.stack
                ],
                "guard_max_depth": self.guard_max_depth,
                "tree_entries": self.tree_entries,
                "scan_batches": self.scan_batches,
                "consecutive_scans_after_slow_scan": self.consecutive_scans,
                "last_scan_duration_ns": max(0, int(self.last_scan_duration * 1e9)),
                "diagnostic_write_calls_before": self.write_calls,
                "diagnostic_write_ns_before": self.write_ns,
                "diagnostic_total_ns_before": self.snapshot_ns,
                "instrumentation_bookkeeping_ns_before": self.bookkeeping_ns,
                "source_failure": self.source_failure,
                "sqlite_connections_closed": self.sqlite_connections_closed,
            }
            raw = b.canonical(record)
            b.require(
                len(raw) <= 8192
                and self.bytes + len(raw) <= self.limits["max_snapshot_bytes"],
                "S12A_PROFILE_SIZE",
            )
            io.private_directory(self.path.parent)
            b.require(
                self._identity() == self.identity
                and self.path.lstat().st_ino == self.identity[1]
                and not self.path.is_symlink(),
                "S12A_PROFILE_IDENTITY",
            )
            before = self.clock()
            offset = 0
            while offset < len(raw):
                written = os.write(self.fd, raw[offset:])
                b.require(written > 0, "S12A_PROFILE_WRITE")
                offset += written
            os.fsync(self.fd)
            self.write_ns += max(0, int((self.clock() - before) * 1e9))
            self.write_calls += 1
            self.records += 1
            self.bytes += len(raw)
            self.snapshot_ns += time.perf_counter_ns() - snapshot_started

    def start(self) -> None:
        def monitor() -> None:
            next_snapshot = self.clock() + self.limits["snapshot_interval_seconds"]
            try:
                while not self.done.wait(1):
                    try:
                        self.check()
                    except ProfileStop:
                        self.snapshot()
                        if self.disk is not None:
                            self.disk.publish("DEADLINE")
                        if self.done.wait(self.limits["stop_grace_seconds"]):
                            return
                        self.terminate()
                        return
                    if self.clock() >= next_snapshot:
                        self.snapshot()
                        next_snapshot = (
                            self.clock() + self.limits["snapshot_interval_seconds"]
                        )
            except BaseException:
                self.request_stop("DIAGNOSTIC_FAILURE")
                if not self.done.wait(self.limits["stop_grace_seconds"]):
                    self.terminate()

        self.thread = threading.Thread(
            target=monitor, name="stage12a-profile", daemon=True
        )
        self.thread.start()

    def close(self) -> None:
        failure = None
        try:
            if self.disk is not None:
                try:
                    self.disk.publish("PROFILE_STOP_OR_CLOSE")
                except BaseException as error:
                    failure = error
            try:
                self.snapshot()
            except BaseException as error:
                if failure is None:
                    failure = error
            for db in self.sqlite_connections:
                try:
                    db.close()
                    self.sqlite_connections_closed += 1
                except BaseException as error:
                    if failure is None:
                        failure = error
        finally:
            if self.work is not None:
                try:
                    self.work.restore()
                except BaseException as error:
                    if failure is None:
                        failure = error
            self.sqlite_connections.clear()
            self.done.set()
            if self.thread is not None:
                self.thread.join(timeout=2)
                if self.thread.is_alive() and failure is None:
                    failure = RuntimeError("S12A_PROFILE_THREAD")
            try:
                self.snapshot()
            except BaseException as error:
                if failure is None:
                    failure = error
            finally:
                os.close(self.fd)
        if failure is not None:
            raise failure

    def wrap_call(self, category: str, function: Callable[..., Any]) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            with self.span(category):
                return function(*args, **kwargs)

        return call

    def wrap_rows(self, category: str, function: Callable[..., Any]) -> Any:
        def rows(*args: Any, **kwargs: Any) -> Generator[Any, None, None]:
            stream = iter(function(*args, **kwargs))
            try:
                while True:
                    with self.span(category):
                        try:
                            row = next(stream)
                        except StopIteration:
                            return
                    yield row
            finally:
                close = getattr(stream, "close", None)
                if close is not None:
                    primary = sys.exc_info()[1]
                    try:
                        close()
                    except BaseException:
                        if primary is None:
                            raise

        return rows

    def bind_projection(self, projection: lineage_module.LineageProjection) -> None:
        if self.work is not None:
            self.work.bind_projection(projection)
        original = projection.rows
        for name, category in (("country", "COUNTRY"), ("capability", "CAPABILITY")):
            setattr(
                projection, name, self.wrap_call(category, getattr(projection, name))
            )
        setattr(projection, "channels", self.wrap_rows("CHANNEL_PROJECT", projection.channels))
        for name in ("capability", "registry", "object"):
            setattr(
                projection.access,
                name,
                self.wrap_call("WITNESS_ACCESS", getattr(projection.access, name)),
            )
        for name in ("members", "witnesses"):
            setattr(
                projection.access,
                name,
                self.wrap_rows("WITNESS_ACCESS", getattr(projection.access, name)),
            )

        # The accepted constructor/validations use the original connection. This
        # transparent cursor wrapper begins only at actual context traversal.
        def rows() -> Generator[Any, None, None]:
            projection.db = Database(projection.db, self, sqlite=False)
            projection.access.db = projection.db
            stream = iter(original())
            try:
                while True:
                    self.check()
                    if self.contexts_drained >= self.limits["max_contexts"]:
                        self.request_stop("CONTEXT_CAP")
                        raise ProfileStop(self.reason)
                    with self.span("CONTEXT_PROJECT"):
                        try:
                            row = next(stream)
                        except StopIteration:
                            self.request_stop("UNEXPECTED_COMPLETION")
                            raise ProfileStop(self.reason) from None
                    with self.span("CONTEXT_CONSUME"):
                        yield row
                    self.contexts_drained += 1
            finally:
                primary = sys.exc_info()[1]
                try:
                    stream.close()
                except BaseException as error:
                    if primary is None:
                        primary = error
                        raise
                finally:
                    if self.work is not None:
                        try:
                            self.work.restore()
                        except BaseException:
                            if primary is None:
                                raise

        setattr(projection, "rows", rows)

    def sqlite(self, db: Any) -> Any:
        b.require(len(self.sqlite_connections) < 2, "S12A_PROFILE_SIZE")
        self.sqlite_connections.append(db)
        if self.disk is not None:
            self.disk.bind_sqlite(db)
        return Database(db, self, sqlite=True)

    def channel_body(self, value: Any) -> Any:
        assert self.work is not None
        with self.work.span("CHANNEL_CANONICAL"):
            return b.canonical(value)

    def work_event(self, field: str, amount: int=1) -> None:
        if self.work is not None:
            self.work.event(field, amount)


class Database:
    """Transparent private DB/cursor/Arrow protocol; no SQL or values retained."""

    def __init__(self, value: Any, recorder: profiling_module.Recorder, *, sqlite: Any) -> None:
        self.value, self.recorder, self.is_sqlite = value, recorder, sqlite

    def category(self, sql: str | None=None) -> Any:
        if self.is_sqlite:
            # Classification only; statement/parameters are never saved.
            kind = sql.lstrip().split(None, 1)[0].upper() if sql else "OTHER"
            return (
                "SQLITE_INSERT"
                if kind in {"INSERT", "UPDATE", "DELETE"}
                else "SQLITE_SELECT"
                if kind in {"SELECT", "PRAGMA"}
                else "SQLITE_SETUP"
                if kind == "CREATE"
                else "SQLITE_OTHER"
            )
        with self.recorder.lock:
            active = {x[0] for x in self.recorder.stack}
        return (
            "WITNESS_SQL"
            if "WITNESS_ACCESS" in active
            else "COUNTRY_SQL"
            if "COUNTRY" in active
            else "CAPABILITY_SQL"
            if "CAPABILITY" in active
            else "EVIDENCE_SQL"
            if "CHANNEL_PROJECT" in active
            else "OCCURRENCE_SQL"
        )

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        category = self.category(sql)
        with self.recorder.span(category):
            self.recorder.metrics[category]["execute_calls"] += 1
            self.recorder.work_event("execute_calls")
            disk = self.recorder.disk if self.is_sqlite else None
            token = disk.before_execute(sql, args) if disk is not None else None
            success = False
            try:
                result = self.value.execute(sql, *args, **kwargs)
                success = True
            finally:
                if disk is not None:
                    try:
                        disk.after_execute(token, success)
                    except BaseException:
                        if success:
                            raise
        return Cursor(result, self.recorder, category, sqlite=self.is_sqlite)

    def executescript(self, sql: str) -> Any:
        with self.recorder.span("SQLITE_SETUP"):
            return self.value.executescript(sql)

    def cursor(self) -> Any:
        return Database(self.value.cursor(), self.recorder, sqlite=self.is_sqlite)

    def close(self) -> Any:
        return self.value.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.value, name)


class Cursor(Database):
    def __init__(self, value: Any, recorder: profiling_module.Recorder, category: str, *, sqlite: Any) -> None:
        super().__init__(value, recorder, sqlite=sqlite)
        self.fixed_category = category

    def category(self, sql: str | None=None) -> Any:
        return self.fixed_category

    def __iter__(self) -> Any:
        return self

    def __next__(self) -> Any:
        sentinel = object()
        with self.recorder.span(self.fixed_category):
            self.recorder.metrics[self.fixed_category]["fetch_calls"] += 1
            self.recorder.work_event("fetch_calls")
            value = next(self.value, sentinel)
        if value is sentinel:
            raise StopIteration
        return value

    def fetchone(self) -> Any:
        with self.recorder.span(self.fixed_category):
            self.recorder.metrics[self.fixed_category]["fetch_calls"] += 1
            self.recorder.work_event("fetch_calls")
            return self.value.fetchone()

    def fetchall(self) -> Any:
        with self.recorder.span(self.fixed_category):
            self.recorder.metrics[self.fixed_category]["fetch_calls"] += 1
            self.recorder.work_event("fetch_calls")
            return self.value.fetchall()

    def fetchmany(self, *args: Any, **kwargs: Any) -> Any:
        with self.recorder.span(self.fixed_category):
            self.recorder.metrics[self.fixed_category]["fetch_calls"] += 1
            self.recorder.work_event("fetch_calls")
            return self.value.fetchmany(*args, **kwargs)

    def to_arrow_reader(self, *args: Any, **kwargs: Any) -> Any:
        with self.recorder.span(self.fixed_category):
            reader = self.value.to_arrow_reader(*args, **kwargs)

        def batches() -> Generator[Any, None, None]:
            for batch in self.recorder.wrap_rows(self.fixed_category, lambda: reader)():
                with self.recorder.lock:
                    metric = self.recorder.metrics[self.fixed_category]
                    metric["arrow_batches"] += 1
                    metric["arrow_rows"] += batch.num_rows
                self.recorder.work_event("arrow_batches")
                self.recorder.work_event("arrow_rows", batch.num_rows)
                yield batch

        return batches()


def main(argv: list[str] | None=None) -> None:
    import argparse

    started = time.monotonic()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", type=Path, required=True)
    args = parser.parse_args(argv)
    recorder = None
    primary = None
    try:
        require_goethe_nhr_slurm("scientific Stage12A private build profile")
        path = args.configuration
        b.require(
            path.is_relative_to(local.CONTROLLED_ROOT / "controls")
            and path.resolve(strict=True) == path,
            "S12A_PROFILE_CONFIGURATION",
        )
        raw = io.read(path, limit=b.MAX_METADATA)
        b.require(
            b.sha(raw).hex() == os.environ.get("STAGE12A_CONFIGURATION_SHA")
            and os.environ.get("STAGE12A_PROFILE_POLICY") == VERSION
            and os.environ.get("STAGE12A_SCHEDULER_SECONDS") == "15300",
            "S12A_PROFILE_CONFIGURATION",
        )
        control = validate_profile_config(io.metadata(raw))
        b.require(
            path.parent == Path(control["profile_record_path"]).parent,
            "S12A_PROFILE_CONFIGURATION",
        )
        decision = io.read(Path(control["decision_record_path"]), limit=b.MAX_METADATA)
        b.require(
            b.sha(decision).hex() == control["decision_record_sha256"],
            "S12A_PROFILE_CONFIGURATION",
        )
        recorder = Recorder(
            control["profile_record_path"],
            started=started,
            disk_attribution=control.get("disk_attribution"),
            work_attribution=control.get("work_attribution"),
        )
        recorder.start()
        local.run(
            control["build_configuration"],
            repository=Path(__file__).resolve().parents[4],
            profiling=recorder,
        )
        recorder.request_stop("UNEXPECTED_COMPLETION")
    except ProfileStop:
        pass
    except BaseException as error:
        primary = error
        if recorder is not None:
            recorder.source_failure = local.safe_failure(error, local._STAGE)
            recorder.request_stop("SOURCE_FAILURE")
    finally:
        if recorder is not None:
            try:
                recorder.close()
            except BaseException as error:
                if primary is None:
                    primary = error
    # No arbitrary exception, SQL, path, traceback or operands are disclosed.
    print(
        json.dumps(
            {
                "schema_version": VERSION,
                "status": "PROFILE_INCOMPLETE",
                "scientific_completion": False,
                "stop_reason": recorder.reason
                if recorder is not None
                else "SOURCE_FAILURE",
                "records": recorder.records if recorder is not None else 0,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
    )
    raise SystemExit(1 if primary is not None else 0) from None


if __name__ == "__main__":
    main()
