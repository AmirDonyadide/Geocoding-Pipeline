"""Explicit profile-only scalar attribution of the existing 12A disk guard."""

from copy import deepcopy
import os
from pathlib import Path
import re

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any
    from . import s12a_profiling as profiling_module

from . import s12_b2_contract as b
from . import s12_storage as io

VERSION = "stage12a_disk_attribution_v1"
MAX_BYTES = 32768
BODY_BINS = (512, 768, 960, 992, 1000, 1024, 1536, 2048, 4096, 8192)
ROLES = (
    "OUTPUT_CATALOG_MAIN",
    "OUTPUT_CATALOG_JOURNAL",
    "OUTPUT_CATALOG_WAL",
    "OUTPUT_CATALOG_SHM",
    "OUTPUT_OTHER",
    "LINEAGE_DB_MAIN",
    "LINEAGE_DB_WAL",
    "LINEAGE_SPILL",
    "STAGE10_DB_MAIN",
    "STAGE10_DB_WAL",
    "STAGE10_SPILL",
    "SQLITE_SPILL",
    "SCRATCH_OTHER",
)
TABLES = (
    "source_lineage",
    "semantic",
    "context",
    "channel",
    "hypothesis",
    "mapping",
    "family",
    "membership",
    "stratum",
    "occurrence_tuple",
)
INSERT = re.compile(
    r"^\s*insert(?:\s+or\s+ignore)?\s+into\s+(" + "|".join(TABLES) + r")\b", re.I
)


def validate(value: 'Any', parent: 'Path') -> 'Any':
    b.require(
        type(value) is dict
        and set(value) == {"schema_version", "summary_path"}
        and value["schema_version"] == VERSION
        and type(value["summary_path"]) is str,
        "S12A_PROFILE_DISK_CONFIGURATION",
    )
    path = Path(value["summary_path"])
    b.require(
        str(path) == value["summary_path"]
        and path.parent == parent
        and path.name == "disk-attribution.json"
        and ".." not in path.parts,
        "S12A_PROFILE_DISK_CONFIGURATION",
    )
    return value


class Attribution:
    active: 'Scan | None'
    latest: 'dict[str, Any] | None'
    peak: 'dict[str, Any] | None'
    failed: 'dict[str, Any] | None'
    first_limit: 'dict[str, Any] | None'
    pending: 'dict[str, Any] | None'
    body: 'dict[str, Any]'
    def __init__(self, config: 'dict[str, Any]', recorder: 'profiling_module.Recorder') -> None:
        self.path, self.owner = Path(config["summary_path"]), recorder
        self.lock = recorder.lock
        self.active = self.latest = self.peak = self.failed = self.first_limit = None
        self.sequence = 0
        self.publication_attempted = False
        self.sqlite_settings: dict[str, Any] | None = None
        self.inserts = {
            name: dict(attempted=0, completed=0, failed=0) for name in TABLES
        }
        self.inserts["OTHER_INSERT"] = dict(attempted=0, completed=0, failed=0)
        self.pending = None
        self.body = dict(
            rows=0,
            bytes=0,
            minimum=None,
            maximum=None,
            unknown=0,
            bins=[0] * (len(BODY_BINS) + 1),
        )

    def bind_sqlite(self, db: 'Any') -> None:
        self.sqlite_settings = {
            name: db.execute("pragma " + name).fetchone()[0]
            for name in ("page_size", "cache_size", "temp_store", "max_page_count")
        }

    def before_execute(self, sql: 'str', args: 'Any') -> 'Any':
        match = INSERT.match(sql)
        if match is None:
            first = sql.lstrip().split(None, 1)
            if not first or first[0].lower() != "insert":
                return None
            table = "OTHER_INSERT"
        else:
            table = match[1].lower()
        size = None
        if table == "channel" and args and isinstance(args[0], (tuple, list)):
            params = args[0]
            if len(params) == 3 and type(params[2]) is bytes:
                size = len(params[2])
        with self.lock:
            self.inserts[table]["attempted"] += 1
            self.pending = dict(table=table, channel_body_bytes=size)
        return table, size

    def after_execute(self, token: 'tuple[str, int | None] | None', success: 'bool') -> None:
        if token is None:
            return
        table, size = token
        with self.lock:
            self.inserts[table]["completed" if success else "failed"] += 1
            self.pending = None
            if table == "channel" and success:
                if size is None:
                    self.body["unknown"] += 1
                else:
                    self.body["rows"] += 1
                    self.body["bytes"] += size
                    self.body["minimum"] = (
                        size
                        if self.body["minimum"] is None
                        else min(self.body["minimum"], size)
                    )
                    self.body["maximum"] = (
                        size
                        if self.body["maximum"] is None
                        else max(self.body["maximum"], size)
                    )
                    ordinal = next(
                        (i for i, bound in enumerate(BODY_BINS) if size <= bound),
                        len(BODY_BINS),
                    )
                    assert self.body is not None
                    self.body["bins"][ordinal] += 1

    def counters(self) -> 'Any':
        return deepcopy(
            dict(
                contexts_drained=self.owner.contexts_drained,
                inserts=self.inserts,
                pending_statement=self.pending,
                completed_channel_bodies=self.body,
            )
        )

    def begin(self, output: 'Path', scratch: 'Path', stage: 'str', limit: 'int') -> 'Scan':
        with self.lock:
            b.require(self.active is None, "S12A_PROFILE_DISK_SCAN")
            self.sequence += 1
            self.active = Scan(
                self, Path(output), Path(scratch), stage, limit, self.sequence
            )
            return self.active

    def complete(self, scan: 'Scan', generated: 'int') -> None:
        with self.lock:
            assert self.active is not None
            b.require(
                self.active is scan
                and sum(v["logical_bytes"] for v in scan.roles.values()) == generated,
                "S12A_PROFILE_DISK_SCAN",
            )
            value = scan.snapshot(complete=True)
            value["guard_generated_logical_bytes"] = generated
            value["exceeds_limit"] = generated > scan.limit
            if value["exceeds_limit"] and self.first_limit is None:
                self.first_limit = value
            self.latest = value
            if (
                self.peak is None
                or generated > self.peak["guard_generated_logical_bytes"]
            ):
                self.peak = value
            self.active = None
        if value["exceeds_limit"]:
            self.publish("DISK_LIMIT_BEFORE_UNWIND")

    def abort(self, scan: 'Any', error: 'BaseException') -> None:
        with self.lock:
            self.failed = scan.snapshot(complete=False)
            assert self.failed is not None
            self.failed["failure_class"] = (
                type(error).__name__
                if type(error).__name__
                in {
                    "Stage12Error",
                    "OSError",
                    "FileNotFoundError",
                    "PermissionError",
                    "ProfileStop",
                }
                else "UNCLASSIFIED_ERROR"
            )
            self.active = None
        self.publish("SCAN_FAILED_BEFORE_UNWIND")

    def publish(self, reason: 'str') -> None:
        b.require(
            reason
            in {
                "DISK_LIMIT_BEFORE_UNWIND",
                "SCAN_FAILED_BEFORE_UNWIND",
                "PROFILE_STOP_OR_CLOSE",
                "DEADLINE",
            },
            "S12A_PROFILE_DISK_PUBLICATION",
        )
        with self.lock:
            if self.publication_attempted:
                return
            self.publication_attempted = True
            value = dict(
                schema_version=VERSION,
                publication_reason=reason,
                scientific_completion=False,
                max_bytes=MAX_BYTES,
                complete_scan_operand="SUM_OF_SAME_STAT_SIZES_USED_BY_EXISTING_GUARD",
                scan_atomicity="SEQUENTIAL_OBSERVATIONS_NOT_ATOMIC_FILESYSTEM_SNAPSHOT",
                allocated_bytes_scope="st_blocks_times512_NOT_PHYSICAL_CAPACITY",
                counter_scope="COMPLETED_STATEMENTS_NOT_DURABLE_COMMITS",
                body_scope="CANONICAL_BODY_BYTES_EXCLUDING_SQLITE_RECORD_AND_KEY_OVERHEAD",
                body_bin_upper_bounds=list(BODY_BINS),
                sqlite_settings=self.sqlite_settings,
                peak_complete_scan=self.peak,
                latest_complete_scan=self.latest,
                last_failed_scan=self.failed,
                first_limit_scan=self.first_limit,
                active_scan_at_publication=self.active.snapshot(complete=False)
                if self.active
                else None,
                observations_at_publication=self.counters(),
                no_rescan_after_cleanup=True,
                exclusive_publications=1,
                profile_stop_reason=self.owner.reason,
            )
            if self.owner.work is not None:
                from .s12a_work_attribution import SUMMARY_VERSION

                value["schema_version"] = SUMMARY_VERSION
                value["work_attribution"] = self.owner.work.snapshot()
            raw = b.canonical(value)
            b.require(len(raw) <= MAX_BYTES, "S12A_PROFILE_DISK_SIZE")
        io.private_directory(self.path.parent)
        fd = os.open(
            self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
        )
        primary = None
        try:
            offset = 0
            while offset < len(raw):
                written = os.write(fd, raw[offset:])
                b.require(written > 0, "S12A_PROFILE_DISK_WRITE")
                offset += written
            os.fsync(fd)
        except BaseException as error:
            primary = error
            raise
        finally:
            try:
                os.close(fd)
            except BaseException:
                if primary is None:
                    raise
        io.fsync_directory(self.path.parent)


class Scan:
    def __init__(self, owner: 'Attribution', output: 'Path', scratch: 'Path', stage: 'str', limit: 'int', sequence: 'int') -> None:
        self.owner, self.output, self.scratch = owner, output, scratch
        self.stage, self.limit, self.sequence = stage, limit, sequence
        if self.stage not in {
            "SITE_SOURCE_VALIDATE",
            "AUTHORITY_LOCATION_VALIDATE",
            "LINEAGE_INPUT_VALIDATE",
            "CATALOG_BUILD",
            "CATALOG_VALIDATE",
            "LINEAGE_REVALIDATE",
            "ARTIFACT_SEAL",
            "ARTIFACT_REOPEN",
            "RESULT_PUBLISH",
            "CLEANUP",
        }:
            self.stage = "UNCLASSIFIED_STAGE"
        self.roles = {
            name: dict(
                files=0, logical_bytes=0, allocated_bytes=0, allocated_unknown_files=0
            )
            for name in ROLES
        }

    def role(self, path: 'Path') -> 'Any':
        if path.is_relative_to(self.output):
            parts = path.relative_to(self.output).parts
            if len(parts) == 2 and parts[0] in {"building", "artifact"}:
                return {
                    "catalog.sqlite": "OUTPUT_CATALOG_MAIN",
                    "catalog.sqlite-journal": "OUTPUT_CATALOG_JOURNAL",
                    "catalog.sqlite-wal": "OUTPUT_CATALOG_WAL",
                    "catalog.sqlite-shm": "OUTPUT_CATALOG_SHM",
                }.get(parts[1], "OUTPUT_OTHER")
            return "OUTPUT_OTHER"
        b.require(path.is_relative_to(self.scratch), "S12A_PROFILE_DISK_SCAN")
        parts = path.relative_to(self.scratch).parts
        for folder, prefix in (("lineage", "LINEAGE"), ("stage10", "STAGE10")):
            if len(parts) == 2 and parts[0] == folder:
                if parts[1] == "working.duckdb":
                    return prefix + "_DB_MAIN"
                if parts[1] == "working.duckdb.wal":
                    return prefix + "_DB_WAL"
            if len(parts) > 2 and parts[:2] == (folder, "spill"):
                return prefix + "_SPILL"
        return "SQLITE_SPILL" if parts[0] == "sqlite_spill" else "SCRATCH_OTHER"

    def file(self, path: 'Path', info: 'os.stat_result') -> None:
        role = self.role(path)
        with self.owner.lock:
            values = self.roles[role]
            values["files"] += 1
            values["logical_bytes"] += info.st_size
            blocks = getattr(info, "st_blocks", None)
            if type(blocks) is int and blocks >= 0:
                values["allocated_bytes"] += blocks * 512
            else:
                values["allocated_unknown_files"] += 1

    def walk_error(self, error: 'BaseException') -> None:
        # An opted-in diagnostic must not call a silently skipped directory a
        # complete scan. The default traversal's policy is not changed.
        raise error

    def snapshot(self, *, complete: 'bool') -> 'Any':
        return deepcopy(
            dict(
                sequence=self.sequence,
                complete=complete,
                stage=self.stage,
                elapsed_ns=self.owner.owner.elapsed_ns(),
                limit_bytes=self.limit,
                roles=self.roles,
                counters=self.owner.counters(),
            )
        )
