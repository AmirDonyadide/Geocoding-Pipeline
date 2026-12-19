"""12A-only within-run reuse of one deterministic public logical fingerprint.

Every consumer retains its original inventory, byte, schema and cross-binding
checks. This owner additionally rehashes all original object files through
fresh no-follow descriptors; no prior filesystem observation authorizes reuse.
"""

from typing import Any, Callable, Iterable, TYPE_CHECKING
from safe_geocoding_pipeline.preprocessing.stages import s09_reference_publication
import hashlib
import os
from pathlib import Path
import stat
import sys
import unicodedata

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from typing import Any, Callable, Iterable
    from pathlib import Path
    import os

from ...execution_policy import require_goethe_nhr_slurm
from . import s09_reference_contract as s9
from . import s09_reference_io as rio
from . import s10_query_input as inputs
from . import s12_b2_contract as b
from . import s12_storage as io

VERSION = "stage12a_public_object_logical_reuse_v1"
_SCOPE = "PINNED_PUBLIC_REFERENCE_OBJECT_ONLY"


def _stamp(function: 'Callable[..., Any]') -> 'tuple[Any, ...]':
    return (
        function,
        getattr(function, "__code__", None),
        getattr(function, "__wrapped__", None),
    )


def _runtime() -> 'tuple[Any, ...]':
    return (
        tuple(sys.version_info[:3]),
        unicodedata.unidata_version,
        pa.__version__,
        duckdb.__version__,
        *(
            _stamp(f)
            for f in (
                s9.relation_fingerprint,
                s9.ordered_values,
                s9.typed_chunks,
                s9.schema_fingerprint,
                s9.relation_schema,
                rio.parquet_rows,
                pq.ParquetFile,
                inputs.consume_inputs,
            )
        ),
    )


def _identity(info: 'os.stat_result', directory: bool=False) -> 'tuple[Any, ...]':
    b.require(
        (stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode))
        and info.st_uid == os.geteuid()
        and stat.S_IMODE(info.st_mode) == (0o700 if directory else 0o600)
        and (directory or info.st_nlink == 1),
        "S12A_PUBLIC_OBJECT_IDENTITY",
    )
    return (
        info.st_dev,
        info.st_ino,
        info.st_uid,
        info.st_gid,
        info.st_mode,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


class PublicObjectValidation:
    """One invocation owner; only a successful whole consumer may commit a value."""

    def __init__(self, source_git_sha: 'str') -> None:
        b.require(
            type(source_git_sha) is str
            and len(source_git_sha) == 40
            and all(c in "0123456789abcdef" for c in source_git_sha),
            "S12A_PUBLIC_OBJECT_BINDING",
        )
        self.source_git_sha = source_git_sha
        self.public_manifest: str | dict[str, Any] = inputs.PUBLIC_MANIFEST
        self._reader = inputs.consume_inputs
        self._synthetic = False
        self._ready: Any = None
        self._pending: Any = None
        self._active = self._poisoned = self._closed = False
        self._failed = False
        self._held, self._observed = [], []  # type: tuple[list[Any], list[Any]]
        self._pass_files = self._pass_bytes = 0
        self.stats = dict(
            successful_consumer_passes=0,
            original_logical_fingerprints=0,
            reused_logical_fingerprints=0,
            fresh_original_files_hashed=0,
            fresh_original_bytes_hashed=0,
        )

    @classmethod
    def synthetic(cls, public_manifest: 'dict[str, Any]', reader: 'Any') -> 'Any':
        """Fixed invented-fixture factory; never selected by native configuration."""
        value = cls("0" * 40)
        value._synthetic = True
        value.public_manifest, value._reader = public_manifest, reader
        return value

    def _teardown(self) -> None:
        failure = None
        while self._held:
            fd = self._held.pop()
            try:
                os.close(fd)
            except BaseException as error:
                if failure is None:
                    failure = error
        self._observed.clear()
        if failure is not None:
            raise failure

    def invalidate(self, *, failed: bool=True) -> None:
        self._failed = self._failed or failed
        self._poisoned = True
        self._ready = None
        self._pending = None
        self._active = False
        try:
            self._teardown()
        except BaseException:
            self._failed = True
            raise

    def close(self) -> None:
        self._closed = True
        self.invalidate(failed=False)

    def _finish(self) -> None:
        for path, fd, expected, directory in self._observed:
            b.require(
                path.resolve(strict=True) == path
                and _identity(os.fstat(fd), directory) == expected
                and _identity(path.lstat(), directory) == expected,
                "S12A_PUBLIC_OBJECT_IDENTITY",
            )

    def consume(self, stage08_root: 'Path', stage09_root: 'Path', stage06_root: 'Path') -> 'Any':
        b.require(
            not self._active and not self._poisoned and not self._closed,
            "S12A_PUBLIC_OBJECT_STATE",
        )
        self._pending = None
        self._pass_files = self._pass_bytes = 0
        primary = None
        try:
            if not self._synthetic:
                require_goethe_nhr_slurm(
                    "scientific12A public object fingerprint reuse"
                )
            self._active = True
            result = self._reader(
                stage08_root, stage09_root, stage06_root, _public_object_validation=self
            )
            b.require(
                (
                    type(result) is inputs.AcceptedInputs
                    if not self._synthetic
                    else getattr(result, "binding", None) == {"SYNTHETIC_ONLY": True}
                )
                and type(result.identifier) is bytes
                and len(result.identifier) == 32
                and self._pending is not None,
                "S12A_PUBLIC_OBJECT_BINDING",
            )
            assert self._pending is not None
            self._finish()
            key, digest, identities, reused = self._pending
            if self._ready is not None:
                b.require(
                    result.identifier == self._ready[3], "S12A_PUBLIC_OBJECT_BINDING"
                )
            # Closing is part of successful acceptance, not post-commit cleanup.
            self._teardown()
            self._ready = key, digest, identities, result.identifier
            self.stats["successful_consumer_passes"] += 1
            self.stats[
                "reused_logical_fingerprints"
                if reused
                else "original_logical_fingerprints"
            ] += 1
            self.stats["fresh_original_files_hashed"] += self._pass_files
            self.stats["fresh_original_bytes_hashed"] += self._pass_bytes
            self._pending = None
            return result
        except BaseException as error:
            primary = error
            try:
                self.invalidate()
            except BaseException:
                pass
            raise
        finally:
            self._active = False
            try:
                self._teardown()
            except BaseException:
                if primary is None:
                    self._failed = True
                    self._poisoned = True
                    self._ready = self._pending = None
                    raise

    def fingerprint(self, root: 'Path', expected: 'Any', manifest: 'dict[str, Any]', record: 'dict[str, Any]', group: 'Iterable[Path]', compute: 'Callable[..., Any]') -> 'Any':
        if not self._synthetic:
            require_goethe_nhr_slurm("scientific12A public object fingerprint reuse")
        b.require(
            self._active
            and not self._poisoned
            and self._pending is None
            and expected == self.public_manifest == inputs.PUBLIC_MANIFEST
            and manifest["kind"] == s09_reference_publication.PUBLIC
            and record["name"] == "reference_object"
            and (
                manifest.get("synthetic_only") is True
                if self._synthetic
                else manifest.get("synthetic_only") is not True
            ),
            "S12A_PUBLIC_OBJECT_BINDING",
        )
        root = Path(root)
        b.require(root.resolve(strict=True) == root, "S12A_PUBLIC_OBJECT_IDENTITY")
        members = record["files"]
        b.require(
            tuple(group) == tuple(root / member["relative_path"] for member in members),
            "S12A_PUBLIC_OBJECT_BINDING",
        )
        key = (
            str(root),
            expected,
            self.source_git_sha,
            _runtime(),
            b.canonical(manifest),
            b.canonical(record),
            s9.schema_fingerprint("reference_object"),
            s9.relation_schema("reference_object").serialize().to_pybytes(),
        )
        directories: 'dict[Path, Any]' = {}

        def directory(path: 'Path', parent: 'int | None'=None, name: 'str | None'=None) -> 'Any':
            if path in directories:
                return directories[path]
            if parent is not None:
                assert name is not None
            options: dict[str, Any] = {"dir_fd": parent} if parent is not None else {}
            fd = os.open(
                path if parent is None else str(name),
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                **options,
            )
            self._held.append(fd)
            identity = _identity(os.fstat(fd), True)
            b.require(
                _identity(path.lstat(), True) == identity, "S12A_PUBLIC_OBJECT_IDENTITY"
            )
            self._observed.append((path, fd, identity, True))
            directories[path] = fd
            return fd

        root_fd = directory(root)
        identities = []
        for path, member in zip(group, members, strict=True):
            relative = path.relative_to(root)
            parent_fd, parent = root_fd, root
            for part in relative.parts[:-1]:
                parent = parent / part
                parent_fd = directory(parent, parent_fd, part)
            fd = os.open(
                relative.name,
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=parent_fd,
            )
            self._held.append(fd)
            before = _identity(os.fstat(fd))
            b.require(
                _identity(path.lstat()) == before and before[6] == member["bytes"],
                "S12A_PUBLIC_OBJECT_IDENTITY",
            )
            self._observed.append((path, fd, before, False))
            digest = hashlib.sha256()
            seen = 0
            while seen < member["bytes"]:
                raw = os.read(fd, min(8 * 2**20, member["bytes"] - seen))
                b.require(bool(raw), "S12A_PUBLIC_OBJECT_BINDING")
                digest.update(raw)
                seen += len(raw)
                io._checkpoint()
            b.require(os.read(fd, 1) == b"", "S12A_PUBLIC_OBJECT_BINDING")
            b.require(
                seen == member["bytes"] and digest.hexdigest() == member["sha256"],
                "S12A_PUBLIC_OBJECT_BINDING",
            )
            self._pass_files += 1
            self._pass_bytes += seen
            identities.append(before)
        self._finish()
        if self._ready is None:
            digest, reused = compute(), False
        else:
            b.require(
                key == self._ready[0] and tuple(identities) == self._ready[2],
                "S12A_PUBLIC_OBJECT_BINDING",
            )
            digest, reused = self._ready[1], True
        self._finish()
        self._pending = key, digest, tuple(identities), reused
        return digest

    def report(self, provenance: 'dict[str, Any]') -> 'dict[str, Any]':
        b.require(not self._active and not self._failed, "S12A_PUBLIC_OBJECT_STATE")
        value = dict(
            schema_version=VERSION, scope=_SCOPE, no_persistent_cache=True, **self.stats
        )
        validated_result: 'dict[str, Any]' = (validate_report(value, provenance))
        return validated_result


def validate_report(value: 'Any', provenance: 'dict[str, Any]') -> 'Any':
    """Pure successful12A report check, derived from accepted original provenance."""
    record = next(
        row
        for row in provenance["lineage_binding"]["stage09"]["reference_pack"][
            "relations"
        ]
        if row["name"] == "reference_object"
    )
    fields = {
        "successful_consumer_passes",
        "original_logical_fingerprints",
        "reused_logical_fingerprints",
        "fresh_original_files_hashed",
        "fresh_original_bytes_hashed",
    }
    b.require(
        type(value) is dict
        and set(value) == fields | {"schema_version", "scope", "no_persistent_cache"}
        and value["schema_version"] == VERSION
        and value["scope"] == _SCOPE
        and value["no_persistent_cache"] is True
        and all(
            type(value[name]) is int and 0 <= value[name] < 2**64 for name in fields
        )
        and value["successful_consumer_passes"] == 5
        and value["original_logical_fingerprints"] == 1
        and value["reused_logical_fingerprints"] == 4
        and value["fresh_original_files_hashed"] == 5 * len(record["files"])
        and value["fresh_original_bytes_hashed"]
        == 5 * sum(member["bytes"] for member in record["files"]),
        "S12A_PUBLIC_OBJECT_BINDING",
    )
    return value
