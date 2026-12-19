"""Unissued registered-original role for the offline 12A candidate."""

from pathlib import Path
import os
import stat
import sys

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable, Iterable
    from . import s12_public_operations as public

from . import s11_semantic_contract as s11
from . import s12_b2_allocation_limits as limits
from . import s12_b2_contract as b
from . import s12_retrieval_contract as contract

RA_HASH_BLOCK = 4096
RESOURCE_SCHEMA = {
    "schema_version": "=stage12a_registered_immutable_sqlite_input_v1",
    "generated_roots": "T[]",
    "occupied_bytes_limit": "P",
    "maximum_hash_passes": "P",
    "maximum_metadata_calls": "P",
    "maximum_metadata_bytes": "P",
    "maximum_native_opens": "P",
}


def kernel_immutable(path: Path, identity: list[int]) -> bool:
    """Inspect enforcement on the exact file; ordinary read-only mode is insufficient.

    Linux fs-verity forbids content writes even by the file owner. BSD's
    system immutable flag requires privilege to clear. Neither is enabled here.
    Unsupported filesystems retain ordinary full-content verification.
    """
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        b.require(file_identity(info) == identity, "S12A_ORIGINAL_IDENTITY")
        if sys.platform == "linux":
            from array import array
            import fcntl

            flags = array("l", [0])
            # Linux _IOR('f', 1, long), FS_IOC_GETFLAGS; see fs-verity UAPI.
            request = (2 << 30) | (flags.itemsize << 16) | (ord("f") << 8) | 1
            try:
                fcntl.ioctl(fd, request, flags, True)
            except OSError:
                return False
            return bool(flags[0] & 0x00100000)  # FS_VERITY_FL
        return os.geteuid() != 0 and bool(
            getattr(info, "st_flags", 0) & getattr(stat, "SF_IMMUTABLE", 0)
        )
    finally:
        os.close(fd)


def file_identity(info: os.stat_result) -> list[int]:
    return [info.st_dev, info.st_ino, info.st_size, info.st_mode, info.st_uid,
            info.st_nlink, info.st_mtime_ns, info.st_ctime_ns, info.st_blocks]


class Budget:
    def __init__(self) -> None:
        self.hashes = self.metadata_calls = self.metadata_bytes = self.opens = 0


class RegisteredOriginal:
    """One exact original. The generated namespace and counters stay in force."""

    def __init__(self, path: 'Path', registration_id: 'str', registration: 'dict[str, Any]', authority: 'public.Authority', *, fixture: 'bool', invocation: 'Any'=None,
                 reuse_hashes: bool=False) -> None:
        self.path = path
        self.identity = registration["identity"]
        self.size = self.identity[2]
        self.controls = limits.active()
        self.resource = registration["resources"]
        self.port = getattr(authority, "port", None)
        self.original_read = getattr(self.port, "charge_ra_original_read", None)
        self.invocation = invocation
        self.byte_verified = False
        self.envelope_check: 'Callable[[], None] | None' = None
        self.reuse_hashes = reuse_hashes
        if self.resource is None:
            b.require(invocation is None, "S12A_ORIGINAL_REGISTRATION")
            b.require(
                self.controls is None or self.size <= self.controls.value["sqlite_main_bytes"],
                "S12A_CATALOG_RESOURCE_POLICY_REQUIRED",
            )
            return
        b.require(invocation is not None or fixture, "S12A_RESOURCE_MONITOR_ROLE_UNISSUED")
        b.require(self.controls is not None, "S12A_ORIGINAL_CONTROLS_REQUIRED")
        assert self.controls is not None
        b.validate_type(self.resource, RESOURCE_SCHEMA)
        roots = [Path(value) for value in self.resource["generated_roots"]]
        b.require(
            0 < len(roots) <= 16
            and all(root.is_absolute() and ".." not in root.parts
                    and not path.is_relative_to(root) for root in roots),
            "S12A_ORIGINAL_NAMESPACE",
        )
        b.require(self.identity[8] * 512 <= self.resource["occupied_bytes_limit"],
                  "S12A_ORIGINAL_OCCUPANCY")
        if invocation is not None:
            role = invocation.role
            b.require(
                role.record["registration_sha256"] == registration_id
                and role.path == path and role.identity == self.identity
                and tuple(roots) == role.roots
                and all(invocation.limits[key] <= self.resource[field] for key, field in (
                    ("hashes", "maximum_hash_passes"), ("metadata_calls", "maximum_metadata_calls"),
                    ("metadata_bytes", "maximum_metadata_bytes"), ("opens", "maximum_native_opens"),
                )),
                "S12A_ORIGINAL_REGISTRATION",
            )
            b.require(invocation.reserved["opens"] <= self.controls.value["invocations"]["SQLITE"],
                      "S12A_ORIGINAL_BUDGET_SCOPE")
            self.check_monitor()
            return
        # No reset on another open of this registration within the same
        # allocation-control scope. Existing RA-G1 live totals are separate.
        with self.controls.lock:
            ledger = getattr(self.controls, "_stage12a_originals", None)
            if ledger is None:
                ledger = self.controls._stage12a_originals = {}
            b.require(not ledger or registration_id in ledger, "S12A_ORIGINAL_REGISTRATION")
            self.budget = ledger.setdefault(registration_id, Budget())

    @property
    def separate_main(self) -> bool:
        return self.resource is not None

    def check_monitor(self) -> None:
        if self.invocation is not None:
            session = getattr(self.port, "ra_resource_session", None)
            monitor = getattr(self.port, "ra_monitor", None)
            b.require(session is not None and monitor is not None
                      and session.monitor is monitor and session.original_role is self.invocation.role
                      and self.invocation.claimed, "S12A_ORIGINAL_MONITOR_REQUIRED")
            assert session is not None
            assert monitor is not None
            monitor.barrier()

    def check_identity(self) -> None:
        self.check_monitor()
        try:
            info = self.path.lstat()
            parent = self.path.parent.stat(follow_symlinks=False)
        except OSError as error:
            raise contract.Stage12Error("S12A_ORIGINAL_IDENTITY") from error
        b.require(info.st_size == self.size, "S12A_CATALOG_SIZE")
        if self.separate_main:
            b.require(limits.active() is self.controls, "S12A_ORIGINAL_CONTROLS_REQUIRED")
        b.require(
            file_identity(info) == self.identity
            and parent.st_dev == info.st_dev,
            "S12A_ORIGINAL_IDENTITY",
        )

    def charge_metadata(self, size: int) -> None:
        if self.invocation is not None:
            self.invocation.debit(metadata_calls=1, metadata_bytes=size)
        elif self.separate_main:
            with self.controls.lock:
                self.budget.metadata_calls += 1
                self.budget.metadata_bytes += size
                b.require(
                    self.budget.metadata_calls <= self.resource["maximum_metadata_calls"]
                    and self.budget.metadata_bytes <= self.resource["maximum_metadata_bytes"],
                    "S12A_ORIGINAL_METADATA_BUDGET",
                )
        if self.original_read is not None:
            self.original_read(1, size)

    def charge_hash(self) -> None:
        if self.invocation is not None:
            self.invocation.debit(hashes=1)
        elif self.separate_main:
            with self.controls.lock:
                self.budget.hashes += 1
                b.require(self.budget.hashes <= self.resource["maximum_hash_passes"],
                          "S12A_ORIGINAL_HASH_BUDGET")
        if self.original_read is not None:
            block = RA_HASH_BLOCK if self.invocation is not None else s11.SHA256_READ_BLOCK
            self.original_read((self.size + block - 1) // block + 1, self.size + 1)

    def immutable_hash_scope(self) -> bool:
        if not self.reuse_hashes:
            return False
        self.check_identity()
        self.charge_metadata(8)
        return kernel_immutable(self.path, self.identity)

    def hash_file(self) -> 'str':
        if self.invocation is None:
            return s11.sha256_file(self.path, expected_bytes=self.size)

        from .s12_wf_ap2_scratch import ra_g1_lease

        def verify_fd(info: 'os.stat_result') -> None:
            b.require(file_identity(info) == self.identity, "S12A_ORIGINAL_IDENTITY")

        assert self.port is not None
        with ra_g1_lease("HASH"):
            return s11.sha256_file(
                self.path, expected_bytes=self.size, check=self.port.check_resource_deadline,
                buffer=bytearray(RA_HASH_BLOCK), verify_fd=verify_fd,
            )

    def before_open(self, path: 'Path', read_only: 'bool') -> None:
        b.require(path == self.path and read_only is True and self.byte_verified
                  and self.envelope_check is not None, "S12A_ORIGINAL_READ_ONLY")
        assert self.envelope_check is not None
        self.envelope_check()
        self.check_identity()
        if self.separate_main:
            b.require(limits.active() is self.controls, "S12A_ORIGINAL_CONTROLS_REQUIRED")
            if self.invocation is not None:
                self.invocation.debit(opens=1)
            else:
                self._fixture_open()
            self.controls.claim("SQLITE")

    def _fixture_open(self) -> None:
        with self.controls.lock:
            self.budget.opens += 1
            b.require(self.budget.opens <= self.resource["maximum_native_opens"],
                      "S12A_ORIGINAL_OPEN_BUDGET")

    def verify_pages(self, db: 'Any', schema: 'Any') -> None:
        assert self.envelope_check is not None
        self.envelope_check()
        self.check_identity()
        if self.separate_main:
            # SQLite read activity is native. These checks cover geometry and
            # identity, and make no claim about native read volume.
            page_count = db.execute(f"pragma {schema}.page_count").fetchone()[0]
            page_size = db.execute(f"pragma {schema}.page_size").fetchone()[0]
            b.require(page_count * page_size == self.size, "S12A_ORIGINAL_GEOMETRY")


def visible_accounting(original: 'tuple[int, int, int]', generated: 'Iterable[tuple[int, int, int]]', *, generated_stop_bytes: 'int') -> 'dict[str, Any]':
    """Prospective accounting for two disjoint roles, from visible originals.

    Entries are (device, inode, allocated bytes). This pure check never
    subtracts the old stop's input or changes the live monitor.
    """
    identities = {original[:2]}
    generated_bytes = 0
    for entry in generated:
        b.require(entry[:2] not in identities, "S12A_ORIGINAL_DUPLICATE_NATIVE_ROLE")
        identities.add(entry[:2])
        generated_bytes += b.uint(entry[2])
    b.require(generated_bytes <= generated_stop_bytes, "RA_G1_MONITOR_THRESHOLD")
    occupied = b.uint(original[2])
    return {"immutable_original_bytes": occupied, "generated_visible_bytes": generated_bytes,
            "total_visible_bytes": occupied + generated_bytes}
