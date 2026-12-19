"""Fresh 12A-only exact object material from one frozen private generation.

This reuses Stage10's typed disk reader, not its source-only closure or revision
owner. Keys outside the bounded material retain the original exact SQL path.
"""

from typing import Any, Mapping, TYPE_CHECKING
from safe_geocoding_pipeline.preprocessing.stages import s10_query_contract
import hashlib
import os
from pathlib import Path
import stat
import struct

if TYPE_CHECKING:
    from typing import Any, Mapping
    from pathlib import Path
    import os

from . import s10_query_contexts as contexts
from . import s10_reference_store as store
from . import s12_b2_contract as b
from . import s12_storage as io

MAX_PAYLOAD_BYTES = 4 * 2**30
MAX_RECORD_BYTES = 2**20
MAX_RECORD_WEIGHT = 8 * 2**20

# B2 includes accepted parser evidence as well as source-row evidence. No
# eligibility/result-state filter or transitive Stage10 source-only closure.
QUERY = """with members as (
    select * from stage10_members where match_set_id in
    (select match_set_id from b2_evidence where match_set_id is not null)
), seeds(id) as (
    select single_witness.reference_object_id from b2_evidence where single_witness is not null
    union select p.reference_object_id from b2_evidence, unnest(single_witness.fields) f(p)
    union select witness.reference_object_id from members
    union select p.reference_object_id from members, unnest(witness.fields) f(p)
) select * from stage10_objects where reference_object_id in (select id from seeds)
    order by reference_object_id"""


def identity(info: 'os.stat_result') -> 'tuple[Any, ...]':
    b.require(
        stat.S_ISREG(info.st_mode)
        and info.st_uid == os.geteuid()
        and stat.S_IMODE(info.st_mode) == 0o600
        and info.st_nlink == 1,
        "B2_REFERENCE_GENERATION",
    )
    return (
        info.st_dev,
        info.st_ino,
        info.st_uid,
        info.st_mode,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def bounded_material(row: 'Any') -> 'None | bytes':
    # Conservative operational accounting before constructing typed tuples or
    # encoded chunks; a non-fitting record uses the original point path.
    remaining = MAX_RECORD_WEIGHT

    def visit(value: 'Any') -> bool:
        nonlocal remaining
        remaining -= 1024
        if isinstance(value, str):
            remaining -= 4 * len(value)
        elif isinstance(value, bytes):
            remaining -= len(value)
        if remaining < 0:
            return False
        if isinstance(value, dict):
            for key, item in value.items():
                if not visit(key) or not visit(item):
                    return False
        elif isinstance(value, (list, tuple)):
            for item in value:
                if not visit(item):
                    return False
        return True

    if not visit(row):
        return None
    raw = bytearray()
    values = s10_query_contract.ordered_values(
        row, contexts.reference_schema("reference_object")
    )
    for chunk in s10_query_contract.framed(values):
        if len(chunk) > MAX_RECORD_BYTES - len(raw):
            return None
        raw.extend(chunk)
    return bytes(raw)


class ObjectLookup(store.Lookup):
    inventory: dict[str, Any]
    def __init__(self, root: 'Path', expected: 'Any', hashes: 'dict[str, str]', *, hot_path: bool=False) -> None:
        self.root, self.expected, self.hashes = root, expected, hashes
        self.closed = False
        try:
            super().__init__(root, 32, contexts.reference_schema("reference_object"))
            self.decoder = None
            if hot_path:
                from .s12a_hot_path import decoder

                self.decoder = decoder(self.schema)
            self.check()
        except BaseException:
            try:
                self.close(validate=False)
            except BaseException:
                pass
            raise

    def material(self, ordinal: 'int') -> 'tuple[Any, bytes] | tuple[Mapping[str, Any], bytes]':
        if self.decoder is None:
            return super().material(ordinal)
        self.key(ordinal)
        start = ordinal * self.width + self.key_bytes
        assert self.index is not None
        offset, size = struct.unpack(">QQ", self.index[start : start + 16])
        s10_query_contract.require(
            offset + size <= self.data_size, "STAGE10_REFERENCE_CACHE_INDEX"
        )
        payload = os.pread(self.data.fileno(), size, offset)
        s10_query_contract.require(len(payload) == size, "STAGE10_REFERENCE_CACHE_TRUNCATED")
        return self.decoder(payload), payload

    def check(self) -> None:
        b.require(not self.closed, "B2_REFERENCE_GENERATION")
        for name, stream in (("index", self.index_file), ("payload", self.data)):
            b.require(
                identity(os.fstat(stream.fileno())) == self.expected[name]
                and identity((self.root / name).lstat()) == self.expected[name],
                "B2_REFERENCE_GENERATION",
            )

    def get_or_none(self, key: 'Any') -> 'Any':
        self.check()
        ordinal = self.lower(key)
        if ordinal == self.count or self.key(ordinal) != key:
            # The builder omitted only uncovered/oversize/budget/duplicate keys;
            # an invalid or mutated index fails check(), never falls back.
            return None
        start = ordinal * self.width + self.key_bytes
        assert self.index is not None
        _, size = struct.unpack(">QQ", self.index[start : start + 16])
        b.require(size <= MAX_RECORD_BYTES, "B2_REFERENCE_GENERATION")
        material = self.material(ordinal)
        b.require(material[0]["reference_object_id"] == key, "B2_REFERENCE_GENERATION")
        return material

    def verify(self) -> None:
        self.check()
        for name, stream in (("index", self.index_file), ("payload", self.data)):
            digest = hashlib.sha256()
            offset = 0
            while raw := os.pread(stream.fileno(), 65536, offset):
                digest.update(raw)
                offset += len(raw)
                io._checkpoint()
            b.require(
                digest.hexdigest() == self.hashes[name], "B2_REFERENCE_GENERATION"
            )
        self.check()

    def close(self, *, validate: bool=True) -> None:
        if self.closed:
            return
        failure = None
        if validate:
            try:
                self.verify()
            except BaseException as error:
                failure = error
        self.closed = True
        for name in ("index", "index_file", "data"):
            item = getattr(self, name, None)
            if item is not None:
                try:
                    item.close()
                except BaseException as error:
                    if failure is None:
                        failure = error
        if failure is not None:
            raise failure


def prepare(db: 'Any', root: 'Path', *, row_limit: 'int', hot_path: bool=False) -> 'Any':
    """One bounded ordered stream; two exclusive files, no reuse or acceptance cache."""
    b.uint(row_limit, True)
    root = Path(root)
    io.reserve(root)
    streams, expected = {}, {}
    hashes = {name: hashlib.sha256() for name in ("index", "payload")}
    pending, previous, duplicate = None, None, False
    offset = rows = selected = 0
    stream = None
    primary = None
    try:
        for name in ("index", "payload"):
            fd = os.open(
                root / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
            )
            try:
                streams[name] = os.fdopen(fd, "wb")
            except BaseException:
                try:
                    os.close(fd)
                except BaseException:
                    pass
                raise

        def append(key: 'Any', payload: 'Any') -> None:
            nonlocal offset, rows
            if (
                payload is None
                or len(payload) > MAX_RECORD_BYTES
                or len(payload) > MAX_PAYLOAD_BYTES - offset
            ):
                return
            packed = key + struct.pack(">QQ", offset, len(payload))
            b.require(rows < row_limit, "B2_REFERENCE_GENERATION")
            for name, raw in (("index", packed), ("payload", payload)):
                io.charge_write(root / name, len(raw))
                b.require(
                    streams[name].write(raw) == len(raw), "B2_REFERENCE_GENERATION"
                )
                hashes[name].update(raw)
            offset += len(payload)
            rows += 1

        stream = contexts.sql_rows(db, QUERY)
        for row in stream:
            selected += 1
            b.require(selected <= row_limit, "B2_REFERENCE_GENERATION")
            key = row["reference_object_id"]
            b.require(
                type(key) is bytes
                and len(key) == 32
                and (previous is None or previous <= key),
                "B2_REFERENCE_GENERATION",
            )
            if previous is not None and previous != key:
                if not duplicate:
                    append(previous, pending)
                pending, duplicate = None, False
            if key == previous:
                pending, duplicate = None, True
            elif offset < MAX_PAYLOAD_BYTES:
                pending = bounded_material(row)
            previous = key
            io._checkpoint()
        if previous is not None and not duplicate:
            append(previous, pending)
        for name, output in streams.items():
            output.flush()
            os.fsync(output.fileno())
            b.require(
                os.fstat(output.fileno()).st_size
                == (rows * 48 if name == "index" else offset),
                "B2_REFERENCE_GENERATION",
            )
            expected[name] = identity(os.fstat(output.fileno()))
        io.fsync_directory(root)
    except BaseException as error:
        primary = error
        raise
    finally:
        cleanup = None
        cleanup_items: tuple[Any, ...] = (stream, *streams.values())
        for item in cleanup_items:
            if item is not None:
                try:
                    item.close()
                except BaseException as error:
                    if cleanup is None:
                        cleanup = error
        if primary is None and cleanup is not None:
            raise cleanup
    result = ObjectLookup(
        root,
        expected,
        {name: value.hexdigest() for name, value in hashes.items()},
        hot_path=hot_path,
    )
    result.inventory = dict(
        selected_rows=selected,
        indexed_rows=rows,
        payload_bytes=offset,
        index_bytes=rows * 48,
    )
    return result
