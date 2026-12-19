"""Exact bounded12A decode/member primitives; accepted Stage10 defaults unchanged."""

from typing import Any, Generator, TYPE_CHECKING
from safe_geocoding_pipeline.preprocessing.stages import s10_query_operations
import struct

import pyarrow as pa

if TYPE_CHECKING:
    from typing import Any, Generator

from . import s10_reference_store as store
from . import s12_b2_contract as b

VERSION = "stage12a_decode_member_body_v1"
MAX_BATCH_ROWS = 32


class _OriginalDecode(Exception):
    pass


def decoder(schema: 'Any') -> 'Any':
    """One typed pass for normal frames; unsupported/error frames use the old decoder."""

    def plan(kind: 'pa.DataType') -> 'tuple[Any, ...]':
        if pa.types.is_struct(kind):
            return "struct", tuple((f.name, plan(f.type)) for f in kind)
        if pa.types.is_list(kind) or pa.types.is_large_list(kind):
            return "list", plan(kind.value_type)
        return "scalar", None

    fields = tuple((f.name, plan(f.type)) for f in schema)

    def decode(payload: 'Any') -> 'Any':
        position, size = 0, len(payload)

        def number() -> 'Any':
            nonlocal position
            if position + 8 > size:
                raise _OriginalDecode()
            value = struct.unpack_from(">Q", payload, position)[0]
            position += 8
            return value

        def value(spec: 'Any', depth: int=0) -> 'Any':
            nonlocal position
            if depth >= 32 or position >= size:
                raise _OriginalDecode()
            tag = payload[position]
            position += 1
            if tag == 0:
                return None
            if spec[0] == "scalar":
                if tag == 4:
                    if position >= size or payload[position] not in (0, 1):
                        raise _OriginalDecode()
                    result = bool(payload[position])
                    position += 1
                    return result
                if tag == 3:
                    return number()
                if tag in (1, 2):
                    length = number()
                    end = position + length
                    if end > size:
                        raise _OriginalDecode()
                    raw = payload[position:end]
                    position = end
                    return raw.decode("utf-8") if tag == 1 else raw
                raise _OriginalDecode()
            if tag != 5:
                raise _OriginalDecode()
            count = number()
            if count > size - position:
                raise _OriginalDecode()
            if spec[0] == "struct":
                if count != len(spec[1]):
                    raise _OriginalDecode()
                return {name: value(child, depth + 1) for name, child in spec[1]}
            return [value(spec[1], depth + 1) for _ in range(count)]

        try:
            if number() != len(fields):
                raise _OriginalDecode()
            result = {name: value(child) for name, child in fields}
            if position != size:
                raise _OriginalDecode()
            return result
        except (_OriginalDecode, UnicodeError, struct.error):
            # This is only pure framing interpretation, never a SQL/I/O/source
            # fallback. The original decoder determines original malformed-frame
            # results/errors instead of accepting a partially decoded record.
            return store.decode(payload, schema)

    return decode


# 4096 bytes per fixed row/pointer covers both closed Python containers and
# fixed Arrow/DB-API fields;4*characters bounds UTF8/Python Unicode. BLOB lengths
# are counted too, even though accepted digest fields are fixed32-byte values.
BOUND_QUERY = """select max(case when witness is null or witness.witness_role is null
 or witness.fields is null or list_contains([p is null or p.field_name is null for p in witness.fields],true)
 then 8388609 else 4096+coalesce(octet_length(match_set_id),0)
 +coalesce(octet_length(witness.reference_object_id),0)+4*length(witness.witness_role)
 +coalesce(list_sum([4096+coalesce(octet_length(p.reference_object_id),0)+4*length(p.field_name)
 for p in witness.fields]),0) end) from stage10_members where match_set_id=?"""
MEMBER_QUERY = (
    "SELECT * FROM stage10_members WHERE match_set_id=? ORDER BY member_ordinal"
)


def row_weight(row: 'Any') -> 'int':
    witness = row["witness"]
    return (
        4096
        + len(row["match_set_id"] or b"")
        + len(witness["reference_object_id"] or b"")
        + 4 * len(witness["witness_role"])
        + sum(
            4096 + len(p["reference_object_id"] or b"") + 4 * len(p["field_name"])
            for p in witness["fields"]
        )
    )


def _close(cursor: 'Any', primary: 'Any') -> None:
    try:
        cursor.close()
    except BaseException:
        if primary is None:
            raise


def batch_size(db: 'Any', identifier: 'bytes') -> 'None | int':
    cursor = db.cursor()
    primary = None
    try:
        result = cursor.execute(BOUND_QUERY, [identifier])
        row = result.fetchone()
        b.require(
            row is not None and result.fetchone() is None, "B2_MEMBER_BATCH_BOUND"
        )
        assert row is not None
        maximum = row[0]
        if maximum is None:
            return None
        b.require(type(maximum) is int and maximum > 0, "B2_MEMBER_BATCH_BOUND")
        if maximum > s10_query_operations.PAGE_BYTES:
            return None
        validated_result: 'None | int' = (min(MAX_BATCH_ROWS, s10_query_operations.PAGE_BYTES // maximum))
        return validated_result
    except BaseException as error:
        primary = error
        raise
    finally:
        _close(cursor, primary)


def typed_members(db: 'Any', identifier: 'bytes', count: 'int') -> 'Generator[Any, None, None]':
    b.require(
        type(count) is int and 1 <= count <= MAX_BATCH_ROWS, "B2_MEMBER_BATCH_BOUND"
    )
    cursor = db.cursor()
    primary = None
    try:
        result = cursor.execute(MEMBER_QUERY, [identifier])
        columns = [column[0] for column in result.description]
        while True:
            values = result.fetchmany(count)
            if not values:
                break
            b.require(len(values) <= count, "B2_MEMBER_BATCH_BOUND")
            rows = [dict(zip(columns, value)) for value in values]
            b.require(
                sum(row_weight(row) for row in rows) <= s10_query_operations.PAGE_BYTES,
                "B2_MEMBER_BATCH_BOUND",
            )
            yield from rows
            del rows, values
    except BaseException as error:
        primary = error
        raise
    finally:
        _close(cursor, primary)
