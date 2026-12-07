"""Exact bounded12A decode/member primitives; accepted Stage10 defaults unchanged."""

import struct

import pyarrow as pa

from . import s10_query_contexts as cx
from . import s10_reference_store as store
from . import s12_b2_contract as b

VERSION = "stage12a_decode_member_body_v1"
MAX_BATCH_ROWS = 32


class _OriginalDecode(Exception):
    pass


def decoder(schema):
    """One typed pass for normal frames; unsupported/error frames use the old decoder."""

    def plan(kind):
        if pa.types.is_struct(kind):
            return "struct", tuple((f.name, plan(f.type)) for f in kind)
        if pa.types.is_list(kind) or pa.types.is_large_list(kind):
            return "list", plan(kind.value_type)
        return "scalar", None

    fields = tuple((f.name, plan(f.type)) for f in schema)

    def decode(payload):
        position, size = 0, len(payload)

        def number():
            nonlocal position
            if position + 8 > size:
                raise _OriginalDecode()
            value = struct.unpack_from(">Q", payload, position)[0]
            position += 8
            return value

        def value(spec, depth=0):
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


def row_weight(row):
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


def _close(cursor, primary):
    try:
        cursor.close()
    except BaseException:
        if primary is None:
            raise


def batch_size(db, identifier):
    cursor = db.cursor()
    primary = None
    try:
        result = cursor.execute(BOUND_QUERY, [identifier])
        row = result.fetchone()
        b.require(
            row is not None and result.fetchone() is None, "B2_MEMBER_BATCH_BOUND"
        )
        maximum = row[0]
        if maximum is None:
            return None
        b.require(type(maximum) is int and maximum > 0, "B2_MEMBER_BATCH_BOUND")
        if maximum > cx.ops.PAGE_BYTES:
            return None
        return min(MAX_BATCH_ROWS, cx.ops.PAGE_BYTES // maximum)
    except BaseException as error:
        primary = error
        raise
    finally:
        _close(cursor, primary)


def typed_members(db, identifier, count):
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
                sum(row_weight(row) for row in rows) <= cx.ops.PAGE_BYTES,
                "B2_MEMBER_BATCH_BOUND",
            )
            yield from rows
            del rows, values
    except BaseException as error:
        primary = error
        raise
    finally:
        _close(cursor, primary)
