"""Generate fictional Stage 1 Parquet as in-memory fixture bytes."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ..preprocessing.stages.s01_schema import base_staging_schema
from ..raw_csv import SOURCE_COLUMNS
from . import inputs, model, run

CHUNK_BYTES = 8 * 1024**2
DEMO_RECORD_BYTES = CHUNK_BYTES + 1


def _text(size: int, pattern: str) -> str:
    count, remainder = divmod(size, len(pattern.encode("utf-8")))
    return pattern * count + "x" * remainder


def fixture_plan(*, record_bytes: int = DEMO_RECORD_BYTES) -> model.Plan:
    """Create two complete, invented shards without taking any input paths."""
    common = dict.fromkeys(SOURCE_COLUMNS, "") | {
        "postcode": "00123",
        "city": "Exampleville",
        "country_iso_code": "DE",
        "location_information": "Synthetic note,\nsecond line",
    }
    sources = []
    for name, records in (
        (
            "synthetic-parquet-a.csv",
            [
                common
                | {
                    "id": "a1",
                    "street_address_line_1": "  Sample Road 12  ",
                    "street_address_line_1_native": "Sample Road 12",
                },
                common | {"id": "a2"},
                common | {"id": "a3", "country_iso_code": ""},
            ],
        ),
        (
            "synthetic-parquet-b.csv",
            [
                common | {"id": "b1", "street_address_line_1": "SAMPLE ROAD 12"},
                common | {"id": "b2", "country_iso_code": "ZZ"},
            ],
        ),
    ):
        path = Path(name + ".parquet")
        is_a = name.endswith("-a.csv")
        # Versioned identity for the generated source. Shard bytes are bound separately.
        identity = f"synthetic-stage1-parquet-v1:{name}:{record_bytes if is_a else 0}"
        source = inputs.Source(
            name,
            hashlib.sha256(identity.encode()).hexdigest(),
            len(records),
            path,
            "0" * 64,
        )
        rows = [
            record | inputs.provenance(source, i) for i, record in enumerate(records, 1)
        ]
        if is_a:
            large = rows[1]
            remaining = record_bytes - run._row_bytes(large)
            if not 0 <= remaining <= model.SINGLETON_MAX_BYTES + 1:
                raise inputs.DeliveryError("SYNTHETIC_FIXTURE_RECORD_SIZE_INVALID")
            standard = remaining // 2
            large["street_address_line_1"] = _text(standard, "Étage  13\t")
            large["street_address_line_1_native"] = _text(
                remaining - standard, "界  12\n"
            )
        stream = pa.BufferOutputStream()
        pq.write_table(
            pa.Table.from_pylist(rows, schema=base_staging_schema()),
            stream,
            write_page_checksum=True,
            row_group_size=1,
        )
        artifact = stream.getvalue().to_pybytes()
        sources.append(
            inputs.GeneratedParquetSource(
                name,
                source.source_sha256,
                source.rows,
                path,
                hashlib.sha256(artifact).hexdigest(),
                artifact,
            )
        )
    return model.Plan(
        tuple(sources),
        inputs.SYNTHETIC_STAGE1_SCOPE,
        model.ResponseMode.NONE,
        ("DE",),
        chunk_bytes=CHUNK_BYTES,
        singleton_bytes=model.SINGLETON_MAX_BYTES,
    )
