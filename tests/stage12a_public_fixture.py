"""Invented sealed PUBLIC-like fixture; never an accepted native artifact."""

from __future__ import annotations
from pathlib import Path
from typing import Any
import hashlib

import pyarrow as pa
import pyarrow.parquet as pq

from safe_geocoding_pipeline.preprocessing.stages import (
    s09_reference_contract as s9,
    s09_reference_io as rio,
    s09_reference_publication as pub,
)


def published(synthetic_inputs: Any, tmp_path: Path, count: int) -> tuple[Any, Any]:
    roots = tmp_path / "published"
    object_rows = list(rio.parquet_rows(synthetic_inputs.paths["reference_object"]))
    template = next(x for x in object_rows if x["object_kind"] != "ISO_COUNTRY")
    for index in range(count):
        row = {
            **template,
            "reference_object_id": hashlib.sha256(
                b"TEST_ONLY_REPEAT" + index.to_bytes(8, "big")
            ).digest(),
        }
        row["fields"] = [
            {
                **template["fields"][0],
                "field_name": f"TEST_ONLY_{i}",
                "ordinal": i,
                "original_value": f"00123 München δοκιμή {index} {i}",
            }
            for i in range(16)
        ]
        object_rows.append(row)
    object_rows.sort(key=lambda x: x["reference_object_id"])

    def build(root: Any) -> dict[str, Any]:
        records = []
        for name in ["reference_registry", "reference_capability", "reference_object"]:
            rows = (
                object_rows
                if name == "reference_object"
                else list(rio.parquet_rows(synthetic_inputs.paths[name]))
            )
            rows.sort(key=lambda row: tuple(row[key] for key in s9.PRIMARY_KEYS[name]))
            folder = root / name
            folder.mkdir(mode=0o700)
            path = folder / "TEST_ONLY.parquet"
            pq.write_table(
                pa.Table.from_pylist(rows, schema=s9.relation_schema(name)), path
            )
            path.chmod(0o600)
            logical = s9.relation_fingerprint(name, len(rows), iter(rows))
            records.append(rio.relation_record(name, root, [path], len(rows), logical))
        return dict(
            kind=pub.PUBLIC,
            synthetic_only=True,
            logical_sha256="0" * 64,
            lock_sha256=s9.LOCK_SHA256,
            operational_provenance={"execution_git_sha": "a" * 40},
            relations=records,
            reference_index={"files": []},
        )

    result = rio.publish(
        roots,
        build,
        lambda root, digest, state: pub.validate_terminal(root, digest, state),
    )
    return result.path, result.manifest_sha256
