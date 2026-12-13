from __future__ import annotations

import hashlib
import io
import json
import os
import re
import stat
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO

import pyarrow.parquet as pq

from ..execution_policy import require_goethe_nhr_slurm
from ..preprocessing.stages.s00_config import DEFAULT_PARSER_FIELD_LIMIT_CHARS
from ..preprocessing.stages.s01_constants import (
    PARSER_VERSION,
    SOURCE_SCHEMA_VERSION,
    STAGING_VERSION,
)
from ..preprocessing.stages.s01_identity import stable_source_row_id_v1
from ..preprocessing.stages.s01_schema import exact_schema_matches, schema_fingerprint
from ..raw_csv import SOURCE_COLUMNS, csv_field_limit, strict_csv_reader

PRODUCTION_MANIFEST = "1fb6176d8eff6dfe71c3c02c1e36e00d35937c7bc662234b7620289d4b055bd7"
STAGE1_SCOPE = "COMPLETE_SELECTED_STAGE1_SOURCE_FILES"
SYNTHETIC_SCOPE = "COMPLETE_SYNTHETIC_SOURCE_FILES"
SYNTHETIC_STAGE1_SCOPE = "COMPLETE_SYNTHETIC_STAGE1_SOURCE_FILES"
ROW_VERSIONS = {
    "source_schema_version": SOURCE_SCHEMA_VERSION,
    "parser_version": PARSER_VERSION,
    "staging_version": STAGING_VERSION,
}
Row = dict[str, Any]


class DeliveryError(ValueError):
    """Data-free error message for the operator."""


def reject_holdout(path: Path | PurePosixPath) -> None:
    if any("holdout" in part.casefold() for part in path.parts):
        raise DeliveryError("HOLDOUT_PATH_PROHIBITED")


def source_name(text: str) -> PurePosixPath:
    path = PurePosixPath(text)
    reject_holdout(path)
    if path.is_absolute() or not path.parts or ".." in path.parts or str(path) != text:
        raise DeliveryError("INVALID_SOURCE_PATH")
    return path


def private_file(path: Path) -> None:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600:
        raise DeliveryError("PRIVATE_REGULAR_FILE_REQUIRED")


@dataclass(frozen=True)
class Source:
    source_file: str
    source_sha256: str
    rows: int
    path: Path
    artifact_sha256: str

    def __post_init__(self) -> None:
        source_name(self.source_file)
        reject_holdout(self.path)
        if (
            type(self.rows) is not int
            or self.rows < 0
            or any(
                re.fullmatch(r"[a-f0-9]{64}", digest) is None
                for digest in (self.source_sha256, self.artifact_sha256)
            )
        ):
            raise DeliveryError("INVALID_SOURCE_BINDING")

    @property
    def key(self) -> str:
        return hashlib.sha256(self.source_file.encode()).hexdigest()

    def binding(self) -> Row:
        return {
            "source_file": self.source_file,
            "source_file_sha256": self.source_sha256,
            "input_artifact_sha256": self.artifact_sha256,
            "expected_source_rows": self.rows,
        }


@dataclass(frozen=True)
class GeneratedParquetSource(Source):
    """In-memory fixture bytes. The inherited path is a display name only."""

    artifact: bytes = field(repr=False)


def load_stage1_sources(
    root: Path, selected: list[str], row_budget: int
) -> tuple[Source, ...]:
    require_goethe_nhr_slurm("delivery_v01_stage1_inputs")
    reject_holdout(root)
    root = root.resolve(strict=True)
    reject_holdout(root)
    if not selected or len(set(selected)) != len(selected) or row_budget < 1:
        raise DeliveryError("EXPLICIT_STAGE1_SELECTION_AND_BUDGET_REQUIRED")
    for name in selected:
        source_name(name)
    path = root / "dataset_manifest.json"
    private_file(path)
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != PRODUCTION_MANIFEST:
        raise DeliveryError("STAGE1_PRODUCTION_MANIFEST_HASH_MISMATCH")
    manifest = json.loads(raw)
    if (
        manifest["phase02_completion_gate"] != "PASS"
        or manifest["run_scope"] != "FULL_CONVERSION"
        or manifest["schema_fingerprint"] != schema_fingerprint()
    ):
        raise DeliveryError("STAGE1_PRODUCTION_MANIFEST_INVALID")
    success_path = root / "_SUCCESS.json"
    private_file(success_path)
    success = json.loads(success_path.read_bytes())
    if (
        success.get("dataset_manifest_sha256") != PRODUCTION_MANIFEST
        or success.get("run_id") != manifest["run_id"]
        or success.get("phase02_completion_gate") != "PASS"
    ):
        raise DeliveryError("STAGE1_SUCCESS_BINDING_INVALID")
    entries = {item["source_file"]: item for item in manifest["files"]}
    sources = []
    for name in selected:
        item = entries.get(name)
        if (
            item is None
            or item["status"] != "PASS"
            or item["source_rows"] != item["staging_rows"]
        ):
            raise DeliveryError("SOURCE_NOT_IN_ACCEPTED_STAGE1_SELECTION")
        relative = source_name(item["output_file"])
        if (
            len(relative.parts) != 2
            or relative.parts[0] != "data"
            or relative.suffix.lower() != ".parquet"
        ):
            raise DeliveryError("STAGE1_SHARD_PATH_INVALID")
        artifact = root / relative
        resolved = artifact.resolve(strict=True)
        reject_holdout(resolved)
        if resolved != artifact or not resolved.is_relative_to(root):
            raise DeliveryError("STAGE1_SHARD_PATH_INVALID")
        sources.append(
            Source(
                name,
                item["source_sha256"],
                item["source_rows"],
                resolved,
                item["output_sha256"],
            )
        )
    if sum(source.rows for source in sources) > row_budget:
        raise DeliveryError("STAGE1_SELECTION_EXCEEDS_ROW_BUDGET")
    return tuple(sources)


def provenance(source: Source, number: int) -> Row:
    digest = bytes.fromhex(source.source_sha256)
    return {
        "source_file": source.source_file,
        "source_logical_record_number": number,
        "stable_source_row_id_v1": stable_source_row_id_v1(digest, number),
        "source_file_sha256": digest,
        **ROW_VERSIONS,
    }


def _csv_rows(stream: BinaryIO, source: Source) -> Iterator[Row]:
    text = io.TextIOWrapper(stream, encoding="utf-8-sig", newline="")
    try:
        with csv_field_limit(DEFAULT_PARSER_FIELD_LIMIT_CHARS):
            reader = strict_csv_reader(text)
            if next(reader, None) != list(SOURCE_COLUMNS):
                raise DeliveryError("SYNTHETIC_CSV_HEADER_MISMATCH")
            for number, values in enumerate(reader, 1):
                if len(values) != len(SOURCE_COLUMNS):
                    raise DeliveryError("CSV_RECORD_WIDTH_MISMATCH")
                yield dict(zip(SOURCE_COLUMNS, values, strict=True)) | provenance(
                    source, number
                )
    finally:
        text.detach()


def _parquet_rows(stream: BinaryIO, source: Source) -> Iterator[Row]:
    parquet = pq.ParquetFile(stream, page_checksum_verification=True)
    if not exact_schema_matches(parquet.schema_arrow):
        raise DeliveryError("STAGE1_SHARD_SCHEMA_MISMATCH")
    if parquet.metadata.num_rows != source.rows:
        raise DeliveryError("STAGE1_SHARD_ROW_COUNT_MISMATCH")
    for number, batch in enumerate(parquet.iter_batches(batch_size=1), 1):
        (row,) = batch.to_pylist()
        if any(
            row[key] != value for key, value in provenance(source, number).items()
        ) or any(not isinstance(row[name], str) for name in SOURCE_COLUMNS):
            raise DeliveryError("STAGE1_SHARD_ROW_INVALID")
        yield row


def file_snapshot(info: os.stat_result) -> tuple[int, ...]:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def verified_rows(source: Source, scope: str) -> Iterator[Row]:
    if scope == SYNTHETIC_STAGE1_SCOPE:
        if not isinstance(source, GeneratedParquetSource):
            raise DeliveryError("SYNTHETIC_PARQUET_REQUIRES_GENERATED_BYTES")
        if hashlib.sha256(source.artifact).hexdigest() != source.artifact_sha256:
            raise DeliveryError("INPUT_ARTIFACT_HASH_MISMATCH")
        with io.BytesIO(source.artifact) as stream:
            yield from _checked_rows(_parquet_rows(stream, source), source)
        return
    if scope == STAGE1_SCOPE:
        require_goethe_nhr_slurm("delivery_v01_stage1_shard")
        private_file(source.path)
    elif scope != SYNTHETIC_SCOPE or source.source_sha256 != source.artifact_sha256:
        raise DeliveryError("SOURCE_SCOPE_INVALID")
    reject_holdout(source.path.resolve(strict=True))
    with source.path.open("rb") as stream:
        snapshot = file_snapshot(os.fstat(stream.fileno()))
        if hashlib.file_digest(stream, "sha256").hexdigest() != source.artifact_sha256:
            raise DeliveryError("INPUT_ARTIFACT_HASH_MISMATCH")
        if file_snapshot(os.fstat(stream.fileno())) != snapshot:
            raise DeliveryError("INPUT_ARTIFACT_CHANGED_DURING_READ")
        stream.seek(0)
        read = _parquet_rows if scope == STAGE1_SCOPE else _csv_rows
        yield from _checked_rows(read(stream, source), source)
        if file_snapshot(os.fstat(stream.fileno())) != snapshot:
            raise DeliveryError("INPUT_ARTIFACT_CHANGED_DURING_READ")


def _checked_rows(rows: Iterator[Row], source: Source) -> Iterator[Row]:
    count = 0
    for count, row in enumerate(rows, 1):
        if count > source.rows:
            raise DeliveryError("SOURCE_ROW_COUNT_MISMATCH")
        yield row
    if count != source.rows:
        raise DeliveryError("SOURCE_ROW_COUNT_MISMATCH")
