from __future__ import annotations

import hashlib
import json
import os
import uuid
from importlib import import_module
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from .inputs import SYNTHETIC_SCOPE, DeliveryError, private_file, reject_holdout
from .model import LINK_SCHEMA, ROW_SCHEMA, ResponseMode, json_text
from .run import _create, _fsync_dir, _verify_receipt

MAX_EXCEL_RECORDS = 10_000
MAX_EXCEL_INPUT_BYTES = 8 * 1024 * 1024


def _excel_value(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, (list, dict)):
        return json_text(value)
    if type(value) is int and abs(value) >= 10**15:
        return str(value)
    return value


def export_example(root: Path, target: Path) -> None:
    try:
        Workbook = import_module("openpyxl").Workbook
        IllegalCharacterError = import_module(
            "openpyxl.utils.exceptions"
        ).IllegalCharacterError
    except ImportError:
        raise DeliveryError("EXCEL_EXPORT_REQUIRES_EXISTING_OPENPYXL") from None
    reject_holdout(root)
    reject_holdout(target)
    target = target.parent.resolve(strict=True) / target.name
    reject_holdout(target)
    root = root.resolve(strict=True)
    reject_holdout(root)
    manifest_path = root / "manifest.json"
    private_file(manifest_path)
    manifest = json.loads(manifest_path.read_bytes())
    binding = manifest["binding"]
    if (
        binding["scope"] != SYNTHETIC_SCOPE
        or binding["response_mode"] != ResponseMode.SYNTHETIC
    ):
        raise DeliveryError("EXCEL_EXAMPLE_REQUIRES_SYNTHETIC_DELIVERY")
    receipts = []
    binding_sha = hashlib.sha256(json_text(binding).encode()).hexdigest()
    for name in manifest["source_manifests"]:
        path = root / name
        if not path.resolve(strict=True).is_relative_to(root):
            raise DeliveryError("EXCEL_SOURCE_MANIFEST_PATH_INVALID")
        private_file(path)
        source = json.loads(path.read_bytes())
        if source["binding_sha256"] != binding_sha:
            raise DeliveryError("EXCEL_SOURCE_MANIFEST_BINDING_MISMATCH")
        receipts.extend(source["chunks"])
    if (
        sum(receipt["input_bytes"] for receipt in receipts) > MAX_EXCEL_INPUT_BYTES
        or sum(
            receipt[key]["records"]
            for receipt in receipts
            for key in ("rows", "request_map")
        )
        > MAX_EXCEL_RECORDS
    ):
        raise DeliveryError("DELIVERY_EXCEEDS_EXCEL_EXPORT_LIMIT")
    for receipt in receipts:
        _verify_receipt(root, receipt)

    # Regular workbook keeps all temporary material in the private export file.
    workbook = Workbook()
    workbook.remove(workbook.active)
    for title, key, schema in (
        ("Source rows", "rows", ROW_SCHEMA),
        ("Request map", "request_map", LINK_SCHEMA),
    ):
        sheet = workbook.create_sheet(title=title)
        sheet.append(schema.names)
        for receipt in receipts:
            rows = pq.ParquetFile(root / receipt[key]["path"]).read().to_pylist()
            for row in rows:
                line = sheet.max_row + 1
                for index, name in enumerate(schema.names, 1):
                    value = _excel_value(row[name])
                    if (
                        isinstance(value, str)
                        and len(value.encode("utf-16-le")) // 2 > 32_767
                    ):
                        raise DeliveryError("EXCEL_CELL_LENGTH_EXCEEDED")
                    try:
                        cell = sheet.cell(row=line, column=index, value=value)
                    except IllegalCharacterError:
                        raise DeliveryError(
                            "EXCEL_CELL_CONTAINS_UNSUPPORTED_CHARACTER"
                        ) from None
                    if isinstance(value, str):
                        cell.data_type = "s"
    if target.suffix.lower() != ".xlsx":
        raise DeliveryError("EXCEL_TARGET_SUFFIX_REQUIRED")
    pending = target.with_name(".pending-" + uuid.uuid4().hex)
    try:
        with os.fdopen(_create(pending, os.O_EXCL), "wb") as stream:
            workbook.save(stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(pending, target)
        _fsync_dir(target.parent)
    finally:
        if pending.is_file():
            pending.unlink()
