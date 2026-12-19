"""Exact reader for immutable offline source-file deliveries."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import closing
from dataclasses import dataclass
from itertools import zip_longest
from pathlib import Path

import pyarrow.parquet as pq

from ..preprocessing.stages import s11_semantic_contract as semantic
from ..preprocessing.stages.s01_identity import stable_source_row_id_v1
from ..preprocessing.stages.s10_query_contract import full_intent
from . import run
from .inputs import DeliveryError, Row, private_file, reject_holdout, source_name
from .model import (
    LINK_SCHEMA,
    QUERY_PROFILE,
    ROW_SCHEMA,
    ResponseMode,
    Status,
    json_text,
    normalized_country,
)


def inside(root: Path, relative: str) -> Path:
    path = root / source_name(relative)
    if path.resolve(strict=True) != path:
        raise DeliveryError("RESPONSE_ARTIFACT_PATH_INVALID")
    return path


def read_checked(root: Path, relative: str, expected_hash: str | None = None) -> bytes:
    path = inside(root, relative)
    private_file(path)
    raw = path.read_bytes()
    if expected_hash is not None and hashlib.sha256(raw).hexdigest() != expected_hash:
        raise DeliveryError("RESPONSE_ARTIFACT_HASH_MISMATCH")
    return raw


@dataclass(frozen=True)
class Snapshot:
    root: Path
    binding_sha256: str
    manifests: tuple[Row, ...]
    requests: Mapping[bytes, bytes]


def read_chunk(root: Path, receipt: Row) -> tuple[list[Row], list[Row]]:
    output = []
    for key, schema in (("rows", ROW_SCHEMA), ("request_map", LINK_SCHEMA)):
        part = receipt[key]
        path = inside(root, part["path"])
        private_file(path)
        if run._sha(path) != part["sha256"]:
            raise DeliveryError("RESPONSE_OFFLINE_CHUNK_HASH_MISMATCH")
        table = pq.ParquetFile(path, page_checksum_verification=True).read()
        if table.num_rows != part["records"] or not table.schema.equals(schema):
            raise DeliveryError("RESPONSE_OFFLINE_CHUNK_SCHEMA_OR_COUNT_MISMATCH")
        output.append(table.to_pylist())
    return output[0], output[1]


def chunks(snapshot: Snapshot) -> Iterator[tuple[str, Row, list[Row], list[Row]]]:
    for manifest in snapshot.manifests:
        for receipt in manifest["chunks"]:
            rows, links = read_chunk(snapshot.root, receipt)
            yield manifest["source_file"], receipt, rows, links


class DiskRequests(Mapping[bytes, bytes]):
    """Reconstruct the exact map from the cleaned rows in a private scratch DB."""

    def __init__(self, db: sqlite3.Connection) -> None:
        self.db = db
        db.execute(
            "create table cores(q blob primary key, payload blob not null) without rowid"
        )

    def __getitem__(self, key: bytes) -> bytes:
        row = self.db.execute("select payload from cores where q=?", (key,)).fetchone()
        if row is None:
            raise KeyError(key)
        return bytes(row[0])

    def __len__(self) -> int:
        return int(self.db.execute("select count(*) from cores").fetchone()[0])

    def __iter__(self) -> Iterator[bytes]:
        for (q,) in self.db.execute("select q from cores order by q"):
            yield q

    def setdefault(self, key: bytes, payload: bytes) -> bytes:
        self.db.execute("insert or ignore into cores values(?,?)", (key, payload))
        return self[key]


def _validated_requests(
    snapshot: Snapshot, countries: set[str], scratch: sqlite3.Connection | None = None
) -> Mapping[bytes, bytes]:
    requests: dict[bytes, bytes] | DiskRequests = (
        {} if scratch is None else DiskRequests(scratch)
    )
    manifest_by_file = {item["source_file"]: item for item in snapshot.manifests}
    counts = dict.fromkeys(manifest_by_file, 0)
    for name, receipt, rows, links in chunks(snapshot):
        start = counts[name] + 1
        counts[name] += len(rows)
        if receipt["first_record"] != start or receipt["last_record"] != counts[name]:
            raise DeliveryError("RESPONSE_OFFLINE_CHUNK_COVERAGE_INVALID")
        if scratch is not None and json_text(receipt["statuses"]) != json_text(
            dict(Counter(row["processing_status"] for row in rows))
        ):
            raise DeliveryError("RESPONSE_OFFLINE_STATUS_INVENTORY")
        digest = bytes.fromhex(manifest_by_file[name]["source_file_sha256"])
        expected_links = []
        for number, row in enumerate(rows, start):
            stable = stable_source_row_id_v1(digest, number)
            if (
                row["source_file"] != name
                or row["source_logical_record_number"] != number
                or row["source_file_sha256"] != digest
                or row["stable_source_row_id_v1"] != stable
                or row["response_mode"] != ResponseMode.NONE
            ):
                raise DeliveryError("RESPONSE_OFFLINE_SOURCE_IDENTITY_MISMATCH")
            country = normalized_country(row["stage03_clean_country_iso_code"])
            eligible = []
            for role in ("standard", "native"):
                candidate = row[f"stage05_{role}_candidate_lower"]
                if not candidate or country is None or country not in countries:
                    continue
                core = semantic.project(
                    full_intent(candidate, country), "ALL_ELIGIBLE_CATALOG"
                )
                payload = semantic.core_bytes(core)
                key = semantic.semantic_id(payload)
                if requests.setdefault(key, payload) != payload:
                    raise DeliveryError("SEMANTIC_ID_COLLISION")
                eligible.append((name, number, stable, role.upper(), key))
            status = Status.NOT_YET_PROCESSED if eligible else Status.NO_ELIGIBLE_QUERY
            if (
                row["query_count"] != len(eligible)
                or row["processing_status"] != status
            ):
                raise DeliveryError("RESPONSE_OFFLINE_ROW_STATUS_MISMATCH")
            expected_links.extend(eligible)
        observed = []
        for link in links:
            if (
                link["request_execution_id"] is not None
                or link["geographic_candidates"]
                or link["processing_status"] != Status.NOT_YET_PROCESSED
                or link["response_origin"] != ResponseMode.NONE
                or link["reason"] != "OFFLINE_NO_RESPONSE_SOURCE"
            ):
                raise DeliveryError("RESPONSE_INPUT_HAS_EXISTING_RESPONSES")
            observed.append(
                tuple(
                    link[key]
                    for key in (
                        "source_file",
                        "source_logical_record_number",
                        "stable_source_row_id_v1",
                        "representation",
                        "query_semantic_id",
                    )
                )
            )
        if expected_links != observed:
            raise DeliveryError("RESPONSE_OFFLINE_MAP_MISMATCH")
    if any(
        counts[name] != item["expected_source_rows"]
        for name, item in manifest_by_file.items()
    ):
        raise DeliveryError("RESPONSE_OFFLINE_SOURCE_COVERAGE_MISMATCH")
    return requests


def open_snapshot(
    root: Path,
    expected_digest: str,
    scope: str,
    *,
    scratch: sqlite3.Connection | None = None,
) -> Snapshot:
    reject_holdout(root)
    root = root.resolve(strict=True)
    reject_holdout(root)
    raw = read_checked(root, "manifest.json", expected_digest)
    manifest = json.loads(raw)
    binding = manifest["binding"]
    if (
        binding["scope"] != scope
        or binding["response_mode"] != ResponseMode.NONE
        or binding["query_profile"] != QUERY_PROFILE
        or binding["execution_settings"] is not None
    ):
        raise DeliveryError("RESPONSE_INPUT_REQUIRES_OFFLINE_SNAPSHOT")
    manifests = []
    source_hashes = []
    binding_sha256 = hashlib.sha256(json_text(binding).encode()).hexdigest()
    source_bindings = binding["sources"]
    names = [entry["source_file"] for entry in source_bindings]
    if names != sorted(set(names)) or len(names) != len(manifest["source_manifests"]):
        raise DeliveryError("RESPONSE_OFFLINE_SOURCE_MANIFEST_MISMATCH")
    for path, expected in zip(
        manifest["source_manifests"], source_bindings, strict=True
    ):
        expected_path = (
            "files/" + hashlib.sha256(expected["source_file"].encode()).hexdigest()
        )
        if path != expected_path + "/manifest.json":
            raise DeliveryError("RESPONSE_OFFLINE_SOURCE_MANIFEST_MISMATCH")
        raw = read_checked(root, path)
        source = json.loads(raw)
        if (
            source["binding_sha256"] != binding_sha256
            or source["scope"] != scope
            or source["response_mode"] != ResponseMode.NONE
            or any(source[key] != value for key, value in expected.items())
            or any(
                not receipt[key]["path"].startswith(expected_path + "/chunk-")
                for receipt in source["chunks"]
                for key in ("rows", "request_map")
            )
        ):
            raise DeliveryError("RESPONSE_OFFLINE_SOURCE_MANIFEST_MISMATCH")
        manifests.append(source)
        source_hashes.append(hashlib.sha256(raw).hexdigest())

    registry = inside(root, "registry.sqlite")
    private_file(registry)
    if any(
        registry.with_name(registry.name + suffix).exists()
        for suffix in ("-journal", "-wal")
    ):
        raise DeliveryError("RESPONSE_OFFLINE_REGISTRY_NOT_CLOSED")
    registry_sha = run._sha(registry)
    snapshot_sha = hashlib.sha256(
        json_text([expected_digest, source_hashes, registry_sha]).encode()
    ).hexdigest()
    snapshot = Snapshot(root, snapshot_sha, tuple(manifests), {})
    requests = _validated_requests(snapshot, set(binding["country_allowlist"]), scratch)
    with closing(
        sqlite3.connect(registry.as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as db:
        if db.execute("SELECT binding FROM run_binding WHERE id=1").fetchone() != (
            json_text(binding),
        ) or db.execute("SELECT count(*) FROM executions").fetchone() != (0,):
            raise DeliveryError("RESPONSE_OFFLINE_REGISTRY_BINDING_MISMATCH")
        if isinstance(requests, DiskRequests):
            stored = db.execute(
                "select semantic_id,core from semantic_requests order by semantic_id"
            )
            rebuilt = requests.db.execute("select q,payload from cores order by q")

            match = all(left == right for left, right in zip_longest(stored, rebuilt))
        else:
            match = (
                dict(db.execute("SELECT semantic_id,core FROM semantic_requests"))
                == requests
            )
        if not match:
            raise DeliveryError("RESPONSE_OFFLINE_REGISTRY_CORE_MISMATCH")
        for source in manifests:
            recorded = [
                json.loads(row[0])
                for row in db.execute(
                    "SELECT receipt FROM chunks WHERE source_file=? ORDER BY first_record",
                    (source["source_file"],),
                )
            ]
            if recorded != source["chunks"]:
                raise DeliveryError("RESPONSE_OFFLINE_REGISTRY_CHUNK_MISMATCH")
        if db.execute("SELECT count(*) FROM chunks").fetchone() != (
            sum(len(source["chunks"]) for source in manifests),
        ):
            raise DeliveryError("RESPONSE_OFFLINE_REGISTRY_CHUNK_MISMATCH")
    if run._sha(registry) != registry_sha:
        raise DeliveryError("RESPONSE_OFFLINE_REGISTRY_CHANGED")
    return Snapshot(root, snapshot_sha, tuple(manifests), requests)
