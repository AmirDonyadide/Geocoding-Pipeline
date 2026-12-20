"""Bounded readback experiment on a newly generated, sealed synthetic package."""

from __future__ import annotations

import argparse
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
import json
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time
from typing import Any, TypeVar

import pyarrow as pa
import pyarrow.parquet as pq

if __name__ == "__main__":
    base = Path(__file__).resolve().parents[1]
    sys.path[:0] = [str(base / p) for p in ("src", "scripts", "tests")]

from operational_reconciliation import reconcile
from safe_geocoding_pipeline.delivery_v01 import (
    files,
    file_publication,
    response_snapshot,
)

T = TypeVar("T")
R = TypeVar("R")


def ordered_map(fn: Callable[[T], R], items: Iterable[T], workers: int) -> Iterator[R]:
    """Bound submissions to one per worker and restore manifest order."""
    if type(workers) is not int or workers not in (1, 2, 4):
        raise ValueError("Invalid fixture width")
    if workers == 1:
        yield from map(fn, items)
        return
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending: deque[Future[R]] = deque()
        for item in items:
            pending.append(pool.submit(fn, item))
            if len(pending) == workers:
                yield pending.popleft().result()
        while pending:
            yield pending.popleft().result()


Part = tuple[str, str, int]


def inventory(manifest: dict[str, Any]) -> Iterator[Part]:
    for file in manifest["files"].values():
        for chunk in file["chunks"]:
            for part in chunk["parts"].values():
                yield part["path"], part["sha256"], part["records"]


def compact(parts: Iterable[Part]) -> dict[str, tuple[str, int]]:
    """One bounded index per immutable fixture pass. Never cache file bytes."""
    index: dict[str, tuple[str, int]] = {}
    for path, digest, count in parts:
        if path in index or len(index) >= 512:
            raise ValueError("Duplicate or excessive fixture inventory")
        index[path] = (digest, count)
    if not index:
        raise ValueError("Missing fixture parts")
    return index


def experiment() -> dict[str, object]:
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve(strict=True) / "delivery"
        pin = files.execute(root, 150, workload="mixed")["manifest_sha256"]
        before = reconcile(root, pin)
        manifest = file_publication.sealed(root, pin)
        parts = list(inventory(manifest))
        compact(parts)

        def verify(part: tuple[str, str, int]) -> tuple[str, int]:
            relative, digest, count = part
            raw = response_snapshot.read_checked(root, relative, digest)
            with pq.ParquetFile(
                pa.BufferReader(raw), page_checksum_verification=True
            ) as reader:
                if reader.read(use_threads=False).num_rows != count:
                    raise ValueError("Row count changed")
            return digest, count

        expected = [(digest, n) for _, digest, n in parts]
        modes = ("stream", "index", "two", "four")
        timings: dict[str, list[float]] = {name: [] for name in modes}
        for i in range(len(modes)):
            for name in modes[i:] + modes[:i]:
                workers = {"two": 2, "four": 4}.get(name, 1)
                started = time.perf_counter_ns()
                stream = inventory(manifest)
                if name == "index":
                    index = compact(stream)
                    stream = ((path, sha, n) for path, (sha, n) in index.items())
                observed = list(ordered_map(verify, stream, workers))
                elapsed = time.perf_counter_ns() - started
                if observed != expected:
                    raise ValueError("Reordered or missing part")
                timings[name].append(round(elapsed / 1e6, 3))
        if before != reconcile(root, pin):
            raise ValueError("Changed independent reconciliation")
        return dict(
            scope="OFFLINE_INVENTED_ONLY",
            source_rows=before["rows"],
            parts=len(parts),
            all_checks_equal=True,
            readback_ms=timings,
            median_ms={w: statistics.median(v) for w, v in timings.items()},
        )


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__, allow_abbrev=False).parse_args()
    os.umask(0o077)
    print(json.dumps(experiment(), sort_keys=True))
