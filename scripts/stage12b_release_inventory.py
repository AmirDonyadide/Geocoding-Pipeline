"""Reproduce the native B source list from a local commit. No deployment or grant."""

from __future__ import annotations

import argparse
import hashlib
from io import BytesIO
from pathlib import Path
import re
import subprocess
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path[:0] = [str(ROOT / name) for name in ("src", "scripts")]

import stage12_ra_g1_environment_launch as launch  # noqa: E402
import stage12_ra_g1_native as native  # noqa: E402
from safe_geocoding_pipeline.preprocessing.stages import (  # noqa: E402
    s12_ra_g1_accounting as accounting,
)

FIXED = frozenset(
    (
        *native.ROLES,
        *native.DOCS,
        *launch.DIRECT_CONSUMER_PATHS,
        native.B_SHELL,
        "pyproject.toml",
        "src/safe_geocoding_pipeline/__init__.py",
    )
)


def _git(*args: str, data: bytes = b"") -> bytes:
    return subprocess.check_output(
        ["git", "--no-replace-objects", "--no-lazy-fetch", *args], cwd=ROOT, input=data
    )


def _selection(listing: bytes) -> dict[str, tuple[bytes, int]]:
    """Match the native clean-export selector without walking the local filesystem."""
    selected = {}
    for entry in listing.removesuffix(b"\0").split(b"\0"):
        meta, raw = entry.split(b"\t", 1)
        path = raw.decode("utf-8")
        if not (
            path in FIXED
            or path.startswith("src/")
            and path.endswith(".py")
            or re.fullmatch(r"docs/scientific_assets/[^/]+\.json", path)
        ):
            continue
        mode, kind, oid, size = meta.split()
        if (
            mode not in (b"100644", b"100755")
            or kind != b"blob"
            or path in selected
            or not re.fullmatch(b"[0-9a-f]{40}", oid)
            or not 0 <= int(size) <= 4 * native.M
        ):
            raise ValueError("Invalid native source entry")
        selected[path] = (oid, int(size))
    if (
        not FIXED <= selected.keys()
        or len(selected) > 2048
        or sum(size for _, size in selected.values()) > 64 * native.M
    ):
        raise ValueError("Incomplete or oversized native selection")
    return dict(sorted(selected.items()))


def inventory(revision: str) -> dict[str, Any]:
    """Read only committed objects, with no staging, checkout or network fallback."""
    if (
        not re.fullmatch("[0-9a-f]{40}", revision)
        or _git("rev-parse", "HEAD").strip() != revision.encode()
    ):
        raise ValueError("Use the full commit at HEAD")
    tree = _git("rev-parse", revision + "^{tree}").decode().strip()
    selected = _selection(
        _git(
            "ls-tree",
            "-rlz",
            tree,
            "--",
            "src",
            "docs",
            "scripts",
            "cluster",
            "pyproject.toml",
        )
    )
    ids = b"".join(oid + b"\n" for oid, _ in selected.values())
    stream = BytesIO(_git("cat-file", "--batch", data=ids))
    rows = []
    for path, (oid, size) in selected.items():
        if stream.readline() != oid + b" blob " + str(size).encode() + b"\n":
            raise ValueError("Incorrect Git object or length")
        blob = stream.read(size)
        if len(blob) != size or stream.read(1) != b"\n":
            raise ValueError("Truncated Git object")
        rows.append(
            dict(path=path, bytes=size, sha256=hashlib.sha256(blob).hexdigest())
        )
    if stream.read(1):
        raise ValueError("Unexpected Git objects")
    sources = accounting.validate_sources(rows)
    return dict(
        scope="OFFLINE_SOURCE_REVIEW_ONLY",
        revision=revision,
        tree=tree,
        source_inventory_sha256=accounting.digest(sources),
        files=len(sources),
        logical_bytes=sum(r["bytes"] for r in sources),
        sources=sources,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--revision", required=True, help="Full SHA-1 of the reviewed checkout"
    )
    parser.add_argument(
        "--expect-sha256", help="Independent pin for the entire review JSON"
    )
    args = parser.parse_args()
    raw = accounting.canonical(inventory(args.revision))
    if (
        args.expect_sha256 is not None
        and hashlib.sha256(raw).hexdigest() != args.expect_sha256
    ):
        parser.error("Review digest mismatch")
    sys.stdout.buffer.write(raw)


if __name__ == "__main__":
    main()
