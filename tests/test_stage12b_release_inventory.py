"""Commit-only source review. No repository, site or service operations."""

from __future__ import annotations

import hashlib
from pathlib import Path
import sys

import pytest
import stage12b_release_inventory as review
import stage12_ra_g1_native as native
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_ra_g1_accounting as accounting,
)


REV = "1" * 40
TREE = b"2" * 40
FILES = sorted(review.FIXED | {"src/extra.py", "docs/scientific_assets/one.json"})
OID = b"3" * 40


def listing(paths: list[str]) -> bytes:
    return b"".join(
        b"100644 blob " + OID + b" 2\t" + path.encode() + b"\0" for path in paths
    )


def simulate(monkeypatch: pytest.MonkeyPatch, payload: bytes = b"ab") -> None:
    def git(*args: str, data: bytes = b"") -> bytes:
        if args == ("rev-parse", "HEAD"):
            return REV.encode()
        if args == ("rev-parse", REV + "^{tree}"):
            return TREE
        if args[:3] == ("ls-tree", "-rlz", TREE.decode()):
            return listing(["scripts/other.py", *reversed(FILES), "docs/other.json"])
        assert args == ("cat-file", "--batch")
        assert data == (OID + b"\n") * len(FILES)
        return (OID + b" blob 2\n" + payload + b"\n") * len(FILES)

    monkeypatch.setattr(review, "_git", git)


def test_native_inventory_and_external_pin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsysbinary: pytest.CaptureFixture[bytes],
) -> None:
    simulate(monkeypatch)
    report = review.inventory(REV)
    assert report["scope"] == "OFFLINE_SOURCE_REVIEW_ONLY"
    assert (report["revision"], report["tree"]) == (REV, TREE.decode())
    assert report["logical_bytes"] == 2 * len(FILES)
    assert [row["path"] for row in report["sources"]] == FILES
    base = tmp_path.resolve()
    for name in FILES:
        target = base / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"ab")
    assert (
        native.check_layout(base, report["sources"])
        == report["source_inventory_sha256"]
    )
    raw = accounting.canonical(report)
    pin = hashlib.sha256(raw).hexdigest()
    monkeypatch.setattr(
        sys, "argv", ["review", "--revision", REV, "--expect-sha256", pin]
    )
    review.main()
    assert capsysbinary.readouterr().out == raw
    simulate(monkeypatch, b"ac")
    with pytest.raises(SystemExit):
        review.main()
    assert not capsysbinary.readouterr().out


@pytest.mark.parametrize("rev", ["HEAD", "--help", "1" * 39, "a" * 40])
def test_revision_must_be_exact(monkeypatch: pytest.MonkeyPatch, rev: str) -> None:
    simulate(monkeypatch)
    with pytest.raises(ValueError, match="full commit"):
        review.inventory(rev)


@pytest.mark.parametrize("payload", [b"", b"x", b"xyz"])
def test_truncated_or_overlong(monkeypatch: pytest.MonkeyPatch, payload: bytes) -> None:
    simulate(monkeypatch, payload)
    with pytest.raises(ValueError):
        review.inventory(REV)


@pytest.mark.parametrize("fault", ["absent", "link", "duplicate", "oversize"])
def test_invalid_layout(fault: str) -> None:
    raw = listing(FILES)
    cases = {
        "absent": listing([p for p in FILES if p != native.POST_SHELL]),
        "link": raw.replace(b"100644", b"120000", 1),
        "duplicate": raw + listing(FILES[:1]),
        "oversize": raw.replace(b" 2\t", b" 4194305\t", 1),
    }
    with pytest.raises(ValueError):
        review._selection(cases[fault])
