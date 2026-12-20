"""Compare both fresh readers on the exact same invented Stage 12B receipts."""

from pathlib import Path
from typing import Any

import pytest

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_audit as audit,
    s12_b2_contract as contract,
    s12_paged_history as history,
    s12_public_history as original,
    s12_public_journal as journal,
    s12_retrieval_contract as c,
    s12_storage as io,
)
from stage12_b2_synthetic import World, offline as offline
from test_stage12_paged_history import _baseline_bucket, limits


@pytest.mark.parametrize("size", [1, 4, 64])
def test_walk_and_chain_preserve_posix_names_and_caps(
    tmp_path: Path, size: int
) -> None:
    root = tmp_path / "segment-β"
    root.mkdir(mode=0o700)
    for subdir in ("events", "A", "A.json", "Ö", "test.dir", "Ω"):
        (root / subdir).mkdir(mode=0o700)
        for i in range(1, 8):
            path = (
                root / subdir / (f"{i:020d}.json" if subdir == "events" else f"{i}.Å")
            )
            io.write(path, b"x")
    (root / "A" / "nested").mkdir(mode=0o700)
    io.write(root / "A" / "nested" / "payload", b"depth two")
    paths = [root, *sorted(root.rglob("*"))]
    expected = [p.relative_to(root).as_posix() if p != root else "" for p in paths]
    settings = limits(page_entries=size)
    assert [name for name, _, _ in history.ordered(root, settings)] == expected
    for parent in (root, tmp_path):
        view = history.ChainFresh(parent, lambda: iter((root,)), limits=settings)
        assert [name for name, _, _ in view._chain_members()] == [
            p.relative_to(parent).as_posix() for p in paths
        ]
    with pytest.raises(c.Stage12Error, match="S12_PUBLIC_HISTORY_LIMIT"):
        list(history.ordered(root, {**settings, "maximum_depth": 1}))


def test_only_canonical_direct_attempt_files_are_grouped(tmp_path: Path) -> None:
    scope = history.Fresh(tmp_path, limits=limits(page_entries=64))
    for work in (1, 23, 2**64 - 1):
        for ordinal in range(1, 6):
            name = f"attempts/{work:020d}_{ordinal:02d}"
            assert history._b2_page_key(name, 64, chain=False)
            assert scope._bucket(f"{name}/core.json") == scope._bucket(
                f"{name}/receipt.json"
            )
    for parent in (
        "attempts/1_01",
        "attempts/00000000000000000000_01",
        "attempts/18446744073709551616_01",
        "attempts/00000000000000000001_06",
        "attempts/00000000000000000001_00",
        "attempts/00000000000000000001_1",
        "attempts/" + "۰" * 19 + "۱_01",
        "other/00000000000000000001_01",
        "attempts/00000000000000000001_01/child",
        "archive/attempts/00000000000000000001_01",
    ):
        assert history._b2_page_key(parent, 64, chain=False) is None
        name = f"{parent}/receipt.json"
        assert scope._bucket(name) == _baseline_bucket(scope, name)


def reader(root: Path, chain: bool, size: int, **kwargs: Any) -> history.Fresh:
    selected = limits(page_entries=size)
    if chain:
        return history.ChainFresh(
            root.parent, lambda: iter((root,)), limits=selected, **kwargs
        )
    return history.Fresh(root, limits=selected, **kwargs)


@pytest.mark.parametrize("chain", [False, True])
def test_same_sealed_scientific_evidence_fewer_page_fills(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, chain: bool
) -> None:
    world = World(tmp_path, count=4)
    root = tmp_path / "segment"
    try:
        report, inputs = world.run()
        assert report["report_complete"]
        evidence = []
        fills = []
        for baseline in (True, False):
            with monkeypatch.context() as patch:
                if baseline:
                    patch.setattr(history.Fresh, "_bucket", _baseline_bucket)
                current = reader(root, chain, 64)
                snapshot = current._snapshot
                misses = 0

                def counted(target: str | None = None) -> Any:
                    nonlocal misses
                    if target is not None and "attempts/" in target:
                        misses += 1
                    return snapshot(target)

                patch.setattr(current, "_snapshot", counted)
                rows = []
                with current:
                    for work in inputs[-1]:
                        directory = root / "attempts" / f"{work['work_id']:020d}_01"
                        receipt, projection, raw = audit.reopen(
                            directory, **world.rules.kwargs()
                        )
                        assert len(projection.candidates) == 2
                        rows.append(
                            (
                                io.read(directory / "work.json"),
                                io.read(directory / "receipt.json"),
                                receipt,
                                raw,
                                [
                                    contract.row_bytes("request_candidate", row)
                                    for row in projection.candidates
                                ],
                            )
                        )
                        assert len(current.page) <= 64
                assert current.state == "VERIFIED" and not io.has_read_view()
                evidence.append(rows)
                fills.append(misses)
        assert evidence[0] == evidence[1]
        assert 0 < fills[1] < fills[0]
    finally:
        world.catalog.close()


@pytest.mark.parametrize("chain", [False, True])
@pytest.mark.parametrize(
    "failure", ["change", "remove", "replacement", "extra", "interrupt"]
)
def test_grouped_page_cannot_hide_changes_or_expiry(
    tmp_path: Path, chain: bool, failure: str
) -> None:
    root = tmp_path / "segment"
    attempt = root / "attempts" / f"{1:020d}_01"
    for path in (root, root / "attempts", attempt):
        io.reserve(path)
    first, second = attempt / "core.json", attempt / "receipt.json"
    io.write(first, b"core")
    io.write(second, b"sealed")
    expired = False

    def check() -> None:
        if expired:
            raise TimeoutError("SYNTHETIC_DEADLINE")

    current = reader(root, chain, 64, check=check)
    with pytest.raises(
        TimeoutError if failure == "interrupt" else (c.Stage12Error, OSError)
    ):
        with current:
            assert io.read(first) == b"core"
            assert any(row[0].endswith("/receipt.json") for row in current.page)
            if failure == "change":
                second.write_bytes(b"edited")
            elif failure == "remove":
                second.unlink()
            elif failure == "replacement":
                replacement = tmp_path / "copy"
                io.write(replacement, b"sealed")
                replacement.replace(second)
            elif failure == "extra":
                io.write(attempt / "unexpected.json", b"x")
            else:
                expired = True
            io.read(second)
    assert current.state == "INVALID"
    assert not io.has_read_view() and original._backing == 0


@pytest.mark.parametrize("size", [1, 4, 64, 512])
def test_retry_and_predecessor_bytes_stay_separate(tmp_path: Path, size: int) -> None:
    roots = (tmp_path / "first", tmp_path / "second")
    expected = {}
    for root in roots:
        io.reserve(root)
        io.reserve(root / "attempts")
        for ordinal in (1, 2):
            attempt = root / "attempts" / f"{1:020d}_{ordinal:02d}"
            io.reserve(attempt)
            for i in range(6):
                path = attempt / f"part{i}"
                expected[path] = path.relative_to(tmp_path).as_posix().encode()
                io.write(path, expected[path])
    with history.ChainFresh(
        tmp_path, lambda: iter(roots), limits=limits(page_entries=size)
    ) as active:
        for path in reversed(expected):
            assert io.read(path) == expected[path]
            assert len(active.page) <= size
    assert active.state == "VERIFIED"


@pytest.mark.parametrize("chain,buckets", [(False, 10), (True, 7)])
def test_first_attempt_groups_do_not_evict_each_other(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, chain: bool, buckets: int
) -> None:
    # Under the old hash, nonadjacent groups share a bucket at these sizes.
    root = tmp_path / "segment"
    io.reserve(root)
    io.reserve(root / "attempts")
    paths = []
    for work in range(1, 21):
        attempt = root / "attempts" / f"{work:020d}_01"
        io.reserve(attempt)
        for part in range(11):
            path = attempt / f"part{part:02d}"
            io.write(path, f"{work}/{part}".encode())
            paths.append(path)

    def hashed(self: history.Fresh, name: str) -> int:
        parent = name.rpartition("/")[0]
        if "attempts/" in parent:
            base, _, attempt = parent.rpartition("/")
            name = f"{base}/{(int(attempt[:20]) - 1) // 5}_01"
        return int(_baseline_bucket(self, name))

    observed = []
    fills = []
    for previous in (True, False):
        with monkeypatch.context() as patch:
            if previous:
                patch.setattr(history.Fresh, "_bucket", hashed)
            current = reader(root, chain, 64)
            current.limits["maximum_entries"] = buckets * 64
            snapshot = current._snapshot
            misses = 0

            def count(target: str | None = None) -> Any:
                nonlocal misses
                misses += int(target is not None)
                return snapshot(target)

            patch.setattr(current, "_snapshot", count)
            with current:
                observed.append([io.read(path) for path in paths])
                assert len(current.page) <= 64
            assert current.state == "VERIFIED"
            fills.append(misses)
    assert observed[0] == observed[1] == [path.read_bytes() for path in paths]
    assert fills[0] > fills[1] == 4


def test_storage_scan_counts_every_regular_file_and_rejects_aliases(
    tmp_path: Path,
) -> None:
    folder = tmp_path / "attempts"
    io.reserve(folder)
    io.write(folder / "payload", b"evidence")
    io.write(tmp_path / "root", b"abc")
    assert journal.tree_bytes(tmp_path) == 11
    assert journal.tree_bytes(tmp_path, exclude_file=lambda p: p.parent == folder) == 3
    (folder / "alias").hardlink_to(folder / "payload")
    with pytest.raises(c.Stage12Error):
        journal.tree_bytes(tmp_path)
