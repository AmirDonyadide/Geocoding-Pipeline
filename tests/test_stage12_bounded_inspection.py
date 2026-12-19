"""One read budget across direct reopening and independent content inspection."""

from __future__ import annotations
from typing import Any, cast
import stage12_ra_g1_terminal_parent
from pathlib import Path
import os
from types import SimpleNamespace

import pytest

import stage12_ra_g1_batch_post as post
from stage12_ra_g1_batch import Batch, CAN, digest
from test_stage12_direct_recovery import case, exported, recover
import stage12_ra_g1_direct_recovery as direct
import stage12_ra_g1_terminal_collect as tc


def test_last_marker_reserves_readback_including_eof(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tmp_path.chmod(0o700)
    batch = SimpleNamespace(ledger=tmp_path, review=SimpleNamespace(package="a" * 64))
    batch.spend = lambda *args: Batch.spend(cast(Batch, batch), *args)
    summary = {"offline": "TEST_ONLY_INVENTED"}
    raw = CAN(
        dict(package=batch.review.package, role="inspected", value=digest(summary))
    )
    size = len(raw)
    for calls, amount in ((131072, 0), (131072 - size, 0), (0, 4 * 2**30)):
        with pytest.raises(ValueError, match="READ_BUDGET"):
            post.publish_inspection(
                batch, summary, dict(read_calls=calls, returned_bytes=amount)
            )
        assert not (tmp_path / "inspected").exists()
    original = os.read
    monkeypatch.setattr(os, "read", lambda fd, n: original(fd, min(n, 1)))
    with post.inspection_reads(
        dict(read_bytes=0, read_calls=0), lambda: None
    ) as counts:
        counts["read_calls"] = 131072 - size - 1
        post.publish_inspection(batch, summary, counts)
        assert counts["returned_bytes"] == size and counts["read_calls"] == 131072
    assert (tmp_path / "inspected").read_bytes() == raw


def test_guard_stops_before_read_beyond_remaining_calls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    p = tmp_path / "original"
    p.write_bytes(b"abc")
    fd = os.open(p, os.O_RDONLY)
    original = os.read
    seen = []

    def short(fd: int, amount: int) -> Any:
        seen.append(amount)
        return original(fd, min(amount, 1))

    monkeypatch.setattr(os, "read", short)
    try:
        usage = dict(read_calls=131069, read_bytes=0)
        with post.inspection_reads(usage, lambda: None) as counts:
            assert os.read(fd, 3) == b"a"
            assert os.read(fd, 2) == b"b"
            assert os.read(fd, 1) == b"c"
            with pytest.raises(ValueError, match="READ_BUDGET"):
                os.read(fd, 1)
        assert seen == [3, 2, 1]
        assert counts["returned_bytes"] == 3
        assert original(fd, 1) == b""
    finally:
        os.close(fd)


def test_guard_includes_requested_bytes_before_io(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    p = tmp_path / "original"
    p.write_bytes(b"abc")
    fd = os.open(p, os.O_RDONLY)
    original = os.read
    seen = []

    def measured(fd: int, amount: int) -> Any:
        seen.append(amount)
        return original(fd, amount)

    monkeypatch.setattr(os, "read", measured)
    try:
        usage = dict(read_calls=0, read_bytes=4 * 2**30 - 2)
        with post.inspection_reads(usage, lambda: None) as counts:
            assert os.read(fd, 1) == b"a"
            with pytest.raises(ValueError, match="READ_BUDGET"):
                os.read(fd, 2)
        assert seen == [1]
        assert counts["returned_bytes"] == 1
    finally:
        os.close(fd)


@pytest.mark.parametrize(
    "bad",
    [
        dict(read_calls=True, read_bytes=0),
        dict(read_calls=131073, read_bytes=0),
        dict(read_calls=0, read_bytes=-1),
    ],
)
def test_guard_rejects_bad_inherited_usage(bad: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="READ_BUDGET"):
        post.inspection_reads(bad, lambda: None)


def test_reopen_usage_includes_publication_eof_and_failed_readback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, plan = case(tmp_path)
    code, _, err = exported(root, plan)
    assert code == 0, err
    proof = recover(root, plan, monkeypatch)
    measured = []
    original = direct._ReadBudget.read

    def meter(self: Any, fd: int, amount: int) -> Any:
        result = original(self, fd, amount)
        measured.append(len(result))
        return result

    monkeypatch.setattr(direct._ReadBudget, "read", meter)
    with post.inspection_reads(dict(read_bytes=0, read_calls=0), lambda: None) as usage:
        result = direct.reopen_recovery(
            plan, proof, root / "local", root / "review", offline=True, test_root=root
        )
    assert usage == dict(read_calls=len(measured), returned_bytes=sum(measured))
    assert usage["read_calls"] > result["read_calls"]
    assert usage["returned_bytes"] == result["counters"]["read_bytes"] + len(
        tc.canonical(result)
    )
    assert tc.parse((root / "review/DIRECT_REOPEN.record").read_bytes()) == result
    before = len(measured)
    original_read = stage12_ra_g1_terminal_parent.read_original

    def interrupted(path: Path, *args: Any, **kwargs: Any) -> Any:
        raw = original_read(path, *args, **kwargs)
        if path.name == "DIRECT_REOPEN.record":
            raise InterruptedError("TEST_ONLY")
        return raw

    monkeypatch.setattr(stage12_ra_g1_terminal_parent, "read_original", interrupted)
    with post.inspection_reads(
        dict(read_bytes=0, read_calls=0), lambda: None
    ) as failed:
        with pytest.raises(InterruptedError):
            direct.reopen_recovery(
                plan,
                proof,
                root / "local",
                root / "failed",
                offline=True,
                test_root=root,
            )
    assert failed == dict(
        read_calls=len(measured) - before, returned_bytes=sum(measured[before:])
    )
    assert (root / "failed/DIRECT_REOPEN_INCOMPLETE.record").is_file()


def test_same_size_export_log_change_after_capture_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, plan = case(tmp_path)
    code, _, err = exported(root, plan)
    assert code == 0, err
    proof = recover(root, plan, monkeypatch)
    log = root / "local/artifacts/export_stdout.original"
    raw = log.read_bytes()
    assert raw
    log.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
    with pytest.raises(RuntimeError, match="DIRECT_PROOF"):
        direct.reopen_recovery(
            plan, proof, root / "local", root / "review", offline=True, test_root=root
        )
    assert not (root / "review/DIRECT_REOPEN.record").exists()
