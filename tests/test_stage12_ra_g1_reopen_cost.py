"""Exercise direct codec readers on bounded fictional originals under denied networking."""

from __future__ import annotations
from typing import Any, cast
import stage12_ra_g1_terminal_parent
from pathlib import Path
import os

import pytest

from test_stage12_native_post_costs import role
from test_stage12_direct_recovery import case, exported, recover, put
import stage12_ra_g1_direct_recovery as direct
import stage12_ra_g1_terminal_collect as tc
import stage12_ra_g1_resource_proof as r5


def test_exact_two_root_reopen_and_publication_interruption(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, plan = case(tmp_path)
    plan.update(purpose="POST_B", originals=plan["originals"][:1])
    plan["software"]["source_git_sha"] = plan["originals"][0]["source_git_sha"]
    plan["original_workload"]["required_for_B_acceptance"] = True
    template = plan["selection_template"]
    template.update(
        roots=template["roots"][:2], external_files=[], required_logs=template["required_logs"][:2]
    )
    for name in ("first64", "deep32_size40", "controls8", "malformed"):
        directory = root / "allocation" / name
        directory.mkdir(mode=0o700)
        put(directory / "invented", b"TEST_ONLY, no workload")
    # Force more than one generation without creating a real workload.
    template["limits"]["sort_records"] = 4
    code, _, err = exported(root, plan)
    assert code == 0, err
    proof = recover(root, plan, monkeypatch)
    assert not proof["workload_verification"]["complete"]
    seen = []
    original = direct._ReadBudget.read

    def meter(self: Any, fd: int, amount: int) -> Any:
        result = original(self, fd, amount)
        seen.append((len(result), amount))
        return result

    monkeypatch.setattr(direct._ReadBudget, "read", meter)
    record = direct.reopen_recovery(
        plan, proof, root / "local", root / "readback", offline=True, test_root=root
    )
    assert record["complete_mirror_rehashed"] and record["native_or_scientific_acceptance"] is False
    size = len(tc.canonical(record))
    assert record["read_calls"] + 2 == len(seen)
    assert record["counters"]["read_bytes"] + size == sum(x for x, _ in seen)
    print(
        "SCALED REOPEN", record["summary"], record["counters"], len(seen), sum(x for x, _ in seen)
    )
    assert len(list((root / "readback").glob("reopen.g*.jsonl"))) > 1

    # A failed result readback must leave both originals and a failed operation.
    target = root / "interrupted"
    original_read = stage12_ra_g1_terminal_parent.read_original

    def interrupt(path: Path, *args: Any, **kwargs: Any) -> Any:
        raw = original_read(path, *args, **kwargs)
        if path == target / "DIRECT_REOPEN.record":
            raise InterruptedError("TEST_ONLY")
        return raw

    monkeypatch.setattr(stage12_ra_g1_terminal_parent, "read_original", interrupt)
    with pytest.raises(InterruptedError):
        direct.reopen_recovery(plan, proof, root / "local", target, offline=True, test_root=root)
    final = target / "DIRECT_REOPEN.record"
    incomplete = target / "DIRECT_REOPEN_INCOMPLETE.record"
    assert final.is_file() and tc.parse(incomplete.read_bytes())["status"] == "INCOMPLETE"
    price = r5.publication_suffix("reopen", final.stat().st_size, incomplete.stat().st_size)
    assert price["creations"] == 2 and price["write_bytes"] == sum(
        p.stat().st_size for p in (final, incomplete)
    )
    print("INTERRUPTED REOPEN", price)


def test_source_and_mirror_short_reads_exhaust_at_same_stop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from hashlib import sha256

    root = tmp_path.resolve()
    data = b"abcdef"
    path = root / "original"
    put(path, data)

    def readshort(fd: int, n: int) -> Any:
        return original(fd, min(n, 2))

    original = os.read
    monkeypatch.setattr(os, "read", readshort)
    for remaining in (4, 3):
        for kind in ("source", "mirror"):
            r = role()
            r.budget.read_calls = 131072 - remaining

            def check() -> Any:
                if kind == "source":
                    return stage12_ra_g1_terminal_parent.source_hash(path, sha256(data).hexdigest(), r)
                parent = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
                fd = os.open(path, os.O_RDONLY)
                try:
                    return tc.hash_fd(fd, parent, path.name, path.stat(), r.budget)
                finally:
                    os.close(fd)
                    os.close(parent)

            if remaining == 4:
                check()
            else:
                with pytest.raises(RuntimeError, match="DIRECT_PROOF"):
                    check()
            assert r.read_calls == 131072 and r.read_bytes == 6


@pytest.mark.parametrize("name,limit", [("export", 65536), ("transfer", 2**20), ("reopen", 65536)])
def test_both_suffixes(name: str, limit: int) -> None:
    price = r5.publication_suffix(name, limit, 2048)
    assert price["read_bytes"] == limit + 1 and price["write_bytes"] == limit + 2048
    for bad in (None, 0, limit + 1):
        with pytest.raises(RuntimeError, match="R5_SUFFIX"):
            r5.publication_suffix(name, cast(Any, bad), 2048)
    with pytest.raises(RuntimeError, match="R5_SUFFIX"):
        r5.publication_suffix(name, limit, None)


def test_uncertain_supplemental_source_can_consume_all_64_calls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, plan = case(tmp_path)
    r = role()
    original = os.read
    rows = plan["software"]["consumer_inventory"]
    mandatory = sum((row["bytes"] + 65535) // 65536 + 1 for row in rows)

    def growth(fd: int, size: int) -> Any:
        if r.read_calls > mandatory:
            assert size == 65536
            return b"x" * size
        return original(fd, size)

    monkeypatch.setattr(os, "read", growth)
    descriptor = direct._source_map(plan, r)
    assert descriptor.preparation_uncertain
    assert r.read_calls == mandatory + 64
    assert r.read_bytes == sum(row["bytes"] for row in rows) + 64 * 65536
