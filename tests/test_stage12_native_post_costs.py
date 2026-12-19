"""Direct codec costs on private invented files and a local pipe child."""

from __future__ import annotations
import stage12_ra_g1_direct_recovery
from pathlib import Path
from typing import Any
from copy import deepcopy
from types import SimpleNamespace
import time

import pytest

import stage12_ra_g1_terminal_collect
import stage12_ra_g1_terminal_parent
from test_stage12_ra_g1_native import S
import stage12_ra_g1_native_post as post


def role(**deltas: Any) -> Any:
    limits = dict(stage12_ra_g1_terminal_parent.PRACTICAL, **deltas)
    return stage12_ra_g1_direct_recovery.Role(
        SimpleNamespace(limits=limits, end_epoch=time.time_ns() + 60 * S),
        time.monotonic_ns(),
        time.time_ns() + 60 * S,
        review=True,
    )


def test_real_post_budget_and_failed_create(tmp_path: Path) -> None:
    r = role()
    budget = r.budget
    # The direct code never consumes the paired status_write reserve.
    r.claim(8 * 2**30 - 32768)
    with pytest.raises(Exception, match="WRITE_BYTES"):
        r.claim(1)
    assert budget.counts["write_bytes"] == 8 * 2**30 - 32768
    assert 3 * (budget.counts["write_bytes"] + 32768) == stage12_ra_g1_direct_recovery.POOL_BYTES
    budget.claim("creations", 140000 - 2)
    with pytest.raises(Exception, match="CREATIONS"):
        budget.claim("creations", 1)
    assert 3 * (budget.counts["creations"] + 2) == 420000 < stage12_ra_g1_direct_recovery.POOL_CREATIONS
    path = tmp_path.resolve() / "result"
    r = role()
    stage12_ra_g1_direct_recovery._write(path, b"x", r.budget)
    with pytest.raises(FileExistsError):
        stage12_ra_g1_direct_recovery._write(path, b"y", r.budget)
    assert r.budget.counts["creations"] == 2
    assert r.budget.counts["write_bytes"] == 1 and path.read_bytes() == b"x"


def test_reopen_minimum_and_exact_eof(tmp_path: Path) -> None:
    p = tmp_path.resolve() / "tiny"
    p.write_bytes(b"x")
    p.chmod(0o600)
    r = role()
    r.budget.read_calls = 131070
    assert stage12_ra_g1_terminal_parent.read_original(p, r, 1) == b"x" and r.read_calls == 131072
    r = role()
    r.budget.read_calls = 131071
    with pytest.raises(RuntimeError, match="DIRECT_PROOF"):
        stage12_ra_g1_terminal_parent.read_original(p, r, 1)
    assert r.read_calls == 131072 and r.read_bytes == 1
    r = role()
    r.budget.counts["read_bytes"] = 4 * 2**30 - 1
    with pytest.raises(Exception, match="READ_BYTES"):
        stage12_ra_g1_terminal_parent.read_original(p, r, 1)  # EOF needs one byte of request room
    assert r.read_bytes == 4 * 2**30


def test_direct_counter_snapshots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Existing TEST_ONLY real child, two local pipe transfers and verified copy.
    # This is deliberately incomplete scientific evidence.
    from test_stage12_direct_recovery import complete_fixture

    _, _, proof, review = complete_fixture(tmp_path, monkeypatch)
    assert proof["workload_verification"]["complete"] is False
    costs = post.publication_costs(proof, review)
    reopened = review["reopen"]
    print(
        "POST_PREFIXES",
        proof["export"]["counters"],
        proof["role_counters"],
        reopened["counters"],
        costs,
    )
    assert len(costs) == 3
    for target in ("export", "transfer", "independent"):
        for field in (
            "write_bytes",
            "operations",
            "creations",
            "read_bytes",
            "scanned_entries",
            "wire_bytes",
        ):
            bad, rv = deepcopy((proof, review))
            counter = {
                "export": bad["export"]["counters"],
                "transfer": bad["role_counters"],
                "independent": rv["reopen"]["counters"],
            }[target]
            counter[field] = bad["selection"]["limits"][field] + int(
                field in ("scanned_entries", "wire_bytes")
            )
            with pytest.raises(RuntimeError, match="NATIVE_POST"):
                post.publication_costs(bad, rv)
    for count in (0, -1, True, 131071):
        with pytest.raises(RuntimeError, match="NATIVE_POST"):
            post.publication_costs(proof, dict(review, reopen=dict(reopened, read_calls=count)))
    short = deepcopy(review)
    short["reopen"]["counters"]["read_bytes"] = 0
    with pytest.raises(RuntimeError, match="MIRROR"):
        post.publication_costs(proof, short)
    bad = deepcopy(proof)
    bad["archive_open"]["actual_read_calls"] = 1
    with pytest.raises(RuntimeError, match="READS"):
        post.publication_costs(bad, review)
    for key in ("creations", "wire_bytes", "scanned_entries", "write_bytes"):
        for role_index in range(3):
            bad, rv = deepcopy((proof, review))
            row = (bad["export"]["counters"], bad["role_counters"], rv["reopen"]["counters"])[
                role_index
            ]
            row[key] ^= 1
            with pytest.raises(RuntimeError, match="NATIVE_POST"):
                post.publication_costs(bad, rv)
    for name in ("transport_wire_bytes", "archive_open"):
        bad = deepcopy(proof)
        if name == "archive_open":
            bad[name]["actual_read_bytes"] -= 1
        else:
            bad[name] = sum(r["bytes"] for r in bad["transport"]["complete"]["files"])
        with pytest.raises(RuntimeError, match="NATIVE_POST"):
            post.publication_costs(bad, review)


def test_only_readers_are_in_scope(tmp_path: Path) -> None:
    # Identical private bytes in two files require two opens including both EOFs.
    r = role()
    for i in range(2):
        p = tmp_path.resolve() / str(i)
        p.write_bytes(b"x")
        p.chmod(0o600)
        assert stage12_ra_g1_terminal_parent.read_original(p, r, 1) == b"x"
    assert (r.read_calls, r.read_bytes) == (4, 2)


def test_manifest_and_copy_charges() -> None:
    """Fixed B cohort only. No credit for these calculated spare ceilings."""
    cap = stage12_ra_g1_terminal_parent.PRACTICAL
    n, m, p = cap["members"], cap["manifest_bytes"], cap["payload_bytes"]
    runs = (n + cap["sort_records"] - 1) // cap["sort_records"]
    files = [runs]
    while runs > 1:
        runs = (runs + cap["merge_fan_in"] - 1) // cap["merge_fan_in"]
        files.append(runs)
    assert files == [256, 16, 1]
    spills = sum(files)
    # Include the terminal record AND an incomplete record if its readback fails.
    creations = (3 * spills + 8, n + spills + 22, spills + 3)
    assert creations == (827, 131367, 276)
    assert max(creations) <= cap["creations"] - 2
    # Unchanged successful inputs. Three framed member streams, five controls.
    for kind in ("MEMBER", "ENTRY"):
        codec = stage12_ra_g1_terminal_collect.canonical
        assert len(codec(dict(kind=kind, entry={}))) - len(codec({})) + 4 <= 128
    archive = p + 3 * (m + 128 * n) + 5 * (cap["record_bytes"] + 4) + len(stage12_ra_g1_terminal_collect.FIFO_MAGIC)
    assert archive < cap["wire_bytes"]
    # One FIFO. Byte upper bounds on successful role paths, including final writes.
    small = 65536
    large = 2**20
    writes = (
        archive + 11 * m + 2 * small + large,
        2 * archive + 7 * m + p + cap["record_bytes"] + 6 * small + 2 * large,
        3 * m + small,
    )
    assert max(writes) <= cap["write_bytes"] - 32768
    # An envelope can fit byte and member limits yet fail the independent read stop.
    assert 65536 < n and 65536 * 2 >= 131072  # payload + EOF, before archive reads
    print("DIRECT_CEILINGS", dict(creations=creations, archive=archive, success_writes=writes))
