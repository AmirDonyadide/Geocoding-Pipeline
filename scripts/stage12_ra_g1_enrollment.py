"""External v2 enrollment. This module has no writer, key or CLI override.

The current data-only record is part of the trusted runtime installation.
It must be provisioned independently of the caller and the package. Replace
atomically to attach the dependent plan. Remove to withdraw authorization.
"""
from __future__ import annotations

import os
from pathlib import Path
import stat
import sys
import time
from typing import Any, TypedDict, Unpack

import stage12_ra_g1_native as n
from stage12_ra_g1_native import allocation as a, digest, need


DENIED = "RA_G1_NATIVE_RELEASE_UNISSUED"
DOMAIN = "stage12_b_native_controlled_release_1"
# macOS /etc is a symlink. Never follow links in the trusted chain.
_CURRENT = (
    Path("/private/etc" if sys.platform == "darwin" else "/etc")
    / "safe-geocoding/stage12-b.current"
)
# Optional reviewed installation setting: (absolute canonical path, publisher UID).
# Provision this in the source release, then re-pin its inventory and revision.
# No environment variable, command argument or caller binding selects a channel.
SITE_RELEASE_CHANNEL: tuple[str, int] | None = None
_LIMIT = 8192
HEAD_READ = _LIMIT + 1
_snapshot = None


class ReleaseBindings(TypedDict, total=False):
    """Caller-supplied evidence. The installed record, clock and actor stay local."""

    selection: dict[str, Any]
    gate: dict[str, Any]
    plan: dict[str, Any]
    resource: dict[str, Any]
    controller: dict[str, Any]
    worker: tuple[str, str, str]
    root: str | Path
    clock: dict[str, Any]
    node: bool
    export_entry: int
    submitting: bool
    publication: dict[str, Any]


def _channel() -> tuple[Path, int | None]:
    configured = SITE_RELEASE_CHANNEL
    if configured is None:
        return _CURRENT, None
    need(
        type(configured) is tuple
        and len(configured) == 2
        and type(configured[0]) is str
        and type(configured[1]) is int
        and configured[1] >= 0,
        DENIED,
    )
    path, publisher = Path(configured[0]), configured[1]
    need(
        path.is_absolute()
        and path.anchor == "/"
        and "\x00" not in configured[0]
        and str(path) == configured[0]
        and ".." not in path.parts
        and path.name not in ("", ".", ".."),
        DENIED,
    )
    return path, publisher


def _identity() -> tuple[int, ...]:
    # A system-delegated application directory may have an independent
    # non-root owner. The controller cannot install, edit or replace the head.
    current, installed_publisher = _channel()
    publisher = current.parent.lstat().st_uid
    need(
        publisher != os.geteuid()
        and (installed_publisher is None or publisher == installed_publisher),
        DENIED,
    )
    for parent in current.parents:
        st = parent.lstat()
        need(
            stat.S_ISDIR(st.st_mode)
            and (
                st.st_uid == publisher
                if parent == current.parent
                else st.st_uid
                in ({0, publisher} if installed_publisher is not None else {0})
            )
            and not st.st_mode & 0o022,
            DENIED,
        )
        need(not os.access(parent, os.W_OK), DENIED)
    st = current.lstat()
    need(
        stat.S_ISREG(st.st_mode)
        and st.st_uid == publisher
        and st.st_nlink == 1
        and not st.st_mode & 0o022
        and not os.access(current, os.W_OK)
        and 0 < st.st_size <= _LIMIT,
        DENIED,
    )
    return _key(st)


def _key(st: os.stat_result) -> tuple[int, ...]:
    return st.st_dev, st.st_ino, st.st_ctime_ns, st.st_mtime_ns, st.st_size


def _installed() -> bytes:
    # One bounded read per role process, before worker isolation. Subsequent
    # gates recheck identity. A changed head invalidates this entire process.
    global _snapshot
    current, publisher = _channel()
    channel = (str(current), publisher)
    key = _identity()
    if _snapshot is None:
        fd = os.open(current, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            need(_key(os.fstat(fd)) == key, DENIED)
            raw = os.read(fd, key[-1] + 1)
            need(
                len(raw) == key[-1] and _key(os.fstat(fd)) == key == _identity(), DENIED
            )
        finally:
            os.close(fd)
        _snapshot = (channel, key, raw)
    need(_snapshot[:2] == (channel, key), DENIED)
    return _snapshot[2]


def ledger(root: str | Path) -> str:
    root = Path(root)
    st = root.lstat()
    need(
        root.is_absolute()
        and root.resolve(strict=True) == root
        and stat.S_ISDIR(st.st_mode)
        and st.st_uid == os.geteuid()
        and stat.S_IMODE(st.st_mode) == 0o700,
        DENIED,
    )
    return digest([str(root), st.st_dev, st.st_ino, st.st_uid])


def selection_pins(s: dict[str, Any]) -> dict[str, Any]:
    from stage12_ra_g1_direct_recovery import DIRECT_CONSUMER_PATHS, consumer_digest

    need(n.queued(s), DENIED)
    rows = s["source_files"]
    names = [r["path"] for r in rows]
    need(names == sorted(set(names)) and set(n.ROLES) <= set(names), DENIED)
    return dict(
        source=s["source_sha"],
        selection=digest(s),
        intent=s["intent_id"],
        inventory=digest(rows),
        resource=s["resource_selection_sha256"],
        review=s["records"]["software_review"],
        roles=digest([r for r in rows if r["path"] in n.ROLES]),
        consumers=consumer_digest(
            [r for r in rows if r["path"] in DIRECT_CONSUMER_PATHS]
        ),
    )


def workload() -> str:
    return digest(
        dict(
            scope=a.SCOPE,
            selector=n.queue_terms(),
            clocks=n.QUEUE,
            phases=["first64", "deep32_size40", "controls8", "malformed"],
            expected=106,
            maximum=107,
            services=0,
            acquisition_ms=100,
        )
    )


def verify(
    raw: bytes,
    domain: str,
    at: int,
    *,
    selection: dict[str, Any] | None = None,
    gate: dict[str, Any] | None = None,
    plan: dict[str, Any] | None = None,
    resource: dict[str, Any] | None = None,
    controller: dict[str, Any] | None = None,
    worker: tuple[str, str, str] | None = None,
    root: str | Path | None = None,
    clock: dict[str, Any] | None = None,
    actor: int | None = None,
    node: bool = False,
    export_entry: int | None = None,
    submitting: bool = False,
    publication: dict[str, Any] | None = None,
) -> str:
    """Pure evidence join. Only require() sources current operational authority."""
    need(type(raw) is bytes and 0 < len(raw) <= _LIMIT, DENIED)
    head = a.parse(raw)
    need(
        set(head) == {"domain", "state", "parent", "dependent", "endorsement"}
        and head["domain"] == domain
        and head["state"] == "AUTHORIZED_ONCE",
        DENIED,
    )
    p = head["parent"]
    hashes = set(
        "selection intent inventory resource review roles consumers gate workload ledger "
        "owner independent compatibility controller reviewer grant_nonce".split()
    )
    need(
        set(p)
        == hashes | {"tree", "source", "uid", "controller_uid", "valid", "error_ns"}
        and all(a.h(p[k]) for k in hashes)
        and a.h(p["source"], 40)
        and a.h(p["tree"], 40)
        and all(
            type(p[k]) is int and p[k] > 0
            for k in ("uid", "controller_uid", "error_ns")
        )
        and p["workload"] == workload()
        and p["controller"] == digest([p["controller_uid"], p["ledger"]])
        and p["reviewer"] != p["controller"]
        and p["independent"] != p["owner"]
        and a.h(p["grant_nonce"][:32], 32),
        DENIED,
    )
    err = p["error_ns"]
    n.interval([at - err, at + err], p["valid"])
    if node:
        need(actor == p["uid"], DENIED)
        if plan is not None:
            need(type(export_entry) is int and export_entry <= at, DENIED)
            for instant in (export_entry, at):
                n.interval([instant - err, instant + err], p["valid"], 2820)
    if submitting or worker is not None or (node and plan is None):
        need(head["dependent"] is None, DENIED)
    if selection is not None:
        n.check_terms(selection, p["valid"])
        need(all(p[k] == v for k, v in selection_pins(selection).items()), DENIED)
    if gate is not None:
        need(
            digest(gate) == p["gate"]
            and gate["source_tree"] == p["tree"]
            and gate["owner_authority_sha256"] == p["owner"]
            and gate["gate_review_sha256"] == p["independent"]
            and digest(gate["direct_recovery_consumer_compatibility"])
            == p["compatibility"]
            and gate["window"]["grant_nonce"] == p["grant_nonce"]
            and gate["window"]["uncertainty_ns"] == err
            and gate["window"]["overhead_ns"] == p["valid"][2],
            DENIED,
        )
    if controller is not None:
        root, clock = controller["root"], controller["clock"]
        need(controller["uid"] == p["uid"], DENIED)
    if root is not None:
        need(actor == p["controller_uid"] and ledger(root) == p["ledger"], DENIED)
    if clock is not None:
        need(
            clock
            == dict(
                valid=p["valid"],
                uncertainty_ns=err,
                gate_sha256=p["gate"],
                grant_nonce=p["grant_nonce"],
                queue_policy_sha256=digest(n.QUEUE),
            ),
            DENIED,
        )
    if resource is not None:
        need(
            digest(resource) == p["resource"]
            and resource["rep_admin_budget_adoption_sha256"] == digest(n.queue_terms()),
            DENIED,
        )
    if worker is not None:
        need(
            worker == (p["source"], p["selection"], p["gate"]) and actor == p["uid"],
            DENIED,
        )
    child = head["dependent"]
    if child is not None:
        need(
            set(child) == {"parent", "plan", "terminal", "job", "nonce"}
            and child["parent"] == digest(p)
            and a.h(child["plan"])
            and a.h(child["terminal"])
            and a.h(child["nonce"], 32)
            and child["nonce"] != p["grant_nonce"][:32]
            and type(child["job"]) is int
            and child["job"] > 0,
            DENIED,
        )
    if plan is not None:
        need(
            child is not None
            and digest(plan) == child["plan"]
            and plan["purpose"] == "POST_B"
            and plan["test_only"] is False
            and plan["nonce"] == child["nonce"]
            and plan["window_end_epoch_ns"] == p["valid"][1]
            and plan["software"]["inventory_sha256"] == p["consumers"]
            and plan["software"]["source_git_sha"] == p["source"]
            and plan["original_workload"]["selection_sha256"] == p["selection"]
            and plan["selection_template"]["source_uid"] == p["uid"]
            and plan["originals"]
            == [
                dict(
                    role="B",
                    job_id=child["job"],
                    source_git_sha=p["source"],
                    identity_kind="ALLOCATION_SELECTION",
                    identity_sha256=p["selection"],
                    terminal_sha256=child["terminal"],
                )
            ],
            DENIED,
        )
        assert child is not None
    # Outcome approval is necessarily later than the software approval.
    # A controller-supplied digest or reviewer label is never an endorsement.
    endorsed = head["endorsement"]
    if endorsed is not None:
        need(
            child is not None
            and set(endorsed) == {"reviewer", "dependent", "publication"}
            and endorsed["reviewer"] == p["reviewer"]
            and endorsed["dependent"] == digest(child)
            and a.h(endorsed["publication"]),
            DENIED,
        )
        assert child is not None
    if publication is None:
        need(endorsed is None, DENIED)
    else:
        need(
            plan is not None
            and endorsed is not None
            and endorsed["publication"] == digest(publication),
            DENIED,
        )
        assert plan is not None and endorsed is not None
    return digest(p)


def publication_pins(plan: dict[str, Any], proof: dict[str, Any], reopened: Any, review: dict[str, Any], report: Any, manifest: bytes, outcome: dict[str, Any]) -> dict[str, Any]:
    import hashlib

    need(
        all(
            type(raw) is bytes and 0 < len(raw) <= 4 * n.M for raw in (report, manifest)
        ),
        DENIED,
    )
    return dict(
        plan=digest(plan),
        recovery=digest(proof),
        inspection=digest(reopened),
        review=digest(review),
        report=hashlib.sha256(report).hexdigest(),
        manifest=hashlib.sha256(manifest).hexdigest(),
        outcome=digest(outcome),
    )


def charge(reader: Any) -> None:
    """One bounded head read per role, including one growth byte, even on a cache hit."""
    if hasattr(reader, "budget"):
        budget = reader.budget
        need(
            budget.maximum_calls is None or budget.read_calls < budget.maximum_calls,
            DENIED,
        )
        budget.read_calls += 1
        budget.claim("read_bytes", _LIMIT + 1)
    else:
        reader.check()
        need(
            reader.read_calls < 262144 and reader.read_bytes + _LIMIT + 1 <= 8 * 2**30,
            DENIED,
        )
        reader.read_calls += 1
        reader.read_bytes += _LIMIT + 1


def provisioned() -> None:
    """Metadata only until the role can charge the actual control read."""
    try:
        _identity()
    except (OSError, RuntimeError) as error:
        raise RuntimeError(DENIED) from error


def require(**bindings: Unpack[ReleaseBindings]) -> str:
    try:
        need(
            any(
                bindings.get(k) is not None
                for k in ("selection", "resource", "worker", "plan")
            ),
            DENIED,
        )
        raw = _installed()
        return verify(raw, DOMAIN, time.time_ns(), actor=os.geteuid(), **bindings)
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        IndexError,
        RuntimeError,
        OverflowError,
    ) as error:
        raise RuntimeError(DENIED) from error
