"""Only fictional detached approvals. Never override the installation or site gate."""

from __future__ import annotations
import stage12_ra_g1_allocation
import json
import os
from pathlib import Path
import stat
import time
from types import SimpleNamespace
from typing import Any

import pytest

import stage12_ra_g1_enrollment as enrollment
from test_stage12_bounded_native import digest, S, Control, delivery
import stage12_ra_g1_native as n
from stage12_ra_g1_native import can
import stage12_ra_g1_bounded as b
from test_stage12_ra_g1_native import post_inputs, JOB, UID, stream, source_rows, ROOT

DOMAIN = "TEST_ONLY_NO_AUTHORITY"


Channel = tuple[Path, int, dict[Path, dict[str, int]], set[Path]]


@pytest.fixture
def installed_channel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Channel:
    """Invent publisher metadata only. Never provision an actual release."""
    root = tmp_path.resolve() / "application"
    root.mkdir()
    current = root / "current.record"
    current.write_bytes(b"fictional")
    publisher = os.geteuid() + 100000
    ancestors = set(current.parents)
    original = Path.lstat
    changed: dict[Path, dict[str, int]] = {}
    writable: set[Path] = set()

    def metadata(path: Path) -> SimpleNamespace:
        value = original(path)
        fields = {
            k: getattr(value, k)
            for k in (
                "st_mode",
                "st_uid",
                "st_nlink",
                "st_size",
                "st_dev",
                "st_ino",
                "st_ctime_ns",
                "st_mtime_ns",
            )
        }
        if path in ancestors or path == current:
            fields["st_uid"] = publisher if path == root or path == current else 0
            if not stat.S_ISLNK(fields["st_mode"]):
                fields["st_mode"] = (
                    (stat.S_IFDIR | 0o755)
                    if path in ancestors
                    else (stat.S_IFREG | 0o444)
                )
            fields.update(changed.get(path, {}))
        return SimpleNamespace(**fields)

    monkeypatch.setattr(Path, "lstat", metadata)
    monkeypatch.setattr(os, "access", lambda path, mode: path in writable)
    monkeypatch.setattr(enrollment, "SITE_RELEASE_CHANNEL", (str(current), publisher))
    monkeypatch.setattr(enrollment, "_snapshot", None)
    return current, publisher, changed, writable


def test_reviewed_installation_channel_and_cache(installed_channel: Channel) -> None:
    current, _, _, _ = installed_channel
    assert enrollment._installed() == b"fictional"
    assert enrollment._installed() == b"fictional"
    current.write_bytes(b"different")
    with pytest.raises(RuntimeError, match="UNISSUED"):
        enrollment._installed()


def test_channel_cannot_retarget_cached_read(
    installed_channel: Channel, monkeypatch: pytest.MonkeyPatch
) -> None:
    current, publisher, _, _ = installed_channel
    assert enrollment._installed() == b"fictional"
    identity = enrollment._identity()
    monkeypatch.setattr(enrollment, "_identity", lambda: identity)
    monkeypatch.setattr(
        enrollment,
        "SITE_RELEASE_CHANNEL",
        (str(current.parent / "old.record"), publisher),
    )
    with pytest.raises(RuntimeError, match="UNISSUED"):
        enrollment._installed()


@pytest.mark.parametrize(
    "change",
    [
        "publisher",
        "caller",
        "writable",
        "mode",
        "parent_owner",
        "parent_writable",
        "link",
        "empty",
        "large",
        "hardlink",
    ],
)
def test_channel_rejects_untrusted_storage(
    installed_channel: Channel, change: str
) -> None:
    current, publisher, changed, writable = installed_channel
    if change == "publisher":
        changed[current] = dict(st_uid=publisher + 1)
    elif change == "caller":
        changed[current.parent] = dict(st_uid=os.geteuid())
    elif change == "writable":
        writable.add(current)
    elif change == "mode":
        changed[current] = dict(st_mode=stat.S_IFREG | 0o666)
    elif change == "parent_owner":
        changed[current.parent.parent] = dict(st_uid=publisher + 1)
    elif change == "parent_writable":
        writable.add(current.parent.parent)
    elif change == "link":
        changed[current] = dict(st_mode=stat.S_IFLNK | 0o777)
    elif change == "hardlink":
        changed[current] = dict(st_nlink=2)
    else:
        current.write_bytes(b"" if change == "empty" else b"x" * (enrollment.HEAD_READ))
    with pytest.raises(RuntimeError, match="UNISSUED"):
        enrollment._installed()


def test_delegated_ancestors_and_withdrawal(installed_channel: Channel) -> None:
    current, publisher, changed, _ = installed_channel
    changed[current.parent.parent] = dict(st_uid=publisher)
    assert enrollment._installed() == b"fictional"
    current.unlink()
    with pytest.raises(RuntimeError, match="UNISSUED"):
        enrollment.provisioned()


@pytest.mark.parametrize("kind", ["symlink", "group_write", "other_publisher"])
def test_channel_rejects_ancestor_changes_after_first_read(
    installed_channel: Channel, kind: str
) -> None:
    current, publisher, changed, _ = installed_channel
    assert enrollment._installed() == b"fictional"
    changed[current.parent] = {
        "symlink": dict(st_mode=stat.S_IFLNK | 0o777),
        "group_write": dict(st_mode=stat.S_IFDIR | 0o775),
        "other_publisher": dict(st_uid=publisher + 1),
    }[kind]
    with pytest.raises(RuntimeError, match="UNISSUED"):
        enrollment._installed()


def test_replacement_and_short_read_refused(
    installed_channel: Channel, monkeypatch: pytest.MonkeyPatch
) -> None:
    current, _, _, _ = installed_channel
    original_read = os.read
    monkeypatch.setattr(os, "read", lambda fd, size: original_read(fd, 1))
    with pytest.raises(RuntimeError, match="UNISSUED"):
        enrollment._installed()
    assert enrollment._snapshot is None
    monkeypatch.setattr(os, "read", original_read)
    assert enrollment._installed() == b"fictional"
    replacement = current.with_name("replacement")
    replacement.write_bytes(b"fictional")
    replacement.replace(current)
    with pytest.raises(RuntimeError, match="UNISSUED"):
        enrollment._installed()


def test_default_and_no_environment_override(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(enrollment, "SITE_RELEASE_CHANNEL", None)
    monkeypatch.setenv("SAFE_RELEASE_CHANNEL", str(tmp_path / "forged"))
    assert enrollment._channel() == (enrollment._CURRENT, None)


@pytest.mark.parametrize(
    "value",
    [
        ("relative", 1),
        ("/root/../file", 1),
        ("/root//file", 1),
        ("//root/file", 1),
        ("/root/\x00file", 1),
        ("/", 1),
        ("/valid", True),
        ("/valid", -1),
        ["/valid", 1],
        ("/valid",),
    ],
)
def test_reject_invalid_installation_setting(
    monkeypatch: pytest.MonkeyPatch, value: object
) -> None:
    monkeypatch.setattr(enrollment, "SITE_RELEASE_CHANNEL", value)
    with pytest.raises(RuntimeError, match="UNISSUED"):
        enrollment._channel()


@pytest.fixture
def case(tmp_path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    plan, s, _ = post_inputs()
    root = tmp_path.resolve()
    root.chmod(0o700)
    resource = dict(
        rep_admin_budget_adoption_sha256=digest(n.queue_terms()), fictional=True
    )
    s.update(
        rep_admin_budget_adoption=n.queue_terms(),
        rep_admin_budget_adoption_sha256=digest(n.queue_terms()),
        valid_until="1970-01-03T00:00:00.000000Z",
        resource_selection_sha256=digest(resource),
        records=dict(software_review="3" * 64),
        source_files=source_rows(
            ROOT, set(n.ROLES) | {r["path"] for r in s["source_files"]}
        ),
    )
    gate = dict(
        source_tree="e" * 40,
        owner_authority_sha256="7" * 64,
        gate_review_sha256="9" * 64,
        direct_recovery_consumer_compatibility=dict(fictional=True),
        window=dict(grant_nonce="a" * 64, uncertainty_ns=20, overhead_ns=10),
    )
    valid: list[int] = [*b.terms(s), 10]
    clock = dict(
        uncertainty_ns=20,
        valid=valid,
        grant_nonce="a" * 64,
        gate_sha256=digest(gate),
        queue_policy_sha256=digest(n.QUEUE),
    )
    controller = dict(root=root, clock=clock, uid=UID)
    parent = dict(
        **enrollment.selection_pins(s),
        tree=gate["source_tree"],
        uid=UID,
        controller_uid=os.geteuid(),
        valid=clock["valid"],
        error_ns=20,
        gate=digest(gate),
        workload=enrollment.workload(),
        ledger=enrollment.ledger(root),
        owner="7" * 64,
        independent="9" * 64,
        controller=digest([os.geteuid(), enrollment.ledger(root)]),
        reviewer="1" * 64,
        grant_nonce="a" * 64,
        compatibility=digest(gate["direct_recovery_consumer_compatibility"]),
    )
    plan["window_end_epoch_ns"] = plan["selection_template"]["valid_until_epoch_ns"] = (
        valid[1]
    )
    plan["originals"][0]["identity_sha256"] = plan["original_workload"][
        "selection_sha256"
    ] = digest(s)
    child = dict(
        parent=digest(parent),
        plan=digest(plan),
        nonce=plan["nonce"],
        job=JOB,
        terminal=plan["originals"][0]["terminal_sha256"],
    )
    head = dict(
        domain=DOMAIN,
        state="AUTHORIZED_ONCE",
        parent=parent,
        dependent=child,
        endorsement=None,
    )
    return head, dict(
        selection=s,
        controller=controller,
        resource=resource,
        gate=gate,
        plan=plan,
        actor=os.geteuid(),
    )


@pytest.mark.parametrize(
    "damage", [None, "expired", "forged", "withdrawn", "substitute"]
)
def test_installed_channel_keeps_authority_checks(
    case: tuple[dict[str, Any], dict[str, Any]],
    installed_channel: Channel,
    monkeypatch: pytest.MonkeyPatch,
    damage: str | None,
) -> None:
    head, inputs = case
    current, _, _, _ = installed_channel
    head["domain"] = enrollment.DOMAIN
    head["dependent"] = None
    selected = inputs["selection"]
    bindings: enrollment.ReleaseBindings = dict(
        worker=(selected["source_sha"], digest(selected), digest(inputs["gate"]))
    )
    monkeypatch.setattr(os, "geteuid", lambda: UID)
    now = 2 * S
    if damage == "expired":
        now = head["parent"]["valid"][1]
    elif damage == "forged":
        head["parent"]["selection"] = "0" * 64
    elif damage == "withdrawn":
        head["state"] = "WITHDRAWN"
    elif damage == "substitute":
        head["parent"]["source"] = "0" * 40
    current.write_bytes(can(head))
    monkeypatch.setattr(time, "time_ns", lambda: now)
    if damage is None:
        assert enrollment.require(**bindings) == digest(head["parent"])
    else:
        with pytest.raises(RuntimeError, match="UNISSUED"):
            enrollment.require(**bindings)


def test_independent_release_join(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    head, inputs = case
    pin = digest(head["parent"])
    assert enrollment.verify(can(head), DOMAIN, 2 * S, **inputs) == pin
    node = {k: v for k, v in inputs.items() if k not in ("controller", "actor")}
    s = inputs["selection"]
    assert (
        enrollment.verify(
            can(head),
            DOMAIN,
            94000 * S,
            **node,
            actor=UID,
            node=True,
            export_entry=93999 * S,
        )
        == pin
    )
    worker = (s["source_sha"], digest(s), digest(node["gate"]))
    b_only = dict(head, dependent=None)
    with pytest.raises(RuntimeError):
        enrollment.verify(can(head), DOMAIN, 94000 * S, actor=UID, worker=worker)
    assert (
        enrollment.verify(can(b_only), DOMAIN, 94000 * S, actor=UID, worker=worker)
        == pin
    )
    with pytest.raises(RuntimeError):
        enrollment.verify(can(head), DOMAIN, 94000 * S, actor=UID + 1, worker=worker)
    with pytest.raises(RuntimeError):
        enrollment.verify(can(head), enrollment.DOMAIN, 2 * S, **inputs)
    with pytest.raises(RuntimeError):
        enrollment.verify(can(b_only), DOMAIN, 2 * S, **inputs)
    without_plan = {k: v for k, v in inputs.items() if k != "plan"}
    assert (
        enrollment.verify(can(b_only), DOMAIN, 2 * S, submitting=True, **without_plan)
        == pin
    )
    with pytest.raises(RuntimeError):
        enrollment.verify(can(head), DOMAIN, 2 * S, submitting=True, **without_plan)
    with pytest.raises(RuntimeError, match="UNISSUED"):
        stage12_ra_g1_allocation.validate_selection(s)
    with pytest.raises(RuntimeError, match="UNISSUED"):
        b.begin_export(None, s, inputs["plan"], inputs["controller"])
    with pytest.raises(RuntimeError, match="UNISSUED"):
        n.require_native_release(n.BOUNDED, worker=worker)
    assert not list(inputs["controller"]["root"].iterdir())


@pytest.mark.parametrize(
    "damage",
    "selection inventory tree source roles controller ledger grant_nonce compatibility workload resource review independent consumers terminal nonce job plan expired early truncated duplicate revoked missing".split(),
)
def test_refuse(case: tuple[dict[str, Any], dict[str, Any]], damage: str) -> None:
    head, inputs = case
    now = 2 * S
    if damage == "expired":
        now = head["parent"]["valid"][1] - 30
    elif damage == "early":
        now = S + 19
    elif damage == "revoked":
        head["state"] = "WITHDRAWN"
    elif damage == "missing":
        del head["parent"]["independent"]
    elif damage in head["parent"]:
        p = head["parent"]
        p[damage] = "0" * 64 if damage == "independent" else "f" * len(p[damage])
        head["dependent"]["parent"] = digest(p)
    elif damage in head["dependent"]:
        head["dependent"][damage] = (
            JOB + 1 if damage == "job" else "f" * len(head["dependent"][damage])
        )
    raw = can(head)
    if damage == "truncated":
        raw = raw[:90]
    if damage == "duplicate":
        raw = b'{"state":"AUTHORIZED_ONCE",' + raw[1:]
    with pytest.raises((RuntimeError, ValueError)):
        enrollment.verify(raw, DOMAIN, now, **inputs)


def test_separate_epochs_and_unchanged_expiry(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    head, i = case
    clock = i["controller"]["clock"]
    s = i["selection"]
    entry = [2 * S, 2 * S + 1]
    valid = clock["valid"]
    ack = dict(
        schema=n.BOUNDED,
        scope=b.TERMS,
        job=JOB,
        source=s["source_sha"],
        selection=digest(s),
        nonce="a" * 32,
        gate=digest(i["gate"]),
        intent="c" * 64,
        entered=entry,
        submitted=[3 * S, 3 * S + 1],
        finished=[4 * S, 4 * S + 1],
        valid=valid,
        receipt="d" * 64,
    )

    def admit(now: Any) -> None:
        b.check_ack(s, ack, job=JOB, gate=ack["gate"], now=[now - 1, now], valid=valid)

    end = valid[1] - valid[2] - 11220 * S
    for instant in [5 * S, 8402 * S, 86400 * S, end - 1]:
        admit(instant)
    for instant in [3 * S, end, end + 1, valid[1] + 1]:
        with pytest.raises(RuntimeError):
            admit(instant)
    assert b.handoff_stop(entry, clock) == valid[1] - 10 - 2840 * S - 20
    with pytest.raises(RuntimeError):
        n.admission(entry, ack["submitted"], [86400 * S] * 2, valid, remaining=8160)
    other = dict(clock)
    del other["queue_policy_sha256"]
    with pytest.raises(RuntimeError):
        b.export_command(s, i["plan"], [1, 10 * S], other)
    for reserve in (11220, 2840, 2820, 1040, 1020, 120, 0):
        edge = valid[1] - valid[2] - 20 - reserve * S
        b.bracket(edge - 1, clock, reserve)
        with pytest.raises(RuntimeError):
            b.bracket(edge, clock, reserve)


def test_post_seal_and_permanent_return(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    _, inputs = case
    plan, s = inputs["plan"], inputs["selection"]
    c = inputs["controller"]
    clock, root = c["clock"], c["root"]
    entry = [1, 10 * S]
    end = [3 * S, 13 * S]
    cmd = b.export_command(s, plan, entry, clock)
    ack = dict(job=JOB)
    raw = f"S12SUB3|BEGIN|{plan['nonce']}|{cmd['deadline']}|1800|5.2.1\n{JOB + 1}\n"
    argv = b.sha(json.dumps(cmd["argv"]).encode())
    op = dict(
        delivery(s)["operation"],
        argv_sha256=argv,
        entry_mono_ns=S,
        complete_mono_ns=2 * S,
        deadline_mono_ns=3 * S,
        returned_bytes=len(raw),
    )
    r: dict[str, Any] = dict(
        job=JOB + 1, stream=stream(raw), operation=op, earliest=11 * S, joined_by=12 * S
    )
    intent = dict(plan=digest(plan), ack=digest(ack), entry=entry, units=4, argv=argv)

    def client() -> Any:
        return Control(time.monotonic_ns(), time.time_ns() + 60 * S, 60)

    owner = client()
    owner.record(root / "POST.intent", intent)
    owner.record(root / "POST.response", r)
    with pytest.raises(FileExistsError):
        client().record(root / "POST.intent", intent)
    with pytest.raises(FileNotFoundError):
        b.check_seal(owner, c, ack, plan, r, intent, cmd)
    b.check_submission(ack, plan, r, entry, end, cmd, clock)
    for changed in (
        dict(r, job=JOB),
        dict(r, stream=dict(r["stream"], joined=False)),
        dict(r, job=JOB + 2),
    ):
        with pytest.raises(RuntimeError):
            b.check_submission(ack, plan, changed, entry, end, cmd, clock)
    for late in ([entry[0] + 880 * S, 13 * S], [3 * S, cmd["deadline"]]):
        with pytest.raises(RuntimeError):
            b.check_submission(ack, plan, r, entry, late, cmd, clock)
    seal = b.export_binding(ack, plan, r, entry, end, cmd, owner)
    c["post_seal"] = owner.record(root / "POST.sealed", seal)
    other = client()
    assert b.check_seal(other, c, ack, plan, r, intent, cmd) == seal
    for damaged in (dict(intent, units=3), dict(intent, plan="f" * 64)):
        with pytest.raises(RuntimeError):
            b.check_seal(other, c, ack, plan, r, damaged, cmd)
    b.carry(other, seal["used"])
    assert other.read_bytes > owner.read_bytes
    with pytest.raises(RuntimeError):
        b.carry(other, dict(seal["used"], creations=128))
    debit = b.return_debit(seal, [1, 86400 * S])
    other.record(root / "POST.return", debit)
    with pytest.raises(FileExistsError):
        client().record(root / "POST.return", debit)
    assert not (root / "POST.closed").exists()
    (root / "POST.sealed").write_bytes(can(dict(seal, used={})))
    with pytest.raises(RuntimeError):
        b.check_seal(other, c, ack, plan, r, intent, cmd)


def test_endorsement_is_external_and_exact(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    head, inputs = case
    pins = enrollment.publication_pins(
        inputs["plan"],
        {"recovery": 1},
        {"reopen": 1},
        {"review": 1},
        b"report",
        b"manifest",
        {"result": 1},
    )

    def check(value: Any) -> Any:
        return enrollment.verify(can(head), DOMAIN, 2 * S, **inputs, publication=value)

    with pytest.raises(RuntimeError):
        check(pins)
    head["endorsement"] = dict(
        dependent=digest(head["dependent"]),
        reviewer=head["parent"]["reviewer"],
        publication=digest(pins),
    )
    assert check(pins) == digest(head["parent"])
    for key in pins:
        with pytest.raises(RuntimeError):
            check(dict(pins, **{key: "f" * 64}))
    head["endorsement"]["reviewer"] = head["parent"]["controller"]
    with pytest.raises(RuntimeError):
        check(pins)


def test_timing_charge_and_no_dispatch_without_release(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    _, inputs = case
    s, c = inputs["selection"], inputs["controller"]
    clock = c["clock"]
    i = delivery(s)["intent"]
    command = {"submit_argv": ["fiction"]}
    i["argv_sha256"] = b.sha(json.dumps(command["submit_argv"]).encode())
    i["submit_stop_ns"] = i["entered"][0] + 15 * S - clock["uncertainty_ns"] - 999
    b.verify_intent_fields(i, clock, command, s)
    with pytest.raises(RuntimeError):
        b.verify_intent_fields(
            dict(i, submit_stop_ns=i["submit_stop_ns"] + 1), clock, command, s
        )
    control = Control(time.monotonic_ns(), time.time_ns() + 60 * S, 60)
    with pytest.raises(RuntimeError, match="UNISSUED"):
        b.start_capture(control, s, c, {})
    with pytest.raises(RuntimeError, match="UNISSUED"):
        b.start_post_capture(control, s, inputs["plan"], c, "f" * 64)
    with pytest.raises(RuntimeError, match="UNISSUED"):
        b.precharge(control, c["root"], s, i, clock)
    assert not list(c["root"].iterdir()) and not hasattr(b, "observe")


def test_only_submitted_export(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    _, inputs = case
    plan = inputs["plan"]
    binding = dict(job=JOB + 1, plan=digest(plan))
    path, raw = b.export_admission(plan, binding)
    source, target = b.export_paths(plan)
    assert path == source and path.name == "POST_ADMISSION.record"
    assert b.check_export_entry(plan, target, JOB + 1, raw) == digest(binding)
    for job, output in [
        (JOB, target),
        (JOB + 2, target),
        (JOB + 1, target.parent / "different"),
    ]:
        with pytest.raises(RuntimeError):
            b.check_export_entry(plan, output, job, raw)
    with pytest.raises(RuntimeError):
        b.check_export_entry(
            plan,
            target,
            JOB + 1,
            can(dict(plan="1" * 64, job=JOB + 1, seal=digest(binding))),
        )


def test_budget_before_return_and_no_restart(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    _, inputs = case
    c = inputs["controller"]
    root = c["root"]

    def reader() -> Any:
        return Control(time.monotonic_ns(), time.time_ns() + 60 * S, 60)

    entry = [1, 86400 * S]

    def debit(owner: Any, used: Any) -> None:
        seal = dict(job=JOB + 1, closed=[2, 10 * S], used=used)
        c.update(post_handoff=seal, post_seal=digest(seal))
        b.restore(owner, c)
        b.resume_debit(owner, c, b.return_debit(seal, entry)["trigger"], entry)

    used = dict(read_calls=100, read_bytes=1024, write_bytes=1000, creations=6)
    for over in (
        dict(read_calls=262144),
        dict(read_bytes=8 * 2**30),
        dict(creations=128),
    ):
        with pytest.raises(RuntimeError):
            debit(reader(), dict(used, **over))
        assert not list(root.iterdir())
    first = reader()
    debit(first, used)
    assert first.read_calls > 100 and first.read_bytes > 1024 + enrollment.HEAD_READ
    with pytest.raises(FileExistsError):
        debit(reader(), used)
    assert (root / "POST.return").exists() and not (root / "POST.closed").exists()


def test_enrollment_counts_inside_inspection() -> None:
    from test_stage12_native_post_costs import role

    r = role()
    budget = r.budget
    budget.read_calls = budget.maximum_calls - 1
    budget.counts["read_bytes"] = budget.l["read_bytes"] - enrollment.HEAD_READ
    enrollment.charge(r)
    assert (
        budget.read_calls == budget.maximum_calls
        and budget.counts["read_bytes"] == budget.l["read_bytes"]
    )
    with pytest.raises(RuntimeError):
        enrollment.charge(r)


def test_export_reserve_precedes_admission(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    head, inputs = case
    stop = head["parent"]["valid"][1] - 2820 * S - 30

    def admit(entry: Any, now: Any, uid: Any=UID) -> Any:
        return enrollment.verify(
            can(head),
            DOMAIN,
            now,
            actor=uid,
            plan=inputs["plan"],
            node=True,
            export_entry=entry,
        )

    assert admit(stop - 2, stop - 1)
    for entry, now, uid in (
        (S, stop - 1, UID),
        (stop - 2, stop, UID),
        (stop, stop + 820 * S, UID),
        (stop - 2, stop - 1, UID + 1),
        (None, stop - 1, UID),
        (stop, stop - 1, UID),
    ):
        with pytest.raises(RuntimeError):
            admit(entry, now, uid)


def test_scoped_delivery_and_seal_share_counter(case: tuple[dict[str, Any], dict[str, Any]]) -> None:
    _, inputs = case
    c = Control(time.monotonic_ns(), time.time_ns() + 60 * S, 60)
    binding = b.export_binding(
        {}, inputs["plan"], {"job": JOB + 1}, [1, 2], [3, 4], {}, c
    )
    path = inputs["controller"]["root"]
    c.record(path / "delivery", {"fictional": True})
    b.check_delivery_usage(binding, c)
    c.record(path / "seal", binding)
    assert all(getattr(c, k) <= v for k, v in binding["used"].items())
    with pytest.raises(RuntimeError):
        b.check_delivery_usage(binding, c)
