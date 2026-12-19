"""Rehearse the inactive catalogue-only operation under the real RA-G1 lifecycle."""

from __future__ import annotations
from typing import Any
from contextlib import closing
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from stage12_b2_synthetic import H
from test_stage12a_catalog_handoff import observe_hashes, snapshot, world  # noqa: F401
from test_stage12a_handoff_integration import finish_fictional_phase, successor
from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_ra_g1_resources as resources,
    s12_retrieval_contract as contract,
    s12_storage as io,
    s12b_catalog_readiness as readiness,
)

CARRIER = "plan-calibration"


def wire_fictional_slot(monkeypatch: pytest.MonkeyPatch, reopen: Any=readiness.reopen) -> None:
    # The existing synthetic RA-G1 slot supplies all normal lifecycle gates.
    # No calibration body or production phase alias is used.
    def worker(phase: Any, session: Any, _readers: Any) -> Any:
        assert phase == CARRIER and session.port.test_only
        session.require(phase)
        return readiness.verify(session)

    def opener(phase: Any, session: Any, receipt: Any) -> None:
        assert phase == CARRIER and session.port.test_only
        raw = session.output.read_bytes()
        grants = Path(session.port.authority._root()["grant_directory"])
        files = set(session.port.records.root.iterdir()) | set(grants.iterdir())
        assert reopen(session, receipt) == receipt
        assert session.output.read_bytes() == raw
        assert set(session.port.records.root.iterdir()) | set(grants.iterdir()) == files

    monkeypatch.setattr(cli, "_execute", worker)
    monkeypatch.setattr(resources, "actual_phase_opener", opener)


def test_separate_published_original_two_readers_and_closed_handoff(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path, _, (port, config, output, scratch) = successor(world, monkeypatch)
    retained = world.catalog.path
    assert path.read_bytes() == retained.read_bytes()
    assert not os.path.samefile(path, retained)
    before = snapshot(path.parent)
    retained_before = snapshot(retained.parent)
    hashes = observe_hashes(monkeypatch, path)
    connect = sqlite3.connect
    readonly: list[Any] = []
    writes = []
    write = io.write

    def checked_connect(database: Any, **options: Any) -> Any:
        with_original = str(database).startswith(path.as_uri() + "?")
        connection = connect(database, **options)
        if with_original:
            assert str(database) == path.as_uri() + "?mode=ro"
            assert options["uri"] is True
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                connection.execute("CREATE TABLE refused_probe(x)")
            readonly.append(connection)
        return connection

    def counted_write(destination: Any, raw: bytes) -> Any:
        if destination == output:
            writes.append(len(raw))
        return write(destination, raw)

    monkeypatch.setattr(sqlite3, "connect", checked_connect)
    monkeypatch.setattr(io, "write", counted_write)
    wire_fictional_slot(monkeypatch)
    result = cli.execute(CARRIER, cli.Session(port, config, output, scratch, H))
    assert result["scope"] == b.SYNTHETIC
    assert result["catalogue_sha256"] == world.catalog.file_sha256
    assert result["stage11_input_binding_sha256"] == b.digest(world.catalog.binding)
    assert result["published_original_registration_sha256"] == (
        port.ra_original_invocation.role.record["registration_sha256"]
    )
    counts = result["counts"]
    assert {key: counts[key] for key in (
        "sources", "semantic_requests", "hypothesis_links", "mapping_links",
        "zero_query_contexts", "sources_without_context", "population_mapback_rows",
        "shared_requests_multiple_contexts",
    )} == {
        "sources": 3, "semantic_requests": 1, "hypothesis_links": 2, "mapping_links": 2,
        "zero_query_contexts": 1, "sources_without_context": 1, "population_mapback_rows": 4,
        "shared_requests_multiple_contexts": 1,
    }
    assert len(hashes) == 4 and len(readonly) == 2 and readonly[0] is not readonly[1]
    assert writes == [len(b.canonical(result))]
    counters = port.resource_monitor_counters()
    assert counters["segment_attempts"] == counters["root_attempts"] == 0

    arguments = finish_fictional_phase(port, world)
    success = resources.finalize_worker_pending(**arguments)
    # The fictional issuer provisions the late terminal grant before the
    # independent reader. The reader itself must create no new records.
    port.authority.require("resource_phase_terminal", success, port.ra_pending_record)
    grants = Path(port.authority._root()["grant_directory"])
    historical: Any = SimpleNamespace(
        settings=port.settings, config=config, resource_binding=port.resource_binding,
        records=port.records, authority=port.authority, test_only=True,
        check_deadline=arguments["check"], charge_ra_original_read=port.charge_ra_original_read,
    )
    before_history = set(port.records.root.iterdir()) | set(grants.iterdir())
    closed = resources.require_worker_success(historical, 1)
    assert closed["native_maximum"] == closed["physical_maximum"] == "NOT_PROVEN"
    assert len(hashes) == 4
    assert set(port.records.root.iterdir()) | set(grants.iterdir()) == before_history
    assert snapshot(path.parent) == before and snapshot(retained.parent) == retained_before

    role = port.ra_original_invocation
    phase_rows = port.ra_resource_session.writer.rows
    setup_rows = port.ra_setup_session.writer.rows
    print(
        f"fictional bytes={path.stat().st_size} full_hashes={role.usage['hashes']} "
        f"catalogue_opens={role.usage['opens']} catalog_metadata_calls={role.usage['metadata_calls']} "
        f"catalog_metadata_bytes={role.usage['metadata_bytes']} report_bytes={writes[0]} "
        f"observations_setup={setup_rows} observations_worker={phase_rows} attempts={counters['root_attempts']}"
    )


def test_same_bytes_at_approved_path_still_require_the_published_inode(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path, _, (port, config, output, scratch) = successor(world, monkeypatch)
    replacement = path.with_name("fictional-replacement")
    io.write(replacement, world.catalog.path.read_bytes())
    original_inode = path.stat().st_ino
    replacement.replace(path)
    assert path.stat().st_ino != original_inode
    hashes = observe_hashes(monkeypatch, path)
    wire_fictional_slot(monkeypatch)
    with pytest.raises(contract.Stage12Error):
        cli.execute(CARRIER, cli.Session(port, config, output, scratch, H))
    assert not hashes and not output.exists()
    with pytest.raises(contract.Stage12Error, match="S12A_MONITOR_ORIGINAL_CHANGED"):
        port.ra_original_invocation.role.observe_identity()


@pytest.mark.parametrize(("damage", "failure"), [
    ("interrupted", "FICTIONAL_CLOSURE_INTERRUPTED"),
    ("changed_report", "S12B_CATALOG_REPORT_CHANGED"),
    ("changed_count_type", "S12B_CATALOG_REPORT_CHANGED"),
    ("revoked_current", "S12_PRIVATE_FILE_INVALID"),
])
def test_worker_report_alone_never_releases_the_catalogue_check(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
    damage: str,
    failure: str,
) -> None:
    path, _, (port, config, output, scratch) = successor(world, monkeypatch)
    hashes = observe_hashes(monkeypatch, path)

    def reopen(session: Any, receipt: Any) -> None:
        if damage == "interrupted":
            raise contract.Stage12Error("FICTIONAL_CLOSURE_INTERRUPTED")
        if damage == "revoked_current":
            Path(config["runtime"]["local_preparation_current_path"]).unlink()
            monkeypatch.setattr(readiness, "_read_receipt", lambda _: pytest.fail("revocation reached receipt"))
        else:
            counts = receipt["counts"] | {"semantic_requests": True} if damage == "changed_count_type" else {}
            output.write_bytes(b.canonical(receipt | {"counts": counts}))
        readiness.reopen(session, receipt)

    wire_fictional_slot(monkeypatch, reopen)
    with pytest.raises(contract.Stage12Error, match=failure):
        cli.execute(CARRIER, cli.Session(port, config, output, scratch, H))
    root = resources.completion_root(world.root, port.resource_binding["model_sha256"])
    assert output.exists()
    assert (root / "000001.pending.json").is_file()
    assert not (root / "000001.success.json").exists()
    assert len(hashes) == 2


def test_catalogue_only_operation_requires_bound_slot_and_stays_out_of_live_roster(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, (port, config, output, scratch) = successor(world, monkeypatch)
    with closing(port):
        assert "verify-catalog" not in cli.PHASES
        with pytest.raises(contract.Stage12Error, match="S12B_CATALOG_SESSION"):
            readiness.verify(cli.Session(port, config, output, scratch, H))
        assert not output.exists()
