"""Invented publications and exact fixture grants through real consumer paths."""

from __future__ import annotations
from typing import Any, Iterator
from safe_geocoding_pipeline.preprocessing.stages import s11_semantic_contract
from contextlib import ExitStack, closing, contextmanager, nullcontext
from pathlib import Path
import shutil
import sqlite3

import pytest

from stage12_b2_synthetic import H, World
from test_stage12a_catalog_lineage import population
from stage12a_native_handoff_fixture import fixture_chain, fictional_manifests, native_originals
from test_stage12_b2_allocation_limits import selection
from test_stage12_b2_local_preparation import lp1_configuration, make_port
from test_stage12_b2_runtime import Grants, configuration, historical_catalog_origin, pin, port
from safe_geocoding_pipeline.execution_policy import ExecutionPolicyError
from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_acceptance_graph as rs_graph,
    s12_b2_allocation_limits as limits,
    s12_b2_catalog as catalog,
    s12_b2_contract as b,
    s12_b2_ra_g1_allocation as ra_limits,
    s12_b2_ra_g1_graph as ra_graph,
    s12_b2_ra_g1_resources as ra_resources,
    s12_b2_runtime as runtime_module,
    s12_retrieval_contract as contract,
    s12_storage as io,
    s12a_catalog_admission as admission,
    s12a_local_preparation as local,
    s12a_postflight as post,
    s12a_registered_original as registered,
)


class FixtureWorld(World):
    def __init__(self, root: Path, built: Any) -> None:
        self.built = built
        self.lineage_digest = post.provenance_from_originals(
            {"population_scope": b.SYNTHETIC, "input_binding": built.binding},
            *fictional_manifests(), fixture=True,
        )["lineage_projection_sha256"]
        super().__init__(root, count=built.binding["semantic_count"], lineage_hash=self.lineage_digest)

    def build_catalog(self, count: int) -> Any:
        return self.built


@pytest.fixture
def world(tmp_path: Path) -> Iterator[FixtureWorld]:
    tmp_path.chmod(0o700)
    original, runtime = tmp_path / "initial", tmp_path / "runtime"
    original.mkdir(mode=0o700)
    runtime.mkdir(mode=0o700)
    with contextmanager(getattr(population, "__wrapped__"))(original) as (built, _, _):
        built.binding["manifest_sha256"] = b.sha(fictional_manifests()[1]).hex()
        yield FixtureWorld(runtime, built)


def stage_fixture(
    world: FixtureWorld,
    case: str="valid",
    resources: Any=None,
) -> tuple[Any, dict[str, Any], Any]:
    producer_root = world.root / "fixture-producer"
    io.reserve(producer_root)
    run = producer_root / "fixture-run"
    io.reserve(run)
    artifact = run / "artifact"
    io.reserve(artifact)
    path = artifact / "catalog.sqlite"
    raw = world.catalog.path.read_bytes()
    io.write(path, raw)
    native, originals, producer, provenance, seal = native_originals(
        world, run, len(raw), world.catalog.file_sha256,
    )
    provenance = b.canonical(provenance)
    io.write(artifact / "binding.json", b.canonical(world.catalog.binding))
    io.write(artifact / "accepted_inputs.json", provenance)
    io.write(artifact / "_COMMITTED", b.canonical(seal))
    if case == "inconsistent_registered_hash":
        path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    elif case == "wal_header":
        path.write_bytes(raw[:18] + b"\x02\x02" + raw[20:])
    selector, approvals = fixture_chain(world, path, native, originals, case, resources)
    sidecar = {
        "missing_seal": "_COMMITTED", "missing_provenance": "accepted_inputs.json",
        "absent_catalog": "catalog.sqlite",
    }.get(case)
    if sidecar is not None:
        (artifact / sidecar).unlink()
    elif case == "changed_binding":
        (artifact / "binding.json").write_bytes(b.canonical(
            world.catalog.binding | {"source_count": 4}
        ))
    elif case == "wrong_run":
        (artifact / "_COMMITTED").write_bytes(b.canonical(local.artifact_seal(
            producer | {"output_path": str(run / "different")}, world.catalog.file_sha256, b.sha(provenance).hex(),
        )))
    elif case == "altered_bytes":
        path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    elif case == "altered_size":
        path.write_bytes(raw + b"fixture")
    elif case == "sidecar":
        io.write(artifact / "catalog.sqlite-wal", b"fixture sidecar")

    result = {
        "catalog_path": str(path), admission.SOURCE: selector,
        "lineage_binding_sha256": H if case == "wrong_lineage" else world.lineage_digest,
    }
    if case == "missing_selector":
        result[admission.SOURCE] = None
    elif case in {"wrong_path", "repinned_wrong_path"}:
        other = world.root / "other" / "artifact"
        other.parent.mkdir(mode=0o700)
        shutil.copytree(artifact, other)
        result["catalog_path"] = str(other / path.name)
    return path, result, approvals


def approved_lp1(
    world: FixtureWorld,
    case: str,
    phase: str="plan-calibration",
    resources: Any=None,
) -> tuple[Any, Any, Any, Any]:
    path, fields, grants = stage_fixture(world, case, resources)
    def configure(cfg: dict[str, Any]) -> None:
        cfg.update(fields | ({"catalog_path": str(path)} if case == "wrong_path" else {}))
        if phase == "offline-preflight" and case == "wrong_selected_lineage":
            core = world.records.get(cfg["calibration_plan_sha256"], "calibration_plan")
            cfg["calibration_plan_sha256"] = world.put(core | {"lineage_binding_sha256": H})
        if case == "missing_selector":
            del cfg[admission.SOURCE]

    config, out, scratch, _ = lp1_configuration(
        world,
        phase,
        configure=configure,
    )
    settings = config["runtime"]
    root = io.metadata(world.records.raw(settings["authority_sha256"]))
    if case == "absent_input_grant":
        root["grants"] = [g for g in root["grants"] if g["purpose"] != "protected_input"]
    if case == "expired_authority":
        root["valid_until"] = "2025-12-31T23:59:59.000000Z"
    root["grants"].extend(grants)
    settings["authority_sha256"] = world.put(root)
    if case == "wrong_path":
        config.update(fields)
    return path, config, out, scratch


def snapshot(root: Path) -> dict[Any, Any]:
    return {
        path.name: (b.sha(path.read_bytes()), path.stat().st_ino, path.stat().st_mode,
                    path.stat().st_size, path.stat().st_mtime_ns, path.stat().st_ctime_ns)
        for path in root.iterdir()
    }


def observe_hashes(monkeypatch: pytest.MonkeyPatch, path: Path) -> list[Any]:
    originals = s11_semantic_contract.sha256_file
    passes = []

    def sha256_file(target: Any, **kwargs: Any) -> Any:
        if target == path:
            passes.append(target)
        return originals(target, **kwargs)

    monkeypatch.setattr(s11_semantic_contract, "sha256_file", sha256_file)
    return passes


@pytest.mark.parametrize(("phase", "expected_passes"), [
    ("plan-calibration", 4), ("offline-preflight", 6),
])
def test_valid_lp1(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
    expected_passes: int,
) -> None:
    path, config, out, scratch = approved_lp1(world, "valid", phase)
    before = snapshot(path.parent)
    hashes = observe_hashes(monkeypatch, path)
    result = cli.execute(phase, cli.Session(make_port(world, config), config, out, scratch, H))
    assert result.get("scientific_N_selected") is False or result["ready_for_service"] is False
    assert len(hashes) == expected_passes
    assert snapshot(path.parent) == before


@pytest.mark.parametrize(("case", "reason"), [
    ("missing_seal", "S12A_ARTIFACT_MEMBERSHIP"),
    ("changed_binding", "S12A_ARTIFACT_BINDING"),
    ("missing_provenance", "S12A_ARTIFACT_MEMBERSHIP"),
    ("wrong_run", "S12A_ARTIFACT_SEAL"),
    ("absent_catalog", "S12A_ARTIFACT_MEMBERSHIP"),
    ("missing_selector", "S12A_SOURCE_REQUIRED"),
    ("altered_bytes", "S12A_ORIGINAL_IDENTITY"),
    ("inconsistent_registered_hash", "B2_CATALOG_HASH"),
    ("altered_size", "S12A_CATALOG_SIZE"),
    ("wrong_path", "B2_RUNTIME_AUTHORITY_SCOPE"),
    ("repinned_wrong_path", "S12A_ADMISSION_PATH"),
    ("absent_input_grant", "S12_PRIVATE_FILE_INVALID"),
    ("expired_authority", "B2_RUNTIME_AUTHORITY_EXPIRED"),
    ("incomplete_completion", "S12A_COMPLETION_REQUIRED"),
    ("interrupted_reopening", "S12A_COMPLETION_REQUIRED"),
    ("failed_reopening", "S12A_COMPLETION_REQUIRED"),
    ("wrong_run_control", "S12A_POSTFLIGHT_EVIDENCE"),
    ("replayed_job", "S12A_POSTFLIGHT_EVIDENCE"),
    ("wrong_revision", "S12A_POSTFLIGHT_EVIDENCE"),
    ("replayed_configuration", "S12A_POSTFLIGHT_EVIDENCE"),
    ("different_complete_capture", "S12A_OWNER_ACCEPTANCE_REQUIRED"),
    ("tampered_capture", "B2_EVIDENCE_CHANGED"),
    ("wrong_registration", "S12A_ORIGINAL_IDENTITY"),
    ("wrong_lineage", "S12A_LINEAGE_BINDING"),
    ("wrong_native_member_size", "S12A_POSTFLIGHT_MEMBER_SIZE"),
    ("wrong_native_binding_count", "S12A_POSTFLIGHT_BINDING_COUNTS"),
    ("absent_consumer_grant", "S12_PRIVATE_FILE_INVALID"),
    ("absent_registration_grant", "S12_PRIVATE_FILE_INVALID"),
    ("absent_completion_grant", "S12_PRIVATE_FILE_INVALID"),
    ("absent_acceptance", "S12_PRIVATE_FILE_INVALID"),
    ("absent_acceptance_grant", "S12_PRIVATE_FILE_INVALID"),
    ("mismatched_acceptance", "S12A_OWNER_ACCEPTANCE_REQUIRED"),
    ("wal_header", "S12A_CATALOG_JOURNAL_MODE"),
    ("sidecar", "S12A_ARTIFACT_MEMBERSHIP"),
])
def test_lp1_rejects_before_open_or_selection(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    reason: str,
) -> None:
    path, config, out, scratch = approved_lp1(world, case)
    before = snapshot(path.parent)
    hashes = observe_hashes(monkeypatch, Path(config["catalog_path"]))
    original_connect = catalog.connect

    def observe_connect(target: Any, **kwargs: Any) -> Any:
        if target.name == "catalog.sqlite":
            pytest.fail("invalid catalog opened")
        return original_connect(target, **kwargs)

    monkeypatch.setattr(catalog, "connect", observe_connect)
    with pytest.raises(contract.Stage12Error, match=reason):
        cli.execute("plan-calibration", cli.Session(make_port(world, config), config, out, scratch, H))
    assert len(hashes) == int(case == "inconsistent_registered_hash")
    assert snapshot(path.parent) == before


def proposed_limits(world: FixtureWorld, **overrides: Any) -> Any:
    role = {
        "schema_version": "stage12a_registered_immutable_sqlite_input_v1",
        "generated_roots": [str(world.root / "output_plan-calibration"),
                            str(world.root / "scratch_plan-calibration.sqlite"),
                            str(world.root / "temporary_plan-calibration")],
        "occupied_bytes_limit": 1024 * 1024,
        "maximum_hash_passes": 8, "maximum_metadata_calls": 256,
        "maximum_metadata_bytes": 1024 * 1024, "maximum_native_opens": 4,
    }
    return role | overrides


@pytest.mark.parametrize("prospective", [False, True])
def test_read_only_main_and_attachment_and_mapback(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    prospective: bool,
) -> None:
    role = proposed_limits(world) if prospective else None
    path, config, out, scratch = approved_lp1(world, "valid", resources=role)
    controls = ra_limits.Controls(ra_selection(49152)) if prospective else None
    hashes = observe_hashes(monkeypatch, path)
    before = snapshot(path.parent)
    connect = sqlite3.connect
    writes_denied = []

    class ProbedConnection(sqlite3.Connection):
        def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
            cursor = super().execute(sql, parameters)
            if sql.lower().startswith("attach database"):
                with pytest.raises(sqlite3.OperationalError, match="readonly"):
                    super().execute("CREATE TABLE input.synthetic_write_probe(test)")
                writes_denied.append("attach")
            return cursor

    def connect_with_probe(database: Any, **kwargs: Any) -> Any:
        db = connect(database, factory=ProbedConnection, **kwargs)
        if str(database).startswith(path.as_uri() + "?"):
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                db.execute("CREATE TABLE synthetic_write_probe(test)")
            writes_denied.append("main")
        return db

    monkeypatch.setattr(sqlite3, "connect", connect_with_probe)
    runtime = make_port(world, config)
    with io.allocation_controls(controls) if controls else nullcontext():
        cli.execute("plan-calibration", cli.Session(runtime, config, out, scratch, H))
    assert len(hashes) == 4 and writes_denied == ["main", "attach"]
    if prospective:
        assert controls is not None
        assert path.stat().st_size > controls.value["sqlite_main_bytes"]
        budget, = getattr(controls, "_stage12a_originals").values()
        assert (budget.hashes, budget.opens, controls.counts["SQLITE"]) == (4, 2, 3)
    with closing(catalog.Catalog(path, world.catalog.binding,
                                expected_file_sha256=world.catalog.file_sha256,
                                read_only=True)) as reopened:
        counts = reopened.validate_relations()
    assert counts["zero_query_contexts"] == counts["sources_without_context"] == 1
    assert counts["shared_requests_multiple_contexts"] == 1
    assert counts["population_mapback_rows"] == 4
    assert snapshot(path.parent) == before
    assert scratch.exists()


def test_absent_legacy_read_does_not_create(world: FixtureWorld) -> None:
    path = world.root / "absent.sqlite"
    cfg = {"catalog_path": str(path), "catalog_file_sha256": H,
           "input_binding_sha256": world.put(world.catalog.binding)}
    historical_catalog_origin(world, cfg, Grants())
    with pytest.raises(contract.Stage12Error, match="B2_CATALOG_MISSING"):
        admission.open_catalog(cfg, world.catalog.binding, world.records, world.gate)
    assert not path.exists()


def test_production_publication_cannot_use_fixture_authority(world: FixtureWorld) -> None:
    _, fields, _ = stage_fixture(world)
    config = fields | {"runtime": {"population_scope": b.DEVELOPMENT}, "catalog_file_sha256": H}
    with pytest.raises(contract.Stage12Error, match="S12A_ADMISSION_POLICY_UNISSUED"):
        admission.open_catalog(
            config, world.catalog.binding | {"population_scope": b.DEVELOPMENT},
            world.records, world.gate,
        )


@pytest.mark.parametrize("scope", [b.DEVELOPMENT, b.SYNTHETIC])
def test_known_production_catalog_digest_cannot_fall_back_as_legacy(world: FixtureWorld, scope: str) -> None:
    from safe_geocoding_pipeline.preprocessing.stages import s12a_reconciliation

    config = {
        "catalog_path": str(world.root / "different-name.sqlite"),
        "catalog_file_sha256": s12a_reconciliation.EVIDENCE["catalog_sha256"],
        "runtime": {"population_scope": scope},
        admission.SOURCE: {"family": admission.HISTORICAL, "grant_sha256": H},
    }
    with pytest.raises(contract.Stage12Error, match="S12A_SOURCE_FAMILY"):
        admission.open_catalog(
            config, world.catalog.binding | {"population_scope": scope},
            world.records, world.gate,
        )


@pytest.mark.parametrize("remove_provenance", [False, True])
def test_relocated_envelope_without_selector_cannot_use_legacy_reader(
    world: FixtureWorld, monkeypatch: pytest.MonkeyPatch, remove_provenance: bool,
) -> None:
    path, _, _ = stage_fixture(world)
    copy = world.root / "loose-copy"
    shutil.copytree(path.parent, copy)
    copied_catalog = copy / "legacy.sqlite"
    (copy / path.name).rename(copied_catalog)
    if remove_provenance:
        (copy / "accepted_inputs.json").unlink()

    config, out, scratch, _ = lp1_configuration(
        world, configure=lambda value: value.update(catalog_path=str(copied_catalog))
    )
    hashes = observe_hashes(monkeypatch, copied_catalog)
    with pytest.raises(contract.Stage12Error, match="S12A_SOURCE_FAMILY"):
        cli.execute("plan-calibration", cli.Session(make_port(world, config), config, out, scratch, H))
    assert not hashes


def test_development_constructor_keeps_site_guard(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, config, _, _ = approved_lp1(world, "valid")
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    config["runtime"]["population_scope"] = b.DEVELOPMENT
    with pytest.raises(ExecutionPolicyError, match="HEAVY_PROCESS_CLUSTER_REQUIRED"):
        runtime_module.RuntimePort(config)


def ra_selection(byte_limit: Any) -> Any:
    value = selection(sqlite_main_bytes=byte_limit)
    del value["native_bound_evidence_sha256"]
    return value | {
        "schema_version": ra_limits.VERSION,
        "native_risk_inventory_sha256": H,
        "resource_assurance_binding_sha256": H,
    }


def test_ra_g1_native_main_boundary_uses_size_only(tmp_path: Path) -> None:
    cap = 256 * 2**20
    controls = ra_limits.Controls(ra_selection(cap))
    with pytest.raises(contract.Stage12Error, match="B2_RA_LIMIT_VALUE"):
        ra_limits.parse(b.canonical(ra_selection(cap + 1)))
    path = tmp_path / "sparse-size-probe"
    with path.open("wb") as stream, io.allocation_controls(controls):
        stream.truncate(cap)
        limits.sqlite_before(path)
        stream.truncate(cap + 1)
        with pytest.raises(contract.Stage12Error, match="B2_RS1_SQLITE_MAIN_LIMIT"):
            limits.sqlite_before(path)
    assert path.stat().st_blocks * 512 < 2**20


def test_sealed_original_above_active_cap_stops_before_hash(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path, config, out, scratch = approved_lp1(world, "valid")
    controls = ra_limits.Controls(ra_selection(16384))
    hashes = observe_hashes(monkeypatch, path)
    assert path.stat().st_size > controls.value["sqlite_main_bytes"]
    with io.allocation_controls(controls):
        with pytest.raises(contract.Stage12Error, match="S12A_CATALOG_RESOURCE_POLICY_REQUIRED"):
            cli.execute("plan-calibration", cli.Session(make_port(world, config), config, out, scratch, H))
        assert not hashes and controls.counts["SQLITE"] == 0
        with closing(catalog.connect(world.root / "small_scratch.sqlite")) as db:
            db.execute("create table scratch_probe(i integer)")
    assert controls.counts["SQLITE"] == 1


def test_legacy_reader_applies_active_main_cap_before_hashing(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = {
        "catalog_path": str(world.catalog.path),
        "catalog_file_sha256": world.catalog.file_sha256,
        "input_binding_sha256": world.put(world.catalog.binding),
    }
    historical_catalog_origin(world, cfg, Grants())
    controls = ra_limits.Controls(ra_selection(16384))
    hashes = observe_hashes(monkeypatch, world.catalog.path)
    assert world.catalog.path.stat().st_size > controls.value["sqlite_main_bytes"]
    with io.allocation_controls(controls):
        with pytest.raises(contract.Stage12Error, match="B2_RS1_SQLITE_MAIN_LIMIT"):
            admission.open_catalog(cfg, world.catalog.binding, world.records, world.gate)
    assert not hashes and controls.counts["SQLITE"] == 0


@pytest.mark.parametrize("ra_g1", [False, True])
@pytest.mark.parametrize(("case", "reason"), [
    ("valid", None), ("valid_registered", None),
    ("missing_seal", "S12A_ARTIFACT_MEMBERSHIP"),
    ("changed_binding", "S12A_ARTIFACT_BINDING"),
    ("missing_provenance", "S12A_ARTIFACT_MEMBERSHIP"),
    ("wrong_run", "S12A_ARTIFACT_SEAL"),
])
def test_real_graph_member_opener(
    world: FixtureWorld,
    ra_g1: bool,
    case: str,
    reason: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from test_stage12_b2_sampling_composition import ap_inputs
    from test_stage12_b2_ra_g1 import ra_pipeline_inputs

    graph = ra_graph if ra_g1 else rs_graph
    profile, plan, _, _, _, rows = (ra_pipeline_inputs if ra_g1 else ap_inputs)(world)
    controls = ra_limits.Controls(ra_selection(49152)) if case == "valid_registered" else None
    path, fields, approvals = stage_fixture(
        world, case, proposed_limits(world) if controls is not None else None,
    )
    work_path = world.root / "fixture-member-work"
    raw = b"".join(b.canonical(row) for row in rows)
    io.write(work_path, raw)
    plan_digest, profile_digest = world.put(plan), world.put(profile)
    config, _, grants = configuration(world)
    config.update(fields)
    config["bootstrap"] = {"plan_sha256": plan_digest, "profile_sha256": profile_digest}
    config["bootstrap_work_file"] = {"path": str(work_path), "sha256": b.sha(raw).hex()}
    grants.items.extend(approvals)
    grants.require("protected_input", b.digest(world.catalog.binding), world.catalog.binding)
    pin(world, config, grants)
    runtime = port(world, config)
    model = profile["resource_retention_model"]
    runtime.resource_model = model
    row = {
        "exact_plan_sha256": plan_digest,
        "member_id": 1,
        "plan_binding_sha256": plan["resource_workload_sha256"],
        "work_file_sha256": b.sha(raw).hex(),
        "window_plan_sha256": plan["window_plan_sha256"],
        "calibration_selection_sha256": world.selection_hash,
        "N_decision_sha256": None,
    }
    hashes = observe_hashes(monkeypatch, path)
    originals = graph.RuntimeOriginals(runtime, world.root / "no-prior-graph")
    if reason is not None:
        def unexpected_work_read(*args: Any, **kwargs: Any) -> None:
            pytest.fail("invalid publication reached the work file")

        monkeypatch.setattr(runtime_module.WorkFile, "__init__", unexpected_work_read)
    with io.allocation_controls(controls) if controls else nullcontext(), closing(runtime):
        if reason is None:
            assert originals.member(row, model) == plan
            assert len(hashes) == 1
        else:
            with pytest.raises(contract.Stage12Error, match=reason):
                originals.member(row, model)
            assert not hashes

    if controls is not None:
        budget, = getattr(controls, "_stage12a_originals").values()
        assert (budget.hashes, budget.opens, controls.counts["SQLITE"]) == (1, 1, 1)


@pytest.mark.parametrize(("resource_field", "quota", "reason"), [
    ("maximum_hash_passes", 3, "S12A_ORIGINAL_HASH_BUDGET"),
    ("maximum_native_opens", 1, "S12A_ORIGINAL_OPEN_BUDGET"),
    ("maximum_metadata_bytes", 1, "S12A_ORIGINAL_METADATA_BUDGET"),
    ("occupied_bytes_limit", 1, "S12A_ORIGINAL_OCCUPANCY"),
])
def test_proposed_original_budget_fails_closed(
    world: FixtureWorld,
    resource_field: str,
    quota: int,
    reason: str,
) -> None:
    role = proposed_limits(world, **{resource_field: quota})
    path, config, out, scratch = approved_lp1(world, "valid", resources=role)
    before = snapshot(path.parent)
    controls = ra_limits.Controls(ra_selection(49152))
    with io.allocation_controls(controls), pytest.raises(contract.Stage12Error, match=reason):
        cli.execute("plan-calibration", cli.Session(make_port(world, config), config, out, scratch, H))
    assert snapshot(path.parent) == before


def test_proposed_original_replays_actual_phase_opener(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    role = proposed_limits(world)
    path, config, out, scratch = approved_lp1(world, "valid", resources=role)
    before = snapshot(path.parent)
    hashes = observe_hashes(monkeypatch, path)
    controls = ra_limits.Controls(ra_selection(49152))
    with io.allocation_controls(controls), closing(make_port(world, config)) as runtime:
        session = cli.Session(runtime, config, out, scratch, H)
        with ExitStack() as stack:
            result = cli._execute("plan-calibration", session, stack)
        assert len(hashes) == 4
        ra_resources.actual_phase_opener("plan-calibration", session, result)
        assert len(hashes) == 8
    budget, = getattr(controls, "_stage12a_originals").values()
    assert (budget.hashes, budget.opens) == (8, 3)
    assert snapshot(path.parent) == before


@pytest.mark.parametrize("change", ["late_sidecar", "late_identity", "late_capture"])
def test_open_original_rejects_late_changes(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    path, config, out, scratch = approved_lp1(
        world, "valid", resources=proposed_limits(world)
    )
    hashes = observe_hashes(monkeypatch, path)
    controls = ra_limits.Controls(ra_selection(49152))
    with io.allocation_controls(controls), pytest.raises(contract.Stage12Error, match={
        "late_sidecar": "S12A_ARTIFACT_MEMBERSHIP",
        "late_identity": "S12A_ORIGINAL_IDENTITY|S12A_ARTIFACT_CHANGED",
        "late_capture": "B2_EVIDENCE_CHANGED",
    }[change]):
        with closing(make_port(world, config)) as runtime:
            session = cli.Session(runtime, config, out, scratch, H)
            session.require("plan-calibration")
            reader = runtime.open_catalog()
            assert len(hashes) == 2
            if change == "late_sidecar":
                io.write(path.parent / "catalog.sqlite-wal", b"fixture")
                with closing(catalog.connect(scratch, uri=True)) as db:
                    reader.attach_input(db)
            elif change == "late_identity":
                other = path.parent / "other"
                io.write(other, path.read_bytes())
                other.replace(path)
                reader.verify()
            else:
                grant = io.metadata(world.records.raw(config[admission.SOURCE]["grant_sha256"]))
                originals = io.metadata(world.records.raw(grant["originals_sha256"]))
                capture = world.records.root / (originals["capture"] + ".json")
                capture.write_bytes(capture.read_bytes() + bytes([10]))
                runtime.open_catalog()
    assert len(hashes) == 2


def test_unregistered_writer_and_oversized_generated_stay_blocked(world: FixtureWorld) -> None:
    role = proposed_limits(world)
    path, config, out, scratch = approved_lp1(world, "valid", resources=role)
    controls = ra_limits.Controls(ra_selection(49152))
    with io.allocation_controls(controls), closing(make_port(world, config)) as runtime:
        cli.Session(runtime, config, out, scratch, H).require("plan-calibration")
        reader = runtime.open_catalog()
        with pytest.raises(contract.Stage12Error, match="S12A_ORIGINAL_READ_ONLY"):
            catalog.connect(path, original=reader._original)
        with pytest.raises(contract.Stage12Error, match="S12A_ORIGINAL_READ_ONLY"):
            catalog.connect(world.catalog.path, read_only=True, original=reader._original)
        with scratch.open("wb") as stream:
            stream.truncate(49153)
        scratch.chmod(0o600)
        with pytest.raises(contract.Stage12Error, match="B2_RS1_SQLITE_MAIN_LIMIT"):
            catalog.connect(scratch)


def test_native_visible_partition_counts_occupied_bytes_once() -> None:
    original = (2, 17, 96 * 1024)
    generated = [(2, 18, 4096), (2, 19, 8192)]
    assert registered.visible_accounting(original, generated, generated_stop_bytes=16384) == {
        "immutable_original_bytes": 98304, "generated_visible_bytes": 12288,
        "total_visible_bytes": 110592,
    }
    with pytest.raises(contract.Stage12Error, match="S12A_ORIGINAL_DUPLICATE_NATIVE_ROLE"):
        registered.visible_accounting(original, [*generated, original], generated_stop_bytes=16384)
    with pytest.raises(contract.Stage12Error, match="RA_G1_MONITOR_THRESHOLD"):
        registered.visible_accounting(original, iter(generated), generated_stop_bytes=12287)


def test_stripped_copy_does_not_inherit_historical_builder_grant(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path, _, _ = stage_fixture(world)
    renamed = world.root / "stripped-copy.sqlite"
    io.write(renamed, path.read_bytes())
    cfg, out, scratch, _ = lp1_configuration(
        world, configure=lambda value: value.update(catalog_path=str(renamed))
    )
    hashes = observe_hashes(monkeypatch, renamed)
    with pytest.raises(contract.Stage12Error, match="S12A_SOURCE_ORIGIN"):
        cli.execute("plan-calibration", cli.Session(make_port(world, cfg), cfg, out, scratch, H))
    assert not hashes



def test_preflight_selected_core_lineage_rejected_before_hash(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path, config, out, scratch = approved_lp1(world, "wrong_selected_lineage", "offline-preflight")
    hashes = observe_hashes(monkeypatch, path)
    with pytest.raises(contract.Stage12Error, match="S12A_LINEAGE_BINDING"):
        cli.execute("offline-preflight", cli.Session(make_port(world, config), config, out, scratch, H))
    assert not hashes


@pytest.mark.parametrize(("damage", "reason"), [
    ("lineage", "S12A_LINEAGE_BINDING"),
    ("wal", "S12A_CATALOG_JOURNAL_MODE"),
    ("origin_record", "B2_EVIDENCE_CHANGED"),
])
def test_historical_reader_rejects_mismatched_metadata(
    world: FixtureWorld,
    monkeypatch: pytest.MonkeyPatch,
    damage: str,
    reason: str,
) -> None:
    def configure(cfg: dict[str, Any]) -> None:
        if damage == "lineage":
            cfg["lineage_binding_sha256"] = "b" * 64

    cfg, out, scratch, _ = lp1_configuration(world, configure=configure)
    path = world.catalog.path
    hashes = observe_hashes(monkeypatch, path)
    if damage == "wal":
        io.write(path.parent / (path.name + "-wal"), b"unapproved fixture wal")
    if damage != "origin_record":
        with pytest.raises(contract.Stage12Error, match=reason):
            cli.execute("plan-calibration", cli.Session(make_port(world, cfg), cfg, out, scratch, H))
        assert not hashes
        return
    with pytest.raises(contract.Stage12Error, match=reason):
        with closing(make_port(world, cfg)) as runtime:
            cli.Session(runtime, cfg, out, scratch, H).require("plan-calibration")
            runtime.open_catalog()
            digest = cfg[admission.SOURCE]["grant_sha256"]
            (world.records.root / (digest + ".json")).write_bytes(b"fixture origin replaced")
            runtime.open_catalog()
    assert len(hashes) == 2



@pytest.mark.parametrize("size", [2, 4])
def test_registered_hash_byte_bound_rejects_short_or_growing_original(tmp_path: Path, size: int) -> None:
    path = tmp_path / "invented-sqlite-bytes"
    path.write_bytes(b"abc")
    with pytest.raises(s11_semantic_contract.Stage11Error, match="S11_LENGTH_INVALID"):
        s11_semantic_contract.sha256_file(path, expected_bytes=size)
