"""Explicit B2 phase entrypoint. No installed live adapter or permission defaults.

A separately reviewed runtime port supplies authority, local evidence, exact
accepted-input readers and transport. This module owns phase sequencing; the
port cannot replace calibration, capture, recovery or publication algorithms.
"""

from __future__ import annotations

# ruff: noqa: E402 -- the source-owned role clock must precede native imports.
from typing import Callable
import time as _entry_clock

# Source-owned worker entry precedes all stage/native imports and input reads.
# RA callers carry this exact value; initialization cannot reset its budget.
_RESOURCE_ROLE_ENTRY_NS = _entry_clock.monotonic_ns()

import argparse
from dataclasses import dataclass
import importlib.util
import json
from pathlib import Path
from typing import Any

from .stages import s12_b2_contract as b
from .stages import s12_b2_operations as operations
from .stages import s12_b2_calibration as calibration
from .stages import s12_b2_planning as planning
from .stages import s12_b2_pipeline as pipeline
from .stages import s12_b2_publication as publication
from .stages import s12_b2_evidence as evidence
from .stages import s12_b2_phase_io as phase_io
from .stages import s12_b2_catalog as catalogs
from .stages import s12_b2_lineage as lineage
from .stages import s12_b2_local_preparation as local
from contextlib import ExitStack
from .stages import s12_public_journal as journal
from .stages import s12_storage as io
from .stages import s12_retrieval_contract as c
from .stages import s12_v01_runner as v01
from .stages import s12_v01_observational as observational

PHASES = (
    "build-catalog",
    "build-workload",
    "offline-preflight",
    "preflight",
    "plan-calibration",
    "prepare-bootstrap",
    "run-campaign",
    "close-campaign",
    "evaluate-calibration",
    "run-direct-n",
    "close-window",
    "publish",
    "reopen",
)


@dataclass
class Session:
    """Runtime injection only; never serialized as authority or scientific data."""

    port: Any
    configuration: dict[str, Any]
    output: Path
    scratch: Path
    authorization_sha256: str

    def require(self, phase: str) -> None:
        if hasattr(self.port, "bind_session"):
            self.port.bind_session(
                phase,
                self.configuration,
                self.output,
                self.scratch,
                self.authorization_sha256,
            )
        from .stages import s12b_verify_contract as verify
        allowed = verify.PHASES if verify.selected(self.configuration) else PHASES
        b.require(phase in allowed, "B2_PHASE_INVALID")
        b.validate_type(self.authorization_sha256, "D")
        b.require(
            self.port.population_scope in (b.DEVELOPMENT, b.SYNTHETIC),
            "B2_POPULATION_SCOPE",
        )
        b.require(
            bool(self.port.test_only) == (self.port.population_scope == b.SYNTHETIC),
            "B2_POPULATION_SCOPE",
        )
        if self.port.population_scope == b.DEVELOPMENT:
            from ..execution_policy import require_goethe_nhr_slurm

            require_goethe_nhr_slurm("stage12 observational " + phase)
        self.port.authority.require(
            "phase_" + phase,
            self.authorization_sha256,
            {
                "configuration_sha256": b.digest(self.configuration),
                "population_scope": self.port.population_scope,
            },
        )
        io.private_directory(self.output.parent)
        io.private_directory(self.scratch.parent)


def execute(phase: str, session: Session) -> Any:
    if getattr(session.port,"ra_enabled",False):
        from .stages import s12_b2_ra_g1_resources as ra
        return ra.execute_phase(phase,session)
    # Port cleanup cannot replace an initiating failure. Successful return still
    # requires cleanup/source validation to succeed; no result is printed early.
    try:
        with ExitStack() as resources:
            result = _execute(phase, session, resources)
    except BaseException:
        try:
            if hasattr(session.port, "close"):
                session.port.close()
        except BaseException:
            pass
        raise
    if hasattr(session.port, "close"):
        session.port.close()
    return result


def catalog_for(session: Session, resources: ExitStack) -> catalogs.Catalog:
    if session.port.test_only:
        fixture: catalogs.Catalog = session.port.open_catalog()
        return fixture
    return admitted_catalog_for(session, resources)


def admitted_catalog_for(session: Session, resources: ExitStack) -> catalogs.Catalog:
    """Open and verify a fresh catalog through the shared admission path."""
    port, config = session.port, session.configuration
    port.gate.check()
    binding = port.records.get(config["input_binding_sha256"], "stage11_input_binding")
    port.authority.require("protected_input", b.digest(binding), binding)
    from .stages import s12a_catalog_admission as admission

    catalog: catalogs.Catalog = admission.open_catalog(config, binding, port.records, port.authority)
    resources.callback(catalog.close)
    catalog.verify()
    return catalog


def open_observations(session: Session, catalog: catalogs.Catalog, resources: ExitStack) -> tuple[Any, ...]:
    return tuple(
        reader.observation for reader in open_readers(session, catalog, resources)
    )


def open_readers(session: Session, catalog: catalogs.Catalog, resources: ExitStack) -> tuple[publication.ArtifactReader, ...]:
    port = session.port
    result = []
    specs = session.configuration["calibration_publications"]
    b.require(type(specs) is list and 1 <= len(specs) <= 10, "B2_CALIBRATION_TOTALITY")
    for i, spec in enumerate(specs):
        b.require(set(spec) == {"path", "manifest_sha256"}, "B2_ARTIFACT_SPEC")
        root = Path(spec["path"])
        expected = bytes.fromhex(spec["manifest_sha256"])
        b.require(
            b.sha(io.read(root / "manifest.json")) == expected, "B2_MANIFEST_HASH"
        )
        retained = io.metadata(io.read(root / "campaign.json"))
        # Immutable publication inventory is checked before its operational path is used.
        manifest = io.metadata(io.read(root / "manifest.json"))
        io.verify_inventory(
            root,
            manifest["inventory"],
            extra={"manifest.json", "registration.json", "_COMMITTED"},
        )
        campaign = phase_io.CampaignReader(
            Path(retained["operational_root"]),
            catalog=catalog,
            rules=port.response_rules,
            gate=port.gate,
            closure_hash=retained["campaign_closure_sha256"],
            scratch=session.scratch / ("campaign_" + str(i)),
            control_adapters=port.control_adapters,
        )
        resources.callback(campaign.close)
        counter = [0]

        def validate(
            root: Path = root, expected: bytes = expected, campaign: Any = campaign, counter: list[int] = counter, i: int = i
        ) -> Any:
            counter[0] += 1
            return publication.validate_terminal(
                root,
                expected,
                committed=True,
                validate_science=lambda r, m: publication.scientific_reopen(
                    r,
                    m,
                    catalog=catalog,
                    rules=port.response_rules,
                    scratch=session.scratch / (f"artifact_{i}_{counter[0]}"),
                    memory_bytes=session.configuration["external_sort_memory_bytes"],
                    gate=port.gate,
                    verify_campaign=campaign.validate,
                ),
            )

        reader = publication.ArtifactReader(
            root,
            expected,
            scratch=session.scratch / (f"artifact_{i}.sqlite"),
            catalog=catalog,
            rules=port.response_rules,
            validate_artifact=validate,
        )
        resources.callback(reader.close)
        result.append(reader)
    return tuple(result)


def calibration_checks(session: Session, catalog: catalogs.Catalog, resources: ExitStack, plan: dict[str, Any]) -> tuple[dict[str, Any] | None, Callable[[], Any] | None, Callable[[], None] | None]:
    port, config = session.port, session.configuration
    reader_root = session.scratch.parent / (session.scratch.name + "_readers")
    io.reserve(reader_root)
    reader_session = Session(
        port, config, session.output, reader_root, session.authorization_sha256
    )
    observations = (
        open_observations(reader_session, catalog, resources)
        if config["N_decision_sha256"] is not None
        else ()
    )
    n = (
        port.records.get(config["N_decision_sha256"], "n_decision")
        if config["N_decision_sha256"] is not None
        else None
    )
    b.require(n is None or bool(observations), "B2_CALIBRATION_TOTALITY")

    def adequacy() -> Any:
        selection, _ = planning.load_selection(
            port.records,
            port.gate.selection_hash,
            catalog,
            authority=port.authority,
            scratch=reader_root
            / ("selection_" + str(len(list(reader_root.iterdir()))) + ".sqlite"),
        )
        return calibration.evaluate(
            catalog,
            selection,
            observations,
            window_hash=plan["window_plan_sha256"],
            selection_hash=port.gate.selection_hash,
            authority=port.authority,
            comparison_writer=lambda row: None,
        )

    def retention() -> None:
        assert n is not None
        full = next(x for x in observations if x.kind == "FULL_C")
        if n["result_limit"] == full.size:
            candidate = full
        else:
            reader = phase_io.CampaignReader(
                port.segment,
                catalog=catalog,
                rules=port.response_rules,
                gate=port.gate,
                closure_hash=config["campaign_closure_sha256"],
                scratch=reader_root
                / ("direct_reader_" + str(len(list(reader_root.iterdir())))),
                control_adapters=port.control_adapters,
            )
            resources.callback(reader.close)
            candidate = reader.observation
        if n["result_limit"] == full.size:
            b.require(
                candidate.publication_sha256 == full.publication_sha256
                and plan["workload_kind"] == "FULL_C",
                "B2_FULL_C_REUSE",
            )
            full.validate()
        else:
            calibration.direct_n(
                catalog,
                full,
                candidate,
                N=n["result_limit"],
                decision=n,
                authority=port.authority,
                comparison_writer=lambda row: None,
            )

    return n, adequacy if n else None, retention if n else None


def evaluation_inputs(session: Session, report: dict[str, Any]) -> dict[str, Any]:
    """Bind the descriptive counters to the phase without changing the N evidence."""
    config = session.configuration
    return {
        "selection_sha256": config["selection_sha256"],
        "window_plan_sha256": config["window_plan_sha256"],
        "publications": config["calibration_publications"],
        "configuration_sha256": b.digest(config),
        "authority_sha256": session.authorization_sha256,
        "descriptive_report": report,
    }


def _execute(phase: str, session: Session, resources: ExitStack) -> Any:
    """Return metadata only; source fields and exception bodies never go to CLI."""
    session.require(phase)
    if phase == "verify-catalog":
        from .stages import s12b_catalog_readiness
        return s12b_catalog_readiness.verify(session)
    port = session.port
    config = session.configuration
    from .stages import s12b_integrated_plan as integrated
    if integrated.selected(config):
        b.require(phase == integrated.PHASE, "S12B_PLAN_SCOPE")
        return integrated.run(session)
    if getattr(port, "local_only", False) and phase in {
        "prepare-bootstrap",
        "build-workload",
        "offline-preflight",
    }:
        return getattr(port,"local_contract",local).execute_metadata(phase, session, resources, catalog_for)
    if phase == "build-catalog":
        b.require(
            port.population_scope == b.DEVELOPMENT, "B2_ACCEPTED_POPULATION_REQUIRED"
        )
        port.gate.check()
        binding = port.records.get(
            config["input_binding_sha256"], "stage11_input_binding"
        )
        io.reserve(session.scratch)
        projection = lineage.LineageProjection.open(
            stage08_root=Path(config["stage08_root"]),
            stage09_root=Path(config["stage09_root"]),
            stage06_root=Path(config["stage06_root"]),
            scratch=session.scratch / "lineage",
            memory_bytes=config["external_sort_memory_bytes"],
            authority=port.authority,
            interpretation=config["witness_interpretation"],
            interpretation_sha256=config["witness_interpretation_sha256"],
        )
        resources.callback(projection.close)
        if getattr(port, "local_only", False):
            resources.enter_context(getattr(port,"local_contract",local).lineage_scope(port, projection))
        catalog = catalogs.build_accepted(
            session.output,
            Path(config["stage11_root"]),
            binding,
            repository=Path(__file__).resolve().parents[3],
            lineage=projection,
            authority=port.authority,
            scratch=session.scratch / "catalog_join",
            memory_bytes=config["external_sort_memory_bytes"],
        )
        resources.callback(catalog.close)
        result = {
            "catalog_file_sha256": catalog.file_sha256,
            "input_binding_sha256": b.digest(binding),
            "lineage_binding_sha256": projection.binding_sha256,
        }
        io.write(
            session.output.parent / (session.output.name + ".identity.json"),
            b.canonical(result),
        )
    elif phase == "plan-calibration":
        catalog = catalog_for(session, resources)
        selected = calibration.select(
            catalog,
            session.scratch,
            C=config["C"],
            T=config["T"],
            supported=port.authority.supported_size(
                config["capability_evidence_sha256"]
            ),
            authority=port.authority,
            decision_hash=config["depth_decision_sha256"],
        )
        core = planning.seal_core(
            port.records,
            selected,
            catalog,
            lineage_hash=config["lineage_binding_sha256"],
            capability_hash=config["capability_evidence_sha256"],
            decision_hash=config["depth_decision_sha256"],
            owner=port.assert_administrative_owner,
            secret_guard=port.secret_guard,
        )
        result = {"calibration_plan_sha256": core, "scientific_N_selected": False}
    elif phase == "prepare-bootstrap":
        # A bootstrap cannot name a future admission hash. Acquire the finite
        # reviewed preflight records first, then bind the returned actual hash
        # in a separately scoped admission/preflight configuration.
        result = {
            "bootstrap_acquisition_sha256": port.prepare_bootstrap(),
            "admission_issued": False,
            "dispatch_authorized": False,
        }
    elif phase == "preflight":
        # Bootstrap is the sole writer before the campaign's sole writer exists.
        values = port.campaign_inputs()
        profile, plan, start, science, admission, works = values
        catalog = catalog_for(session, resources)
        catalog.verify()
        port.gate.validate_campaign(start, plan, admission)
        port.gate.validate_workload(
            catalog, profile, plan, works, admission, session.scratch
        )
        result = {
            "ready_for_separate_workload_decision": True,
            "profile_sha256": b.digest(profile),
            "plan_sha256": b.digest(plan),
            "admission_sha256": b.digest(admission),
            "implementation_does_not_authorize_dispatch": True,
        }
    elif phase in ("run-campaign", "run-direct-n"):
        profile, plan, start, science, admission, works = port.campaign_inputs()
        b.require(
            (phase == "run-direct-n") == (plan["workload_kind"] == "DIRECT_N"),
            "B2_PHASE_INVALID",
        )
        catalog = catalog_for(session, resources)
        port.gate.validate_campaign(start, plan, admission)
        port.gate.validate_workload(
            catalog, profile, plan, works, admission, session.scratch
        )
        port.gate.admit(
            admission["preflight_observation_sha256"], admission["segment_nonce"]
        )
        result = pipeline.run_segment(
            session.output,
            profile,
            plan,
            start,
            science,
            admission,
            catalog=catalog,
            work_factory=works,
            gate=port.gate,
            clock=port.clock,
            dispatch=port.dispatch,
            runtime_inventory=port.runtime_inventory,
            key=port.runtime_key(),
            rules=port.response_rules,
            control_adapters=port.control_adapters,
            free_bytes=port.free_bytes,
            writer_release_evidence=config["writer_release_authority_sha256"],
            close_segment=port.postflight_records,
            predecessor=port.predecessor,
            pause_requested=port.pause_requested,
            notice=port.notice,
            phase_check=port.check_deadline,
            phase_remaining_seconds=lambda: (
                max(0, port.deadline - port.clock.now_ns()) / 1e9
            ),
        )
    elif phase == "close-campaign":
        profile, plan, start, science, admission, works = port.campaign_inputs()
        port.verify_campaign()
        node = port.segment
        segments = []
        while node is not None:
            segments.append(
                operations.parse_selected(io.read(node / "snapshot.json"))[
                    "segment_closure_sha256"
                ]
            )
            node = journal.predecessor_root(node)
        result = evidence.campaign_closure(
            port.records,
            config["campaign_closure_sha256"],
            plan=plan,
            start=science,
            segments=list(reversed(segments)),
            authority=port.gate,
            population_scope=port.population_scope,
        )
    elif phase == "evaluate-calibration":
        from .stages import s12b_calibration_report

        catalog = catalog_for(session, resources)
        selection, _ = planning.load_selection(
            port.records,
            config["selection_sha256"],
            catalog,
            authority=port.authority,
            scratch=session.scratch,
        )
        # Scratch selection is a file; artifact readers use its private sibling directory.
        readers_root = session.scratch.parent / (session.scratch.name + "_readers")
        io.reserve(readers_root)
        reader_session = Session(
            port, config, session.output, readers_root, session.authorization_sha256
        )
        observations = open_observations(reader_session, catalog, resources)
        phase_writer = phase_io.PhaseOutput(
            session.output,
            writer_guard_ms=config["phase_writer_guard_ms"],
            max_bytes=config["phase_output_max_bytes"],
            max_rows=config["phase_output_max_rows"],
            secret_guard=port.secret_guard,
        )
        resources.callback(phase_writer.abort)
        result, report = s12b_calibration_report.evaluate_with_report(
            catalog,
            selection,
            observations,
            window_hash=config["window_plan_sha256"],
            selection_hash=config["selection_sha256"],
            authority=port.authority,
            comparison_writer=phase_writer.append,
        )
        result = phase_writer.finish(result, inputs=evaluation_inputs(session, report))
    elif phase == "close-window":
        result = evidence.window_closure(
            port.records,
            config["window_closure_sha256"],
            window_hash=config["window_plan_sha256"],
            campaigns=config["ordered_campaign_closure_hashes"],
            authority=port.gate,
        )
        # The separately reviewed append-only authority registry must record this
        # closing event before any further session can authorize dispatch.
        port.register_closed_window(config["window_closure_sha256"])
    elif phase == "publish":
        profile, plan, start, science, admission, works = port.campaign_inputs()
        catalog = catalog_for(session, resources)
        n, adequacy, retention = calibration_checks(session, catalog, resources, plan)
        result = publication.publish_campaign(
            session.output,
            session.scratch,
            segment=port.segment,
            start=start,
            scientific_start=science,
            profile=profile,
            plan=plan,
            catalog=catalog,
            rules=port.response_rules,
            gate=port.gate,
            campaign_closure_hash=config["campaign_closure_sha256"],
            verify_campaign=port.verify_campaign,
            memory_bytes=config["external_sort_memory_bytes"],
            window_closure_hash=config["window_closure_sha256"],
            calibration_inventory=config["calibration_inventory"],
            n_decision=n,
            verify_calibration=adequacy if n else None,
            verify_final_retention=retention if n else None,
        )
    elif phase == "reopen":
        catalog = catalog_for(session, resources)
        port.verify_campaign()
        retained = io.metadata(
            io.read(Path(config["publication_path"]) / "campaign.json")
        )
        n, adequacy, retention = calibration_checks(
            session, catalog, resources, retained["plan"]
        )
        result = publication.validate_terminal(
            Path(config["publication_path"]),
            bytes.fromhex(config["manifest_sha256"]),
            committed=True,
            validate_science=lambda root, manifest: publication.scientific_reopen(
                root,
                manifest,
                catalog=catalog,
                rules=port.response_rules,
                scratch=session.scratch,
                memory_bytes=config["external_sort_memory_bytes"],
                gate=port.gate,
                verify_campaign=port.verify_campaign,
                verify_calibration=adequacy,
                verify_final_retention=retention,
            ),
        )
    else:
        raise c.Stage12Error("B2_PHASE_INVALID")
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=(*PHASES, *v01.PHASES, observational.PREFLIGHT, observational.RUN))
    parser.add_argument("--configuration", type=Path, required=True)
    parser.add_argument("--configuration-sha256", required=True)
    parser.add_argument("--runtime-port", type=Path, required=True)
    parser.add_argument("--runtime-port-sha256", required=True)
    parser.add_argument("--authorization-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result: dict[str, Any]
        if args.phase == observational.RUN:
            result = observational.run_phase(args)
            print(json.dumps({"phase": args.phase, **result, "stage12_accepted": False}, sort_keys=True))
            return 0
        if args.phase in (*v01.PHASES, observational.PREFLIGHT):
            v01.guard_invocation(args.configuration, args.runtime_port)
        # These are explicit reviewed code/metadata inputs. No discovery through
        # environment variables, shell, service clients or credential stores.
        raw = io.read(args.configuration, limit=b.MAX_METADATA)
        code = io.read(args.runtime_port, limit=b.MAX_METADATA)
        b.require(
            b.sha(raw).hex() == args.configuration_sha256
            and b.sha(code).hex() == args.runtime_port_sha256,
            "B2_RUNTIME_INPUT_CHANGED",
        )
        config = io.metadata(raw)
        b.require(
            config["runtime_port_sha256"] == args.runtime_port_sha256,
            "B2_RUNTIME_INPUT_CHANGED",
        )
        from .stages import s12b_integrated_plan as integrated

        if integrated.selected(config):
            integrated.require_release()
        if args.phase in (*v01.PHASES, observational.PREFLIGHT):
            installed = Path(__file__).with_name("stage12_development_runtime_port.py")
            b.require(code == installed.read_bytes(), "V01_INSTALLED_PORT_REQUIRED")
            if args.phase == observational.PREFLIGHT:
                result = observational.Planner(config, args.output, args.scratch, args.authorization_sha256).execute()
            else:
                result = v01.execute(args.phase, config, args.output, args.scratch, args.authorization_sha256)
            print(json.dumps({"phase": args.phase, **result, "stage12_accepted": False}, sort_keys=True))
            return 0
        spec = importlib.util.spec_from_file_location(
            "_stage12_explicit_reviewed_port", args.runtime_port
        )
        b.require(spec is not None and spec.loader is not None, "B2_PORT_REQUIRED")
        assert spec is not None
        module = importlib.util.module_from_spec(spec)
        # Execute the exact verified bytes, avoiding a path reread/import race.
        exec(compile(code, str(args.runtime_port), "exec"), module.__dict__)
        from .stages import s12_b2_ra_g1_contract as ra_contract
        from .stages import s12a_handoff_v1 as handoff

        if config.get("schema_version") in (ra_contract.CONFIG, handoff.CONFIG):
            port = module.create_port(config,resource_role_entry_ns=_RESOURCE_ROLE_ENTRY_NS)
        else:
            port = module.create_port(config)
        result = execute(
            args.phase,
            Session(port, config, args.output, args.scratch, args.authorization_sha256),
        )
        if getattr(port,"ra_enabled",False):
            from .stages import s12_b2_ra_g1_resources as ra
            result_id=ra.result_digest(result)
        else:
            result_id=b.digest(result)
        print(
            b.canonical(
                {
                    "phase": args.phase,
                    "result_sha256": result_id,
                    "status": "OFFLINE_OR_EXPLICITLY_AUTHORIZED_PHASE_COMPLETE",
                    "stage12_accepted": False,
                }
            ).decode(),
            end="",
        )
        return 0
    except Exception:
        # Exceptions may contain protected query/config material; never echo them.
        print("STAGE12_B2_PHASE_FAILED; controlled evidence must be reviewed")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
