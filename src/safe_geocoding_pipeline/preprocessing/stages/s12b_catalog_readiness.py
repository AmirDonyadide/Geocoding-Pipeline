"""Catalogue-only verifier and opener for a separately selected phase.

The legacy RA-G1 phase roster does not select this operation. An invoker
must already hold a bound, offline-only session with the 12A original role.
"""

from contextlib import ExitStack

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any
    from . import s12_b2_catalog as catalog_module
    from ..stage12_development_cli import Session as DevelopmentSession

from ..stage12_development_cli import admitted_catalog_for
from . import s12_b2_contract as b
from . import s12_storage as io
from . import s12a_handoff_v1 as handoff

CATALOG_PHASE = "verify-catalog"
REPORT_LIMIT = 8192


def _check_bound_session(session: 'DevelopmentSession') -> 'Any':
    port = session.port
    scope = port.population_scope
    b.require(
        scope in (b.DEVELOPMENT, b.SYNTHETIC)
        and bool(port.test_only) == (scope == b.SYNTHETIC),
        "B2_POPULATION_SCOPE",
    )
    if port.phase == CATALOG_PHASE:
        b.require(port.config["schema_version"] == handoff.CATALOG_CONFIG, "S12B_CATALOG_SESSION")
    if scope == b.DEVELOPMENT:
        from ...execution_policy import require_goethe_nhr_slurm

        require_goethe_nhr_slurm("Stage 12B offline catalogue verification")
        from . import s12b_native_plan as native_plan
        from . import s12b_integrated_plan as integrated

        if native_plan.selected(session.configuration):
            integrated.require_release()
            b.require(port.phase == integrated.PHASE and port.integrated_plan, "S12B_NATIVE_SCOPE")
        else:
            b.require(port.phase == CATALOG_PHASE, "S12B_CATALOG_PHASE_UNSELECTED")
    config = session.configuration
    original = getattr(port, "ra_original_invocation", None)
    b.require(
        port.local_only and port.mode == "OFFLINE_ONLY"
        and config == port.config and config["schema_version"] in handoff.SUCCESSORS
        and config["catalog_source"]["family"] == "STAGE12A"
        and port.output == session.output and port.scratch == session.scratch
        and port.phase == config["runtime"]["phase"] and port.offline_guard is not None
        and original is not None and original.claimed,
        "S12B_CATALOG_SESSION",
    )
    assert port.offline_guard is not None
    assert original is not None
    port.check_deadline()
    port.offline_guard.assert_active()
    port.authority.require("phase_" + port.phase, session.authorization_sha256, {
        "configuration_sha256": b.digest(config),
        "population_scope": scope,
    })
    return original


def _inspect(session: 'DevelopmentSession', original: 'handoff.Invocation') -> 'Any':
    if session.port.phase == CATALOG_PHASE:
        from .s12b_verify_contract import check_temp
        check_temp(session.configuration)
    with ExitStack() as readers:
        catalog = admitted_catalog_for(session, readers)
        if session.port.phase == CATALOG_PHASE:
            check_temp(session.configuration, db=catalog.db)
        report = inspect_open(catalog, original)
        if session.port.phase == CATALOG_PHASE:
            check_temp(session.configuration, db=catalog.db)
        return report


def inspect_open(catalog: 'catalog_module.Catalog', original: 'handoff.Invocation') -> 'dict[str, Any]':
    counts = catalog.validate_relations()
    return {
        "schema_version": "stage12b_catalog_verification_v1",
        "scope": catalog.binding["population_scope"],
        "catalogue_sha256": catalog.file_sha256,
        "stage11_input_binding_sha256": b.digest(catalog.binding),
        "published_original_registration_sha256": original.role.record["registration_sha256"],
        "counts": counts,
    }


def verify(session: 'DevelopmentSession') -> 'Any':
    """Write the one aggregate result only after the admitted reader closes."""
    result = _inspect(session, _check_bound_session(session))
    raw = b.canonical(result)
    b.require(len(raw) <= REPORT_LIMIT, "S12B_CATALOG_REPORT_BOUND")
    io.write(session.output, raw)
    return result


def _read_receipt(session: 'DevelopmentSession') -> 'Any':
    session.port.charge_ra_original_read(1, REPORT_LIMIT + 1)
    return io.read(session.output, limit=REPORT_LIMIT)


def reopen(session: 'DevelopmentSession', expected: 'Any') -> 'Any':
    """Verify the previous result through a fresh original reader without writing."""
    original = _check_bound_session(session)
    session.port.gate.check()
    raw = _read_receipt(session)
    b.require(raw == b.canonical(expected), "S12B_CATALOG_REPORT_CHANGED")
    b.require(b.canonical(_inspect(session, original)) == raw, "S12B_CATALOG_REOPEN_CHANGED")
    b.require(_read_receipt(session) == raw, "S12B_CATALOG_REPORT_CHANGED")
    return expected
