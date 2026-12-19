"""Explicit catalog origins and the unissued Stage 12A postflight adapter."""
from . import s12_b2_catalog as catalogs

import os
from functools import partial
from pathlib import Path

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable
    from . import s12_b2_evidence as evidence
    from . import s12_public_operations as public

from . import s12_b2_contract as b
from . import s12_retrieval_contract as contract
from . import s12_storage as io
from . import s12a_local_preparation as local
from . import s12a_handoff_v1 as handoff

POLICY_SHA256 = handoff.POLICY
SOURCE = "catalog_source"
HISTORICAL = "HISTORICAL_B2"
STAGE12A = "STAGE12A"


def granted_record(records: 'evidence.Records', authority: 'public.Authority', digest: 'str', schema: 'Any') -> 'Any':
    raw = records.raw(digest)
    record = io.metadata(raw)
    optional = {name: shape for name, shape in schema.items() if isinstance(shape, tuple)}
    b.validate_type(
        {name: value for name, value in record.items() if name not in optional},
        {name: shape for name, shape in schema.items() if name not in optional},
    )
    for name, (shape,) in optional.items():
        b.require(name in record, "S12A_ADMISSION_RECORD")
        if record[name] is not None:
            b.validate_type(record[name], shape)
    b.require(raw == b.canonical(record), "S12A_ADMISSION_RECORD")
    authority.require("protected_input", digest, record)
    return record


def has_publication_metadata(root: 'Path') -> bool:
    if os.path.lexists(root / "accepted_inputs.json"):
        return True
    marker = root / "_COMMITTED"
    if not os.path.lexists(marker):
        return False
    raw = io.read(marker, limit=b.MAX_METADATA)
    try:
        return io.metadata(raw).get("schema_version") == local.VERSION
    except contract.Stage12Error:
        # Legacy stores can have a non-JSON commit marker.
        return False


def check_lineage(config: 'dict[str, Any]', records: 'evidence.Records', expected: 'Any') -> None:
    b.require(config.get("lineage_binding_sha256") == expected, "S12A_LINEAGE_BINDING")
    for field, stem in (("calibration_plan_sha256", "calibration_plan"),
                        ("selection_sha256", "calibration_selection")):
        if config.get(field) is not None:
            row = records.get(config[field], stem)
            b.require(row["lineage_binding_sha256"] == expected, "S12A_LINEAGE_BINDING")


def require_rollback_original(path: 'Path', charge: 'Callable[..., Any]'=lambda size: None) -> None:
    b.require(not any(os.path.lexists(str(path) + suffix)
                      for suffix in ("-wal", "-shm", "-journal")),
              "S12A_CATALOG_JOURNAL_MODE")
    charge(2)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        b.require(os.pread(fd, 2, 18) == b"\x01\x01", "S12A_CATALOG_JOURNAL_MODE")
    finally:
        os.close(fd)


def historical_origin(path: 'Path', config: 'dict[str, Any]', binding: 'dict[str, Any]', records: 'evidence.Records', authority: 'public.Authority', digest: 'str') -> 'Any':
    from . import s12a_retained_cost

    b.require(
        config["catalog_file_sha256"] != s12a_retained_cost.SELECTED_CATALOG_SHA
        and not path.is_relative_to(local.CONTROLLED_ROOT)
        and not (path.name == "catalog.sqlite" and path.parent.name in {"artifact", "pending"})
        and not has_publication_metadata(path.parent),
        "S12A_SOURCE_FAMILY",
    )
    scope = binding["population_scope"]
    origin = granted_record(records, authority, digest, {
        "schema_version": "=stage12_historical_b2_catalog_origin_v1",
        "scope": "=" + scope,
        "catalog_path": "T",
        "builder_result_sha256": "D",
    })
    builder = io.metadata(records.raw(origin["builder_result_sha256"]))
    b.validate_type(builder, {
        "catalog_file_sha256": "D", "input_binding_sha256": "D", "lineage_binding_sha256": "D",
    })
    b.require(
        origin["catalog_path"] == str(path)
        and builder["catalog_file_sha256"] == config["catalog_file_sha256"]
        and builder["input_binding_sha256"] == b.digest(binding),
        "S12A_SOURCE_ORIGIN",
    )
    check_lineage(config, records, builder["lineage_binding_sha256"])
    from .s12a_registered_original import file_identity

    b.require(path.is_file(), "B2_CATALOG_MISSING")
    io.private_directory(path.parent)
    catalogs.s11io.private(path)
    identity = file_identity(path.lstat())

    def check_identity() -> None:
        b.require(path.is_file() and identity == file_identity(path.lstat()),
                  "S12A_ORIGINAL_IDENTITY")
        require_rollback_original(path)

    def reauthorize() -> None:
        authority.require("protected_input", digest, io.metadata(records.raw(digest)))
        records.raw(origin["builder_result_sha256"])

    return partial(
        catalogs.Catalog, path, binding, expected_file_sha256=builder["catalog_file_sha256"],
        read_only=True,
        check_identity=check_identity, reauthorize=reauthorize,
    )


def completion_from_originals(records: 'evidence.Records', originals: 'Any', *, fixture: 'bool') -> 'tuple[Any, ...]':
    """Replay the native verifier. The completion identity names its raw inputs."""
    from . import s12a_postflight as post

    controls = tuple(records.raw(originals[name]) for name in post.CONTROL_MEMBERS)
    parse = post.fixture_control_from_originals if fixture else post.control_from_originals
    try:
        _, producer, proof = parse(*controls)
        provenance = post.provenance_from_originals(
            producer, records.raw(originals["stage10_manifest"]),
            records.raw(originals["stage11_manifest"]), fixture=fixture,
        )
        capture = records.raw(originals["capture"])
        if fixture:
            result = post.verify_fixture(capture, producer, proof, provenance)
        else:
            result = post.verify(capture, post.JOB_ID, producer, proof, provenance)
    except contract.Stage12Error:
        raise
    except (ValueError, KeyError, TypeError, IndexError) as error:
        raise contract.Stage12Error("S12A_POSTFLIGHT_EVIDENCE") from error
    b.require(result["verification"] == "COMPLETION_EVIDENCE_VERIFIED",
              "S12A_COMPLETION_REQUIRED")
    binding = producer["input_binding"]
    counts = proof["outcomes"]["VALIDATE_RELATIONS"]["value"]
    b.require(
        all(counts[count] == binding[bound] for count, bound in (
            ("sources", "source_count"), ("mapping_links", "map_count"),
            ("hypothesis_links", "map_count"), ("semantic_requests", "semantic_count"),
        )),
        "S12A_POSTFLIGHT_BINDING_COUNTS",
    )
    seal = local.artifact_seal(producer, result["catalog_sha256"], b.digest(provenance))
    member_sizes = {
        "catalog.sqlite": str(proof["input_identity_after"]["bytes"]),
        "binding.json": str(len(b.canonical(producer["input_binding"]))),
        "accepted_inputs.json": str(len(b.canonical(provenance))),
        "_COMMITTED": str(len(b.canonical(seal))),
    }
    b.require(post.parse_capture(capture)["MEMBER"] == member_sizes,
              "S12A_POSTFLIGHT_MEMBER_SIZE")
    completion = {
        "schema_version": "stage12a_consumer_completion_v1",
        "originals_sha256": b.digest(originals),
        "verified_result": result,
        "catalog_bytes": proof["input_identity_after"]["bytes"],
        "binding_sha256": b.digest(producer["input_binding"]),
        "provenance_sha256": b.digest(provenance),
    }
    return producer, provenance, completion


def authorized_stage12a(path: 'Path', config: 'dict[str, Any]', binding: 'dict[str, Any]', records: 'evidence.Records', authority: 'public.Authority', digest: 'str', *, invocation: 'Any') -> 'tuple[Any, ...]':
    from . import s12a_postflight as post
    from .s12a_registered_original import RESOURCE_SCHEMA

    scope = binding["population_scope"]
    fixture = scope == b.SYNTHETIC and config["runtime"]["population_scope"] == b.SYNTHETIC
    successor = config.get("schema_version") in handoff.SUCCESSORS
    if successor:
        handoff.config_shape(config)
        b.require(invocation is not None, "S12A_ORIGINAL_PRECHARGE_REQUIRED")
        assert invocation is not None
        reference = config["handoff"]
        role = invocation.role
        b.require(reference["monitor_role_sha256"] == role.digest
                  and reference["budget_sha256"] == invocation.digest
                  and reference["release_sha256"] == role.record["release_sha256"]
                  and role.path == path, "S12A_MONITOR_ROLE_BINDING")
        extra = {"release_sha256": "=" + reference["release_sha256"],
                 "monitor_role_sha256": "=" + role.digest, "budget_sha256": "=" + invocation.digest}
    else:
        b.require(fixture, "S12A_ADMISSION_POLICY_UNISSUED")
        extra = {}
    grant = granted_record(records, authority, digest, {
        "schema_version": "=stage12a_consumer_permission_v2" if successor else "=stage12a_consumer_permission_v1",
        "scope": "=" + scope,
        "policy_sha256": "=" + POLICY_SHA256,
        **extra,
        "originals_sha256": "D",
        "acceptance_sha256": "D",
        "registration_sha256": "D",
    })
    originals = granted_record(records, authority, grant["originals_sha256"], {
        "schema_version": "=stage12a_postflight_originals_v1",
        "scope": "=" + scope,
        **dict.fromkeys((*post.CONTROL_MEMBERS, "stage10_manifest", "stage11_manifest", "capture"), "D"),
    })
    producer, provenance, completion = completion_from_originals(records, originals, fixture=fixture)
    result = completion["verified_result"]
    b.require(result["population_scope"] == scope and producer["input_binding"] == binding,
              "S12A_ADMISSION_BINDING")
    b.require(path == Path(result["artifact"]) / "catalog.sqlite", "S12A_ADMISSION_PATH")
    b.require(result["catalog_sha256"] == config["catalog_file_sha256"], "S12A_ADMISSION_HASH")
    check_lineage(config, records, provenance["lineage_projection_sha256"])
    acceptance = granted_record(records, authority, grant["acceptance_sha256"], {
        "schema_version": "=stage12a_owner_acceptance_v1",
        "scope": "=" + scope,
        "completion_sha256": "D",
        "decision": "=ACCEPTED",
    })
    completion_digest = b.digest(completion)
    b.require(acceptance["completion_sha256"] == completion_digest, "S12A_OWNER_ACCEPTANCE_REQUIRED")
    # Identity of the published catalog is absent from the native capture.
    # This separate registration names the actual accepted published original.
    registration_id = grant["registration_sha256"]
    registration = granted_record(records, authority, registration_id, {
        "schema_version": "=stage12a_published_original_v1",
        "scope": "=" + scope,
        "completion_sha256": "D",
        "catalog_path": "T",
        "identity": "U[]",
        "resources": (RESOURCE_SCHEMA,),
    })
    b.require(
        registration["completion_sha256"] == completion_digest
        and registration["catalog_path"] == str(path)
        and len(registration["identity"]) == 9
        and registration["identity"][2] == completion["catalog_bytes"],
        "S12A_ORIGINAL_REGISTRATION",
    )
    if invocation is not None:
        role = invocation.role
        resources = registration["resources"]
        b.require(
            resources is not None and role.record["registration_sha256"] == registration_id
            and role.identity == registration["identity"]
            and resources["generated_roots"] == role.record["generated_roots"]
            and role.identity[8] * 512 <= resources["occupied_bytes_limit"],
            "S12A_ORIGINAL_REGISTRATION",
        )
        assert resources is not None
    if config.get("schema_version") == handoff.NATIVE_PLAN_CONFIG:
        from . import s12b_native_plan

        s12b_native_plan.check_original(config, grant, registration, binding)
    return grant, originals, producer, provenance, result, registration, fixture


def open_stage12a(path: 'Path', config: 'dict[str, Any]', binding: 'dict[str, Any]', records: 'evidence.Records', authority: 'public.Authority', digest: 'str') -> 'Any':
    from . import s12a_postflight as post
    from .s12a_registered_original import RegisteredOriginal

    port = getattr(authority, "port", None)
    invocation = getattr(port, "ra_original_invocation", None)
    if invocation is not None:
        b.require(invocation.claimed, "S12A_ORIGINAL_PRECHARGE_REQUIRED")
    grant, originals, producer, provenance, result, registration, fixture = authorized_stage12a(
        path, config, binding, records, authority, digest, invocation=invocation,
    )
    registration_id = grant["registration_sha256"]
    original = RegisteredOriginal(
        path, registration_id, registration, authority, fixture=fixture, invocation=invocation,
        reuse_hashes=config.get("schema_version") in handoff.PLAN_CONFIGS,
    )
    envelope = local.ArtifactEnvelope(
        path.parent, producer, expected_catalog_sha256=result["catalog_sha256"],
        expected_provenance=provenance, charge=original.charge_metadata,
    )
    b.require(b.digest(envelope.seal) == result["seal_sha256"], "S12A_ADMISSION_SEAL")
    original.envelope_check = envelope.verify_identity
    original.check_identity()
    require_rollback_original(path, original.charge_metadata)

    def reauthorize() -> None:
        # Verify the exact bytes again. Parsing those same bytes a second
        # time cannot change the completion or the separately accepted result.
        for value in (digest, grant["originals_sha256"], grant["acceptance_sha256"], registration_id):
            authority.require("protected_input", value, io.metadata(records.raw(value)))
        if invocation is not None:
            release = invocation.role.record["release_sha256"]
            adoption = io.metadata(records.raw(release))["adoption_sha256"]
            for value in (release, adoption, invocation.role.digest, invocation.digest):
                authority.require("protected_input", value, io.metadata(records.raw(value)))
        for key in (*post.CONTROL_MEMBERS, "stage10_manifest", "stage11_manifest", "capture"):
            records.raw(originals[key])

    return partial(
        catalogs.Catalog, path, binding, expected_file_sha256=envelope.catalog_sha256,
        read_only=True, check_identity=envelope.verify_identity, original=original,
        reauthorize=reauthorize,
    )


def prepare_catalog(config: 'dict[str, Any]', binding: 'dict[str, Any]', records: 'evidence.Records', authority: 'public.Authority') -> 'Any':
    """Check grants and cheap originals before opening a catalog."""

    path = Path(config["catalog_path"])
    b.require(path.is_absolute() and ".." not in path.parts, "S12A_ADMISSION_PATH")
    b.require(SOURCE in config, "S12A_SOURCE_REQUIRED")
    selection = config[SOURCE]
    b.validate_type(selection, {
        "family": {"enum": [HISTORICAL, STAGE12A]}, "grant_sha256": "D",
    })
    if selection["family"] == HISTORICAL:
        return historical_origin(path, config, binding, records, authority, selection["grant_sha256"])
    return open_stage12a(path, config, binding, records, authority, selection["grant_sha256"])


def open_catalog(config: 'dict[str, Any]', binding: 'dict[str, Any]', records: 'evidence.Records', authority: 'public.Authority') -> 'Any':
    return prepare_catalog(config, binding, records, authority)()
