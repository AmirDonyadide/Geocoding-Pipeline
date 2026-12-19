"""Fictional 12A control originals and native capture; never use real job IDs."""

from __future__ import annotations
from typing import Any
from pathlib import Path

from test_stage12a_postflight import case as native_case, encode
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_storage as io,
    s12a_catalog_admission as admission,
    s12a_local_preparation as local,
    s12a_postflight as post,
    s12a_registered_original as registered,
)


def fictional_manifests() -> tuple[Any, Any]:
    _, _, _, provenance = getattr(native_case, "__wrapped__")()
    return (
        b.canonical({"input_binding": provenance["lineage_binding"]}),
        b.canonical({
            **provenance["stage11_manifest"],
            "input_binding": provenance["stage10_binding"],
        }),
    )


def native_originals(
    world: Any,
    output: Any,
    size: int,
    catalog_hash: Any,
) -> tuple[Any, dict[str, Any], Any, Any, Any]:
    native, producer, proof, _ = getattr(native_case, "__wrapped__")()
    authority = b.canonical({"origin": "SYNTHETIC_ONLY", "job_id": post.FIXTURE_JOB})
    producer.update(
        population_scope=b.SYNTHETIC, input_binding=world.catalog.binding,
        output_path=str(output), authorization_record_sha256=b.sha(authority).hex(),
    )
    manifest10, manifest11 = fictional_manifests()
    provenance = post.provenance_from_originals(producer, manifest10, manifest11, fixture=True)
    identity = proof["input_identity_after"]
    identity["bytes"] = size
    proof.update(origin="SYNTHETIC_ONLY", relation_evidence={
        "origin": "SYNTHETIC_ONLY", "catalog_sha256": catalog_hash,
    })
    counts = world.catalog.validate_relations()
    proof["outcomes"]["VALIDATE_RELATIONS"]["value"] = counts
    proof["observations"] = {
        name: {"rows": world.catalog.db.execute(f"select count(*) from {name}").fetchone()[0]}
        for name in ("occurrence_tuple", "stratum")
    }
    channels = world.catalog.db.execute("select count(*) from channel").fetchone()[0]
    config_hash = b.digest(producer)
    seal = local.artifact_seal(producer, catalog_hash, b.digest(provenance))
    seal_hash = b.digest(seal)
    native.update(CONFIGURATION=config_hash, AUTHORIZATION=producer["authorization_record_sha256"])
    receipts = native["RECEIPT"]
    for row in (*native["PROGRESS"], *receipts.values()):
        if "configuration_sha256" in row:
            row["configuration_sha256"] = config_hash
    receipts["seal"] = seal
    receipts["reconciliation.json"].update(
        selected_input_graph_sha256=b.digest(local.input_graph(provenance)),
        input_provenance_sha256=b.digest(provenance), catalog_sha256=catalog_hash,
        relation_evidence=proof["relation_evidence"],
        counts={key: counts[key] for key in ("sources", "contexts", "hypothesis_links",
                "family_decisions", "semantic_requests", "mapping_links")} | {"channels": channels},
    )
    receipts["publication.json"].update(seal=seal, seal_sha256=seal_hash, catalog_bytes=size)
    receipts["reopening.json"].update(
        catalog_sha256=catalog_hash, seal_sha256=seal_hash, counts=counts.copy(),
        additional_counts={"channel": channels} | {
            name: value["rows"] for name, value in proof["observations"].items()
        },
    )
    native["MEMBER"] = {
        "catalog.sqlite": str(size),
        "binding.json": str(len(b.canonical(producer["input_binding"]))),
        "accepted_inputs.json": str(len(b.canonical(provenance))),
        "_COMMITTED": str(len(b.canonical(seal))),
    }
    native["DIGEST"] = {
        "binding.json": b.digest(producer["input_binding"]),
        "accepted_inputs.json": b.digest(provenance), "_COMMITTED": seal_hash,
    }
    native["RETAINED"] = f"11|600|60099|58194|1|{size}|20|30"
    receipt = {
        "job_id": post.FIXTURE_JOB, "source_sha": post.FIXTURE_SOURCE,
        "configuration_sha256": config_hash, "launcher_sha256": "1" * 64,
        "expected_artifact": str(output / "artifact"), "application_seconds": 169200,
        "scheduler_seconds": 172800, "final_reserve_seconds": 3600, "requeue": False,
    }
    binding = {
        "sha": post.FIXTURE_SOURCE, "config_sha": config_hash,
        "launcher_sha256": "1" * 64, "output": str(output),
        "configuration": str(output.parent / "controls" / "CONFIGURATION.record"),
        "controls": str(output.parent / "controls"),
        "source": str(output.parent / "fictional-source"),
    }
    originals = {
        "schema_version": "stage12a_postflight_originals_v1",
        "scope": b.SYNTHETIC,
        "replacement_receipt": world.put(receipt),
        "run_binding": world.put(binding),
        "configuration": world.put(producer),
        "authorization": world.put(io.metadata(authority)),
        "original_configuration": world.put({"origin": "SYNTHETIC_ONLY", "job_id": 41}),
        "retained_proof": world.put(proof),
        "stage10_manifest": world.put(io.metadata(manifest10)),
        "stage11_manifest": world.put(io.metadata(manifest11)),
    }
    return native, originals, producer, provenance, seal


def capture_record(world: Any, native: Any) -> Any:
    raw = encode(native)
    digest = b.sha(raw).hex()
    path = world.records.root / (digest + ".json")
    if not path.exists():
        io.write(path, raw)
    return digest


def fixture_chain(
    world: Any,
    path: Path,
    native: Any,
    originals: Any,
    case: str,
    resources: Any=None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    originals["capture"] = capture_record(world, native)
    _, _, completion = admission.completion_from_originals(world.records, originals, fixture=True)
    completion_hash = b.digest(completion)
    if case == "incomplete_completion":
        native["PROGRESS"].pop()
    elif case == "interrupted_reopening":
        del native["RECEIPT"]["reopening.json"]
    elif case == "failed_reopening":
        receipt = native["RECEIPT"]["reopening.start"]
        native["RECEIPT"]["reopening.json"] = {
            **receipt, "status": "FAIL", "elapsed_ms": 50, "code": "INVENTED_FAILURE",
            "sqlite_errorcode": None,
        }
        native["ACCOUNTING"][str(post.FIXTURE_JOB)] = "FAILED|1:0|1|2-00:00:00"
    elif case == "replayed_job":
        native["ACCOUNTING"]["17"] = native["ACCOUNTING"].pop(str(post.FIXTURE_JOB))
    elif case == "wrong_revision":
        native["SOURCE"] = "2" * 40
    elif case == "replayed_configuration":
        native["CONFIGURATION"] = "2" * 64
    elif case == "wrong_native_binding_count":
        key = "semantic_requests"
        proof = io.metadata(world.records.raw(originals["retained_proof"]))
        proof["outcomes"]["VALIDATE_RELATIONS"]["value"][key] += 1
        for phase in ("reconciliation", "reopening"):
            native["RECEIPT"][phase + ".json"]["counts"][key] += 1
        originals["retained_proof"] = world.put(proof)
    elif case == "wrong_native_member_size":
        native["MEMBER"]["accepted_inputs.json"] = "123"
    elif case == "different_complete_capture":
        native["ACCOUNTING"][str(post.FIXTURE_JOB)] = "COMPLETED|0:0|2|2-00:00:00"
    elif case == "tampered_capture":
        capture_path = world.records.root / (originals["capture"] + ".json")
        capture_path.write_bytes(encode(native) + b"\n")
    if case != "tampered_capture":
        originals["capture"] = capture_record(world, native)
    if case == "wrong_run_control":
        receipt = io.metadata(world.records.raw(originals["replacement_receipt"]))
        receipt["expected_artifact"] = "/synthetic/other/artifact"
        originals["replacement_receipt"] = world.put(receipt)
    acceptance = {
        "schema_version": "stage12a_owner_acceptance_v1",
        "scope": b.SYNTHETIC, "decision": "ACCEPTED",
        "completion_sha256": "9" * 64 if case == "mismatched_acceptance" else completion_hash,
    }
    accepted = "9" * 64 if case == "absent_acceptance" else world.put(acceptance)
    registration = {
        "schema_version": "stage12a_published_original_v1", "scope": b.SYNTHETIC,
        "catalog_path": str(path), "completion_sha256": completion_hash,
        "identity": registered.file_identity(path.lstat()), "resources": resources,
    }
    if case == "wrong_registration":
        registration["identity"][1] += 1
    permission = {
        "schema_version": "stage12a_consumer_permission_v1", "scope": b.SYNTHETIC,
        "policy_sha256": admission.POLICY_SHA256, "originals_sha256": world.put(originals),
        "acceptance_sha256": accepted, "registration_sha256": world.put(registration),
    }
    grant_id = world.put(permission)
    approved = {
        "consumer": (grant_id, permission),
        "completion": (permission["originals_sha256"], originals),
        "acceptance": (accepted, acceptance),
        "registration": (permission["registration_sha256"], registration),
    }
    grants = [
        {"purpose": "protected_input", "evidence_sha256": digest, "context_sha256": b.digest(record)}
        for role, (digest, record) in approved.items() if case != f"absent_{role}_grant"
    ]
    return {"family": admission.STAGE12A, "grant_sha256": grant_id}, grants
