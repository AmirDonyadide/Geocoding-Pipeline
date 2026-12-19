"""Synthetic receipt records for a fictitious job, with no scheduler or catalog I/O."""

from __future__ import annotations
from typing import Any
from copy import deepcopy
import subprocess

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s12a_local_preparation
from safe_geocoding_pipeline.preprocessing.stages import s12a_public_object_validation
from safe_geocoding_pipeline.preprocessing.stages import s12a_reconciliation
from safe_geocoding_pipeline.preprocessing.stages import s12a_retained_cost
from safe_geocoding_pipeline.preprocessing.stages import s12a_retained_state
from safe_geocoding_pipeline.preprocessing.stages import s12a_postflight as post

JOB = 42


@pytest.fixture
def case() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    config = {
        "source_git_sha": "a" * 40,
        "authorization_record_sha256": "b" * 64,
        "input_binding": {"fixture": "SYNTHETIC"},
        "output_path": "/synthetic/run",
        "population_scope": "SYNTHETIC",
        "resources": {"max_duration_seconds": 169200, "minimum_free_bytes": 1000},
    }
    # The proof/contract supply frozen counts in production. These values and
    # identities are independent synthetic metadata for the receipt verifier.
    counts = dict(
        sources=3,
        contexts=4,
        hypothesis_links=7,
        family_decisions=24,
        semantic_requests=2,
        mapping_links=7,
        standard_contexts=2,
        native_contexts=2,
        zero_query_contexts=1,
    )
    identity = dict(
        inode=11,
        mode=384,
        uid=60099,
        gid=58194,
        nlink=1,
        bytes=s12a_retained_state.EXPECTED["bytes"],
        mtime_ns=20,
        ctime_ns=30,
    )
    proof = {
        "outcomes": {"VALIDATE_RELATIONS": {"value": counts}},
        "observations": {"occurrence_tuple": {"rows": 2}, "stratum": {"rows": 2}},
        "input_identity_after": identity,
    }
    manifest = {"approved_anchor": "/synthetic/inputs", "files": []}
    provenance = {
        "lineage_binding": {
            "stage06_row_map": manifest,
            "stage08": manifest,
            "stage09": {
                **manifest,
                "reference_pack": {
                    "approved_anchor": "/synthetic/reference",
                    "relations": [
                        {
                            "name": "reference_object",
                            "files": [
                                {
                                    "relative_path": "synthetic-public",
                                    "bytes": 11,
                                    "sha256": "c" * 64,
                                },
                            ],
                        }
                    ],
                    "reference_index": {"files": []},
                },
            },
        },
        "stage10_binding": {
            "stage10": {**manifest, "relations": [], "metadata_inventory": []}
        },
        "stage11_manifest": {"relations": [], "metadata_inventory": []},
    }
    common = dict(
        schema_version=s12a_reconciliation.VERSION,
        job_id=JOB,
        source_git_sha=config["source_git_sha"],
        configuration_sha256=s12a_reconciliation.b.digest(config),
    )
    sha = s12a_reconciliation.EVIDENCE["catalog_sha256"]
    assert isinstance(sha, str)
    seal = s12a_local_preparation.artifact_seal(config, sha, s12a_reconciliation.b.digest(provenance))
    seal_sha = s12a_reconciliation.b.digest(seal)
    records = {}
    for index, name in enumerate(post.PHASES, start=1):
        start = {**common, "phase": name.upper(), "started_after_ms": index * 100}
        records[f"{name}.start"] = start
        records[f"{name}.json"] = {**start, "status": "PASS", "elapsed_ms": 50}
    records["reconciliation.json"].update(
        counts={
            key: counts[key]
            for key in (
                "sources",
                "contexts",
                "hypothesis_links",
                "family_decisions",
                "semantic_requests",
                "mapping_links",
            )
        }
        | {"channels": 6},
        selected_input_graph_sha256=s12a_reconciliation.b.digest(
            s12a_local_preparation.input_graph(provenance)
        ),
        input_provenance_sha256=s12a_reconciliation.b.digest(provenance),
        catalog_sha256=sha,
        retained_identity_preserved=True,
        initial_free_bytes={"artifact": 1000, "temporary": 1000},
        relation_evidence=deepcopy(s12a_reconciliation.EVIDENCE),
        public_object_validation=dict(
            schema_version=s12a_public_object_validation.VERSION,
            scope="PINNED_PUBLIC_REFERENCE_OBJECT_ONLY",
            no_persistent_cache=True,
            successful_consumer_passes=5,
            original_logical_fingerprints=1,
            reused_logical_fingerprints=4,
            fresh_original_files_hashed=5,
            fresh_original_bytes_hashed=55,
        ),
    )
    records["publication.json"].update(
        seal=seal,
        seal_sha256=seal_sha,
        catalog_bytes=s12a_retained_state.EXPECTED["bytes"],
        retained_identity_preserved=True,
    )
    records["reopening.json"].update(
        counts=counts.copy(),
        additional_counts=dict(channel=6, occurrence_tuple=2, stratum=2),
        catalog_sha256=sha,
        seal_sha256=seal_sha,
        named_temp_bytes=s12a_retained_cost.MAX_NAMED_TEMP,
        initial_free_bytes={"artifact": 1000, "temporary": 1000},
    )
    records["seal"] = seal
    native = {
        "ACCOUNTING": {
            str(JOB): "COMPLETED|0:0|1|2-00:00:00",
            f"{JOB}.batch": "COMPLETED|0:0|1|",
        },
        "CONFIGURATION": common["configuration_sha256"],
        "AUTHORIZATION": config["authorization_record_sha256"],
        "SOURCE": config["source_git_sha"],
        "PROGRESS": [
            {**common, "boundary": boundary, "elapsed_ms": 101 + i}
            for i, boundary in enumerate(post.PASSES)
        ],
        "RECEIPT": records,
        "MEMBER_COUNT": "4",
        "MEMBER": {
            "catalog.sqlite": str(s12a_retained_state.EXPECTED["bytes"]),
            "binding.json": "123",
            "accepted_inputs.json": "123",
            "_COMMITTED": "123",
        },
        "DIGEST": {
            "binding.json": seal["input_binding_sha256"],
            "accepted_inputs.json": seal["input_provenance_sha256"],
            "_COMMITTED": seal_sha,
        },
        "RETAINED": f"11|600|60099|58194|1|{s12a_retained_state.EXPECTED['bytes']}|20|30",
    }
    return native, config, proof, provenance


def encode(native: Any) -> bytes:
    rows: list[str] = []
    for kind, entries in native.items():
        if kind == "PROGRESS":
            rows.extend(
                f"PROGRESS|{s12a_reconciliation.b.canonical(entry).decode().rstrip()}"
                for entry in entries
            )
        elif kind == "RECEIPT":
            rows.extend(
                f"RECEIPT|{name}|{s12a_reconciliation.b.canonical(entry).decode().rstrip()}"
                for name, entry in entries.items()
            )
        elif isinstance(entries, dict):
            rows.extend(f"{kind}|{name}|{entry}" for name, entry in entries.items())
        else:
            rows.append(f"{kind}|{entries}")
    return ("\n".join(rows) + "\n").encode()


def verify(case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]) -> Any:
    native, config, proof, provenance = case
    return post.verify(encode(native), JOB, config, proof, provenance)


def test_native_collector_is_valid_shell() -> None:
    subprocess.run(["bash", "-n"], input=post.COLLECT.encode(), check=True)


def test_completed_bound_receipts(
    case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]],
) -> None:
    result = verify(case)
    assert result["verification"] == "COMPLETION_EVIDENCE_VERIFIED"
    assert result["verified_pass_boundaries"] == 10
    assert result["artifact"] == "/synthetic/run/artifact"


@pytest.mark.parametrize("state", ["PENDING", "RUNNING"])
def test_active_status_needs_no_artifact_metadata(
    case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]],
    state: str,
) -> None:
    _, configuration, binding, evidence = case
    native = {"ACCOUNTING": {str(JOB): f"{state}|0:0|0|2-00:00:00"}}
    assert verify((native, configuration, binding, evidence))["verification"] == "ACTIVE"


def test_interrupted_job_preserves_partial_pass_progress(
    case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]],
) -> None:
    native, *_ = case
    native["ACCOUNTING"] = {
        str(JOB): "TIMEOUT|0:0|172800|2-00:00:00",
        f"{JOB}.batch": "CANCELLED|0:15|172800|",
    }
    native["PROGRESS"] = native["PROGRESS"][:7]
    native["RECEIPT"] = {
        "reconciliation.start": native["RECEIPT"]["reconciliation.start"]
    }
    native["MEMBER"] = {}
    native["DIGEST"] = {}
    summary = verify(case)
    assert summary["verification"] == "JOB_FAILED"
    assert summary["verified_pass_boundaries"] == 7
    assert summary["phases"]["reconciliation"] == "INTERRUPTED"
    assert summary["phases"]["reopening"] == "MISSING"


@pytest.mark.parametrize("missing", ["batch", "pass", "reopen"])
def test_missing_terminal_evidence_does_not_pass(
    case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]],
    missing: str,
) -> None:
    native, *_ = case
    if missing == "batch":
        del native["ACCOUNTING"][f"{JOB}.batch"]
    elif missing == "pass":
        native["PROGRESS"].pop()
    else:
        del native["RECEIPT"]["reopening.json"]
    assert verify(case)["verification"] == "INCOMPLETE"


@pytest.mark.parametrize(
    "change",
    [
        "config",
        "provenance",
        "binding",
        "seal",
        "frozen_counts",
        "budget",
        "semantic_count",
        "reopen_relation_count",
        "reopen_job",
        "pass_order",
        "pass_summary",
        "retained_identity",
        "extra_member",
        "published_size",
        "pending_copy",
        "batch_exit",
        "extern_exit",
        "malformed_free_space",
        "phase_beyond_scheduler",
        "progress_beyond_scheduler",
        "extra_phase_field",
    ],
)
def test_corrupt_or_mismatched_metadata_fails_closed(
    case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]],
    change: str,
) -> None:
    native, *_ = case
    receipts = native["RECEIPT"]
    if change == "config":
        native["CONFIGURATION"] = "0" * 64
    elif change == "provenance":
        native["DIGEST"]["accepted_inputs.json"] = "0" * 64
    elif change == "binding":
        native["DIGEST"]["binding.json"] = "0" * 64
    elif change == "seal":
        receipts["seal"] = {**receipts["seal"], "catalog_sha256": "0" * 64}
    elif change == "frozen_counts":
        receipts["reopening.json"]["counts"]["standard_contexts"] = 17
    elif change == "budget":
        receipts["reopening.json"]["named_temp_bytes"] += 1
    elif change == "semantic_count":
        receipts["reconciliation.json"]["counts"]["semantic_requests"] += 1
    elif change == "reopen_relation_count":
        receipts["reopening.json"]["additional_counts"]["occurrence_tuple"] += 1
    elif change == "reopen_job":
        receipts["reopening.json"]["job_id"] = 999
    elif change == "pass_order":
        native["PROGRESS"][0], native["PROGRESS"][1] = (
            native["PROGRESS"][1],
            native["PROGRESS"][0],
        )
    elif change == "pass_summary":
        receipts["reconciliation.json"]["public_object_validation"][
            "successful_consumer_passes"
        ] -= 1
    elif change == "retained_identity":
        native["RETAINED"] += "0"
    elif change == "extra_member":
        native["MEMBER"]["unexpected"] = "10"
    elif change == "published_size":
        native["MEMBER"]["catalog.sqlite"] = "0"
    elif change == "pending_copy":
        native["PENDING_COPY"] = "yes"
    elif change == "extern_exit":
        native["ACCOUNTING"][f"{JOB}.extern"] = "FAILED|1:0|1|"
    elif change == "malformed_free_space":
        receipts["reopening.json"]["initial_free_bytes"]["temporary"] = 0
    elif change == "phase_beyond_scheduler":
        receipts["reopening.json"]["elapsed_ms"] = 7500
    elif change == "progress_beyond_scheduler":
        native["PROGRESS"][-1]["elapsed_ms"] = 7500
    elif change == "extra_phase_field":
        receipts["reopening.json"]["extra"] = "synthetic"
    else:
        native["ACCOUNTING"][f"{JOB}.batch"] = "FAILED|1:0|1|"
    with pytest.raises(ValueError):
        verify(case)


def test_duplicate_receipt_rejected(
    case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]],
) -> None:
    native, config, proof, provenance = case
    raw = encode(native)
    duplicate = next(row for row in raw.splitlines() if row.startswith(b"RECEIPT|"))
    with pytest.raises(ValueError, match="duplicate RECEIPT"):
        post.verify(raw + duplicate + b"\n", JOB, config, proof, provenance)


def test_native_active_branch_reads_only_accounting() -> None:
    # Substitute the synthetic shell user's identity for the native account
    # precondition. None of the four read paths exists.
    import os

    shell = post.COLLECT.replace(
        '[[ "$EUID" == 60099 ]]', f'[[ "$EUID" == {os.geteuid()} ]]'
    )
    stub = "sacct() { printf '%s\\n' '42|RUNNING|0:0|1|2-00:00:00'; }\n"
    command = ["bash", "-s", "--", str(JOB), *["/synthetic/missing"] * 4]
    run = subprocess.run(
        command, input=(stub + shell).encode(), capture_output=True, check=True
    )
    assert run.stdout == b"ACCOUNTING|42|RUNNING|0:0|1|2-00:00:00\n"


def test_capture_rejects_terminal_metadata_for_active_job(
    case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]],
) -> None:
    native, *_ = case
    native["ACCOUNTING"] = {str(JOB): "RUNNING|0:0|12|2-00:00:00"}
    with pytest.raises(ValueError, match="terminal evidence present for active job"):
        verify(case)


@pytest.mark.parametrize(
    ("observed", "expected"), [(None, "MISSING"), ("bad", "MISMATCH")]
)
def test_failed_job_reports_retained_identity_even_without_publication(
    case: tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]], observed: str | None, expected: str
) -> None:
    native, *_ = case
    native["ACCOUNTING"] = {str(JOB): "FAILED|1:0|12|2-00:00:00"}
    started = native["RECEIPT"]["reconciliation.start"]
    native["RECEIPT"] = {
        "reconciliation.start": started,
        "reconciliation.json": {
            **started,
            "status": "FAIL",
            "elapsed_ms": 50,
            "code": "S12A_RECONCILE_SOURCE",
            "sqlite_errorcode": None,
        },
    }
    native["PROGRESS"] = []
    native["MEMBER"] = {}
    native["DIGEST"] = {}
    if observed is None:
        del native["RETAINED"]
    else:
        native["RETAINED"] = observed
    summary = verify(case)
    assert summary["verification"] == "JOB_FAILED"
    assert summary["phases"]["reconciliation"] == "FAIL"
    assert summary["retained_identity"] == expected
