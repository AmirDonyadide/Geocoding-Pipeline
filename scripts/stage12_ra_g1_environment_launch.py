"""Environment-specific admission for one existing representative diagnostic grant.

This companion never turns a local failure, hash reference or role intent into
native qualification or authority. The controller's original ready() remains.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
import stat
from pathlib import Path
import time

from typing import Any
from collections.abc import Callable

VERSION = "stage12_environment_specific_diagnostic_launch_gate_v1"
BINDING = "stage12_environment_specific_diagnostic_binding_v1"
SCOPE = "REPRESENTATIVE_NO_SERVICE"
ALLOCATION = "stage12_ra_g1_rep_first64_512_allocation_selection_v1"
POLICY = "RA_G1_ENVIRONMENT_DIAGNOSTIC_GATE_r1"
DOCUMENT = "docs/stages/STAGE12_ENVIRONMENT_DIAGNOSTIC_GATE_SUCCESSOR.md"
REQUIRED_SOURCE = (
    DOCUMENT,
    "scripts/stage12_ra_g1_environment_launch.py",
    "scripts/stage12_ra_g1_allocation.py",
)
WINDOW_END = "2026-11-11T19:13:21.620987Z"
MAX_BYTES = 16384
REQUIRED_REMAINING_SECONDS = 10320
BUDGET = dict(
    scheduler_seconds=8400,
    processing_seconds=8160,
    diagnostic_seconds=7200,
    collection_seconds=1800,
    collection_role_seconds=900,
    independent_terminal_review_seconds=120,
    collector_seconds=120,
    review_seconds=480,
    binder_seconds=240,
    binder_process_seconds=720,
    final_seconds=120,
    first64_seconds=512,
    event_files=57237,
    application_creations=204860,
    writer_guard_ms=5000,
    administrative_gap_ms=1000,
    AP_acquisition_gap_ms=100,
    AP_ACK_age_ms=500,
    AP_outstanding=16,
    sampler_close_ms=5000,
    scoped_startup_ms=30000,
)
HISTORY = dict(
    package_manifest_sha256="1bc6583e68abd6a9b814ba395c4d0c8546fc1c9feb694a470e559d19e987cbc1",
    package_source="a1a85956886d3a9c2686390288ea687a26b74219",
    executed_diagnostic_source="5fbd8188b9badd38ed0b11e017c6bd0fb58e0162",
    AP_first_code="ACQUISITION_GAP",
    rejected_AP_interval="NOT_RETAINED",
    AP_cause="UNKNOWN",
    later_administrative_delay_ns=12385255958,
    administrative_cause="UNKNOWN",
    environment_cause_established=False,
    local_result="FAILED_INCOMPLETE",
    local_timing_qualification=False,
)
BINDING_HASHES = (
    "policy_sha256",
    "amendment_sha256",
    "adoption_sha256",
    "gate_review_sha256",
    "collection_plan_sha256",
    "collection_review_sha256",
    "handoff_assets_sha256",
    "handoff_review_sha256",
    "grant_nonce",
)
GATE_HASHES = (
    *BINDING_HASHES,
    "selection_sha256",
    "resource_selection_sha256",
    "software_review_sha256",
    "resource_review_sha256",
    "source_inventory_sha256",
)


def need(value: object, code: str="RA_G1_SELECTION_BINDING") -> None:
    if not value:
        raise RuntimeError(code)


def canonical(value: Any) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        + "\n"
    ).encode()


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def is_hash(value: Any, length: int=64) -> bool:
    return (
        type(value) is str
        and len(value) == length
        and set(value) <= set("0123456789abcdef")
        and set(value) != {"0"}
    )


def epoch_ns(text: Any) -> Any:
    need(type(text) is str, "RA_G1_WINDOW")
    try:
        parsed = datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
            tzinfo=timezone.utc
        )
    except (ValueError, OverflowError):
        raise RuntimeError("RA_G1_WINDOW") from None
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return ((delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds) * 1000


def descriptor() -> dict[str, Any]:
    return dict(
        version=VERSION,
        policy=POLICY,
        scope=SCOPE,
        allocation_version=ALLOCATION,
        amendment_document=DOCUMENT,
        maximum_existing_grant_submissions=1,
        grant_kind="EXISTING_SINGLE_UNUSED_NATIVE_SYNTHETIC_GRANT",
        local_timing_pass_replaced_only=True,
        native_acceptance_unchanged=True,
        no_new_representative_or_public_slot=True,
        no_full_local_timing_run=True,
        public_protected_eligible=False,
        task_profiling="DISABLED",
        whole_workflow_qualification="NOT_ESTABLISHED",
        budget=dict(BUDGET),
        history=dict(HISTORY),
        outer_window_end=WINDOW_END,
        required_remaining_seconds=REQUIRED_REMAINING_SECONDS,
    )


def _validate_legacy_binding(binding: dict[str, Any], selected: Any) -> Any:
    need(
        type(binding) is dict
        and set(binding) == {"version", "source_tree", *BINDING_HASHES},
        "RA_G1_FIELDS",
    )
    need(binding["version"] == BINDING and is_hash(binding["source_tree"], 40))
    need(all(is_hash(binding[key]) for key in BINDING_HASHES))
    need(binding["policy_sha256"] == digest(descriptor()))
    rows = selected.get("source_files")
    need(type(rows) is list and len(rows) <= 2048, "RA_G1_SOURCE_INVENTORY")
    for required in REQUIRED_SOURCE:
        matches = [
            row for row in rows if type(row) is dict and row.get("path") == required
        ]
        need(
            len(matches) == 1 and is_hash(matches[0].get("sha256")),
            "RA_G1_SOURCE_INVENTORY",
        )
    docs = [row for row in rows if type(row) is dict and row.get("path") == DOCUMENT]
    need(
        len(docs) == 1 and docs[0].get("sha256") == binding["amendment_sha256"],
        "RA_G1_SOURCE_CHANGED",
    )
    need(
        selected.get("version") == ALLOCATION and selected.get("scope") == SCOPE,
        "RA_G1_AUTHORITY_REQUIRED",
    )
    return binding


def gate_path(selected: Any, identity: Any) -> Any:
    need(is_hash(identity), "RA_G1_SELECTION_BINDING")
    root = Path(selected["paths"]["records"])
    need(root.is_absolute() and ".." not in root.parts, "RA_G1_PATH")
    need(
        not any(
            part in {".ssh", ".config", "credentials", ".git"}
            or part.startswith(".env")
            for part in root.parts
        ),
        "RA_G1_PATH",
    )
    return root / (identity + ".environment-gate.record")


def selection_digest(selected: Any) -> str:
    """Fresh canonical SHA without a selection-sized Unicode/bytes copy."""
    nodes = 0

    def bounded(value: Any, depth: int=0) -> None:
        nonlocal nodes
        nodes += 1
        need(nodes <= 50000 and depth <= 16, "RA_G1_READ_LIMIT")
        if value is None or type(value) is bool:
            return
        if type(value) is str:
            need(len(value) <= 1024, "RA_G1_READ_LIMIT")
        elif type(value) is int:
            need(-(2**64) < value < 2**64, "RA_G1_READ_LIMIT")
        elif type(value) is list:
            need(len(value) <= 2048, "RA_G1_READ_LIMIT")
            for item in value:
                bounded(item, depth + 1)
        elif type(value) is dict:
            need(
                len(value) <= 128 and all(type(key) is str for key in value),
                "RA_G1_FIELDS",
            )
            for key, item in value.items():
                bounded(key, depth + 1)
                bounded(item, depth + 1)
        else:
            need(False, "RA_G1_FIELDS")

    bounded(selected)
    result, size = hashlib.sha256(), 1
    encoder = json.JSONEncoder(
        ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    for chunk in encoder.iterencode(selected):
        # A prevalidated <=1024-character scalar escapes to at most12290 ASCII bytes.
        need(chunk.isascii() and len(chunk) <= 12290, "RA_G1_READ_LIMIT")
        size += len(chunk)
        need(size <= 4 * 2**20, "RA_G1_READ_LIMIT")
        result.update(chunk.encode("ascii"))
    result.update(b"\n")
    return result.hexdigest()


def _validate_legacy_gate(gate: dict[str, Any], selected: Any, binding: dict[str, Any], *, now_epoch_ns: int) -> dict[str, Any]:
    validate_binding(binding, selected)
    keys = {
        "version",
        "scope",
        "state",
        "source_git_sha",
        "source_tree",
        "valid_from",
        "valid_until",
        "outer_window_end",
        "grant_kind",
        "maximum_submissions",
        "task_profiling",
        "budget",
        "history",
        *GATE_HASHES,
    }
    need(type(gate) is dict and set(gate) == keys, "RA_G1_FIELDS")
    need(
        gate["version"] == VERSION
        and gate["scope"] == SCOPE
        and gate["state"] == "ISSUED_FOR_EXISTING_SINGLE_SYNTHETIC_GRANT",
        "RA_G1_AUTHORITY_REQUIRED",
    )
    need(all(is_hash(gate[key]) for key in GATE_HASHES))
    need(is_hash(gate["source_git_sha"], 40) and is_hash(gate["source_tree"], 40))
    need(all(gate[key] == binding[key] for key in (*BINDING_HASHES, "source_tree")))
    actual_selection_sha256 = selection_digest(selected)
    need(
        gate["source_git_sha"] == selected["source_sha"]
        and gate["selection_sha256"] == actual_selection_sha256
        and gate["resource_selection_sha256"] == selected["resource_selection_sha256"]
        and gate["software_review_sha256"] == selected["records"]["software_review"]
        and gate["resource_review_sha256"] == selected["records"]["resource_review"]
        and gate["source_inventory_sha256"]
        == selected["accounting_inventory"]["source_inventory_sha256"]
    )
    need(
        gate["grant_kind"] == "EXISTING_SINGLE_UNUSED_NATIVE_SYNTHETIC_GRANT"
        and type(gate["maximum_submissions"]) is int
        and gate["maximum_submissions"] == 1
        and gate["task_profiling"] == "DISABLED",
        "RA_G1_AUTHORITY_REQUIRED",
    )
    need(
        gate["budget"] == BUDGET
        and canonical(gate["budget"]) == canonical(BUDGET)
        and gate["history"] == HISTORY
        and canonical(gate["history"]) == canonical(HISTORY),
        "RA_G1_LIMITS",
    )
    need(
        gate["valid_from"] == selected["valid_from"]
        and gate["valid_until"] == selected["valid_until"]
        and gate["outer_window_end"] == WINDOW_END,
        "RA_G1_WINDOW",
    )
    start, end = epoch_ns(gate["valid_from"]), epoch_ns(gate["valid_until"])
    need(
        end <= epoch_ns(WINDOW_END)
        and type(now_epoch_ns) is int
        and start <= now_epoch_ns < end,
        "RA_G1_DEADLINE",
    )
    need(now_epoch_ns + REQUIRED_REMAINING_SECONDS * 10**9 <= end, "RA_G1_DEADLINE")
    return dict(
        status="ENVIRONMENT_SPECIFIC_DIAGNOSTIC_ELIGIBLE_NOT_QUALIFIED",
        gate_sha256=digest(gate),
        selection_sha256=actual_selection_sha256,
        resource_selection_sha256=selected["resource_selection_sha256"],
        policy_sha256=binding["policy_sha256"],
        grant_nonce=binding["grant_nonce"],
        checked_epoch_ns=now_epoch_ns,
        remaining_ns=end - now_epoch_ns,
        required_remaining_ns=REQUIRED_REMAINING_SECONDS * 10**9,
        native_timing_PASS=False,
        service_or_protected_authority=False,
    )



COLLECTION_VERSION = "stage12_collection_first_environment_launch_gate_v1"
COLLECTION_BINDING = "stage12_collection_first_environment_binding_v1"
COLLECTION_POLICY = "RA_G1_COLLECTION_FIRST_ENVIRONMENT_GATE_r1"
COLLECTION_DOCUMENT = "docs/stages/STAGE12_COLLECTION_FIRST_SUCCESSOR.md"
# Explicit selected remote-directory identity successor; historical families above remain strict.
REMOTE_DIRECTORY_SCOPE = "stage12_task_remote_directory_identity_v1"
REMOTE_TRANSPORT_VERSION = "stage12_same_session_transfer_v3_remote_directory_identity"
REMOTE_COLLECTION_VERSION = "stage12_remote_directory_collection_environment_gate_v2"
REMOTE_COLLECTION_BINDING = "stage12_remote_directory_collection_environment_binding_v2"
REMOTE_COLLECTION_POLICY = "RA_G1_REMOTE_DIRECTORY_COLLECTION_GATE_r2"
REMOTE_COLLECTION_FIELDS = ("remote_directory_scope", "transport_evidence_version", "remote_directory_adoption_sha256")
REMOTE_DIRECTORY_PROPOSAL_SHA256 = "434c18a2103be6beecd5be1e9667ca1f20b094e4e67e1d226ab6ac8e91c96ddb"
REMOTE_DIRECTORY_INVENTORY_SHA256 = "06698e12af3e847b7d2d93b793878acc765c2b8bb93abe06cb2fa6273ff2253e"
QUALIFICATION_MAX_BYTES = 65536
COLLECTION_BINDING_HASHES = (*BINDING_HASHES, "window_policy_sha256", "owner_authority_sha256", "qualification_bundle_sha256", "qualification_review_sha256")
COLLECTION_HISTORY = dict(HISTORY, historical_representative_job="1812987",
    historical_representative_source="4a154308474dc8bfdbdd113322dd1335e41ce8fc",
    historical_representative_result="FAILED_BEFORE_B_DUPLICATE_FACTUAL_SEAL_EEXIST",
    historical_collection_job="1813045", historical_collection_result="FAILED_INCOMPLETE_UNCHANGED",
    historical_grant_consumed=True, new_representative_grant_conditional_on_collection_qualification=True)


def window_module() -> Any:
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_windows
    return s12_ra_g1_windows


def collection_descriptor() -> Any:
    windows = window_module()
    value = descriptor()
    value.update(version=COLLECTION_VERSION, policy=COLLECTION_POLICY,
        amendment_document=COLLECTION_DOCUMENT, grant_kind=windows.REP_GRANT,
        maximum_existing_grant_submissions=0, maximum_fresh_grant_submissions=1,
        no_new_representative_or_public_slot=False, no_new_public_slot=True,
        outer_window_end=windows.WINDOW_END, window_policy_sha256=windows.digest(windows.descriptor()),
        qualification_bundle_max_bytes=QUALIFICATION_MAX_BYTES,
        history=dict(COLLECTION_HISTORY))
    return value


def remote_collection_descriptor() -> Any:
    value = collection_descriptor()
    value.update(version=REMOTE_COLLECTION_VERSION, policy=REMOTE_COLLECTION_POLICY,
        remote_directory_scope=REMOTE_DIRECTORY_SCOPE, transport_evidence_version=REMOTE_TRANSPORT_VERSION,
        remote_directory_proposal_sha256=REMOTE_DIRECTORY_PROPOSAL_SHA256,
        remote_directory_inventory_sha256=REMOTE_DIRECTORY_INVENTORY_SHA256)
    return value


HANDOFF_COLLECTION_VERSION = "stage12_handoff_collection_environment_gate_v3"
HANDOFF_COLLECTION_BINDING = "stage12_handoff_collection_environment_binding_v3"
HANDOFF_COLLECTION_POLICY = "RA_G1_HANDOFF_COLLECTION_COMPATIBILITY_r3"
DISCRIMINATOR_COLLECTION_VERSION = "stage12_discriminator_collection_environment_gate_v4"
DISCRIMINATOR_COLLECTION_BINDING = "stage12_discriminator_collection_environment_binding_v4"
DISCRIMINATOR_COLLECTION_POLICY = "RA_G1_DISCRIMINATOR_COLLECTION_COMPATIBILITY_r4"
SIMPLE_COLLECTION_VERSION = "stage12_operating_collection_environment_gate_v5"
SIMPLE_COLLECTION_BINDING = "stage12_operating_collection_environment_binding_v5"
SIMPLE_COLLECTION_POLICY = "RA_G1_OPERATING_COLLECTION_COMPATIBILITY_r5"
SIMPLE_BUDGET = dict(BUDGET, complete_admission_reserve_seconds=10320)
# Filled from the reviewed current driver before this successor can be released.
SIMPLE_CHANGED_CONSUMER = ("scripts/stage12_ra_g1_collection_driver.py", "4d958a0c0b5e78af3a19646ec8c9596bafc761d27c3298880fad12cef38bca46")
DISCRIMINATOR_ALLOCATION = "stage12_ra_g1_rep_foreground_allocation_selection_v1"
DISCRIMINATOR_BUDGET = dict(BUDGET, collection_preparation_seconds=600,
    complete_admission_reserve_seconds=10920)

# These stream/hash/membership consumers remain the exact Q2-reviewed bytes.
# terminal_parent's explicitly reviewed delta concerns only fresh window admission.
Q2_UNCHANGED_CONSUMERS = (
    ("scripts/stage12_ra_g1_terminal_collect.py", "9bc3e3f2ed15d1378e3a50d3342ae9f8d11c09fdfa7343a614eca4f3f53f8bf7"),
    ("scripts/stage12_ra_g1_terminal_verify.py", "55d1b4ceca2a08f804eccf61f78dda7998f480322c796f87f367d9010e6f064f"),
    ("scripts/stage12_ra_g1_terminal_transport.py", "063dc00b279ede67a4d150f77e6e6e7a94f8a0bac26b67a2f8bb6921cf37575e"),
    ("scripts/stage12_ra_g1_one_shot_controls.py", "31eb2a16546c4fc5d0a41c481e25b01139cfa376b9fbfc7e6cd6a58521c6ed3f"),
    ("scripts/stage12_ra_g1_collection_driver.py", "f908258bc18ef6e673ff24d14600f4a83629d1183a76ad45213959a0b9aa1c9d"),
)

def handoff_collection_descriptor() -> Any:
    windows = window_module()
    value = remote_collection_descriptor()
    value.update(version=HANDOFF_COLLECTION_VERSION, policy=HANDOFF_COLLECTION_POLICY,
        outer_window_end=windows.HANDOFF_WINDOW_END,
        window_policy_sha256=windows.digest(windows.handoff_descriptor()),
        qualification_source_git_sha=windows.Q2_SOURCE,
        qualification_bundle_sha256=windows.Q2_BUNDLE, qualification_review_sha256=windows.Q2_REVIEW,
        qualification_window_version=windows.WINDOW_VERSION,
        qualification_reuse="HISTORICAL_Q2_WITH_REVIEWED_CURRENT_WINDOW_ADMISSION",
        unchanged_consumers=[dict(path=path, sha256=sha) for path, sha in Q2_UNCHANGED_CONSUMERS],
        new_source_qualification_claimed=False, new_qualification_allocations=0)
    return value


def discriminator_collection_descriptor() -> Any:
    windows = window_module()
    value = handoff_collection_descriptor()
    value.pop("no_new_representative_or_public_slot", None)
    value.pop("maximum_existing_grant_submissions", None)
    value.update(version=DISCRIMINATOR_COLLECTION_VERSION,
        policy=DISCRIMINATOR_COLLECTION_POLICY, allocation_version=DISCRIMINATOR_ALLOCATION,
        outer_window_end=windows.DISCRIMINATOR_WINDOW_END,
        window_policy_sha256=windows.digest(windows.discriminator_descriptor()),
        required_remaining_seconds=windows.DISCRIMINATOR_REP_REMAINING,
        budget=dict(DISCRIMINATOR_BUDGET), maximum_selected_submissions=1,
        only_selected_bundle_slots=True, no_additional_public_or_protected_authority=True,
        original_source_qualification_unchanged=True)
    return value


def simple_collection_descriptor() -> Any:
    windows = window_module()
    value = discriminator_collection_descriptor()
    value.update(version=SIMPLE_COLLECTION_VERSION, policy=SIMPLE_COLLECTION_POLICY,
        outer_window_end=windows.SIMPLE_WINDOW_END,
        window_policy_sha256=windows.digest(windows.simple_descriptor()),
        required_remaining_seconds=windows.SIMPLE_REP_REMAINING, budget=dict(SIMPLE_BUDGET),
        unchanged_consumers=[dict(path=p,sha256=h) for p,h in Q2_UNCHANGED_CONSUMERS[:-1]],
        reviewed_delta_consumer=dict(path=SIMPLE_CHANGED_CONSUMER[0],sha256=SIMPLE_CHANGED_CONSUMER[1]),
        task_administration_policy="stage12_task_administration_simplification_r1")
    return value

def _legacy_collection_binding(binding: dict[str, Any]) -> bool:
    return type(binding) is dict and binding.get("version") in (
        COLLECTION_BINDING, REMOTE_COLLECTION_BINDING, HANDOFF_COLLECTION_BINDING, DISCRIMINATOR_COLLECTION_BINDING, SIMPLE_COLLECTION_BINDING)


def _legacy_validate_binding(binding: dict[str, Any], selected: Any) -> Any:
    if not collection_binding(binding):
        return _validate_legacy_binding(binding, selected)
    simple = binding["version"] == SIMPLE_COLLECTION_BINDING
    discriminator = binding["version"] in (DISCRIMINATOR_COLLECTION_BINDING, SIMPLE_COLLECTION_BINDING)
    reuse = binding["version"] in (HANDOFF_COLLECTION_BINDING, DISCRIMINATOR_COLLECTION_BINDING, SIMPLE_COLLECTION_BINDING)
    remote = binding["version"] in (REMOTE_COLLECTION_BINDING, HANDOFF_COLLECTION_BINDING, DISCRIMINATOR_COLLECTION_BINDING, SIMPLE_COLLECTION_BINDING)
    windows = window_module()
    extra = REMOTE_COLLECTION_FIELDS if remote else ()
    need(set(binding) == {"version", "source_tree", *COLLECTION_BINDING_HASHES, *extra}, "RA_G1_FIELDS")
    if remote:
        need(binding["remote_directory_scope"] == REMOTE_DIRECTORY_SCOPE
            and binding["transport_evidence_version"] == REMOTE_TRANSPORT_VERSION
            and is_hash(binding["remote_directory_adoption_sha256"]), "RA_G1_SELECTION_BINDING")
    need(is_hash(binding["source_tree"], 40) and all(is_hash(binding[key]) for key in COLLECTION_BINDING_HASHES))
    descriptor_value = simple_collection_descriptor() if simple else discriminator_collection_descriptor() if discriminator else handoff_collection_descriptor() if reuse else remote_collection_descriptor() if remote else collection_descriptor()
    window_policy = windows.simple_descriptor() if simple else windows.discriminator_descriptor() if discriminator else windows.handoff_descriptor() if reuse else windows.descriptor()
    need(binding["policy_sha256"] == digest(descriptor_value)
         and binding["window_policy_sha256"] == windows.digest(window_policy))
    need(selected.get("version") == (DISCRIMINATOR_ALLOCATION if discriminator else ALLOCATION) and selected.get("scope") == SCOPE, "RA_G1_AUTHORITY_REQUIRED")
    rows = selected.get("source_files")
    need(type(rows) is list and len(rows) <= 2048, "RA_G1_SOURCE_INVENTORY")
    for name in (*REQUIRED_SOURCE, COLLECTION_DOCUMENT,
            "src/safe_geocoding_pipeline/preprocessing/stages/s12_ra_g1_windows.py",
            "scripts/stage12_ra_g1_terminal_verify.py"):
        found = [row for row in rows if type(row) is dict and row.get("path") == name]
        need(len(found) == 1 and is_hash(found[0].get("sha256")), "RA_G1_SOURCE_INVENTORY")
        if name == COLLECTION_DOCUMENT:
            need(found[0]["sha256"] == binding["amendment_sha256"], "RA_G1_SOURCE_CHANGED")
    adoption = selected.get("rep_admin_budget_adoption")
    need(type(adoption) is dict and adoption.get("schema_version") ==
         (windows.SIMPLE_WINDOW_ADOPTION if simple else windows.DISCRIMINATOR_WINDOW_ADOPTION if discriminator else windows.HANDOFF_WINDOW_ADOPTION if reuse else windows.WINDOW_ADOPTION), "RA_G1_AUTHORITY_REQUIRED")
    if reuse:
        need(binding["qualification_bundle_sha256"] == windows.Q2_BUNDLE
             and binding["qualification_review_sha256"] == windows.Q2_REVIEW,
             "RA_G1_COLLECTION_QUALIFICATION_REQUIRED")
        consumers = (*Q2_UNCHANGED_CONSUMERS[:-1], SIMPLE_CHANGED_CONSUMER) if simple else Q2_UNCHANGED_CONSUMERS
        for path, sha in consumers:
            found = [row for row in rows if type(row) is dict and row.get("path") == path]
            need(len(found) == 1 and found[0].get("sha256") == sha, "RA_G1_SOURCE_CHANGED")
    need(adoption["qualification_bundle_sha256"] == binding["qualification_bundle_sha256"]
        and adoption["qualification_review_sha256"] == binding["qualification_review_sha256"]
        and adoption["window"]["grant_nonce"] == binding["grant_nonce"]
        and adoption["window"]["owner_authority_sha256"] == binding["owner_authority_sha256"], "RA_G1_SELECTION_BINDING")
    return binding


def qualification_path(selected: Any, binding: dict[str, Any]) -> Any:
    need(collection_binding(binding), "RA_G1_AUTHORITY_REQUIRED")
    return gate_path(selected, binding["qualification_bundle_sha256"]).parent / (binding["qualification_bundle_sha256"] + ".collection-qualification.record")


def _legacy_allowed_original_paths(selected: Any, binding: dict[str, Any], identity: Any) -> Any:
    paths = [gate_path(selected, identity)]
    if collection_binding(binding):
        paths.append(qualification_path(selected, binding))
    return tuple(paths)


def _legacy_validate_gate(gate: dict[str, Any], selected: Any, binding: dict[str, Any], *, now_epoch_ns: int, qualification: Any=None, qualification_validator: Callable[..., Any] | None=None) -> Any:
    if not collection_binding(binding):
        need(qualification is None and qualification_validator is None, "RA_G1_AUTHORITY_REQUIRED")
        return _validate_legacy_gate(gate, selected, binding, now_epoch_ns=now_epoch_ns)
    validate_binding(binding, selected)
    simple = binding["version"] == SIMPLE_COLLECTION_BINDING
    discriminator = binding["version"] in (DISCRIMINATOR_COLLECTION_BINDING, SIMPLE_COLLECTION_BINDING)
    reuse = binding["version"] in (HANDOFF_COLLECTION_BINDING, DISCRIMINATOR_COLLECTION_BINDING, SIMPLE_COLLECTION_BINDING)
    remote = binding["version"] in (REMOTE_COLLECTION_BINDING, HANDOFF_COLLECTION_BINDING, DISCRIMINATOR_COLLECTION_BINDING, SIMPLE_COLLECTION_BINDING)
    extra = REMOTE_COLLECTION_FIELDS if remote else ()
    windows = window_module()
    keys = {"version", "scope", "state", "source_git_sha", "source_tree", "valid_from", "valid_until", "outer_window_end", "grant_kind", "maximum_submissions", "task_profiling", "budget", "history", "window", *GATE_HASHES, *COLLECTION_BINDING_HASHES, *extra}
    need(type(gate) is dict and set(gate) == keys, "RA_G1_FIELDS")
    need(gate["version"] == (SIMPLE_COLLECTION_VERSION if simple else DISCRIMINATOR_COLLECTION_VERSION if discriminator else HANDOFF_COLLECTION_VERSION if reuse else REMOTE_COLLECTION_VERSION if remote else COLLECTION_VERSION) and gate["scope"] == SCOPE
        and gate["state"] == "ISSUED_FOR_COLLECTION_QUALIFIED_ONE_FRESH_REP", "RA_G1_AUTHORITY_REQUIRED")
    need(all(is_hash(gate[key]) for key in (*GATE_HASHES, *COLLECTION_BINDING_HASHES)))
    need(all(gate[key] == binding[key] for key in (*COLLECTION_BINDING_HASHES, "source_tree", *extra)))
    actual_selection = selection_digest(selected)
    need(gate["source_git_sha"] == selected["source_sha"] and is_hash(gate["source_git_sha"], 40)
        and gate["selection_sha256"] == actual_selection
        and gate["resource_selection_sha256"] == selected["resource_selection_sha256"]
        and gate["software_review_sha256"] == selected["records"]["software_review"]
        and gate["resource_review_sha256"] == selected["records"]["resource_review"]
        and gate["source_inventory_sha256"] == selected["accounting_inventory"]["source_inventory_sha256"])
    need(gate["grant_kind"] == windows.REP_GRANT and type(gate["maximum_submissions"]) is int
        and gate["maximum_submissions"] == 1 and gate["task_profiling"] == "DISABLED", "RA_G1_AUTHORITY_REQUIRED")
    need(canonical(gate["budget"]) == canonical(SIMPLE_BUDGET if simple else DISCRIMINATOR_BUDGET if discriminator else BUDGET) and canonical(gate["history"]) == canonical(COLLECTION_HISTORY), "RA_G1_LIMITS")
    window_policy = windows.simple_descriptor() if simple else windows.discriminator_descriptor() if discriminator else windows.handoff_descriptor() if reuse else windows.descriptor()
    need(gate["valid_from"] == selected["valid_from"] == window_policy["valid_from"]
        and gate["valid_until"] == selected["valid_until"] == gate["outer_window_end"] == window_policy["valid_until"], "RA_G1_WINDOW")
    window = gate["window"]
    remaining = windows.SIMPLE_REP_REMAINING if simple else windows.DISCRIMINATOR_REP_REMAINING if discriminator else REQUIRED_REMAINING_SECONDS
    windows.validate_window(window, scope=SCOPE, now_epoch_ns=now_epoch_ns, required_remaining_seconds=remaining)
    need(window == selected["rep_admin_budget_adoption"]["window"]
        and window["grant_nonce"] == binding["grant_nonce"] and window["owner_authority_sha256"] == binding["owner_authority_sha256"])
    need(type(qualification) is dict and digest(qualification) == binding["qualification_bundle_sha256"], "RA_G1_COLLECTION_QUALIFICATION_REQUIRED")
    need(callable(qualification_validator), "RA_G1_COLLECTION_QUALIFICATION_REQUIRED")
    qualification_options = {"expected_remote_directory_scope": REMOTE_DIRECTORY_SCOPE} if remote else {}
    # The current authority/window never overwrites historical Q2 execution facts.
    qualification_window = qualification["window"] if reuse else dict(window, scope="TERMINAL_COLLECTION_NO_SERVICE")
    if reuse:
        need(qualification_window.get("version") == windows.WINDOW_VERSION
             and digest(qualification) == windows.Q2_BUNDLE, "RA_G1_COLLECTION_QUALIFICATION_REQUIRED")
    assert qualification_validator is not None
    qualification_validator(qualification, expected_window=qualification_window,
        expected_original_source_git_sha=windows.ORIGINAL_SOURCE, expected_original_job_id=int(windows.ORIGINAL_JOB),
        expected_original_selection_sha256=windows.ORIGINAL_SELECTION,
        expected_collector_source_git_sha=windows.Q2_SOURCE if reuse else selected["source_sha"],
        expected_qualification_review_sha256=binding["qualification_review_sha256"], **qualification_options)
    return dict(status="COLLECTION_QUALIFIED_ENVIRONMENT_DIAGNOSTIC_ELIGIBLE_NOT_NATIVE_QUALIFIED",
        gate_sha256=digest(gate), selection_sha256=actual_selection,
        resource_selection_sha256=selected["resource_selection_sha256"], policy_sha256=binding["policy_sha256"],
        grant_nonce=binding["grant_nonce"], qualification_bundle_sha256=binding["qualification_bundle_sha256"],
        checked_epoch_ns=now_epoch_ns, remaining_ns=epoch_ns(window_policy["valid_until"])-now_epoch_ns,
        required_remaining_ns=remaining*10**9, native_timing_PASS=False, service_or_protected_authority=False)


def verified_qualification_validator(run: Any, *, source_name: str="scripts/stage12_ra_g1_terminal_verify.py", function_name: str="validate_qualification") -> Any:
    """Bounded source read, permitting immutable Git 0644 files/0755 directories."""
    need((source_name,function_name) in (("scripts/stage12_ra_g1_terminal_verify.py","validate_qualification"),("scripts/stage12_ra_g1_direct_recovery.py","validate_recovery_proof")),"RA_G1_SOURCE_INVENTORY")
    name = source_name
    row = next(item for item in run.s["source_files"] if item["path"] == name)
    need(type(row["bytes"]) is int and 0 < row["bytes"] <= 131072, "RA_G1_SOURCE_INVENTORY")
    path = Path(run.s["paths"]["source"]) / name
    run.check()
    before = path.lstat()

    def identity(value: os.stat_result) -> tuple[int, ...]:
        return (value.st_dev,value.st_ino,value.st_mode,value.st_uid,value.st_gid,value.st_nlink,value.st_size,value.st_mtime_ns,value.st_ctime_ns)

    need(path.resolve(strict=True) == path and stat.S_ISREG(before.st_mode)
        and before.st_nlink == 1 and before.st_uid == os.geteuid()
        and not stat.S_IMODE(before.st_mode) & 0o022 and before.st_size == row["bytes"], "RA_G1_SOURCE_CHANGED")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    raw = bytearray()
    try:
        need(identity(before) == identity(os.fstat(fd)), "RA_G1_SOURCE_CHANGED")
        while len(raw) < row["bytes"]:
            run.check()
            run.read_charge(1,0)
            chunk = os.read(fd,min(4096,row["bytes"]-len(raw)))
            run.read_charge(0,len(chunk))
            need(bool(chunk), "RA_G1_SOURCE_CHANGED")
            raw.extend(chunk)
        run.check()
        run.read_charge(1,0)
        eof = os.read(fd,1)
        run.read_charge(0,len(eof))
        need(not eof and path.resolve(strict=True) == path
            and identity(before) == identity(os.fstat(fd)) == identity(path.lstat()), "RA_G1_SOURCE_CHANGED")
    finally:
        os.close(fd)
    need(hashlib.sha256(raw).hexdigest() == row["sha256"], "RA_G1_SOURCE_CHANGED")
    namespace: dict[str, Any] = {"__file__": str(path), "__name__": "actual_collection_qualification"}
    exec(compile(raw,str(path),"exec"),namespace)
    run.check()
    return namespace[function_name]

def validate_original_gate(run: Any) -> Any:
    """Fresh counted control reads; exact opt-in path was admitted by the hook."""
    run.check()
    identity = run.environment_gate_sha256
    review_identity = run.s["records"]["software_review"]
    review_raw = run.original(
        Path(run.s["paths"]["records"]) / (review_identity + ".record"), limit=MAX_BYTES
    )
    need(
        hashlib.sha256(review_raw).hexdigest() == review_identity,
        "RA_G1_ORIGINAL_CHANGED",
    )
    review = run.environment_gate_parser(review_raw)
    need(
        review.get("disposition") == "PASS"
        and review.get("source_sha") == run.s["source_sha"],
        "RA_G1_REVIEW_REQUIRED",
    )
    binding = validate_binding(review.get("environment_gate_binding"), run.s)
    raw = run.original(gate_path(run.s, identity), limit=MAX_BYTES)
    need(hashlib.sha256(raw).hexdigest() == identity, "RA_G1_ORIGINAL_CHANGED")
    # Use the actual production canonical parser rather than a parallel permissive one.
    gate = run.environment_gate_parser(raw)
    if direct_binding(binding):
        qualification_raw=run.original(qualification_path(run.s,binding),limit=QUALIFICATION_MAX_BYTES)
        need(digest(run.environment_gate_parser(qualification_raw))==binding["qualification_bundle_sha256"],"RA_G1_ORIGINAL_CHANGED")
        proof_path,review_path=direct_recovery_paths(run.s,binding)
        proof_raw=run.original(proof_path,limit=2**20)
        review_raw=run.original(review_path,limit=65536)
        need(hashlib.sha256(proof_raw).hexdigest()==binding["direct_recovery_result_sha256"]            and hashlib.sha256(review_raw).hexdigest()==binding["direct_recovery_review_sha256"],"RA_G1_ORIGINAL_CHANGED")
        proof=validate_gate(gate,run.s,binding,now_epoch_ns=time.time_ns(),            qualification=run.environment_gate_parser(qualification_raw),qualification_validator=verified_qualification_validator(run),            direct_recovery=run.environment_gate_parser(proof_raw),direct_review=run.environment_gate_parser(review_raw),            direct_validator=verified_qualification_validator(run,source_name="scripts/stage12_ra_g1_direct_recovery.py",function_name="validate_recovery_proof"))
    elif collection_binding(binding):
        qualification_raw = run.original(qualification_path(run.s, binding), limit=QUALIFICATION_MAX_BYTES)
        need(hashlib.sha256(qualification_raw).hexdigest() == binding["qualification_bundle_sha256"], "RA_G1_ORIGINAL_CHANGED")
        qualification = run.environment_gate_parser(qualification_raw)
        # Verify the exact selected source bytes before executing on BOTH checks.
        validator = verified_qualification_validator(run)
        proof = validate_gate(gate, run.s, binding, now_epoch_ns=time.time_ns(), qualification=qualification, qualification_validator=validator)
    else:
        proof = validate_gate(gate, run.s, binding, now_epoch_ns=time.time_ns())
    run.check()
    return proof


def precheck(run: Any) -> Any:
    proof = validate_original_gate(run)
    run.environment_gate_initial = dict(proof)
    return proof


def after_ready(run: Any) -> Any:
    """Only called after original ready() has validated source and authority."""
    previous = getattr(run, "environment_gate_initial", None)
    need(type(previous) is dict, "RA_G1_REVIEW_REQUIRED")
    proof = validate_original_gate(run)
    stable = (
        "gate_sha256",
        "selection_sha256",
        "resource_selection_sha256",
        "policy_sha256",
        "grant_nonce",
    )
    assert previous is not None
    need(all(proof[key] == previous[key] for key in stable), "RA_G1_ORIGINAL_CHANGED")
    run.check()
    return proof


# Explicit representative ACK-policy/direct-recovery successor. Historical
# collection gates retain their original paired-qualification assertions.
DIRECT_COLLECTION_VERSION="stage12_rep_ack_direct_recovery_environment_gate_v6"
DIRECT_COLLECTION_BINDING="stage12_rep_ack_direct_recovery_environment_binding_v6"
DIRECT_COLLECTION_POLICY="RA_G1_REP_ACK_DIRECT_RECOVERY_ENVIRONMENT_r6"
DIRECT_ALLOCATION="stage12_ra_g1_rep_ack_queue_allocation_selection_v1"
FAIR_DIRECT_COLLECTION_VERSION="stage12_rep_fair_direct_recovery_environment_gate_v7"
FAIR_DIRECT_COLLECTION_BINDING="stage12_rep_fair_direct_recovery_environment_binding_v7"
FAIR_DIRECT_COLLECTION_POLICY="RA_G1_REP_FAIR_DIRECT_RECOVERY_ENVIRONMENT_r7"
FAIR_DIRECT_ALLOCATION="stage12_ra_g1_rep_fair_service_allocation_selection_v1"
COVERAGE_DIRECT_COLLECTION_VERSION="stage12_rep_coverage_direct_recovery_environment_gate_v8"
COVERAGE_DIRECT_COLLECTION_BINDING="stage12_rep_coverage_direct_recovery_environment_binding_v8"
COVERAGE_DIRECT_COLLECTION_POLICY="RA_G1_REP_COVERAGE_DIRECT_RECOVERY_ENVIRONMENT_r8"
COVERAGE_DIRECT_ALLOCATION="stage12_ra_g1_rep_coverage_allocation_selection_v1"
COVERAGE_COMPATIBILITY_VERSION="stage12_direct_recovery_coverage_consumer_compatibility_v1"
COVERAGE_COMPATIBILITY_ALLOWED_CHANGED=("scripts/stage12_ra_g1_terminal_verify.py", "scripts/stage12_ra_g1_direct_recovery.py", "src/safe_geocoding_pipeline/preprocessing/stages/s12_public_diagnostics.py")
FAIR_COMPATIBILITY_VERSION="stage12_direct_recovery_fair_consumer_compatibility_v1"
FAIR_COMPATIBILITY_FIELDS=("direct_recovery_consumer_compatibility", "direct_recovery_consumer_compatibility_sha256")
FAIR_COMPATIBILITY_ALLOWED_CHANGED=("scripts/stage12_ra_g1_terminal_verify.py", "src/safe_geocoding_pipeline/preprocessing/stages/s12_public_diagnostics.py")
DIRECT_PROOF_FIELDS=("direct_recovery_plan_sha256","direct_recovery_result_sha256","direct_recovery_review_sha256",    "direct_recovery_software_inventory_sha256","direct_recovery_consumer_inventory_sha256")
DIRECT_BINDING_HASHES=(*COLLECTION_BINDING_HASHES,*DIRECT_PROOF_FIELDS)
DIRECT_SOFTWARE_FIELD="direct_recovery_software_source_sha"
DIRECT_REMAINING=11220
DIRECT_BUDGET=dict(SIMPLE_BUDGET,complete_admission_reserve_seconds=DIRECT_REMAINING,    post_export_transfer_seconds=900,AP_ACK_age_ms=None)
COVERAGE_DIRECT_BUDGET=dict(DIRECT_BUDGET,AP_positive_gap_fail_stop=False,AP_coverage_reported_separately=True)
DIRECT_HISTORY=dict(COLLECTION_HISTORY,historical_Q2_scope="ORIGINAL_PAIRED_QUALIFICATION_ONLY_NOT_CURRENT_DIRECT_COLLECTION",    old_B_job="1814976",old_F_job="1814977",old_results="FAILED_INCOMPLETE_UNCHANGED",    old_failure_initiation="UNKNOWN",current_direct_proof="ARTIFACT_INTEGRITY_NOT_SCIENTIFIC_B_PASS")
DIRECT_CONSUMER_PATHS=("scripts/stage12_ra_g1_terminal_verify.py","scripts/stage12_ra_g1_direct_recovery.py","scripts/stage12_ra_g1_terminal_collect.py",    "scripts/stage12_ra_g1_terminal_transport.py","scripts/stage12_ra_g1_terminal_parent.py",    "src/safe_geocoding_pipeline/preprocessing/stages/s12_public_diagnostics.py",    "cluster/goethe_nhr/stage12_ra_g1_direct_export.sbatch")

def direct_collection_descriptor(*, fair_service_successor: bool=False, coverage_successor: bool=False) -> Any:
    need(type(coverage_successor)is bool and type(fair_service_successor)is bool
         and (not coverage_successor or fair_service_successor), "RA_G1_SELECTION_BINDING")
    value: dict[str, Any] = dict(version=DIRECT_COLLECTION_VERSION,policy=DIRECT_COLLECTION_POLICY,scope=SCOPE,
        allocation_version=DIRECT_ALLOCATION,budget=dict(DIRECT_BUDGET),history=dict(DIRECT_HISTORY),
        historical_amendment_document=COLLECTION_DOCUMENT,
        representative_sampling_policy="stage12_representative_sampling_policy_ack_queue_ra_g1_v1",
        maximum_selected_submissions=1,only_selected_bundle_slots=True,
        current_collection="REVIEWED_DIRECT_RECOVERY_ORIGINALS_AND_ACTUAL_INDEPENDENT_REOPEN",
        require_current_direct_integrity_review=True,
        historical_Q2="ORIGINAL_IDENTITY_AND_SCOPE_REUSED_NOT_CURRENT_PAIRED_QUALIFICATION",
        direct_consumer_paths=list(DIRECT_CONSUMER_PATHS),
        window_binding="EXACT_SELECTED_CLOSED_WINDOW_ORIGINAL_NO_EXTENSION",
        old_failures="PRESERVED_NO_CAUSE_OR_SCIENTIFIC_RELABELLING",
        required_remaining_seconds=DIRECT_REMAINING,complete_remaining_seconds=DIRECT_REMAINING,
        local_timing_pass_replaced_only=True,native_acceptance_unchanged=True,
        no_full_local_timing_run=True,public_protected_eligible=False,task_profiling="DISABLED",
        whole_workflow_qualification="NOT_ESTABLISHED",no_additional_public_or_protected_authority=True)
    if fair_service_successor:
        value.update(version=FAIR_DIRECT_COLLECTION_VERSION, policy=FAIR_DIRECT_COLLECTION_POLICY,
            allocation_version=FAIR_DIRECT_ALLOCATION,
            representative_sampling_policy="stage12_representative_sampling_policy_fair_service_ra_g1_v1",
            consumer_compatibility=dict(version=FAIR_COMPATIBILITY_VERSION,
                maximum_canonical_bytes=16384, allowed_changed_paths=list(FAIR_COMPATIBILITY_ALLOWED_CHANGED),
                original_proof_source_and_review_unchanged=True, current_consumers_exactly_selected=True,
                no_new_qualification_or_historical_relabelling=True))
    if coverage_successor:
        value.update(version=COVERAGE_DIRECT_COLLECTION_VERSION,policy=COVERAGE_DIRECT_COLLECTION_POLICY,
            allocation_version=COVERAGE_DIRECT_ALLOCATION,budget=dict(COVERAGE_DIRECT_BUDGET),
            representative_sampling_policy="stage12_representative_sampling_policy_coverage_ra_g1_v1",
            native_acceptance_unchanged=False,
            workload_AP_and_administrative_coverage_separate=True,
            positive_AP_gap_fail_stop=False,clock_reversal_and_integrity_fail_stop=True,
            direct_fresh_admission_start_emission_checks_required=True,
            administrative_monitor_freshness_and_coverage_strict=True,
            consumer_compatibility=dict(version=COVERAGE_COMPATIBILITY_VERSION,
                maximum_canonical_bytes=16384,allowed_changed_paths=list(COVERAGE_COMPATIBILITY_ALLOWED_CHANGED),
                original_proof_source_and_review_unchanged=True,current_consumers_exactly_selected=True,
                no_new_qualification_or_historical_relabelling=True))
    return value


def coverage_direct_binding(value: Any) -> bool:
    return type(value) is dict and value.get("version") == COVERAGE_DIRECT_COLLECTION_BINDING


def fair_direct_binding(value: Any) -> bool:
    return type(value) is dict and value.get("version") == FAIR_DIRECT_COLLECTION_BINDING


def direct_binding(value: Any) -> bool:
    return type(value)is dict and value.get("version")in(DIRECT_COLLECTION_BINDING, FAIR_DIRECT_COLLECTION_BINDING, COVERAGE_DIRECT_COLLECTION_BINDING)


def validate_fair_consumer_compatibility(value: Any, selected: Any, binding: dict[str, Any], old_consumers: Any=None) -> Any:
    keys={"version", "current_source_sha", "current_source_inventory_sha256", "old_result_sha256", "old_review_sha256",
          "old_source_sha", "old_consumer_inventory_sha256", "current_consumer_inventory", "changed_paths",
          "focused_compatibility_review_sha256"}
    need(type(value) is dict and set(value)==keys and len(canonical(value))<=16384, "RA_G1_FIELDS")
    coverage=coverage_direct_binding(binding)
    need(value["version"]==(COVERAGE_COMPATIBILITY_VERSION if coverage else FAIR_COMPATIBILITY_VERSION) and value["current_source_sha"]==selected["source_sha"]
         and value["current_source_inventory_sha256"]==selected["accounting_inventory"]["source_inventory_sha256"]
         and value["old_result_sha256"]==binding["direct_recovery_result_sha256"]
         and value["old_review_sha256"]==binding["direct_recovery_review_sha256"]
         and value["old_source_sha"]==binding[DIRECT_SOFTWARE_FIELD]
         and value["old_consumer_inventory_sha256"]==binding["direct_recovery_consumer_inventory_sha256"]
         and is_hash(value["focused_compatibility_review_sha256"]), "RA_G1_SELECTION_BINDING")
    rows=value["current_consumer_inventory"]
    changes=value["changed_paths"]
    need(type(rows)is list and len(rows)==len(DIRECT_CONSUMER_PATHS)
         and sorted(r.get("path", "")for r in rows if type(r)is dict)==sorted(DIRECT_CONSUMER_PATHS)
         and type(changes)is list and changes==sorted(set(changes))
         and set(changes)<=set(COVERAGE_COMPATIBILITY_ALLOWED_CHANGED if coverage else FAIR_COMPATIBILITY_ALLOWED_CHANGED), "RA_G1_SOURCE_CHANGED")
    for row in rows:
        need(type(row)is dict and set(row)=={"path","bytes","sha256"}
             and [r for r in selected["source_files"]if r["path"]==row["path"]]==[row], "RA_G1_SOURCE_CHANGED")
    if old_consumers is not None:
        need(type(old_consumers)is list and len(old_consumers)==len(DIRECT_CONSUMER_PATHS)
             and digest(old_consumers)==value["old_consumer_inventory_sha256"], "RA_G1_SOURCE_CHANGED")
        actual=[]
        for row in rows:
            prior=[r for r in old_consumers if r.get("path")==row["path"]]
            need(len(prior)==1, "RA_G1_SOURCE_CHANGED")
            if prior[0]!=row:
                actual.append(row["path"])
        need(sorted(actual)==changes, "RA_G1_SOURCE_CHANGED")
    return value

_prior_direct_collection_binding=_legacy_collection_binding
_prior_direct_validate_binding=_legacy_validate_binding
_prior_direct_validate_gate=_legacy_validate_gate
_prior_direct_allowed_paths=_legacy_allowed_original_paths

def collection_binding(value: Any) -> bool:
    return direct_binding(value)or _prior_direct_collection_binding(value)

def validate_binding(binding: dict[str, Any],selected: Any) -> Any:
    if not direct_binding(binding):
        return _prior_direct_validate_binding(binding,selected)
    coverage=coverage_direct_binding(binding)
    fair=fair_direct_binding(binding) or coverage
    need(set(binding)=={"version","source_tree",*DIRECT_BINDING_HASHES,*REMOTE_COLLECTION_FIELDS,DIRECT_SOFTWARE_FIELD,
        *(FAIR_COMPATIBILITY_FIELDS if fair else ())},"RA_G1_FIELDS")
    need(is_hash(binding["source_tree"],40)and is_hash(binding[DIRECT_SOFTWARE_FIELD],40)        and all(is_hash(binding[k])for k in DIRECT_BINDING_HASHES),"RA_G1_SELECTION_BINDING")
    need(selected.get("version")== (COVERAGE_DIRECT_ALLOCATION if coverage else FAIR_DIRECT_ALLOCATION if fair else DIRECT_ALLOCATION)
         and selected.get("scope")==SCOPE,"RA_G1_AUTHORITY_REQUIRED")
    need(binding["policy_sha256"]==digest(direct_collection_descriptor(fair_service_successor=fair,coverage_successor=coverage))        and binding["remote_directory_scope"]==REMOTE_DIRECTORY_SCOPE        and binding["transport_evidence_version"]==REMOTE_TRANSPORT_VERSION        and is_hash(binding["remote_directory_adoption_sha256"]),"RA_G1_SELECTION_BINDING")
    windows=window_module()
    adoption=selected.get("rep_admin_budget_adoption")
    if isinstance(adoption, dict) and adoption.get("schema_version") == "stage12_b_disconnected_native_v2":
        from stage12_ra_g1_bounded import terms, n
        terms(selected)
        need({r["path"] for r in selected["source_files"]} >= set(n.ROLES) | {n.B_SHELL},
             "RA_G1_SOURCE_INVENTORY")
        need(coverage and binding["qualification_bundle_sha256"] == windows.Q2_BUNDLE
             and binding["qualification_review_sha256"] == windows.Q2_REVIEW, "RA_G1_SELECTION_BINDING")
    else:
        need(windows.is_window_adoption(adoption),"RA_G1_AUTHORITY_REQUIRED")
        need(binding["window_policy_sha256"]==windows.digest(windows.selected_descriptor(adoption["window"]))
             and adoption["window"]["grant_nonce"]==binding["grant_nonce"]
             and adoption["window"]["owner_authority_sha256"]==binding["owner_authority_sha256"]
             and adoption["qualification_bundle_sha256"]==binding["qualification_bundle_sha256"]==windows.Q2_BUNDLE
             and adoption["qualification_review_sha256"]==binding["qualification_review_sha256"]==windows.Q2_REVIEW,"RA_G1_SELECTION_BINDING")
    rows=selected.get("source_files")
    need(type(rows)is list and 1<=len(rows)<=2048,"RA_G1_SOURCE_INVENTORY")
    for name in (*REQUIRED_SOURCE,COLLECTION_DOCUMENT,*DIRECT_CONSUMER_PATHS,
            "src/safe_geocoding_pipeline/preprocessing/stages/s12_ra_g1_rep_coverage_contract.py" if coverage else
            "src/safe_geocoding_pipeline/preprocessing/stages/s12_ra_g1_rep_fair_contract.py" if fair else
            "src/safe_geocoding_pipeline/preprocessing/stages/s12_ra_g1_rep_ack_contract.py"):
        found=[r for r in rows if r.get("path")==name]
        need(len(found)==1 and is_hash(found[0].get("sha256")),"RA_G1_SOURCE_INVENTORY")
        if name==COLLECTION_DOCUMENT:
            need(found[0]["sha256"]==binding["amendment_sha256"],"RA_G1_SOURCE_CHANGED")
    if fair:
        compatibility=binding["direct_recovery_consumer_compatibility"]
        need(digest(compatibility)==binding["direct_recovery_consumer_compatibility_sha256"],"RA_G1_SELECTION_BINDING")
        validate_fair_consumer_compatibility(compatibility,selected,binding)
    return binding

def direct_recovery_paths(selected: Any,binding: dict[str, Any]) -> tuple[Any, Any]:
    root=Path(selected["paths"]["records"])
    return(root/(binding["direct_recovery_result_sha256"]+".direct-recovery.record"),        root/(binding["direct_recovery_review_sha256"]+".direct-recovery-review.record"))

def allowed_original_paths(selected: Any,binding: dict[str, Any],identity: Any) -> Any:
    if not direct_binding(binding):
        return _prior_direct_allowed_paths(selected,binding,identity)
    return(gate_path(selected,identity),qualification_path(selected,binding),*direct_recovery_paths(selected,binding))

def validate_gate(gate: dict[str, Any],selected: Any,binding: dict[str, Any],*,now_epoch_ns: int,qualification: Any=None,qualification_validator: Callable[..., Any] | None=None,        direct_recovery: Any=None,direct_review: Any=None,direct_validator: Callable[..., Any] | None=None) -> Any:
    terms = selected.get("rep_admin_budget_adoption", {})
    if isinstance(terms, dict) and terms.get("schema_version") in (
        "stage12_b_disconnected_native_v1", "stage12_b_disconnected_native_v2"
    ):
        from stage12_ra_g1_native import require_native_release
        require_native_release(terms["schema_version"], selection=selected, gate=gate)
    if not direct_binding(binding):
        need(direct_recovery is None and direct_review is None and direct_validator is None,"RA_G1_AUTHORITY_REQUIRED")
        return _prior_direct_validate_gate(gate,selected,binding,now_epoch_ns=now_epoch_ns,qualification=qualification,qualification_validator=qualification_validator)
    validate_binding(binding,selected)
    coverage=coverage_direct_binding(binding)
    fair=fair_direct_binding(binding) or coverage
    keys={"version","scope","state","source_git_sha","source_tree","valid_from","valid_until","outer_window_end",        "grant_kind","maximum_submissions","task_profiling","budget","history","window",*GATE_HASHES,*DIRECT_BINDING_HASHES,*REMOTE_COLLECTION_FIELDS,DIRECT_SOFTWARE_FIELD,
        *(FAIR_COMPATIBILITY_FIELDS if fair else ())}
    need(type(gate)is dict and set(gate)==keys,"RA_G1_FIELDS")
    need(gate["version"]==(COVERAGE_DIRECT_COLLECTION_VERSION if coverage else FAIR_DIRECT_COLLECTION_VERSION if fair else DIRECT_COLLECTION_VERSION) and gate["scope"]==SCOPE        and gate["state"]==("ISSUED_FOR_DIRECT_RECOVERY_REVIEWED_REP_COVERAGE_DIAGNOSTIC" if coverage else "ISSUED_FOR_DIRECT_RECOVERY_REVIEWED_REP_FAIR_DIAGNOSTIC" if fair else "ISSUED_FOR_DIRECT_RECOVERY_REVIEWED_REP_ACK_DIAGNOSTIC"),"RA_G1_AUTHORITY_REQUIRED")
    need(all(gate[k]==binding[k]for k in(*DIRECT_BINDING_HASHES,*REMOTE_COLLECTION_FIELDS,DIRECT_SOFTWARE_FIELD,"source_tree",*(FAIR_COMPATIBILITY_FIELDS if fair else ()))))
    actual=selection_digest(selected)
    need(gate["source_git_sha"]==selected["source_sha"]and gate["selection_sha256"]==actual        and gate["resource_selection_sha256"]==selected["resource_selection_sha256"]        and gate["software_review_sha256"]==selected["records"]["software_review"]        and gate["resource_review_sha256"]==selected["records"]["resource_review"]        and gate["source_inventory_sha256"]==selected["accounting_inventory"]["source_inventory_sha256"],"RA_G1_SELECTION_BINDING")
    windows=window_module()
    window=gate["window"]
    bounded = terms.get("schema_version") == "stage12_b_disconnected_native_v2"
    need(gate["grant_kind"]==windows.REP_GRANT and type(gate["maximum_submissions"])is int        and gate["maximum_submissions"]==1 and gate["task_profiling"]=="DISABLED","RA_G1_AUTHORITY_REQUIRED")
    need(gate["budget"]==(COVERAGE_DIRECT_BUDGET if coverage else DIRECT_BUDGET) and canonical(gate["history"])==canonical(DIRECT_HISTORY),"RA_G1_LIMITS")
    if bounded:
        from stage12_ra_g1_bounded import gate_clock, n
        scoped = gate_clock(selected, gate, binding, now_epoch_ns)
        error = scoped["uncertainty_ns"]
        n.interval([now_epoch_ns-error, now_epoch_ns+error], scoped["valid"], DIRECT_REMAINING)
    else:
        policy=windows.selected_descriptor(window)
        need(window==selected["rep_admin_budget_adoption"]["window"] and gate["valid_from"]==selected["valid_from"]==policy["valid_from"] and gate["valid_until"]==selected["valid_until"]==gate["outer_window_end"]==policy["valid_until"],"RA_G1_WINDOW")
        remaining=policy.get("complete_admission_reserve_seconds",policy.get("representative_remaining_seconds",10320))
        windows.validate_window(window,scope=SCOPE,now_epoch_ns=now_epoch_ns,required_remaining_seconds=remaining)
        need(now_epoch_ns+DIRECT_REMAINING*10**9<=epoch_ns(gate["valid_until"]),"RA_G1_DEADLINE")
    need(type(qualification)is dict and digest(qualification)==windows.Q2_BUNDLE        and callable(qualification_validator),"RA_G1_COLLECTION_QUALIFICATION_REQUIRED")
    assert qualification_validator is not None
    qualification_validator(qualification,expected_window=qualification["window"],        expected_original_source_git_sha=windows.ORIGINAL_SOURCE,expected_original_job_id=int(windows.ORIGINAL_JOB),        expected_original_selection_sha256=windows.ORIGINAL_SELECTION,expected_collector_source_git_sha=windows.Q2_SOURCE,        expected_qualification_review_sha256=binding["qualification_review_sha256"],expected_remote_directory_scope=REMOTE_DIRECTORY_SCOPE)
    need(type(direct_recovery)is dict and digest(direct_recovery)==binding["direct_recovery_result_sha256"]        and type(direct_review)is dict and digest(direct_review)==binding["direct_recovery_review_sha256"]        and callable(direct_validator),"RA_G1_COLLECTION_QUALIFICATION_REQUIRED")
    assert direct_validator is not None
    direct_validator(direct_recovery,review=direct_review,expected_plan_sha256=binding["direct_recovery_plan_sha256"],        expected_software_source_sha=binding[DIRECT_SOFTWARE_FIELD],        expected_software_inventory_sha256=binding["direct_recovery_software_inventory_sha256"],        expected_review_sha256=binding["direct_recovery_review_sha256"],        expected_consumer_inventory_sha256=binding["direct_recovery_consumer_inventory_sha256"])
    consumers=direct_recovery["recovery_consumer_inventory"]
    need(type(consumers)is list and sorted(r["path"]for r in consumers)==sorted(DIRECT_CONSUMER_PATHS)        and digest(consumers)==binding["direct_recovery_consumer_inventory_sha256"],"RA_G1_SOURCE_CHANGED")
    if fair:
        validate_fair_consumer_compatibility(binding["direct_recovery_consumer_compatibility"],selected,binding,consumers)
    else:
        for row in consumers:
            need([r for r in selected["source_files"]if r["path"]==row["path"]]==[row],"RA_G1_SOURCE_CHANGED")
    return dict(status=("DIRECT_RECOVERY_REVIEWED_REP_COVERAGE_DIAGNOSTIC_ELIGIBLE_NOT_NATIVE_QUALIFIED" if coverage else "DIRECT_RECOVERY_REVIEWED_REP_FAIR_DIAGNOSTIC_ELIGIBLE_NOT_NATIVE_QUALIFIED" if fair else "DIRECT_RECOVERY_REVIEWED_REP_ACK_DIAGNOSTIC_ELIGIBLE_NOT_NATIVE_QUALIFIED"),        gate_sha256=digest(gate),selection_sha256=actual,resource_selection_sha256=selected["resource_selection_sha256"],        policy_sha256=binding["policy_sha256"],grant_nonce=binding["grant_nonce"],        qualification_bundle_sha256=binding["qualification_bundle_sha256"],        direct_recovery_result_sha256=binding["direct_recovery_result_sha256"],        checked_epoch_ns=now_epoch_ns,remaining_ns=epoch_ns(gate["valid_until"])-now_epoch_ns,        required_remaining_ns=DIRECT_REMAINING*10**9,native_timing_PASS=False,service_or_protected_authority=False)


def validate_batch_package(package: dict[str, Any], selected: Any, review: Any) -> Any:
    """Separate, unissued B selector. No registration in validate_gate or the CLI."""
    from stage12_ra_g1_batch import MEMO, VERSION, same, uint
    import stage12_ra_g1_allocation as allocation
    from safe_geocoding_pipeline.preprocessing.stages import s12_ra_g1_windows as w

    need(package["version"] == VERSION and package["memo"] == MEMO, "BATCH_VERSION")
    need(set(package) == set("version memo selection window nonce uid boot rules "
         "operators constraints compatibility review inputs".split()), "BATCH_FIELDS")
    same(package["constraints"], dict(service=False, protected=False, retry=False,
         separate_principals=False, live=False, policy="FICTIONAL_ONLY"), "SCOPE")
    same(package["operators"], ["TEST_SUBMITTER", "TEST_BINDER", "TEST_SUPERVISOR",
         "TEST_WORKER", "TEST_OUTCOME"], "OPERATORS")
    need(review.principal == "TEST_NONAUTHOR" and review.custodian == "TEST_CUSTODIAN"
         and package["review"] == review.principal, "BATCH_REVIEW")
    need(is_hash(package["boot"], 32) and is_hash(package["nonce"], 32)
         and is_hash(package["rules"]) and package["rules"] == review.rules,
         "BATCH_IDENTITY")
    uint(package["uid"])
    need(package["uid"] > 0 and selected["version"] == allocation.REP_COVERAGE_VERSION
         and selected["scope"] == allocation.SCOPE and digest(selected) == package["selection"],
         "BATCH_TEMPLATE")
    # Validate the unissued diagnostic template in its original grammar only.
    # No legacy gate, calendar, job or grant is valid for this selector.
    allocation._validate_selection(selected, batch_template=True)
    need(package["window"]["start"] == epoch_ns(selected["valid_from"])
         and package["window"]["end"] == epoch_ns(selected["valid_until"])
         and selected["paths"]["allocation_root"] == review.root[0]
         and selected["intent_id"] == digest([VERSION, package["nonce"]]), "BATCH_TEMPLATE")
    rows = {r["path"]: r for r in selected["source_files"]}
    same(package["compatibility"], dict(
        inventory=selected["accounting_inventory"]["source_inventory_sha256"],
        consumers=[rows[name] for name in sorted(DIRECT_CONSUMER_PATHS)],
        historical_q2=w.Q2_BUNDLE, historical_review=w.Q2_REVIEW,
        live_requalification="UNISSUED"), "COMPATIBILITY")
    root = Path(__file__).resolve().parents[1]
    # Resolve from the executing source, never from a path in the input.
    approved = {"pyproject.toml", *DIRECT_CONSUMER_PATHS,
                "cluster/goethe_nhr/stage12_ra_g1_allocation.sbatch"}
    for folder in ("src", "tests", "scripts"):
        approved.update(str(p.relative_to(root)) for p in (root / folder).rglob("*.py"))
    approved.update(str(p.relative_to(root)) for p in
                    (root / "docs/scientific_assets").glob("*.json"))
    need(set(rows) == approved and len(rows) == len(selected["source_files"]), "BATCH_INVENTORY")
    for name in sorted(approved):
        path = root / name
        need(path.resolve(strict=True) == path and path.is_file(), "BATCH_PATH")
        raw = path.read_bytes()
        same(rows[name], dict(path=name, bytes=len(raw),
             sha256=hashlib.sha256(raw).hexdigest()), "SOURCE")
    need(rows["scripts/stage12_ra_g1_batch_rules.py"]["sha256"] == review.rules,
         "BATCH_RULES")
    return package
