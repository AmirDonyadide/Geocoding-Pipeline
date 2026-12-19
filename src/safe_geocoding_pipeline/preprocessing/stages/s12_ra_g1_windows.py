"""Closed prospective synthetic/collection window; historical windows stay intact."""
from __future__ import annotations
from datetime import datetime, timezone
from typing import Any
from collections.abc import Callable
import hashlib
import json

WINDOW_VERSION = "SYNTHETIC_AND_COLLECTION_WINDOW_r1"
WINDOW_START = "2026-11-11T16:49:36.000000Z"
WINDOW_END = "2026-11-12T19:13:21.620987Z"
PUBLIC_WINDOW_END = "2026-11-11T19:13:21.620987Z"
REP_GRANT = "COLLEC_QUALIFIED_ONE_FRESH_REP"
WINDOW_ADOPTION = "stage12_collection_first_rep_admin_window_adoption_v1"
ORIGINAL_SOURCE = "4a154308474dc8bfdbdd113322dd1335e41ce8fc"
ORIGINAL_JOB = "1812987"
ORIGINAL_SELECTION = "875aee40be3c1564431bd3755dcb4d9a30f322d2a9c592807127ec213a8dc2f0"
SCOPES = ("REPRESENTATIVE_NO_SERVICE", "TERMINAL_COLLECTION_NO_SERVICE")
INITIAL_REMAINING = 12240
REP_REMAINING = 10320
FINAL_REMAINING = 1920


def need(value: object, code: str = "RA_G1_COLLECTION_FIRST_WINDOW") -> None:
    if not value:
        raise RuntimeError(code)


def canonical(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False) + "\n").encode()


def digest(value: object) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def is_hash(value: object, length: int = 64) -> bool:
    return type(value) is str and len(value) == length and set(value) <= set("0123456789abcdef") and set(value) != {"0"}


def epoch_ns(value: str) -> int:
    need(type(value) is str)
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
    except (ValueError, OverflowError):
        raise RuntimeError("RA_G1_COLLECTION_FIRST_WINDOW") from None
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return ((delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds) * 1000


def descriptor() -> dict[str, Any]:
    return dict(version=WINDOW_VERSION, valid_from=WINDOW_START, valid_until=WINDOW_END,
        scopes=list(SCOPES), representative_grant_kind=REP_GRANT,
        maximum_representative_allocations=1, maximum_collection_allocations=2,
        initial_collection_required=True, qualification_independent_PASS_required=True,
        initial_remaining_seconds=INITIAL_REMAINING, representative_remaining_seconds=REP_REMAINING,
        final_collection_remaining_seconds=FINAL_REMAINING,
        no_replacement_or_requeue=True, no_new_public_slots=True, protected_authority=False,
        historical_deadlines_unchanged=True, public_window_end=PUBLIC_WINDOW_END,
        original_failed_source=ORIGINAL_SOURCE, original_failed_job=ORIGINAL_JOB,
        original_failed_selection_sha256=ORIGINAL_SELECTION)


def _legacy_validate_window(value: dict[str, Any], *, scope: str, now_epoch_ns: int, required_remaining_seconds: int) -> dict[str, Any]:
    need(type(value) is dict and set(value) == {"version", "scope", "valid_from", "valid_until", "policy_sha256", "owner_authority_sha256", "grant_nonce"})
    need(scope in SCOPES and value["scope"] == scope and value["version"] == WINDOW_VERSION)
    need(value["valid_from"] == WINDOW_START and value["valid_until"] == WINDOW_END)
    need(value["policy_sha256"] == digest(descriptor()) and all(is_hash(value[key]) for key in ("owner_authority_sha256", "grant_nonce")))
    need(type(now_epoch_ns) is int and type(required_remaining_seconds) is int and required_remaining_seconds in (INITIAL_REMAINING, REP_REMAINING, FINAL_REMAINING))
    start, end = epoch_ns(WINDOW_START), epoch_ns(WINDOW_END)
    need(start <= now_epoch_ns < end and now_epoch_ns + required_remaining_seconds * 10**9 <= end, "RA_G1_DEADLINE")
    return value


def _legacy_validate_adoption(value: dict[str, Any], selected: dict[str, Any], *, original_validator: Callable[[dict[str, Any], dict[str, Any]], object], budget_policy_sha256: str) -> dict[str, Any]:
    keys = {"schema_version", "scope", "window", "original_adoption", "original_adoption_sha256", "grant_kind", "maximum_submissions", "qualification_bundle_sha256", "qualification_review_sha256", "historical_grant_consumed", "original_budget_terms_unchanged"}
    need(type(value) is dict and set(value) == keys)
    need(value["schema_version"] == WINDOW_ADOPTION and value["scope"] == SCOPES[0])
    original = value["original_adoption"]
    need(type(original) is dict and original.get("schema_version") != WINDOW_ADOPTION)
    need(is_hash(value["original_adoption_sha256"]) and digest(original) == value["original_adoption_sha256"])
    original_validator(original, {"rep_admin_budget_adoption_sha256": value["original_adoption_sha256"], "rep_admin_budget_policy_sha256": budget_policy_sha256, "valid_until": PUBLIC_WINDOW_END})
    window = value["window"]
    validate_window(window, scope=SCOPES[0], now_epoch_ns=epoch_ns(WINDOW_START), required_remaining_seconds=REP_REMAINING)
    need(value["grant_kind"] == REP_GRANT and type(value["maximum_submissions"]) is int and value["maximum_submissions"] == 1)
    need(value["historical_grant_consumed"] is True and value["original_budget_terms_unchanged"] is True)
    need(all(is_hash(value[key]) for key in ("qualification_bundle_sha256", "qualification_review_sha256")))
    need(selected.get("scope", SCOPES[0]) == SCOPES[0])
    need(digest(value) == selected["rep_admin_budget_adoption_sha256"] and selected["rep_admin_budget_policy_sha256"] == budget_policy_sha256)
    if "valid_from" in selected:
        need(selected["valid_from"] == WINDOW_START)
    if "valid_until" in selected:
        need(selected["valid_until"] == WINDOW_END)
    return value


# Explicit successor selected by the 2026-11-12 delegated handoff continuation.
# Historical constants, descriptors and qualification facts above stay unchanged.
HANDOFF_WINDOW_VERSION = "SYNTHETIC_AND_COLLECTION_HANDOFF_WINDOW_r2"
HANDOFF_WINDOW_START = "2026-11-12T14:02:02.000000Z"
HANDOFF_WINDOW_END = "2026-11-13T19:13:21.620987Z"
HANDOFF_WINDOW_ADOPTION = "stage12_handoff_rep_admin_window_adoption_v2"
WINDOW_ADOPTIONS: tuple[str, ...] = (WINDOW_ADOPTION, HANDOFF_WINDOW_ADOPTION)
Q2_SOURCE = "bb379bd55bd16c5e0c9e2f2a25065869754e5553"
Q2_BUNDLE = "02ab75bd9bb3b09f61039fac10c87a96d03fe1b86a6d9d5b2a0372e4b288da72"
Q2_REVIEW = "776e2691494523637b43e3b1b56bff960293a7b5c2ba85d3dcca22a5dec3ea96"

def handoff_descriptor() -> dict[str, Any]:
    value = descriptor()
    value.update(version=HANDOFF_WINDOW_VERSION, valid_from=HANDOFF_WINDOW_START,
        valid_until=HANDOFF_WINDOW_END, maximum_collection_allocations=1,
        initial_collection_required=False, qualification_reuse="EXACT_RETAINED_Q2_REVIEWED_COMPATIBILITY",
        qualification_source_git_sha=Q2_SOURCE, qualification_bundle_sha256=Q2_BUNDLE,
        qualification_review_sha256=Q2_REVIEW, initial_remaining_seconds=REP_REMAINING,
        no_new_qualification=True, historical_qualification_window_unchanged=True)
    return value

def is_window_adoption(value: object) -> bool:
    return type(value) is dict and value.get("schema_version") in WINDOW_ADOPTIONS

def _prior_r2_selected_descriptor(window: dict[str, Any]) -> dict[str, Any]:
    need(type(window) is dict)
    if window.get("version") == WINDOW_VERSION:
        return descriptor()
    need(window.get("version") == HANDOFF_WINDOW_VERSION)
    return handoff_descriptor()


def _prior_r2_validate_window(value: dict[str, Any], *, scope: str, now_epoch_ns: int, required_remaining_seconds: int) -> dict[str, Any]:
    if type(value) is not dict or value.get("version") != HANDOFF_WINDOW_VERSION:
        return _legacy_validate_window(value, scope=scope, now_epoch_ns=now_epoch_ns,
                                      required_remaining_seconds=required_remaining_seconds)
    need(set(value) == {"version", "scope", "valid_from", "valid_until", "policy_sha256", "owner_authority_sha256", "grant_nonce"})
    need(scope in SCOPES and value["scope"] == scope)
    need(value["valid_from"] == HANDOFF_WINDOW_START and value["valid_until"] == HANDOFF_WINDOW_END)
    need(value["policy_sha256"] == digest(handoff_descriptor())
         and all(is_hash(value[key]) for key in ("owner_authority_sha256", "grant_nonce")))
    need(type(now_epoch_ns) is int and type(required_remaining_seconds) is int
         and required_remaining_seconds == (REP_REMAINING if scope == SCOPES[0] else FINAL_REMAINING))
    start, end = epoch_ns(HANDOFF_WINDOW_START), epoch_ns(HANDOFF_WINDOW_END)
    need(start <= now_epoch_ns < end and now_epoch_ns + required_remaining_seconds*10**9 <= end, "RA_G1_DEADLINE")
    return value

def _prior_r2_validate_adoption(value: dict[str, Any], selected: dict[str, Any], *, original_validator: Callable[[dict[str, Any], dict[str, Any]], object], budget_policy_sha256: str) -> dict[str, Any]:
    if type(value) is not dict or value.get("schema_version") != HANDOFF_WINDOW_ADOPTION:
        return _legacy_validate_adoption(value, selected, original_validator=original_validator,
                                         budget_policy_sha256=budget_policy_sha256)
    keys = {"schema_version", "scope", "window", "original_adoption", "original_adoption_sha256",
            "grant_kind", "maximum_submissions", "qualification_bundle_sha256",
            "qualification_review_sha256", "historical_grant_consumed", "original_budget_terms_unchanged"}
    need(set(value) == keys and value["scope"] == SCOPES[0])
    original = value["original_adoption"]
    need(type(original) is dict and not is_window_adoption(original))
    need(is_hash(value["original_adoption_sha256"]) and digest(original) == value["original_adoption_sha256"])
    original_validator(original, {"rep_admin_budget_adoption_sha256":value["original_adoption_sha256"],
        "rep_admin_budget_policy_sha256":budget_policy_sha256, "valid_until":PUBLIC_WINDOW_END})
    window = value["window"]
    need(type(window) is dict and window.get("version") == HANDOFF_WINDOW_VERSION)
    validate_window(window, scope=SCOPES[0], now_epoch_ns=epoch_ns(HANDOFF_WINDOW_START),
                    required_remaining_seconds=REP_REMAINING)
    need(value["grant_kind"] == REP_GRANT and type(value["maximum_submissions"]) is int and value["maximum_submissions"] == 1)
    need(value["historical_grant_consumed"] is True and value["original_budget_terms_unchanged"] is True)
    need(value["qualification_bundle_sha256"] == Q2_BUNDLE and value["qualification_review_sha256"] == Q2_REVIEW)
    need(selected.get("scope", SCOPES[0]) == SCOPES[0])
    need(digest(value) == selected["rep_admin_budget_adoption_sha256"]
         and selected["rep_admin_budget_policy_sha256"] == budget_policy_sha256)
    if "valid_from" in selected:
        need(selected["valid_from"] == HANDOFF_WINDOW_START)
    if "valid_until" in selected:
        need(selected["valid_until"] == HANDOFF_WINDOW_END)
    return value


# One separately adopted observation/collection window; r1/r2 facts stay intact.
DISCRIMINATOR_WINDOW_VERSION = "SYNTHETIC_AND_COLLECTION_DISCRIMINATOR_WINDOW_r3"
DISCRIMINATOR_WINDOW_START = "2026-11-13T17:46:50.000000Z"
DISCRIMINATOR_WINDOW_END = "2026-11-14T19:13:21.620987Z"
DISCRIMINATOR_WINDOW_ADOPTION = "stage12_discriminator_rep_admin_window_adoption_v3"
DISCRIMINATOR_REP_REMAINING = 10920
WINDOW_ADOPTIONS = (*WINDOW_ADOPTIONS, DISCRIMINATOR_WINDOW_ADOPTION)


def discriminator_descriptor() -> dict[str, Any]:
    value = handoff_descriptor()
    value.update(version=DISCRIMINATOR_WINDOW_VERSION,
        valid_from=DISCRIMINATOR_WINDOW_START, valid_until=DISCRIMINATOR_WINDOW_END,
        representative_remaining_seconds=DISCRIMINATOR_REP_REMAINING,
        initial_remaining_seconds=DISCRIMINATOR_REP_REMAINING,
        collection_preparation_seconds=600, collection_controller_seconds=1800,
        post_collection_review_seconds=120, complete_admission_reserve_seconds=10920,
        observation_release_source="59da13f2a397ccc7fed475c58882562fb2361619",
        historical_failure_cause="UNKNOWN", no_acquisition_performance_fix_claimed=True)
    return value




def _prior_r3_selected_descriptor(window: dict[str, Any]) -> dict[str, Any]:
    if type(window) is dict and window.get("version") == DISCRIMINATOR_WINDOW_VERSION:
        return discriminator_descriptor()
    return _prior_r2_selected_descriptor(window)


def _prior_r3_validate_window(value: dict[str, Any], *, scope: str, now_epoch_ns: int, required_remaining_seconds: int) -> dict[str, Any]:
    if type(value) is not dict or value.get("version") != DISCRIMINATOR_WINDOW_VERSION:
        return _prior_r2_validate_window(value, scope=scope, now_epoch_ns=now_epoch_ns,
                                        required_remaining_seconds=required_remaining_seconds)
    need(set(value) == {"version", "scope", "valid_from", "valid_until", "policy_sha256", "owner_authority_sha256", "grant_nonce"})
    need(scope in SCOPES and value["scope"] == scope)
    need(value["valid_from"] == DISCRIMINATOR_WINDOW_START and value["valid_until"] == DISCRIMINATOR_WINDOW_END)
    need(value["policy_sha256"] == digest(discriminator_descriptor())
         and all(is_hash(value[key]) for key in ("owner_authority_sha256", "grant_nonce")))
    remaining = DISCRIMINATOR_REP_REMAINING if scope == SCOPES[0] else FINAL_REMAINING
    need(type(now_epoch_ns) is int and type(required_remaining_seconds) is int
         and required_remaining_seconds == remaining)
    start, end = epoch_ns(DISCRIMINATOR_WINDOW_START), epoch_ns(DISCRIMINATOR_WINDOW_END)
    need(start <= now_epoch_ns < end and now_epoch_ns + remaining*10**9 <= end, "RA_G1_DEADLINE")
    return value


def _prior_r3_validate_adoption(value: dict[str, Any], selected: dict[str, Any], *, original_validator: Callable[[dict[str, Any], dict[str, Any]], object], budget_policy_sha256: str) -> dict[str, Any]:
    if type(value) is not dict or value.get("schema_version") != DISCRIMINATOR_WINDOW_ADOPTION:
        return _prior_r2_validate_adoption(value, selected, original_validator=original_validator,
                                          budget_policy_sha256=budget_policy_sha256)
    keys = {"schema_version", "scope", "window", "original_adoption", "original_adoption_sha256",
            "grant_kind", "maximum_submissions", "qualification_bundle_sha256",
            "qualification_review_sha256", "historical_grant_consumed", "original_budget_terms_unchanged"}
    need(set(value) == keys and value["scope"] == SCOPES[0])
    original = value["original_adoption"]
    need(type(original) is dict and not is_window_adoption(original))
    need(is_hash(value["original_adoption_sha256"]) and digest(original) == value["original_adoption_sha256"])
    original_validator(original, {"rep_admin_budget_adoption_sha256":value["original_adoption_sha256"],
        "rep_admin_budget_policy_sha256":budget_policy_sha256, "valid_until":PUBLIC_WINDOW_END})
    window = value["window"]
    need(type(window) is dict and window.get("version") == DISCRIMINATOR_WINDOW_VERSION)
    validate_window(window, scope=SCOPES[0], now_epoch_ns=epoch_ns(DISCRIMINATOR_WINDOW_START),
                    required_remaining_seconds=DISCRIMINATOR_REP_REMAINING)
    need(value["grant_kind"] == REP_GRANT and type(value["maximum_submissions"]) is int and value["maximum_submissions"] == 1)
    need(value["historical_grant_consumed"] is True and value["original_budget_terms_unchanged"] is True)
    need(value["qualification_bundle_sha256"] == Q2_BUNDLE and value["qualification_review_sha256"] == Q2_REVIEW)
    need(selected.get("scope", SCOPES[0]) == SCOPES[0])
    need(digest(value) == selected["rep_admin_budget_adoption_sha256"]
         and selected["rep_admin_budget_policy_sha256"] == budget_policy_sha256)
    if "valid_from" in selected:
        need(selected["valid_from"] == DISCRIMINATOR_WINDOW_START)
    if "valid_until" in selected:
        need(selected["valid_until"] == DISCRIMINATOR_WINDOW_END)
    return value

# Prospective operating-only simplification. Historical r1/r2/r3 stay exact.
SIMPLE_WINDOW_VERSION = "SYNTHETIC_AND_COLLECTION_OPERATING_WINDOW_r4"
SIMPLE_WINDOW_START = "2026-11-13T22:24:59.791727Z"
SIMPLE_WINDOW_END = DISCRIMINATOR_WINDOW_END
SIMPLE_WINDOW_ADOPTION = "stage12_operating_rep_admin_window_adoption_v4"
SIMPLE_REP_REMAINING = 10320
WINDOW_ADOPTIONS = (*WINDOW_ADOPTIONS, SIMPLE_WINDOW_ADOPTION)


def simple_descriptor() -> dict[str, Any]:
    value = discriminator_descriptor()
    value.pop("collection_preparation_seconds")
    value.update(version=SIMPLE_WINDOW_VERSION, valid_from=SIMPLE_WINDOW_START,
        valid_until=SIMPLE_WINDOW_END, representative_remaining_seconds=SIMPLE_REP_REMAINING,
        initial_remaining_seconds=SIMPLE_REP_REMAINING,
        complete_admission_reserve_seconds=SIMPLE_REP_REMAINING,
        task_administration_policy="stage12_task_administration_simplification_r1",
        model_preparation_clocks=False, cumulative_administrative_caps=False,
        maximum_collection_allocations=1)
    return value




def selected_descriptor(window: dict[str, Any]) -> dict[str, Any]:
    if type(window) is dict and window.get("version") == SIMPLE_WINDOW_VERSION:
        return simple_descriptor()
    return _prior_r3_selected_descriptor(window)


def validate_window(value: dict[str, Any], *, scope: str, now_epoch_ns: int, required_remaining_seconds: int) -> dict[str, Any]:
    if type(value) is not dict or value.get("version") != SIMPLE_WINDOW_VERSION:
        return _prior_r3_validate_window(value, scope=scope, now_epoch_ns=now_epoch_ns,
                                        required_remaining_seconds=required_remaining_seconds)
    need(set(value) == {"version", "scope", "valid_from", "valid_until", "policy_sha256", "owner_authority_sha256", "grant_nonce"})
    need(scope in SCOPES and value["scope"] == scope)
    need(value["valid_from"] == SIMPLE_WINDOW_START and value["valid_until"] == SIMPLE_WINDOW_END)
    need(value["policy_sha256"] == digest(simple_descriptor())
         and all(is_hash(value[key]) for key in ("owner_authority_sha256", "grant_nonce")))
    remaining = SIMPLE_REP_REMAINING if scope == SCOPES[0] else FINAL_REMAINING
    need(type(now_epoch_ns) is int and type(required_remaining_seconds) is int
         and required_remaining_seconds == remaining)
    start, end = epoch_ns(SIMPLE_WINDOW_START), epoch_ns(SIMPLE_WINDOW_END)
    need(start <= now_epoch_ns < end and now_epoch_ns + remaining*10**9 <= end, "RA_G1_DEADLINE")
    return value


def validate_adoption(value: dict[str, Any], selected: dict[str, Any], *, original_validator: Callable[[dict[str, Any], dict[str, Any]], object], budget_policy_sha256: str) -> dict[str, Any]:
    if type(value) is not dict or value.get("schema_version") != SIMPLE_WINDOW_ADOPTION:
        return _prior_r3_validate_adoption(value, selected, original_validator=original_validator,
                                          budget_policy_sha256=budget_policy_sha256)
    keys = {"schema_version", "scope", "window", "original_adoption", "original_adoption_sha256",
            "grant_kind", "maximum_submissions", "qualification_bundle_sha256",
            "qualification_review_sha256", "historical_grant_consumed", "original_budget_terms_unchanged"}
    need(set(value) == keys and value["scope"] == SCOPES[0])
    original = value["original_adoption"]
    need(type(original) is dict and not is_window_adoption(original))
    need(is_hash(value["original_adoption_sha256"]) and digest(original) == value["original_adoption_sha256"])
    original_validator(original, {"rep_admin_budget_adoption_sha256":value["original_adoption_sha256"],
        "rep_admin_budget_policy_sha256":budget_policy_sha256, "valid_until":PUBLIC_WINDOW_END})
    window = value["window"]
    need(type(window) is dict and window.get("version") == SIMPLE_WINDOW_VERSION)
    validate_window(window, scope=SCOPES[0], now_epoch_ns=epoch_ns(SIMPLE_WINDOW_START),
                    required_remaining_seconds=SIMPLE_REP_REMAINING)
    need(value["grant_kind"] == REP_GRANT and type(value["maximum_submissions"]) is int and value["maximum_submissions"] == 1)
    need(value["historical_grant_consumed"] is True and value["original_budget_terms_unchanged"] is True)
    need(value["qualification_bundle_sha256"] == Q2_BUNDLE and value["qualification_review_sha256"] == Q2_REVIEW)
    need(selected.get("scope", SCOPES[0]) == SCOPES[0])
    need(digest(value) == selected["rep_admin_budget_adoption_sha256"]
         and selected["rep_admin_budget_policy_sha256"] == budget_policy_sha256)
    if "valid_from" in selected:
        need(selected["valid_from"] == SIMPLE_WINDOW_START)
    if "valid_until" in selected:
        need(selected["valid_until"] == SIMPLE_WINDOW_END)
    return value
