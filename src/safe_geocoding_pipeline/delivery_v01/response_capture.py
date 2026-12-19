"""Stage 12 execution, immutable capture reopening and compatible replay."""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from functools import cache
from pathlib import Path
from typing import Any, Protocol

from ..preprocessing.stages import s11_semantic_contract as semantic
from ..preprocessing.stages import s12_campaign as campaign
from ..preprocessing.stages import s12_deployment as deployment
from ..preprocessing.stages import s12_operations as ops
from ..preprocessing.stages import s12_response as response
from ..preprocessing.stages import s12_retrieval_contract as c
from ..preprocessing.stages import s12_runtime as runtime
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages import s12_transport as transport
from . import run
from .inputs import DeliveryError, Row
from .model import Status
from .response_snapshot import inside, read_checked

FIXTURE_ORIGIN = "SYNTHETIC_TRANSPORT_FIXTURE"
Digest = Callable[[], bytes]


@cache
def _contracts() -> dict[str, str]:
    materials = Path(__file__).resolve().parents[3] / "docs" / "scientific_assets"
    contracts = {
        key: c.sha((materials / f"{version}.json").read_bytes()).hex()
        for key, version in (
            ("materialization_contract_sha256", c.MATERIALIZATION),
            ("response_validation_contract_sha256", response.VALIDATION),
            ("response_extraction_contract_sha256", response.EXTRACTION),
        )
    }
    contracts["candidate_schema_sha256"] = c.sha(
        c.canonical(c.descriptor("request_candidate"))
    ).hex()
    return contracts


@dataclass(frozen=True)
class Profile:
    deployment: deployment.Deployment
    routing: transport.TransportProfile
    result_limit: int
    layers: frozenset[str]
    sources: frozenset[str]
    # An empty map requires query echo absence. An approved Pelias full-text
    # profile supplies exact returned boundary arrays for its source countries.
    echo_countries: tuple[tuple[str, tuple[str, ...]], ...] = ()
    operations: ops.Operations = ops.Operations()

    def binding(self) -> Row:
        self.routing.validate()
        self.operations.validate()
        if (
            not self.layers
            or not self.sources
            or any(not item for item in self.layers | self.sources)
            or len(dict(self.echo_countries)) != len(self.echo_countries)
            or any(
                re.fullmatch(r"[A-Z]{2}", country) is None
                or not codes
                or any(re.fullmatch(r"[A-Z]{3}", code) is None for code in codes)
                for country, codes in self.echo_countries
            )
            or self.operations.json_depth != 64
        ):
            raise DeliveryError("RESPONSE_PROFILE_INVALID")
        routing = asdict(self.routing)
        routing["configuration_evidence_sha256"] = (
            self.routing.configuration_evidence_sha256.hex()
        )
        return {
            **_contracts(),
            "pelias_deployment_fingerprint": c.digest(
                self.deployment.pelias_deployment_fingerprint
            ).hex(),
            "index_data_identity": c.digest(self.deployment.index_data_identity).hex(),
            "effective_behavior_id": c.digest(
                self.deployment.effective_behavior_id
            ).hex(),
            "result_limit": self.result_limit,
            "retrieval_policy_id": c.policy(self.result_limit)[
                "retrieval_policy_id"
            ].hex(),
            "routing": routing,
            "layers": sorted(self.layers),
            "sources": sorted(self.sources),
            "echo_countries": dict(self.echo_countries),
            "operations": asdict(self.operations),
            "operations_policy_sha256": self.operations.fingerprint().hex(),
        }


@dataclass(frozen=True)
class Work:
    execution: dict[str, Any]
    execution_id: bytes
    target: bytes | None
    target_sha: bytes | None
    echo: dict[str, Any]


def materialize(key: bytes, payload: bytes, profile: Profile) -> Work:
    core = semantic.decode_core(payload)
    retrieval = c.policy(profile.result_limit)
    execution = profile.deployment.execution_binding(
        key,
        retrieval["retrieval_policy_id"],
        bytes.fromhex(_contracts()["materialization_contract_sha256"]),
    )
    target: bytes | None
    target_sha: bytes | None
    try:
        target, target_sha = c.materialize(
            core, key, retrieval, target_limit=profile.routing.target_limit
        )
    except c.Stage12Error as error:
        if str(error) != "REQUEST_TARGET_TOO_LARGE":
            raise
        target = target_sha = None
    echo = expected_full_text_echo(
        core, profile.result_limit, dict(profile.echo_countries)
    )
    return Work(execution, c.execution_id(execution), target, target_sha, echo)


def expected_full_text_echo(
    core: Row, size: int, countries: Mapping[str, tuple[str, ...]]
) -> Row:
    if not countries:
        return {}
    codes = countries.get(core["boundary_country"])
    if codes is None:
        raise DeliveryError("RESPONSE_ECHO_COUNTRY_NOT_BOUND")
    return {
        "text": core["text"],
        "size": response.Number(str(size)),
        "boundary.country": list(codes),
    }


class ResponseRules(Protocol):
    """Validation fields shared by immutable and observational captures."""

    @property
    def operations(self) -> ops.Operations: ...

    @property
    def result_limit(self) -> int: ...

    @property
    def layers(self) -> frozenset[str]: ...

    @property
    def sources(self) -> frozenset[str]: ...


def extract(
    raw: bytes, capture: Row, work: Work, profile: ResponseRules
) -> response.Projection:
    c.require(
        work.target_sha is not None
        and capture.get("request_target_sha256") == work.target_sha.hex(),
        "RESPONSE_TARGET_BINDING_MISMATCH",
    )
    c.require(
        len(raw) <= profile.operations.response_ceiling_bytes, "RESPONSE_RESOURCE_LIMIT"
    )
    value = response.Parser(raw).parse().value
    geo = value.get("geocoding")
    has_echo = isinstance(geo, dict) and "query" in geo
    c.require(has_echo == bool(work.echo), "RESPONSE_ECHO_POLICY_MISMATCH")
    if work.echo:
        assert isinstance(geo, dict)
        query = geo["query"]
        c.require(
            type(query) is dict
            and all(query.get(key) == value for key, value in work.echo.items()),
            "RESPONSE_ECHO_POLICY_MISMATCH",
        )
    return response.extract(
        raw,
        work.execution_id,
        size=profile.result_limit,
        http_status=capture["http_status"],
        content_type=capture["content_type"],
        encoding=capture["content_encoding"],
        layers=profile.layers,
        sources=profile.sources,
        expected_echo={},
        expected_hash=bytes.fromhex(capture["response_sha256"]),
    )


@dataclass(frozen=True)
class Controls:
    """Trusted runner ports. Authorization and deployment verification are upstream."""

    executable_sha: str
    runtime_sha256: bytes
    authorize: Callable[[bytes], bytes]
    verify_identity: Digest
    verify_closure: Callable[[bytes, bytes], bytes]


@dataclass(frozen=True)
class Driver:
    dispatch: Callable[[bytes], transport.Capture]
    controls: Controls
    clock_ms: Callable[[], int] = lambda: time.monotonic_ns() // 1_000_000
    wait_ms: Callable[[int], None] = lambda milliseconds: time.sleep(
        milliseconds / 1000
    )


@dataclass(frozen=True)
class Outcome:
    status: Status = Status.NOT_YET_PROCESSED
    reason: str = "NO_RESPONSE_AVAILABLE"
    response_sha: bytes | None = None
    attempts: int = 0
    evidence: Row | None = None
    candidates: tuple[Row, ...] = ()


class IndeterminateDelivery(Exception):
    def __init__(self, capture: transport.Capture) -> None:
        self.audit = {
            "reason": capture.reason,
            "http_status": capture.status,
            "received_body_bytes": capture.received_body_bytes,
        }


def _checked_capture(capture: transport.Capture, profile: ResponseRules) -> transport.Capture:
    if capture.outcome == "TECHNICAL_FAILURE_RETRYABLE" and (
        capture.status is None or ops.classify(capture.status)[0] != capture.outcome
    ):
        # A dropped or truncated response does not establish whether SAFE ran
        # the request. The Stage 12 begin receipt consumes an attempt.
        raise IndeterminateDelivery(capture)
    if capture.payload is not None:
        c.require(
            len(capture.payload) <= profile.operations.response_ceiling_bytes,
            "RESPONSE_RESOURCE_LIMIT",
        )
    return capture


def _work_paths(root: Path, work: Work, maximum: int) -> list[Path]:
    paths = [root / f"{work.execution_id.hex()}_{i:02d}" for i in range(1, maximum + 1)]
    found = [path for path in paths if path.exists() or path.is_symlink()]
    if found != paths[: len(found)]:
        raise DeliveryError("RESPONSE_ATTEMPT_ORDINAL_GAP")
    return found


def _inventory(attempts: Path, worklist: Mapping[bytes, Work], maximum: int) -> Row:
    paths = sorted(
        path
        for work in worklist.values()
        for path in _work_paths(attempts, work, maximum)
    )
    if sorted(attempts.iterdir()) != paths:
        raise DeliveryError("RESPONSE_UNPLANNED_ATTEMPT")
    records: dict[str, list[Row]] = {}
    for path in paths:
        storage.private_directory(path)
        # A Stage 12 attempt unit is flat. These hashes also cover unsealed
        # begins and quarantined raw evidence, which remain nonadoptable.
        names = tuple(file.name for file in path.iterdir())
        records[path.name] = storage.file_inventory(path, names)
    return {"attempts": records}


def _verify_unsealed_begin(unit: Path, binding: Row, ordinal: int) -> str | None:
    try:
        raw = storage.read(unit / "begin.parquet")
        begins = storage.read_rows(raw, "request_attempt")
    except (OSError, c.Stage12Error):
        # Even a torn reservation consumes the ordinal. Keep every byte and
        # report uncertainty without ever retrying it.
        return None
    if len(begins) != 1 or begins[0]["attempt_number"] != ordinal:
        raise DeliveryError("RESPONSE_ATTEMPT_ORDINAL_MISMATCH")
    storage.validate_begin(binding, begins[0])
    return c.sha(raw).hex()


def _review_attempts(
    attempts: Path,
    work: Work,
    profile: Profile,
    start: Row,
    interval_closed: bool,
) -> Outcome:
    paths = _work_paths(attempts, work, profile.operations.max_attempts)
    if not paths:
        return Outcome()
    binding = campaign.checkpoint_binding(start, work.execution)
    history: list[Row] = []
    for ordinal, unit in enumerate(paths, 1):
        if history and history[-1]["outcome"] != "TECHNICAL_FAILURE_RETRYABLE":
            raise DeliveryError("RESPONSE_DISPATCH_AFTER_TERMINAL")
        if not (unit / storage.CHECKPOINT_SEAL).exists():
            if ordinal != len(paths):
                raise DeliveryError("RESPONSE_DISPATCH_AFTER_UNKNOWN")
            begin_sha = _verify_unsealed_begin(unit, binding, ordinal)
            reason = (
                "DEPLOYMENT_IDENTITY_FAILURE"
                if (unit / "failure.parquet").exists()
                else "UNCERTAIN_DELIVERY"
            )
            evidence = {
                "attempt_path": "attempts/" + unit.name,
                "sealed": False,
                "begin_sha256": begin_sha,
            }
            if reason == "DEPLOYMENT_IDENTITY_FAILURE":
                return Outcome(
                    Status.PROCESSING_FAILURE,
                    reason,
                    attempts=ordinal,
                    evidence=evidence,
                )
            return Outcome(
                Status.UNKNOWN_DELIVERY, reason, attempts=ordinal, evidence=evidence
            )
        attempt, candidates, _raw = storage.validate(
            unit,
            binding,
            sealed=True,
            require_success=False,
            reopen=lambda raw, meta: extract(raw, meta, work, profile),
        )
        if attempt["attempt_number"] != ordinal:
            raise DeliveryError("RESPONSE_ATTEMPT_ORDINAL_MISMATCH")
        history.append(attempt)
        campaign.reconcile_attempts(
            history,
            bytes.fromhex(binding["campaign_id"]),
            work.execution_id,
            ceiling=profile.operations.max_attempts,
        )
        if (unit / "capture.json").is_file():
            meta = storage.metadata(storage.read(unit / "capture.json"))["capture"]
            if meta is not None and meta.get("request_target_sha256") != (
                work.target_sha.hex() if work.target_sha is not None else None
            ):
                raise DeliveryError("RESPONSE_TARGET_BINDING_MISMATCH")
    last = history[-1]
    evidence = {
        "attempt_path": "attempts/" + paths[-1].name,
        "receipt_sha256": c.sha(storage.read(paths[-1] / "receipt.json")).hex(),
    }
    if last["outcome"] in c.SUCCESS:
        if not interval_closed:
            return Outcome(
                Status.PROCESSING_FAILURE,
                "UNVERIFIED_RESPONSE_INTERVAL",
                last["response_sha256"],
                len(paths),
                evidence,
            )
        status = Status.CANDIDATES_RETURNED if candidates else Status.NO_RETURNED_RESULT
        return Outcome(
            status,
            last["outcome"],
            last["response_sha256"],
            len(paths),
            evidence,
            tuple(candidates),
        )
    reason = last["reason_code"]
    if last["outcome"] == "TECHNICAL_FAILURE_RETRYABLE":
        reason = (
            "RETRY_BUDGET_EXHAUSTED"
            if len(paths) == profile.operations.max_attempts
            else "RETRY_INTERRUPTED"
        )
    return Outcome(
        Status.PROCESSING_FAILURE, reason, last["response_sha256"], len(paths), evidence
    )


def run_attempts(
    attempts: Path,
    worklist: Mapping[bytes, Work],
    profile: Profile,
    start: Row,
    *,
    dispatch: Callable[[Work, bytes], transport.Capture],
    verify_identity: Digest,
    clock_ms: Callable[[], int],
    wait_ms: Callable[[int], None],
    now_utc: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> bool:
    """Use the Stage 12 attempt engine after the runner has reserved a new interval."""
    admission = ops.Admission(profile.operations)
    for work in worklist.values():
        if work.target is None:
            continue
        if admission.open_reason is not None:
            break
        try:
            result = runtime.execute_one(
                attempts,
                campaign.checkpoint_binding(start, work.execution),
                work.target,
                size=profile.result_limit,
                operations=profile.operations,
                admission=admission,
                dispatch=lambda target: _checked_capture(
                    dispatch(work, target), profile
                ),
                verify_identity=verify_identity,
                extract=lambda raw, meta: extract(raw, meta, work, profile),
                clock_ms=clock_ms,
                wait_ms=wait_ms,
                now_utc=now_utc,
            )
        except IndeterminateDelivery as uncertain:
            unit = _work_paths(attempts, work, profile.operations.max_attempts)[-1]
            storage.write(unit / "uncertain.json", c.canonical(uncertain.audit))
            break
        if result.outcome == "DEPLOYMENT_IDENTITY_FAILURE":
            return False
    return True


def capture(
    root: Path,
    workload_sha: bytes,
    snapshot_sha: str,
    worklist: Mapping[bytes, Work],
    profile: Profile,
    driver: Driver,
    origin: str,
) -> dict[bytes, Outcome]:
    profile_binding = profile.binding()
    provenance = {
        **{
            key: profile_binding[key]
            for key in campaign.START_KEYS
            if key in profile_binding
        },
        "stage11_input_binding_sha256": snapshot_sha,
        "executable_sha": driver.controls.executable_sha,
        "runtime_inventory_sha256": c.digest(driver.controls.runtime_sha256).hex(),
        "workload_sha256": workload_sha.hex(),
    }
    session = root / "campaign"
    attempts = root / "attempts"
    is_new = not session.exists()
    if is_new:
        # The reserved campaign is the dispatch boundary. Later processes can
        # reconcile and publish, but cannot obtain another dispatch window.
        authorization = c.digest(driver.controls.authorize(workload_sha))
        start = campaign.create(
            session,
            {
                **provenance,
                "authorization_sha256": authorization.hex(),
            },
        )
        storage.reserve(attempts)
        identity_ok = run_attempts(
            attempts,
            worklist,
            profile,
            start,
            dispatch=lambda _work, target: driver.dispatch(target),
            verify_identity=driver.controls.verify_identity,
            clock_ms=driver.clock_ms,
            wait_ms=driver.wait_ms,
        )
        inventory = _inventory(attempts, worklist, profile.operations.max_attempts)
        if identity_ok:
            inventory_sha = c.sha(c.canonical(inventory))
            closure = c.digest(
                driver.controls.verify_closure(workload_sha, inventory_sha)
            )
            run._publish_once(session / "attempt-inventory.json", inventory)
            run._publish_once(
                session / "closure.json",
                {
                    "workload_sha256": workload_sha.hex(),
                    "attempt_inventory_sha256": inventory_sha.hex(),
                    "verification_sha256": closure.hex(),
                },
            )
    else:
        if not (session / "_START_SEALED").is_file() and not attempts.exists():
            return {
                key: Outcome(Status.PROCESSING_FAILURE, "REQUEST_TARGET_TOO_LARGE")
                if work.target is None
                else Outcome(reason="INCOMPLETE_CAMPAIGN_START")
                for key, work in worklist.items()
            }
        start = storage.metadata(storage.read(session / "start.json"))
        if any(start.get(key) != value for key, value in provenance.items()):
            raise DeliveryError("RESPONSE_CAMPAIGN_BINDING_MISMATCH")
        campaign.reopen(session, start)
        if not attempts.exists():
            storage.reserve(attempts)
        inventory = _inventory(attempts, worklist, profile.operations.max_attempts)
    closed = (session / "closure.json").exists()
    if closed:
        closure_record = storage.metadata(storage.read(session / "closure.json"))
        if closure_record.get("workload_sha256") != workload_sha.hex() or read_checked(
            root,
            "campaign/attempt-inventory.json",
            closure_record["attempt_inventory_sha256"],
        ) != c.canonical(inventory):
            raise DeliveryError("RESPONSE_CLOSURE_BINDING_MISMATCH")
        c.digest(bytes.fromhex(closure_record["verification_sha256"]))
        if any((unit / "failure.parquet").exists() for unit in attempts.iterdir()):
            raise DeliveryError("RESPONSE_CLOSURE_CONTAINS_IDENTITY_FAILURE")
    outcomes = {
        key: Outcome(Status.PROCESSING_FAILURE, "REQUEST_TARGET_TOO_LARGE")
        if work.target is None
        else _review_attempts(attempts, work, profile, start, closed)
        for key, work in worklist.items()
    }
    if closed:
        replayable = {}
        for key, result in outcomes.items():
            if result.status not in (
                Status.CANDIDATES_RETURNED,
                Status.NO_RETURNED_RESULT,
            ):
                continue
            assert result.evidence is not None
            replayable[worklist[key].execution_id.hex()] = {
                **result.evidence,
                "binding": campaign.checkpoint_binding(start, worklist[key].execution),
                "verification_sha256": closure_record["verification_sha256"],
            }
        run._publish_once(
            root / "replay-index.json",
            {
                "profile_sha256": c.sha(c.canonical(profile_binding)).hex(),
                "capture_origin": origin,
                "campaign_start_sha256": c.sha(c.canonical(start)).hex(),
                "closure_sha256": run._sha(session / "closure.json"),
                "captures": replayable,
            },
        )
    return outcomes


@dataclass(frozen=True)
class Replay:
    root: Path
    index_sha256: str

    def load(self, profile_sha256: str, origin: str) -> dict[str, Row]:
        index = storage.metadata(
            read_checked(self.root, "replay-index.json", self.index_sha256)
        )
        if index.get("capture_origin") != origin:
            raise DeliveryError("RESPONSE_REPLAY_ORIGIN_MISMATCH")
        if index["profile_sha256"] != profile_sha256:
            raise DeliveryError("RESPONSE_REPLAY_PROFILE_MISMATCH")
        captures = index["captures"]
        start_raw = read_checked(
            self.root, "campaign/start.json", index["campaign_start_sha256"]
        )
        start = storage.metadata(start_raw)
        campaign.reopen(self.root / "campaign", start)
        closure = storage.metadata(
            read_checked(self.root, "campaign/closure.json", index["closure_sha256"])
        )
        inventory = storage.metadata(
            read_checked(
                self.root,
                "campaign/attempt-inventory.json",
                closure["attempt_inventory_sha256"],
            )
        )["attempts"]
        if (
            not isinstance(captures, dict)
            or closure["workload_sha256"] != start["workload_sha256"]
        ):
            raise DeliveryError("RESPONSE_REPLAY_INDEX_INVALID")
        for execution, entry in captures.items():
            name = entry["attempt_path"].removeprefix("attempts/")
            unit_receipts = inventory.get(name, [])
            if (
                entry["attempt_path"] != "attempts/" + name
                or re.fullmatch(r"[a-f0-9]{64}", execution) is None
                or re.fullmatch(execution + r"_[0-9]{2}", name) is None
                or entry["binding"]["request_execution_id"] != execution
                or entry["binding"]["campaign_start_sha256"]
                != index["campaign_start_sha256"]
                or entry["verification_sha256"] != closure["verification_sha256"]
                or not any(
                    part["path"] == "receipt.json"
                    and part["sha256"] == entry["receipt_sha256"]
                    for part in unit_receipts
                )
            ):
                raise DeliveryError("RESPONSE_REPLAY_CLOSURE_MEMBERSHIP_MISMATCH")
        return captures

    def adopt(self, entry: Row, work: Work, profile: Profile) -> Outcome:
        path = inside(self.root, entry["attempt_path"])
        binding = entry["binding"]
        expected = {
            **{
                name: c.digest(work.execution[name]).hex()
                for name in c.EXECUTION_FIELDS[1:]
            },
            **_contracts(),
            "request_execution_id": work.execution_id.hex(),
        }
        if any(binding.get(key) != value for key, value in expected.items()):
            raise DeliveryError("RESPONSE_REPLAY_EXECUTION_MISMATCH")
        attempt, candidates, _ = storage.adopt(
            path,
            binding,
            expected_receipt_sha256=bytes.fromhex(entry["receipt_sha256"]),
            verified_interval_closure_sha256=bytes.fromhex(
                entry["verification_sha256"]
            ),
            reopen=lambda raw, meta: extract(raw, meta, work, profile),
        )
        status = Status.CANDIDATES_RETURNED if candidates else Status.NO_RETURNED_RESULT
        return Outcome(
            status,
            attempt["outcome"],
            attempt["response_sha256"],
            attempt["attempt_number"],
            entry,
            tuple(candidates),
        )
