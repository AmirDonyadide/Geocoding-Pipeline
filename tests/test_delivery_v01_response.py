from __future__ import annotations

from typing import Any, TypedDict
import json
from dataclasses import replace
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pyarrow.parquet as pq
import pytest

import os
from safe_geocoding_pipeline.delivery_v01 import model, responses, run
from safe_geocoding_pipeline.delivery_v01 import response_capture as adapter
from safe_geocoding_pipeline.delivery_v01.__main__ import example_plan
from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.execution_policy import ExecutionPolicyError
from safe_geocoding_pipeline.preprocessing.stages import s12_deployment as deployment
from safe_geocoding_pipeline.preprocessing.stages import s12_operations as ops
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_retrieval_contract as contract,
)
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as storage
from safe_geocoding_pipeline.preprocessing.stages import s12_transport as transport
from stage12_synthetic import HASH, body, cores, feature

FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture(autouse=True)
def no_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("response tests attempted live transport")

    monkeypatch.setattr(transport, "send", forbidden)


def _offline(root: Path) -> Any:
    plan = replace(example_plan(FIXTURES), response_mode=model.ResponseMode.NONE)
    run.execute(plan, root)
    return run._sha(root / "manifest.json")


def _profile(**kwargs: Any) -> Any:
    return adapter.Profile(
        deployment.content_identity(*cores()),
        transport.TransportProfile(
            "https://fixture.invalid", "127.0.0.1", HASH, 8192, 16384
        ),
        3,
        frozenset({"address"}),
        frozenset({"synthetic"}),
        operations=ops.Operations(max_attempts=2),
        **kwargs,
    )


class DispatchCounts(TypedDict):
    calls: list[tuple[int, bytes]]
    authorizations: int


def _driver(dispatch: Any, counts: DispatchCounts) -> Any:
    clock = [0]

    def wait(milliseconds: Any) -> None:
        clock[0] += milliseconds

    def authorize(_workload: Any) -> Any:
        counts["authorizations"] += 1
        return HASH

    def timed(target: Any) -> Any:
        counts["calls"].append((clock[0], target))
        return dispatch(target)

    return adapter.Driver(
        timed,
        adapter.Controls("1" * 40, HASH, authorize, lambda: HASH, lambda _a, _b: HASH),
        lambda: clock[0],
        wait,
    )


def _reply(raw: bytes) -> Any:
    return transport.Capture(
        "VALIDATION_REQUIRED",
        "OK",
        200,
        "application/json",
        "identity",
        None,
        raw,
        len(raw),
        10,
    )


def _outcomes(root: Path) -> tuple[Any, Any, Any]:
    manifest = json.loads((root / "manifest.json").read_bytes())
    rows, links = [], []
    for path in manifest["source_manifests"]:
        for chunk in json.loads((root / path).read_bytes())["chunks"]:
            rows.extend(pq.read_table(root / chunk["rows"]["path"]).to_pylist())
            links.extend(pq.read_table(root / chunk["request_map"]["path"]).to_pylist())
    candidates = pq.read_table(
        root / manifest["candidate_artifacts"]["candidates"]["path"]
    ).to_pylist()
    return rows, links, candidates


def _success_or_empty(target: Any) -> Any:
    raw = body([]) if b"fixture%20no%20result" in target else body()
    return _reply(raw)


def test_fixture_capture_full_map_origin_raw_and_replay(tmp_path: Path) -> None:
    offline = tmp_path / "offline"
    digest = _offline(offline)
    output = tmp_path / "capture"
    profile = _profile()
    counts: DispatchCounts = {"calls": [], "authorizations": 0}
    driver = _driver(_success_or_empty, counts)
    summary = responses.execute_fixture(
        offline, digest, output, profile, 4, driver=driver
    )
    assert len(counts["calls"]) == 4
    assert summary["source_rows"] == summary["request_links"] == 6
    assert summary["candidate_rows"] == 6
    assert summary["row_statuses"] == {
        "CANDIDATES_RETURNED": 4,
        "NO_RETURNED_RESULT": 1,
        "NO_ELIGIBLE_QUERY": 1,
    }
    rows, links, candidates = _outcomes(output)
    original_rows = []
    raw_manifest = json.loads((offline / "manifest.json").read_bytes())
    for name in raw_manifest["source_manifests"]:
        for chunk in json.loads((offline / name).read_bytes())["chunks"]:
            original_rows.extend(
                pq.read_table(offline / chunk["rows"]["path"]).to_pylist()
            )
    assert [
        {
            key: value
            for key, value in row.items()
            if key not in {"processing_status", "reason", "response_mode"}
        }
        for row in rows
    ] == [
        {
            key: value
            for key, value in row.items()
            if key not in {"processing_status", "reason", "response_mode"}
        }
        for row in original_rows
    ]
    assert {row["response_mode"] for row in rows} == {adapter.FIXTURE_ORIGIN}
    shared = [
        link
        for link in links
        if link["query_semantic_id"] == links[0]["query_semantic_id"]
    ]
    assert len(shared) == 3 and len({link["source_file"] for link in shared}) == 2
    assert len({link["request_execution_id"] for link in shared}) == 1
    assert [row["rank"] for row in candidates] == [1, 2] * 3
    assert len(list((output / "attempts").glob("*/raw.zst"))) == 4

    index = output / "replay-index.json"
    assert index.is_file()
    replay = adapter.Replay(output, run._sha(index))
    replay_output = tmp_path / "replay"
    assert (
        responses.execute_fixture(
            offline, digest, replay_output, profile, 4, replay=replay
        )
        == summary
    )
    assert _outcomes(replay_output) == _outcomes(output)
    assert (
        json.loads((replay_output / "manifest.json").read_bytes())["binding"]["mode"]
        == "REPLAYED_REAL"
    )
    assert len(counts["calls"]) == 4 and counts["authorizations"] == 1
    assert run._sha(offline / "manifest.json") == digest
    with pytest.raises(DeliveryError, match="REPLAY_ORIGIN_MISMATCH"):
        replay.load(
            responses._plan(
                offline, digest, profile, 4, "COMPLETE_SYNTHETIC_SOURCE_FILES"
            ).profile_sha256,
            "FRESH_SERVICE_CALL",
        )
    with pytest.raises(DeliveryError, match="REPLAY_PROFILE_MISMATCH"):
        responses.execute_fixture(
            offline,
            digest,
            tmp_path / "changed",
            replace(profile, result_limit=2),
            4,
            replay=replay,
        )
    with pytest.raises(DeliveryError, match="REQUIRES_SEPARATE_OUTPUT"):
        responses.execute_fixture(offline, digest, offline, profile, 4, driver=driver)
    assert len(counts["calls"]) == 4


def test_echo_exact_typed_tokens_and_raw_contract_failure(tmp_path: Path) -> None:
    offline = tmp_path / "offline"
    digest = _offline(offline)
    profile = _profile(echo_countries=(("DE", ("DEU",)), ("JP", ("JPN",))))

    def dispatch(target: Any) -> Any:
        params = parse_qs(urlsplit(target.decode()).query)
        country = {"DE": "DEU", "JP": "JPN"}[params["boundary.country"][0]]
        object_ = {
            "type": "FeatureCollection",
            "features": [feature()],
            "geocoding": {
                "query": {
                    "text": params["text"][0],
                    "size": 3,
                    "boundary.country": [country],
                }
            },
        }
        return _reply(json.dumps(object_).encode())

    counts: DispatchCounts = {"calls": [], "authorizations": 0}
    result = responses.execute_fixture(
        offline,
        digest,
        tmp_path / "exact",
        profile,
        4,
        driver=_driver(dispatch, counts),
    )
    assert result["candidate_rows"] == 4
    assert len(counts["calls"]) == 4
    failed = tmp_path / "wrong-echo"
    summary = responses.execute_fixture(
        offline,
        digest,
        failed,
        profile,
        4,
        driver=_driver(
            lambda target: _reply(
                dispatch(target).payload.replace(b'"size": 3', b'"size": 3.0')
            ),
            counts,
        ),
    )
    assert summary["candidate_rows"] == 0
    assert summary["request_link_statuses"]["PROCESSING_FAILURE"] >= 1
    assert len(list((failed / "attempts").glob("*/raw.zst"))) == 1
    assert len(counts["calls"]) == 5  # Contract failure opened the campaign breaker.


def test_bounded_known_retry_and_unknown_delivery_are_distinct(tmp_path: Path) -> None:
    offline = tmp_path / "offline"
    digest = _offline(offline)
    profile = _profile()
    counts: DispatchCounts = {"calls": [], "authorizations": 0}

    def retry(_: Any) -> Any:
        return transport.Capture(
            "TECHNICAL_FAILURE_RETRYABLE",
            "RATE_LIMITED",
            429,
            "ABSENT",
            "absent",
            31,
            None,
            0,
            10,
        )

    root = tmp_path / "retry"
    result = responses.execute_fixture(
        offline, digest, root, profile, 1, driver=_driver(retry, counts)
    )
    assert (
        len(counts["calls"]) == 2
        and counts["calls"][1][0] - counts["calls"][0][0] >= 31_000
    )
    [execution] = json.loads((root / "request-executions.json").read_bytes())[
        "executions"
    ]
    assert (
        execution["attempts"] == 2 and execution["reason"] == "RETRY_BUDGET_EXHAUSTED"
    )
    assert result["request_link_statuses"]["NOT_YET_PROCESSED"] > 0
    assert result["request_link_statuses"]["PROCESSING_FAILURE"] > 0

    unknown_root = tmp_path / "unknown"
    unknown = transport.Capture(
        "TECHNICAL_FAILURE_RETRYABLE",
        "TIMEOUT",
        None,
        "ABSENT",
        "absent",
        None,
        None,
        0,
        10,
    )
    pending = responses.execute_fixture(
        offline,
        digest,
        unknown_root,
        profile,
        4,
        driver=_driver(lambda _: unknown, counts),
    )
    assert pending["request_link_statuses"]["UNKNOWN_DELIVERY"] > 0
    assert pending["request_link_statuses"]["NOT_YET_PROCESSED"] > 0
    assert len(counts["calls"]) == 3
    assert len(list((unknown_root / "attempts").glob("*/uncertain.json"))) == 1


def test_resume_adopts_closed_capture_without_dispatch_and_reconciles_begin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    offline = tmp_path / "offline"
    digest = _offline(offline)
    profile = _profile()
    counts: DispatchCounts = {"calls": [], "authorizations": 0}
    completed = tmp_path / "interrupted-publication"
    publish = responses._publish
    with monkeypatch.context() as patch:

        def stop(*args: Any, **kwargs: Any) -> None:
            raise OSError("invented interruption during projection")

        patch.setattr(responses, "_publish", stop)
        with pytest.raises(OSError, match="invented interruption"):
            responses.execute_fixture(
                offline,
                digest,
                completed,
                profile,
                4,
                driver=_driver(_success_or_empty, counts),
            )
    assert responses._publish is publish
    assert (completed / "campaign" / "closure.json").is_file()
    result = responses.execute_fixture(
        offline,
        digest,
        completed,
        profile,
        4,
        driver=_driver(_success_or_empty, counts),
    )
    snapshot = (completed / "manifest.json").read_bytes()
    assert (
        responses.execute_fixture(
            offline,
            digest,
            completed,
            profile,
            4,
            driver=_driver(_success_or_empty, counts),
        )
        == result
    )
    assert (completed / "manifest.json").read_bytes() == snapshot
    assert len(counts["calls"]) == 4 and counts["authorizations"] == 1

    aborted = tmp_path / "interrupted-capture"

    def interrupt(_: Any) -> None:
        raise SystemExit(75)

    with pytest.raises(SystemExit) as exc:
        responses.execute_fixture(
            offline, digest, aborted, profile, 4, driver=_driver(interrupt, counts)
        )
    assert exc.value.code == 75
    assert len(list((aborted / "attempts").glob("*/begin.parquet"))) == 1
    assert not list((aborted / "attempts").glob("*/_SEALED"))
    recovered = responses.execute_fixture(
        offline,
        digest,
        aborted,
        profile,
        4,
        driver=_driver(_success_or_empty, counts),
    )
    assert recovered["candidate_rows"] == 0
    assert recovered["request_link_statuses"]["UNKNOWN_DELIVERY"] > 0
    assert len(counts["calls"]) == 5 and counts.get("authorizations") == 2


def test_wrong_profile_target_or_mutated_raw_cannot_publish(tmp_path: Path) -> None:
    offline = tmp_path / "offline"
    digest = _offline(offline)
    profile = _profile()
    root = tmp_path / "fresh"
    responses.execute_fixture(
        offline,
        digest,
        root,
        profile,
        4,
        driver=_driver(_success_or_empty, {"calls": [], "authorizations": 0}),
    )
    index_path = root / "replay-index.json"
    index = storage.metadata(index_path.read_bytes())
    entries = index["captures"]
    first, second = list(entries)[:2]
    entries[first], entries[second] = entries[second], entries[first]
    mismatch = tmp_path / "mismatch"
    mismatch.mkdir(mode=0o700)
    storage.write(mismatch / "replay-index.json", contract.canonical(index))
    # Keep paths bound to existing originals to reach the identity check.
    swapped = adapter.Replay(root, run._sha(index_path))
    planned = responses._plan(
        offline, digest, profile, 4, "COMPLETE_SYNTHETIC_SOURCE_FILES"
    )
    work = next(
        item for item in planned.work.values() if item.execution_id.hex() == first
    )
    with pytest.raises(DeliveryError, match="REPLAY_EXECUTION_MISMATCH"):
        swapped.adopt(entries[first], work, profile)
    raw = next((root / "attempts").glob("*/raw.zst"))
    with raw.open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(contract.Stage12Error, match="INVENTORY_INVALID"):
        responses.execute_fixture(
            offline,
            digest,
            tmp_path / "no-publication",
            profile,
            4,
            replay=swapped,
        )
    assert not (tmp_path / "no-publication" / "manifest.json").exists()


def test_live_entry_guards_before_inputs_and_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    profile = _profile()
    controls = _driver(_success_or_empty, {"calls": [], "authorizations": 0}).controls
    with pytest.raises(ExecutionPolicyError):
        responses.execute_fresh(
            tmp_path / "absent", HASH.hex(), tmp_path / "output", profile, 1, controls
        )
    with pytest.raises(ExecutionPolicyError):
        responses.execute_replay(
            tmp_path / "absent",
            HASH.hex(),
            tmp_path / "output",
            profile,
            1,
            adapter.Replay(tmp_path / "also-absent", HASH.hex()),
            lambda _a, _b: HASH,
        )


def test_closure_interruption_quarantines_all_sealed_captures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    offline = tmp_path / "offline"
    digest = _offline(offline)
    output = tmp_path / "interrupted-closure"
    profile = _profile()
    counts: DispatchCounts = {"calls": [], "authorizations": 0}
    driver = _driver(_success_or_empty, counts)
    link = os.link
    with monkeypatch.context() as patch:

        def fail_before_link(pending: Any, final: Any) -> Any:
            if final.name == "closure.json":
                raise OSError("invented interruption during closure")
            return link(pending, final)

        patch.setattr(os, "link", fail_before_link)
        with pytest.raises(OSError, match="invented interruption"):
            responses.execute_fixture(
                offline, digest, output, profile, 4, driver=driver
            )
    assert len(list((output / "attempts").glob("*/_SEALED"))) == 4
    assert (output / "campaign" / "attempt-inventory.json").exists()
    assert not (output / "campaign" / "closure.json").exists()
    assert not (output / "manifest.json").exists()
    resumed = responses.execute_fixture(
        offline, digest, output, profile, 4, driver=driver
    )
    assert resumed["candidate_rows"] == 0
    assert resumed["request_link_statuses"] == {"PROCESSING_FAILURE": 6}
    assert not (output / "replay-index.json").exists()
    assert len(counts["calls"]) == 4 and counts["authorizations"] == 1


def test_replay_rejects_modified_campaign_closure(tmp_path: Path) -> None:
    offline = tmp_path / "offline"
    digest = _offline(offline)
    output = tmp_path / "capture"
    profile = _profile()
    counts: DispatchCounts = {"calls": [], "authorizations": 0}
    driver = _driver(_success_or_empty, counts)
    responses.execute_fixture(offline, digest, output, profile, 4, driver=driver)
    replay = adapter.Replay(output, run._sha(output / "replay-index.json"))
    path = output / "campaign" / "closure.json"
    changed = storage.metadata(path.read_bytes())
    changed["verification_sha256"] = "0" * 64
    path.write_bytes(contract.canonical(changed))
    target = tmp_path / "replay"
    with pytest.raises(DeliveryError, match="RESPONSE_ARTIFACT_HASH_MISMATCH"):
        responses.execute_fixture(offline, digest, target, profile, 4, replay=replay)
    assert not (target / "manifest.json").exists()
    assert len(counts["calls"]) == 4


def test_fresh_entry_is_disabled_even_at_execution_site(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Exercise the route gate without accessing input, runtime credentials,
    # transport or the real protected infrastructure.
    monkeypatch.setattr(responses, "_require_protected_runtime", lambda: None)
    with pytest.raises(
        DeliveryError, match="AUTHORIZED_LIVE_STAGE12_RUNNER_NOT_CONNECTED"
    ):
        responses.execute_fresh(
            tmp_path / "absent",
            HASH.hex(),
            tmp_path / "output",
            _profile(),
            1,
            _driver(_success_or_empty, {"calls": [], "authorizations": 0}).controls,
        )
    assert not (tmp_path / "output").exists()
