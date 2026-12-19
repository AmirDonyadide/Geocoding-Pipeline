"""Acceptance cases A–F from the adopted Stage 13 contract."""

from __future__ import annotations

from typing import Any
import csv
import json
import socket
from dataclasses import asdict, replace
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import demo_responses
from safe_geocoding_pipeline.delivery_v01 import response_snapshot as snapshot
from safe_geocoding_pipeline.delivery_v01 import responses, run
from safe_geocoding_pipeline.delivery_v01.inputs import (
    SYNTHETIC_SCOPE,
    DeliveryError,
    Source,
)
from safe_geocoding_pipeline.delivery_v01.model import (
    Plan,
    ResponseMode,
    Status,
    json_text,
)
from safe_geocoding_pipeline.preprocessing.stages import (
    s11_semantic_contract as semantic,
)
from safe_geocoding_pipeline.preprocessing.stages import s12_response as response
from safe_geocoding_pipeline.preprocessing.stages import s12_retrieval_contract as c
from safe_geocoding_pipeline.preprocessing.stages import s12_transport as transport
from safe_geocoding_pipeline.preprocessing.stages.s10_query_contract import full_intent
from safe_geocoding_pipeline.raw_csv import SOURCE_COLUMNS
from safe_geocoding_pipeline.scoring_v01 import artifact, delivery, demo, policy
from safe_geocoding_pipeline.scoring_v01.__main__ import main


@pytest.fixture(autouse=True)
def no_service(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("fixture hit a service or credential boundary")

    for module, name in (
        (transport, "send"),
        (transport.Secret, "runtime"),
        (socket, "create_connection"),
        (socket.socket, "connect"),
    ):
        monkeypatch.setattr(module, name, forbidden)


def _records(root: Path, name: str) -> list[Any]:
    manifest = json.loads((root / "manifest.json").read_bytes())
    return [
        row
        for part in manifest["parts"]
        for row in artifact.read_part(root, part["parts"][name], delivery.SCHEMAS[name])
    ]


def _source(country: str="DE", postcode: str="", locality: str="") -> dict[str, Any]:
    return dict(
        stage03_clean_country_iso_code=country,
        stage03_clean_postcode=postcode,
        stage03_clean_city=locality,
        stage03_clean_region_in_country="",
    )


def _claim(field: str, value: Any, kind: str="SOURCE", claim: Any=None) -> Any:
    return policy.Assertion(
        field, value, "fixture:" + field, claim or field, ("source",), kind, "DE"
    )


def _link(
    request: str="q1", role: str="STANDARD", family: Any=None, status: str=Status.CANDIDATES_RETURNED
) -> dict[str, Any]:
    return {
        "query_semantic_id": c.sha(request.encode()),
        "representation": role,
        "request_execution_id": _execution(request),
        "processing_status": status,
        "family_decision_id": family,
    }


def _execution(request: Any) -> Any:
    return c.sha(("execution:" + request).encode())


def _features(request: Any, props: Any) -> Any:
    raw = json_text(
        {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"source": "synthetic", "layer": "address", **row},
                    "geometry": {"type": "Point", "coordinates": [0.125, -0.25]},
                }
                for row in props
            ],
        }
    ).encode()
    return response.extract(
        raw,
        _execution(request),
        size=len(props),
        http_status=200,
        content_type="application/json",
        encoding="identity",
        layers=frozenset({"address", "locality", "localadmin"}),
        sources=frozenset({"synthetic", "other"}),
        expected_echo={},
        expected_hash=c.sha(raw),
    ).candidates


def _single(source: Any, features: Any, evidence: Any=policy.Evidence()) -> Any:
    return policy.score_row(
        source,
        [_link()],
        {_execution("q1"): _features("q1", features)},
        evidence,
    ).candidates


def test_a_cli_actual_stage12_format_and_trace(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    parent = tmp_path / "example"
    prepared = demo.prepare(parent)
    stage13 = parent / "stage13"
    assert (
        main(
            [
                "score",
                "--offline",
                str(prepared["offline"]),
                "--offline-sha256",
                prepared["offline_sha"],
                "--stage12",
                str(prepared["stage12"]),
                "--stage12-sha256",
                prepared["stage12_sha"],
                "--stage12-closure-sha256",
                prepared["stage12_closure_sha"],
                "--fixture-evidence",
                str(prepared["fixture_path"]),
                "--fixture-evidence-sha256",
                prepared["fixture_sha"],
                "--output",
                str(stage13),
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["counts"] == {
        "score_row": 2,
        "score_request_link": 1,
        "score_candidate": 2,
        "score_candidate_link": 2,
        "score_evidence": 12,
        "score_convergence": 0,
    }
    candidates = _records(stage13, "score_candidate")
    assert [
        (
            r["pelias_rank"],
            r["strong_contradictions"],
            r["exact_points"],
            r["independent_reference"],
            r["convergence"],
        )
        for r in candidates
    ] == [(2, 0, 16, 0, 0), (1, 0, 7, 0, 0)]
    first, second = candidates
    assert first["score_position"] == 1
    assert second["first_deciding_dimension"] == "exact_points"
    assert first["candidate"]["confidence"] < second["candidate"]["confidence"]
    assert first["candidate"]["postalcode"] == "01234"
    assert first["candidate"]["housenumber"] == "07A"
    rows = _records(stage13, "score_row")
    (link,) = _records(stage13, "score_request_link")
    assert rows[0]["id"] == "case-a"
    assert rows[1]["processing_status"] == Status.NO_ELIGIBLE_QUERY
    assert rows[0]["stable_source_row_id_v1"] == first["stable_source_row_id_v1"]
    assert first["query_semantic_id"] == link["query_semantic_id"]
    assert first["request_execution_id"] == link["request_execution_id"]
    assert link["representation"] == "STANDARD"
    first_evidence = {
        e["field"]: e
        for e in _records(stage13, "score_evidence")
        if e["pelias_rank"] == 2
    }
    assert {k: v["exact_points"] for k, v in first_evidence.items()} == {
        "country": 2,
        "postcode": 3,
        "locality": 2,
        "admin": 0,
        "street": 4,
        "house": 5,
    }
    assert first_evidence["house"]["credited_assertion"] == "fixture:case-a:house"
    (execution,) = json.loads(
        (parent / "stage12/request-executions.json").read_bytes()
    )["executions"]
    assert execution["response_sha256"] == first["candidate"]["response_sha256"].hex()
    assert json.loads(first["capture_evidence_json"]) == execution["evidence"]
    raw_unit = parent / "stage12" / execution["evidence"]["attempt_path"]
    assert (
        run._sha(raw_unit / "receipt.json") == execution["evidence"]["receipt_sha256"]
    )


def test_b_missing_and_parser_only_evidence_tie() -> None:
    common = {"country_a": "DEU", "locality": "Teststadt"}
    reference = policy.Witness(
        "postcode", None, "fixture:lookup", "lookup", (), "DE", "NOT_FOUND", None
    )
    scores = _single(
        _source(postcode="01234", locality="Teststadt"),
        [common, {**common, "street": "Probeweg"}],
        policy.Evidence((_claim("street", "Probeweg", "PARSER"),), (reference,)),
    )
    assert [s.score for s in scores] == [(0, 4, 0, 0), (0, 4, 0, 0)]
    assert [s.key[1] for s in scores] == [1, 2]
    assert scores[0].order[:4] == scores[1].order[:4]
    assert scores[1].evidence["street"]["state"] == "COMPATIBLE"
    assert scores[1].evidence["postcode"]["state"] == "MISSING_CANDIDATE"
    assert (
        scores[1].evidence["postcode"]["reference_comparisons"][0]["reason"]
        == "REFERENCE_NOT_FOUND"
    )


def test_c_positive_conflict_and_no_country_inference() -> None:
    source = _source(locality="Twin City")
    reference = policy.Witness(
        "locality",
        "Twin City",
        "fixture:twin",
        "twin",
        (),
        "DE",
        "SUPPORTED",
        None,
    )
    scores = _single(
        source,
        [{"country_a": "AUT", "locality": "Twin City"}, {"country_a": "DEU"}],
        policy.Evidence(witnesses=(reference,)),
    )
    assert [s.key[1] for s in scores] == [2, 1]
    assert [s.score for s in scores] == [(0, 2, 0, 0), (1, 0, 0, 0)]
    assert scores[1].evidence["country"]["state"] == "STRONG_CONTRADICTION"
    assert scores[1].evidence["locality"]["state"] == "NOT_COMPARABLE"
    (only,) = _single(source, [{"country": "Germany", "locality": "Twin City"}])
    assert only.score == (0, 0, 0, 0)
    assert only.evidence["country"]["state"] == "MISSING_CANDIDATE"


@pytest.mark.parametrize(
    "variant", ["different", "shared", "origin", "house_missing", "house_conflict"]
)
def test_d_convergence_once_and_fanout(variant: str) -> None:
    same = {
        "country_a": "DEU",
        "locality": "Teststadt",
        "street": "Probeweg",
        "housenumber": "07A",
        "gid": "synthetic:address:1",
    }
    other = same.copy()
    if variant == "house_missing":
        del other["housenumber"]
    if variant == "house_conflict":
        other["housenumber"] = "27"
    first = _link()
    native = _link("q1" if variant == "shared" else "q2", "NATIVE")
    links = [first, _link(family="repeat"), native]
    candidates = {_execution("q1"): _features("q1", [same, same])}
    if variant != "shared":
        candidates[_execution("q2")] = _features("q2", [other])
    evidence = policy.Evidence(
        (_claim("street", "Probeweg"), _claim("house", "07A")),
        footprints=(
            policy.Footprint(
                first["query_semantic_id"],
                "Probeweg 07A",
                ("standard-line",),
                ("orig-1",),
            ),
            policy.Footprint(
                c.sha(b"q2"),
                "Different synthetic text",
                ("native-line",),
                ("orig-1" if variant == "origin" else "orig-2",),
            ),
        ),
    )
    source = _source(locality="Teststadt")
    first_row = policy.score_row(source, links, candidates, evidence)
    second_row = policy.score_row(source, [first], candidates, evidence)
    assert len(first_row.candidates) == (2 if variant == "shared" else 3)
    assert len({s.key for s in first_row.candidates}) == len(first_row.candidates)
    assert len({s.feature["raw_feature_sha256"] for s in second_row.candidates}) == 1
    assert [s.score for s in second_row.candidates] == [(0, 13, 0, 0)] * 2
    assert {s.convergence for s in first_row.candidates} == {
        int(variant == "different")
    }
    if variant == "different":
        assert [s.score for s in first_row.candidates] == [(0, 13, 0, 1)] * 3
        assert first_row.agreements == {"CERTIFIED_COMMON_ENTITY": 1}
        assert len(first_row.convergence[0]["qualifying_pairs"]) == 1
    if variant == "shared":
        assert first_row.agreements == {"SHARED_SEMANTIC_IDENTITY": 1}
    reversed_row = policy.score_row(
        source,
        links[::-1],
        {ex: features[::-1] for ex, features in candidates.items()},
        evidence,
    )
    assert [s.order for s in first_row.candidates] == [
        s.order for s in reversed_row.candidates
    ]
    assert first_row.convergence == reversed_row.convergence


def test_e_reference_credit_and_source_conflict() -> None:
    features = [
        {"country_a": "DEU", "postalcode": "01234", "source": "other"},
        {"country_a": "DEU", "postalcode": "01234", "source": "synthetic"},
    ]
    reference = policy.Witness(
        "postcode",
        "01234",
        "fixture:postal",
        "postal-ref",
        ("ref",),
        "DE",
        "SUPPORTED",
        False,
    )
    evidence = policy.Evidence(
        witnesses=(reference,),
        provider_ancestry=(("synthetic", ("different-provider",)), ("other", ("ref",))),
    )
    scores = _single(_source(postcode="01234"), features, evidence)
    assert [score.key[1] for score in scores] == [2, 1]
    assert [score.score for score in scores] == [(0, 5, 1, 0), (0, 5, 0, 0)]
    anchor = _claim("postcode", "01234", "REFERENCE", "postal-ref")
    scores = _single(_source(), features, replace(evidence, assertions=(anchor,)))
    assert [score.score for score in scores] == [(0, 5, 0, 0), (0, 5, 0, 0)]
    conflict = replace(anchor, value="98765")
    scores = _single(
        _source(postcode="01234"), features, replace(evidence, assertions=(conflict,))
    )
    assert [score.score for score in scores] == [(0, 2, 0, 0), (0, 2, 0, 0)]
    assert all(
        score.evidence["postcode"]["state"] == "SOURCE_CONFLICT" for score in scores
    )


def test_same_claim_cannot_double_count_across_fields() -> None:
    scores = _single(
        _source(),
        [{"country_a": "DEU", "locality": "Teststadt", "postalcode": "01234"}],
        policy.Evidence(
            (
                _claim("postcode", "01234", claim="same-witness"),
                _claim("locality", "Teststadt", claim="same-witness"),
            )
        ),
    )
    assert scores[0].score == (0, 2, 0, 0)
    for field in ("locality", "postcode"):
        assert (
            scores[0].evidence[field]["reason"]
            == "POINTS_SUPPRESSED_AMBIGUOUS_CLAIM_REUSE"
        )


def _semantic(text: str) -> Any:
    return semantic.semantic_id(
        semantic.core_bytes(
            semantic.project(full_intent(text.lower(), "DE"), "ALL_ELIGIBLE_CATALOG")
        )
    )


def _totality_fixture(root: Path, *, duplicate_source: bool = False) -> dict[str, Any]:
    root.mkdir(mode=0o700)
    texts = sorted(
        ("fixture alpha", "fixture beta", "fixture gamma", "fixture delta"),
        key=_semantic,
    )
    shared, empty, uncertain, pending = texts
    source_rows = [
        {"id": "no-query"},
        {
            "id": "two-links",
            "street_address_line_1": shared,
            "street_address_line_1_native": pending,
        },
        {"id": "shared", "street_address_line_1": shared},
        {"id": "uncertain", "street_address_line_1": uncertain},
        {"id": "empty", "street_address_line_1": empty},
    ]
    path = root / "synthetic_totality.csv"
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=SOURCE_COLUMNS)
        writer.writeheader()
        for row in source_rows:
            writer.writerow({**row, "country_iso_code": "DE"})
    digest = run._sha(path)
    sources = [Source(path.name, digest, 5, path, digest)]
    if duplicate_source:
        copy = root / "synthetic_totality_copy.csv"
        copy.write_bytes(path.read_bytes())
        sources.append(Source(copy.name, digest, 5, copy, digest))
    offline = root / "offline"
    run.execute(
        Plan(
            tuple(sources),
            SYNTHETIC_SCOPE,
            ResponseMode.NONE,
            ("DE",),
            chunk_rows=2,
        ),
        offline,
    )
    sha = run._sha(offline / "manifest.json")
    profile = demo_responses._profile()
    planned = responses._plan(offline, sha, profile, 3, SYNTHETIC_SCOPE)
    base = demo_responses._fixture_driver(planned, [])

    def fake(target: Any) -> Any:
        if target == planned.work[_semantic(uncertain)].target:
            return transport.Capture(
                "TECHNICAL_FAILURE_RETRYABLE",
                "SYNTHETIC_INTERRUPTION",
                None,
                "",
                "",
                None,
                None,
                0,
                0,
            )
        if target == planned.work[_semantic(empty)].target:
            raw = b'{"type":"FeatureCollection","features":[]}'
            return transport.Capture(
                "VALIDATION_REQUIRED",
                "OK",
                200,
                "application/json",
                "identity",
                None,
                raw,
                len(raw),
                0,
            )
        return base.dispatch(target)

    stage12 = root / "stage12"
    responses.execute_fixture(
        offline, sha, stage12, profile, 3, driver=replace(base, dispatch=fake)
    )
    return dict(
        offline=offline,
        offline_sha=sha,
        stage12=stage12,
        stage12_sha=run._sha(stage12 / "manifest.json"),
        stage12_closure_sha=run._sha(stage12 / "campaign" / "closure.json"),
    )


def test_f_mapback_preserves_pending_uncertain_empty_and_no_query(tmp_path: Path) -> None:
    prepared = _totality_fixture(tmp_path / "case-f")
    output = tmp_path / "case-f" / "stage13"
    manifest = delivery.execute(**prepared, output=output)
    rows = _records(output, "score_row")
    links = _records(output, "score_request_link")
    candidates = _records(output, "score_candidate")
    candidate_links = _records(output, "score_candidate_link")
    assert manifest["counts"]["score_row"] == len(rows) == 5
    assert manifest["counts"]["score_request_link"] == len(links) == 5
    assert {r["id"]: r["processing_status"] for r in rows} == {
        "no-query": Status.NO_ELIGIBLE_QUERY,
        "two-links": Status.CANDIDATES_RETURNED,
        "shared": Status.CANDIDATES_RETURNED,
        "uncertain": Status.UNKNOWN_DELIVERY,
        "empty": Status.NO_RETURNED_RESULT,
    }
    by_id = {r["stable_source_row_id_v1"]: r["id"] for r in rows}
    assert [c["pelias_rank"] for c in candidates] == [1, 2, 1, 2]
    assert {by_id[c["stable_source_row_id_v1"]] for c in candidates} == {
        "two-links",
        "shared",
    }
    link_id = {link["link_id"]: link for link in links}
    assert len(candidate_links) == 4
    for hit in candidate_links:
        link = link_id[hit["link_id"]]
        assert link["stable_source_row_id_v1"] == hit["stable_source_row_id_v1"]
        assert link["request_execution_id"] == hit["request_execution_id"]
    (pending,) = [
        link for link in links if link["processing_status"] == Status.NOT_YET_PROCESSED
    ]
    assert pending["request_execution_id"] is None
    assert by_id[pending["stable_source_row_id_v1"]] == "two-links"


@pytest.mark.parametrize("variant", ["receipt", "closure", "rank", "execution"])
def test_f_tampering_is_rejected_before_publication(tmp_path: Path, variant: str) -> None:
    prepared = demo.prepare(tmp_path / "input")
    stage12 = prepared["stage12"]
    manifest_path = stage12 / "manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    if variant == "receipt":
        manifest["summary"]["candidate_rows"] = 1
        manifest_path.write_text(json_text(manifest))
    elif variant == "closure":
        path = stage12 / "campaign" / "closure.json"
        closure = json.loads(path.read_bytes())
        closure["verification_sha256"] = "0" * 64
        path.write_text(json_text(closure))
    else:
        candidate = manifest["candidate_artifacts"]["candidates"]
        part = stage12 / candidate["path"]
        table = pq.ParquetFile(part).read()
        if variant == "rank":
            table = table.slice(0, 1)
        else:
            bad = table.to_pylist()
            bad[0]["request_execution_id"] = b"\x00" * 32
            table = pa.Table.from_pylist(bad, schema=table.schema)
        pq.write_table(table, part)
        candidate["sha256"] = run._sha(part)
        candidate["records"] = table.num_rows
        manifest_path.write_text(json_text(manifest))
        prepared["stage12_sha"] = run._sha(manifest_path)
    output = tmp_path / "input" / "stage13"
    with pytest.raises(DeliveryError, match="HASH_MISMATCH|COMMITTED_PART_INVALID"):
        delivery.execute(**prepared, output=output)
    assert not output.exists()


def _sidecar(prepared: Any, path: Path, row: dict[str, Any], evidence: Any) -> dict[str, Any]:
    run._publish_once(
        path,
        {
            "version": "STAGE13_TYPED_SYNTHETIC_EVIDENCE_V1",
            "offline_manifest_sha256": prepared["offline_sha"],
            "rows": [
                {
                    "source_file": row["source_file"],
                    "source_logical_record_number": row["source_logical_record_number"],
                    "stable_source_row_id_v1": row["stable_source_row_id_v1"].hex(),
                    "assertions": [asdict(anchor) for anchor in evidence.assertions],
                    "witnesses": [asdict(witness) for witness in evidence.witnesses],
                    "footprints": [
                        {
                            **asdict(footprint),
                            "semantic_id": footprint.semantic_id.hex(),
                        }
                        for footprint in evidence.footprints
                    ],
                    "provider_ancestry": dict(evidence.provider_ancestry),
                    "admin_level": evidence.admin_level,
                }
            ],
        },
    )
    return {"fixture_path": path, "fixture_sha": run._sha(path)}


def test_identical_files_keep_distinct_links_and_fixture_evidence(tmp_path: Path) -> None:
    root = tmp_path / "duplicate"
    prepared = _totality_fixture(root, duplicate_source=True)
    original = snapshot.open_snapshot(
        prepared["offline"], prepared["offline_sha"], SYNTHETIC_SCOPE
    )
    row = next(rows[1] for _, _, rows, _ in snapshot.chunks(original))
    options = _sidecar(
        prepared,
        root / "anchors.json",
        row,
        policy.Evidence(
            assertions=(_claim("postcode", "01234"),),
        ),
    )
    output = root / "stage13"
    manifest = delivery.execute(**prepared, **options, output=output)
    links = _records(output, "score_request_link")
    assert manifest["counts"]["score_row"] == 10
    assert len({link["link_id"] for link in links}) == len(links) == 10
    postcode = [
        item
        for item in _records(output, "score_evidence")
        if item["stable_source_row_id_v1"] == row["stable_source_row_id_v1"]
        and item["field"] == "postcode"
    ]
    assert len(postcode) == 4
    for item in postcode:
        assert item["source_present"] == (item["source_file"] == row["source_file"])


def test_claimed_footprint_must_match_linked_representation_mask(tmp_path: Path) -> None:
    root = tmp_path / "origin"
    prepared = _totality_fixture(root)
    original = snapshot.open_snapshot(
        prepared["offline"], prepared["offline_sha"], SYNTHETIC_SCOPE
    )
    _, _, rows, links = next(snapshot.chunks(original))
    row = rows[1]
    standard = next(link for link in links if link["representation"] == "STANDARD")
    key = standard["query_semantic_id"]
    text = semantic.decode_core(original.requests[key])["text"]
    fixture = policy.Evidence(
        footprints=(
            policy.Footprint(key, text, ("street_address_line_1_native",), ("orig",)),
        ),
    )
    options = _sidecar(prepared, root / "bad-footprint.json", row, fixture)
    with pytest.raises(DeliveryError, match="STAGE13_FIXTURE_FOOTPRINT_LINK_INVALID"):
        delivery.execute(**prepared, **options, output=root / "rejected")
    assert not (root / "rejected" / "manifest.json").exists()


def test_source_conflict_and_untyped_region_stay_visible_outside_country_scope() -> None:
    source = _source(postcode="01234")
    source["stage03_clean_region_in_country"] = "Example Region"
    scores = _single(
        source,
        [{"country_a": "AUT", "region": "Example Region", "postalcode": "98765"}],
        policy.Evidence(assertions=(_claim("postcode", "98765", "REFERENCE"),)),
    )
    (candidate,) = scores
    assert candidate.evidence["postcode"]["state"] == "SOURCE_CONFLICT"
    assert candidate.evidence["admin"]["source_present"]
    assert candidate.evidence["admin"]["state"] == "NOT_COMPARABLE"


def test_same_region_cannot_certify_a_localadmin_identity() -> None:
    first = _link()
    native = _link("q2", "NATIVE")
    properties = {
        "country_a": "DEU",
        "region": "Example Region",
        "layer": "localadmin",
        "gid": "admin",
    }
    members = {
        _execution(request): _features(request, [properties])
        for request in ("q1", "q2")
    }
    evidence = policy.Evidence(
        footprints=(
            policy.Footprint(first["query_semantic_id"], "one", ("f1",), ("o1",)),
            policy.Footprint(native["query_semantic_id"], "two", ("f2",), ("o2",)),
        ),
        admin_level="region",
    )
    scored = policy.score_row(_source(), [first, native], members, evidence)
    assert [candidate.convergence for candidate in scored.candidates] == [0, 0]
    assert scored.agreements == {"INSUFFICIENT_EVIDENCE": 1}


def test_reference_needs_ancestry_of_the_credited_anchor() -> None:
    source = _source()
    absent_ancestry = replace(
        _claim("postcode", "01234"), ancestry=(), pointer="fixture:a-postcode"
    )
    known_ancestry = replace(_claim("postcode", "01234"), pointer="fixture:z-postcode")
    reference = policy.Witness(
        "postcode",
        "01234",
        "fixture:witness",
        "witness",
        ("ref",),
        "DE",
        "SUPPORTED",
        False,
    )
    evidence = policy.Evidence(
        assertions=(absent_ancestry, known_ancestry),
        witnesses=(reference,),
        provider_ancestry=(("synthetic", ("different-provider",)),),
    )
    (candidate,) = _single(
        source, [{"country_a": "DEU", "postalcode": "01234"}], evidence
    )
    assert candidate.score == (0, 5, 0, 0)
    assert (
        candidate.evidence["postcode"]["credited_assertion"] == absent_ancestry.pointer
    )
    assert candidate.evidence["postcode"]["reference_comparisons"][0]["reason"] == (
        "INDEPENDENT_ANCESTRY_UNVERIFIED"
    )


def test_response_repacking_creates_a_new_stage13_input_binding(tmp_path: Path) -> None:
    root = tmp_path / "repack"
    prepared = demo.prepare(root)
    first = delivery.execute(**prepared, output=root / "first")
    stage12 = prepared["stage12"]
    manifest = json.loads((stage12 / "manifest.json").read_bytes())
    source_path = stage12 / manifest["source_manifests"][0]
    source = json.loads(source_path.read_bytes())
    part = source["chunks"][0]["request_map"]
    path = stage12 / part["path"]
    table = pq.ParquetFile(path).read()
    pq.write_table(table, path, compression="zstd")
    part["sha256"] = run._sha(path)
    source_path.write_text(json_text(source))
    second = delivery.execute(**prepared, output=root / "second")
    assert first["stage12_projection"] == second["stage12_projection"]
    assert first["input_binding_sha256"] != second["input_binding_sha256"]
    assert _records(root / "first", "score_candidate") == _records(
        root / "second", "score_candidate"
    )


def test_bound_iso_without_source_country_has_no_v01_fallback() -> None:
    (candidate,) = _single(
        _source(country="DE"),
        [{"country_a": "AUT"}],
        policy.Evidence(
            candidate_country_codes={"AUT": "AT"}, resolved_source_country=None
        ),
    )
    assert candidate.score == (0, 0, 0, 0)
    assert candidate.evidence["country"]["source_present"]
    assert candidate.evidence["country"]["state"] == "NOT_COMPARABLE"
