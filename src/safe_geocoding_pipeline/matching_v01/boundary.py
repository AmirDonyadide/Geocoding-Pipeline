"""Only upstream adapter. Never admit a CSV, ranking-only hit list or real reader."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Callable
from functools import lru_cache
from dataclasses import replace
from decimal import Decimal
from typing import Any

from ..delivery_v01.model import Status
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_b2_publication as pub
from ..preprocessing.stages import s12_response as response
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages import s12_retrieval_contract as contract
from ..preprocessing.stages.s01_identity import stable_source_row_id_v1
from ..scoring_v01 import development, policy
from .model import (
    Authority,
    Packet,
    Row,
    check,
    digest,
    sha,
    identity,
    SCORER,
)

FIXTURE = "S14_SYNTHETIC_PROJECTION_V1"
STATUSES = {
    Status.CANDIDATES_RETURNED: "returned",
    Status.NO_RETURNED_RESULT: "empty",
    Status.PROCESSING_FAILURE: "failed",
    Status.NOT_YET_PROCESSED: "pending",
    Status.UNKNOWN_DELIVERY: "uncertain",
}
AGREEMENT = (
    "SHARED_SEMANTIC_IDENTITY",
    "CERTIFIED_COMMON_ENTITY",
    "COMPARABLE_DISTINCT_ENTITIES",
    "INSUFFICIENT_EVIDENCE",
)
LAYERS = frozenset(
    "address street postalcode locality region venue localadmin country neighbourhood borough county macroregion macrocounty".split()
)


def project(
    raw: bytes,
    execution: bytes,
    limit: int,
    sources: frozenset[str],
    layers: frozenset[str],
) -> list[Row]:
    projected = list(
        response.extract(
            raw,
            execution,
            size=limit,
            http_status=200,
            content_type="application/json",
            encoding="identity",
            layers=layers,
            sources=sources,
            expected_echo={},
        ).candidates
    )
    # Range-check the source decimals too. A value just beyond a boundary
    # can round back onto the boundary during binary64 conversion.
    for feature in response.Parser(raw).parse().value["features"]:
        lon, lat = feature["geometry"]["coordinates"]
        check(
            -180 <= Decimal(lon.token) <= 180 and -90 <= Decimal(lat.token) <= 90,
            "POINT_RANGE",
        )
    return projected


def bind(
    row: development.DevelopmentRow,
    raw: dict[bytes, bytes],
    anchors: policy.Evidence,
    authority: Authority,
) -> Packet:
    item = Packet(row, raw, anchors, authority, b"")
    return replace(item, attachment=item.proof())


def b2_packets(
    reader: pub.ArtifactReader, *, lineage: Any, **arguments: Any
) -> Iterator[Packet]:
    """Drain the actual DEVELOPMENT-shaped synthetic reader, including its epilogue.

    The pinned bridge supplies no Stage 14 identity, method or control certificates.
    The integrated reader also checks the sealed Stage 13 occurrence stream.
    """
    check(reader.manifest["population_scope"] == b2.SYNTHETIC, "SYNTHETIC_ONLY")
    rows = development.score_development_fixture(reader, lineage=lineage, **arguments)
    for _, packet in attach_b2(
        reader, rows, lineage, arguments["expected_n_decision_sha256"]
    ):
        yield packet


def attach_b2(
    reader: pub.ArtifactReader,
    rows: Iterator[development.DevelopmentRow],
    lineage: Any,
    expected_n: str,
) -> Iterator[tuple[development.DevelopmentRow, Packet]]:
    """Attach the verified raw responses and anchors without changing scorer rows."""
    check(reader.manifest["population_scope"] == b2.SYNTHETIC, "SYNTHETIC_ONLY")
    stored = reader.manifest["publication_bindings"]
    materialization = None

    @lru_cache(maxsize=8)
    def read(q: bytes) -> bytes:
        return bytes(reader.read(q)[1])

    for row in rows:
        # Wait for the upstream synthetic reader to check every lexical
        # and resolved input root before opening any additional evidence.
        if materialization is None:
            campaign = storage.read(reader.root / "campaign.json")
            check(sha(campaign).hex() == stored["campaign_manifest_sha256"], "CAMPAIGN")
            materialization = storage.metadata(campaign)["scientific_start"][
                "materialization_contract_sha256"
            ]
        links = tuple(
            {**link, "upstream_channels": tuple(link["upstream_channels"])}
            for link in row.links
        )
        raw = {q: read(q) for q in row.stage12_executions}
        anchors = development._component_evidence(
            lineage, row.source, links, [x.feature for x in row.score.candidates]
        )
        binding = {
            **row.binding,
            "window_plan_sha256": stored["window_plan_sha256"],
            "materialization_contract_sha256": materialization,
            "campaign_manifest_sha256": stored["campaign_manifest_sha256"],
            "expected_n_decision_sha256": expected_n,
            "scorer": SCORER,
            "score_version": policy.VERSION,
        }
        yield (
            row,
            bind(replace(row, links=links, binding=binding), raw, anchors, Authority()),
        )


def check_binding(binding: Row) -> None:
    check(binding["population_scope"] == b2.SYNTHETIC, "SYNTHETIC_ONLY")
    if "stage13_publication_sha256" in binding:
        value = binding["stage13_publication_sha256"]
        check(isinstance(value, str) and len(value) == 64, "STAGE13_PUBLICATION")
        check(
            len(bytes.fromhex(value)) == 32 and value == value.lower(),
            "STAGE13_PUBLICATION",
        )
    kind = binding["projection_kind"]
    check(kind in (FIXTURE, b2.SYNTHETIC + "_" + pub.FINAL), "FINAL_REQUIRED")
    for field in (
        "response_projection_id",
        "retrieval_policy_id",
        "stage12_manifest_sha256",
        "stage11_manifest_sha256",
        "owner_freeze_sha256",
        "campaign_closure_sha256",
        "window_closure_sha256",
    ):
        check(len(bytes.fromhex(binding[field])) == 32, "BINDING")
    check(
        binding["retrieval_policy_id"]
        == contract.policy(binding["result_limit"])["retrieval_policy_id"].hex(),
        "RETRIEVAL_POLICY",
    )
    if kind != FIXTURE:
        check(
            binding["owner_freeze_sha256"] == binding["expected_n_decision_sha256"],
            "N_BINDING",
        )
        for field in (
            "campaign_id",
            "observation_binding_id",
            "materialization_contract_sha256",
            "window_plan_sha256",
            "campaign_manifest_sha256",
            "candidate_relation_sha256",
            "schema_sha256",
            "profile_sha256",
            "catalog_sha256",
            "stage10_input_sha256",
            "lineage_binding_sha256",
            "expected_n_decision_sha256",
        ):
            check(len(bytes.fromhex(binding[field])) == 32, "B2_BINDING")
    check(
        binding["scorer"] == SCORER and binding["score_version"] == policy.VERSION,
        "SCORE_POLICY",
    )


def counts(row: development.DevelopmentRow) -> Row:
    statuses = {
        link["query_semantic_id"]: link["processing_status"]
        for link in row.links
        if link["query_semantic_id"] is not None
    }
    counter = Counter(statuses.values())
    return {name: counter[k] for k, name in STATUSES.items()}


def validate(
    item: Packet, binding: Row, extract: Callable[..., list[Row]] = project
) -> bytes | None:
    prior = None
    row = item.row
    s = row.source
    name, num, stable = identity(s)
    check(row.binding == binding and item.proof() == item.attachment, "INPUT_BINDING")
    check(
        isinstance(name, str)
        and name
        and isinstance(s["id"], str)
        and type(num) is int
        and stable == stable_source_row_id_v1(s["source_file_sha256"], num),
        "SOURCE",
    )
    synthetic = binding["projection_kind"] == FIXTURE
    if synthetic:
        check(
            digest(s["original"]) == s["source_file_sha256"] and num == 1,
            "SOURCE_BYTES",
        )
        check(all(s[k] == v for k, v in s["original"].items()), "SOURCE_FIELDS")
        address = s["address"]
        check(
            item.authority.box_number == s["box"]
            and item.authority.street_supplied == bool(address["street"])
            and all(
                s[column] == address[field]
                for field, column in policy.SOURCE_FIELDS.items()
            ),
            "SOURCE_FIELDS",
        )
        claims = set()
        for assertion in item.anchors.assertions:
            if assertion.kind in ("SOURCE", "PARSER"):
                f = assertion.field
                check(
                    f in ("street", "house")
                    and f not in claims
                    and assertion.value == address[f]
                    and assertion.pointer == "fixture:" + f
                    and assertion.claim == f
                    and assertion.ancestry == ("source_row",),
                    "SOURCE_CLAIM",
                )
                claims.add(f)
            else:
                check(
                    assertion.kind == "REFERENCE"
                    and assertion.ancestry == ("fixture:reference",)
                    and assertion.field not in ("street", "house"),
                    "REFERENCE_CLAIM",
                )
        check(claims == {f for f in ("street", "house") if address[f]}, "SOURCE_CLAIM")
        check(
            item.anchors.provider_ancestry == (("fiction", ("importer",)),), "ANCESTRY"
        )
    elif "fictional_geography" in binding:
        from .geographic import verify_attachment

        prior = verify_attachment(item)
    else:
        check(item.authority == Authority(), "UNSUPPORTED_B2_AUTHORITY")
    requests: dict[bytes, tuple[bytes | None, str]] = {}
    links = set()
    mapped = []
    for link in row.links:
        link_id = contract.digest(link["family_decision_id"])
        check(
            link_id not in links
            and link["stable_source_row_id_v1"] == stable
            and link["representation"] == link["stage08_representation"]
            and link["representation"] in ("STANDARD", "NATIVE"),
            "LINK_ID",
        )
        links.add(link_id)
        q, e, status = (
            link["query_semantic_id"],
            link["request_execution_id"],
            link["processing_status"],
        )
        if synthetic:
            check(
                link_id == digest((item.r, link["representation"], link["family"], q)),
                "LINK_OWNER",
            )
        if q is None:
            check(
                e is None
                and link["hypothesis_id"] is None
                and status == Status.NO_ELIGIBLE_QUERY
                and link["membership_state"] == "NONE",
                "NO_QUERY_LINK",
            )
            continue
        contract.digest(q)
        contract.digest(link["hypothesis_id"])
        if synthetic:
            role = link["representation"]
            check(
                link["hypothesis_id"] == digest((item.r, role, q))
                and link["query_context_id"] == digest((item.r, role))
                and link["stage06_exact_candidate_id"] == digest((role, s["address"])),
                "HYPOTHESIS",
            )
        check(
            link["membership_state"] in ("FIRST_MEMBER", "CONVERGENT_MEMBER")
            and status in STATUSES,
            "MEMBERSHIP",
        )
        check(
            requests.setdefault(q, (e, status)) == (e, status), "INCONSISTENT_REQUEST"
        )
        mapped.append(link)
    check(
        set(row.stage12_executions)
        == {q for q, (e, status) in requests.items() if e is not None},
        "EXECUTION_TOTALITY",
    )
    candidates: dict[bytes, list[Row]] = {}
    expected_raw = set()
    for q, (e, status) in requests.items():
        if not synthetic:
            check(
                e is not None
                and status in (Status.CANDIDATES_RETURNED, Status.NO_RETURNED_RESULT),
                "B2_INCOMPLETE",
            )
        if e is None:
            check(status == Status.NOT_YET_PROCESSED, "MISSING_EXECUTION")
            continue
        contract.digest(e)
        execution = row.stage12_executions[q]
        check(
            execution["query_semantic_id"] == q.hex()
            and execution["request_execution_id"] == e.hex()
            and execution["retrieval_policy_id"] == binding["retrieval_policy_id"],
            "EXECUTION",
        )
        if synthetic:
            check(
                e == digest((q, binding["retrieval_policy_id"], FIXTURE))
                and status == execution["terminal_state"],
                "EXECUTION_STATUS",
            )
        else:
            components = (
                "retrieval_policy_id",
                "materialization_contract_sha256",
                "observation_binding_id",
                "campaign_id",
            )
            check(
                all(execution.get(f) == binding[f] for f in components)
                and e
                == b2.execution_id(q, *[bytes.fromhex(binding[f]) for f in components]),
                "B2_EXECUTION",
            )
            check(
                execution["terminal_state"]
                == (
                    contract.SUCCESS[0]
                    if status == Status.CANDIDATES_RETURNED
                    else contract.SUCCESS[1]
                ),
                "B2_STATUS",
            )
        if status not in (Status.CANDIDATES_RETURNED, Status.NO_RETURNED_RESULT):
            check(
                execution["candidate_count"] is None
                and status != Status.NOT_YET_PROCESSED,
                "FAILED_COUNT",
            )
            continue
        expected_raw.add(q)
        raw = item.raw[q]
        check(
            sha(raw).hex() == execution["response_sha256"]
            and len(raw) == execution["response_bytes"],
            "RAW_RECEIPT",
        )
        if synthetic:
            sources = frozenset({"fiction", "atlas"})
            layers = LAYERS
        else:
            # The B2 reader has already checked the bound vocabulary and echo.
            features = [c.feature for c in row.score.candidates if c.semantic_id == q]
            sources = frozenset(f["source"] for f in features)
            layers = frozenset(f["layer"] for f in features)
        hits = extract(raw, e, binding["result_limit"], sources, layers)
        check(
            e not in candidates
            and len(hits) == execution["candidate_count"]
            and bool(hits) == (status == Status.CANDIDATES_RETURNED),
            "RANK_COUNT",
        )
        candidates[e] = hits
    check(expected_raw == set(item.raw), "RAW_TOTALITY")
    # Verify original ranks, fields, suppression, footprints, tie order and the full
    # Stage 13 comparison trace with the adopted implementation, including -0.0.
    replay = policy.score_row(s, mapped, candidates, item.anchors)
    check(digest(replay) == digest(row.score), "SCORE_REPLAY")
    keys = {c.key for c in replay.candidates}
    supplied = dict(item.authority.by_feature)
    check(
        len(supplied) == len(item.authority.by_feature) and supplied.keys() <= keys,
        "ORPHAN_AUTHORITY",
    )
    return prior


def views(item: Packet) -> Iterator[tuple[str, Row]]:
    """Logical read-only views. The caller supplies one verified replay packet."""
    row = item.row
    for link in row.links:
        yield (
            "request_lineage",
            dict(
                occurrence=item.r,
                link=link,
                source=row.source,
                execution=row.stage12_executions.get(link["query_semantic_id"]),
            ),
        )
    for score in row.score.candidates:
        base = dict(
            occurrence=item.r,
            key=score.key,
            projection=row.binding["response_projection_id"],
        )
        f = score.feature
        start = f["feature_byte_offset"]
        raw = item.raw[score.semantic_id]
        feature = raw[start : start + f["feature_byte_length"]]
        check(
            sha(feature) == f["raw_feature_sha256"]
            and sha(raw) == f["response_sha256"],
            "GEOMETRY_REFERENCE",
        )
        yield (
            "geometry",
            dict(
                **base,
                candidate=f,
                raw_feature=feature,
                execution=row.stage12_executions[score.semantic_id],
            ),
        )
        for link in row.links:
            if link["request_execution_id"] == score.key[0]:
                yield "candidate_link", dict(**base, link=link)
        for field in score.evidence.values():
            yield (
                "evidence",
                dict(
                    **base,
                    field=field,
                    attempts=row.reference_attempts,
                    convergence=row.score.convergence,
                    agreements=row.score.agreements,
                    authority=item.authority,
                ),
            )
