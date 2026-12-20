"""Private, exclusive synthetic Parquet publication and independent replay."""

from __future__ import annotations

import hashlib
import itertools
import os
import platform
import stat
import re
from collections import Counter
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ..delivery_v01.inputs import reject_holdout
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages import s09_reference_publication as atomic
from ..preprocessing.stages.s12_retrieval_contract import canonical
from .model import (
    PROPOSAL,
    SCORER,
    VERSION,
    Feed,
    Occurrence,
    Result,
    Row,
    check,
    digest,
    encode,
    identity,
    sha,
)
from .stream import Inventory, admitted

T, D, U, F, B = pa.large_string(), pa.binary(32), pa.uint64(), pa.float64(), pa.bool_()


def fields(**types: Any) -> list[Any]:
    return [
        pa.field(name.rstrip("_"), kind, nullable=name.endswith("_"))
        for name, kind in types.items()
    ]


def many(kind: Any) -> Any:
    return pa.list_(pa.field("element", kind, nullable=False))


REFERENCE = pa.struct(fields(asset_sha256=D, relation=T, key=T, field_=T))
ENTITY = pa.struct(fields(namespace=T, version=T, level=T, code=T))
TEST = pa.struct(
    fields(
        target=T,
        disposition=T,
        entity_=ENTITY,
        reasons=many(T),
        evidence=many(REFERENCE),
    )
)
UNCERTAINTY = pa.struct(fields(kind=T, metres=F, coverage_=F, basis=REFERENCE))
R = fields(source_file=T, source_logical_record_number=U, stable_source_row_id_v1=D)
K = fields(request_execution_id=D, pelias_rank=U)
SCHEMAS = {
    "decision": pa.schema(
        R
        + fields(
            id=T,
            source_file_sha256=D,
            decision_status=T,
            granularity=T,
            selected_entity_=ENTITY,
            selected_representation_=T,
            selected_query_semantic_id_=D,
            selected_request_execution_id_=D,
            pelias_rank_=U,
            score_position_=U,
            evidence_tie_group_=U,
            request_counts=pa.struct(
                fields(returned=U, empty=U, failed=U, uncertain=U, pending=U)
            ),
            candidate_count=U,
            agreement=pa.struct(fields(shared=U, common=U, distinct=U, insufficient=U)),
            reasons=many(T),
            abstention_reason_=T,
            manual_review=B,
            geometry_class=T,
            longitude_=F,
            latitude_=F,
            uncertainty_=UNCERTAINTY,
            point_usable=B,
            policy_version=T,
        )
    ),
    "scope": pa.schema(
        R
        + fields(
            target=T,
            granularity=T,
            entity=ENTITY,
            witness=pa.struct(K),
            basis=T,
            reasons=many(T),
            evidence=many(REFERENCE),
        )
    ),
    "assessment": pa.schema(
        R
        + K
        + fields(
            query_semantic_id=D,
            score_position=U,
            evidence_tie_group=U,
            response_sha256=D,
            raw_feature_sha256=D,
            tests=many(TEST),
        )
    ),
}
SHARD_ROWS = 128


def executable() -> str:
    repo = Path(__file__).resolve().parents[3]
    # Local files backend. The sealed B2 fixture forbids subprocesses.
    git = repo / ".git"
    if git.is_file():
        pointer = git.read_text().strip()
        check(pointer.startswith("gitdir: "), "GIT_WORKTREE")
        git = repo / pointer[8:]
    head = (git / "HEAD").read_text().strip()
    if head.startswith("ref: "):
        name = head[5:]
        check(name.startswith("refs/heads/") and ".." not in name, "GIT_REF")
        common = git
        if (git / "commondir").exists():
            common = git / (git / "commondir").read_text().strip()
        if (common / name).is_file():
            head = (common / name).read_text().strip()
        else:
            (head,) = [
                line.split(" ")[0]
                for line in (common / "packed-refs").read_text().splitlines()
                if line.endswith(" " + name)
            ]
    check(re.fullmatch("[0-9a-f]{40}", head), "GIT_REVISION")
    return head


def runtime() -> bytes:
    from importlib import import_module

    pyproj = import_module("pyproj")

    return digest(
        (
            platform.python_version(),
            pa.__version__,
            pyproj.__version__,
            pyproj.proj_version_str,
        )
    )


def schema_id() -> bytes:
    return digest({n: s.serialize().to_pybytes() for n, s in SCHEMAS.items()})


def path_check(path: Path) -> None:
    reject_holdout(path)
    reject_holdout(path.resolve())
    storage.private_directory(path)


def file_hash(path: Path) -> bytes:
    info = path.lstat()
    check(
        stat.S_ISREG(info.st_mode)
        and stat.S_IMODE(info.st_mode) == 0o600
        and info.st_uid == os.geteuid()
        and info.st_nlink == 1,
        "PRIVATE_FILE",
    )
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").digest()


def shards(inventory: Inventory) -> Iterator[tuple[str, list[Result]]]:
    for ordinal, items in itertools.groupby(inventory.results(), key=lambda x: x[0]):
        index = 0
        while batch := [result for _, result in itertools.islice(items, SHARD_ROWS)]:
            yield f"file-{ordinal:08d}-{index:08d}", batch
            index += 1


def checks(result: Result, domain: str) -> None:
    d = result.decision
    scopes = result.scope
    hits = result.assessment
    check(
        d["candidate_count"] == len(hits)
        and len(scopes) == len({s["target"] for s in scopes}),
        "CARDINALITY",
    )
    check(
        bool(scopes)
        == (d["decision_status"] == "ACCEPTED")
        == (d["granularity"] != "UNRESOLVED")
        == (d["abstention_reason"] is None),
        "STATUS",
    )
    check(
        all(
            (d[k] is not None) == bool(scopes)
            for k in (
                "selected_entity",
                "selected_representation",
                "selected_query_semantic_id",
                "selected_request_execution_id",
                "pelias_rank",
                "score_position",
                "evidence_tie_group",
            )
        ),
        "NULL_SELECTION",
    )
    if scopes:
        check(
            scopes[0]["entity"] == d["selected_entity"]
            and scopes[0]["granularity"] == d["granularity"]
            and scopes[0]["witness"]
            == dict(
                request_execution_id=d["selected_request_execution_id"],
                pelias_rank=d["pelias_rank"],
            ),
            "PRIMARY",
        )
    witnesses = [
        (
            test["target"],
            hit["request_execution_id"],
            hit["pelias_rank"],
            encode(test["entity"]),
        )
        for hit in hits
        for test in hit["tests"]
        if test["disposition"] == "WITNESS"
    ]
    check(
        sorted(witnesses)
        == sorted(
            (
                s["target"],
                s["witness"]["request_execution_id"],
                s["witness"]["pelias_rank"],
                encode(s["entity"]),
            )
            for s in scopes
        ),
        "WITNESS",
    )
    check(
        all(
            (d[k] is not None) == d["point_usable"]
            for k in ("uncertainty", "longitude", "latitude")
        ),
        "NULL_POINT",
    )
    if d["point_usable"]:
        check(
            domain == "SYNTHETIC"
            and d["granularity"] == "EXACT_ADDRESS"
            and d["geometry_class"] in ("VERIFIED_BUILDING", "VERIFIED_ENTRANCE")
            and "POINT_VERIFIED" in d["reasons"],
            "POINT",
        )


def records(batch: list[Result], relation: str) -> Iterator[Row]:
    for result in batch:
        if relation == "decision":
            yield result.decision
        else:
            yield from getattr(result, relation)


def part(path: Path, relation: str, batch: list[Result], writing: bool) -> Row:
    schema = SCHEMAS[relation]
    if writing:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            with pq.ParquetWriter(stream, schema, compression="zstd") as writer:
                rows = records(batch, relation)
                while block := list(itertools.islice(rows, 512)):
                    writer.write_table(pa.Table.from_pylist(block, schema=schema))
            stream.flush()
            os.fsync(stream.fileno())
    checksum = file_hash(path)
    count = 0
    with pq.ParquetFile(path) as reader:
        check(reader.schema_arrow.equals(schema, check_metadata=True), "PARQUET_SCHEMA")
        actual = (
            row for b in reader.iter_batches(batch_size=512) for row in b.to_pylist()
        )
        for got, want in zip(actual, records(batch, relation), strict=True):
            check(encode(got) == encode(want), "PARQUET_CONTENT")
            count += 1
    return dict(path=path.name, relation=relation, rows=count, sha256=checksum.hex())


class _Delivery:
    """Reconcile the external roster during existing Parquet replay, one shard at a time."""

    def __init__(self, expected: Iterable[Occurrence]):
        self.expected = iter(expected)
        self.files: list[Row] = []

    def add(self, batch: list[Result], parts: list[Row]) -> None:
        first = batch[0].decision
        name = first["source_file"]
        if not self.files or self.files[-1]["source_file"] != name:
            self.files.append(
                dict(
                    source_file=name,
                    source_file_sha256=first["source_file_sha256"].hex(),
                    rows=0,
                    statuses={},
                    point_usable=0,
                    parts=[],
                )
            )
        item = self.files[-1]
        item["parts"].extend(parts)
        for result in batch:
            d = result.decision
            want = next(self.expected, None)
            check(
                type(want) is tuple
                and len(want) == 3
                and type(want[0]) is str
                and type(want[1]) is int
                and type(want[2]) is bytes
                and want == identity(d)
                and name == d["source_file"]
                and item["source_file_sha256"] == d["source_file_sha256"].hex(),
                "DELIVERY_OCCURRENCE",
            )
            item["rows"] += 1
            item["point_usable"] += int(d["point_usable"])
            status = d["decision_status"]
            item["statuses"][status] = item["statuses"].get(status, 0) + 1


def manifest(
    root: Path, inv: Inventory, writing: bool, delivery: _Delivery | None = None
) -> Row:
    receipt = inv.expected
    parts = []
    totals: Counter[str] = Counter()
    for prefix, batch in shards(inv):
        for result in batch:
            checks(result, receipt.domain)
        for name in SCHEMAS:
            record = part(
                root / (prefix + "-" + name + ".parquet"), name, batch, writing
            )
            totals[name] += record["rows"]
            parts.append(record)
        if delivery is not None:
            delivery.add(batch, parts[-len(SCHEMAS) :])
    if delivery is not None:
        for _ in delivery.expected:
            check(False, "DELIVERY_EXTRA_OCCURRENCE")
    check(totals["decision"] == receipt.count, "TOTALITY")
    return dict(
        run_id=root.name,
        domain=receipt.domain,
        population_id=receipt.source_digest.hex(),
        projection_kind=receipt.binding["projection_kind"],
        projection_id=receipt.binding["response_projection_id"],
        upstream=receipt.binding,
        policy_version=VERSION,
        policy_sha256=PROPOSAL,
        scoring_contract_sha256=SCORER,
        schema_sha256=schema_id().hex(),
        executable_git_sha=executable(),
        runtime_sha256=runtime().hex(),
        source_sha256=receipt.source_digest.hex(),
        score_sha256=receipt.score_digest.hex(),
        input_sha256=receipt.input_digest.hex(),
        reuse_sha256=inv.membership.hex(),
        files=parts,
        file_map=[
            dict(ordinal=i, source_file=name, source_file_sha256=value.hex())
            for i, (name, value) in enumerate(
                inv.db.execute("select name,hash from files order by name")
            )
        ],
        implementation_sha256=digest(
            {
                path.name: path.read_bytes()
                for path in Path(__file__).parent.glob("*.py")
            }
        ).hex(),
        counts=dict(totals),
        input_receipts=[
            dict(asset_sha256=value.hex(), relation=relation, key='["/"]', field=None)
            for relation, value in (
                ("occurrences", receipt.source_digest),
                ("score", receipt.score_digest),
                ("authority", receipt.input_digest),
                ("reuse", inv.membership),
            )
        ],
        simulation_only=True,
        research_export=False,
    )


def registration(raw: bytes) -> bytes:
    return canonical(
        {
            "manifest_sha256": sha(raw).hex(),
            "schema_sha256": schema_id().hex(),
            "version": VERSION,
        }
    )


def reopen(root: Path, feed: Feed, expected_sha256: str) -> Row:
    """Verify from externally pinned expectations. Never trust paths in a manifest."""
    return _reopen(root, feed, expected_sha256, None)


def reopen_delivery(
    root: Path,
    feed: Feed,
    expected_sha256: str,
    *,
    stage13_sha256: str,
    occurrences: Iterable[Occurrence],
) -> Row:
    """Return a private index of verified parts, with no second copy of the rows.

    Supply the independently pinned Stage 13 publication and its source roster
    in file / logical record order. Selected rows can be sparse. The roster
    must include no-query rows. No file is reported before terminal validation.
    """
    check(
        feed.expected.domain == "SYNTHETIC"
        and type(stage13_sha256) is str
        and re.fullmatch("[0-9a-f]{64}", stage13_sha256)
        and feed.expected.binding.get("stage13_publication_sha256") == stage13_sha256,
        "DELIVERY_STAGE13",
    )
    delivery = _Delivery(occurrences)
    verified = _reopen(root, feed, expected_sha256, delivery)
    return dict(
        manifest=verified,
        manifest_sha256=expected_sha256,
        by_source=delivery.files,
    )


def _reopen(
    root: Path, feed: Feed, expected_sha256: str, delivery: _Delivery | None
) -> Row:
    path_check(root)
    raw = storage.read(root / "manifest.json")
    check(sha(raw).hex() == expected_sha256, "EXPECTED_MANIFEST")
    check(
        storage.read(root / "registration.json") == registration(raw)
        and file_hash(root / "_COMMITTED") == sha(b""),
        "SEAL",
    )
    return replay(root, feed, raw, sealed=True, delivery=delivery)


def replay(
    root: Path,
    feed: Feed,
    raw: bytes,
    *,
    sealed: bool,
    delivery: _Delivery | None = None,
) -> Row:
    with admitted(feed, root.parent) as inv:
        expected = manifest(root, inv, False, delivery)
        check(canonical(expected) == raw, "MANIFEST_REPLAY")
    names = {f["path"] for f in expected["files"]} | {
        "registration.json",
        "manifest.json",
    }
    if sealed:
        names.add("_COMMITTED")
    check({f.name for f in root.iterdir()} == names, "EXTRA_FILES")
    return expected


def publish(root: Path, feed: Feed) -> str:
    reject_holdout(root)
    reject_holdout(root.resolve())
    feed.protect(root)
    storage.reserve(root)
    with admitted(feed, root.parent) as inv:
        raw = canonical(manifest(root, inv, True))
    storage.write(root / "manifest.json", raw)
    record = registration(raw)
    storage.write(root / "registration.json", record)
    check(
        storage.read(root / "manifest.json") == raw
        and storage.read(root / "registration.json") == record,
        "PRESEAL",
    )
    replay(root, feed, raw, sealed=False)
    seal(root)
    checksum = sha(raw).hex()
    reopen(root, feed, checksum)
    return checksum


def seal(root: Path) -> None:
    """Commit a completely checked private directory by exclusive marker."""
    run_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        atomic.create_seal(root, run_fd)
        fd = os.open(atomic.SEAL, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=run_fd)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.fsync(run_fd)
    finally:
        os.close(run_fd)
    storage.fsync_directory(root.parent)
