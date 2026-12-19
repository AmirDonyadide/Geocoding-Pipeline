"""Synthetic-only partition closures. No transport client or external response reader."""

from __future__ import annotations

import json
import os
import sqlite3
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from functools import lru_cache
from itertools import islice
from pathlib import Path
from typing import TypeVar

import pyarrow as pa
import pyarrow.parquet as pq

from ..matching_v01 import model as geo
from ..matching_v01.model import Row, check
from ..scoring_v01 import artifact
from . import diversity, file_fixture, response_capture as capture
from . import response_snapshot as snapshot, responses, run
from .file_adapter import Hit
from .file_publication import record
from .inputs import SYNTHETIC_SCOPE, private_file
from .model import ROW_SCHEMA, Plan, Status, json_text

VERSION = "WHOLE_FILES_PARTITIONED_FIXTURE_V1"
WIDTH = 128
D = pa.binary(32)
SCHEMA = pa.schema(
    [
        ("campaign", D),
        ("partition", pa.uint32()),
        ("ordinal", pa.uint32()),
        ("query_semantic_id", D),
        ("request_execution_id", D),
        ("request_target_sha256", D),
        ("attempt", pa.uint8()),
        ("http_status", pa.uint16()),
        ("content_type", pa.string()),
        ("content_encoding", pa.string()),
        ("response_sha256", D),
        ("raw", pa.binary()),
    ]
)

T = TypeVar("T")
Answer = tuple[capture.Work, capture.Outcome, Row]


class Lookup(Mapping[bytes, T]):
    """Read only one bounded window of the rebuilt answer index at a time."""

    def __init__(
        self,
        db: sqlite3.Connection,
        fetch: Callable[[bytes], Answer],
        choose: Callable[[Answer], T],
        *,
        execution: bool = False,
    ) -> None:
        self.db = db
        self.fetch = fetch
        self.choose = choose
        self.execution = execution

    def __iter__(self) -> Iterator[bytes]:
        for q, e in self.db.execute("select q,e from answers order by q"):
            yield e if self.execution else q

    def __len__(self) -> int:
        return int(self.db.execute("select count(*) from answers").fetchone()[0])

    def __getitem__(self, key: bytes) -> T:
        if self.execution:
            row = self.db.execute("select q from answers where e=?", (key,)).fetchone()
            if row is None:
                raise KeyError(key)
            key = row[0]
        return self.choose(self.fetch(key))


def _lookup(db: sqlite3.Connection) -> Callable[[bytes], Answer]:
    @lru_cache(maxsize=256)
    def get(q: bytes) -> Answer:
        row = db.execute("select e,body,sha from answers where q=?", (q,)).fetchone()
        if row is None:
            raise KeyError(q)
        e, body, sha = row
        check(geo.sha(q + e + body) == sha, "ANSWER_SPILL")
        work, features, status, reason, resp, evidence, execution = geo.unpack(
            json.loads(body)
        )
        return (
            capture.Work(*work),
            capture.Outcome(Status(status), reason, resp, 1, evidence, tuple(features)),
            execution,
        )

    return get


def _response(
    campaign: bytes,
    number: int,
    offset: int,
    q: bytes,
    core: bytes,
    work: capture.Work,
    kind: str,
) -> Row:
    target = work.target
    if not target:
        raise geo.Invalid("TARGET_UNAVAILABLE")
    raw = diversity.body(core, target, kind)
    return dict(
        campaign=campaign,
        partition=number,
        ordinal=offset,
        query_semantic_id=q,
        request_execution_id=work.execution_id,
        request_target_sha256=work.target_sha,
        attempt=1,
        http_status=200,
        content_type="application/json",
        content_encoding="identity",
        response_sha256=geo.sha(raw),
        raw=raw,
    )


def _merge(
    db: sqlite3.Connection,
    profile: capture.Profile,
    work: capture.Work,
    row: Row,
    proof: Row,
) -> int:
    q, e = row["query_semantic_id"], row["request_execution_id"]
    response = row["response_sha256"]
    meta = {k: row[k] for k in ("http_status", "content_type", "content_encoding")}
    meta.update(
        request_target_sha256=row["request_target_sha256"].hex(),
        response_sha256=response.hex(),
    )
    features = capture.extract(row["raw"], meta, work, profile).candidates
    status = Status.CANDIDATES_RETURNED if features else Status.NO_RETURNED_RESULT
    reason = "SUCCESS_WITH_CANDIDATES" if features else "SUCCESS_ZERO_CANDIDATES"
    evidence = dict(**proof, ordinal=row["ordinal"])
    execution = dict(
        query_semantic_id=q.hex(),
        request_execution_id=e.hex(),
        response_sha256=response.hex(),
        target_sha256=meta["request_target_sha256"],
        status=status,
        reason=reason,
        attempts=1,
        evidence=evidence,
    )
    payload = geo.encode(
        (
            (work.execution, e, work.target, work.target_sha, work.echo),
            features,
            status,
            reason,
            response,
            evidence,
            execution,
        )
    )
    db.execute(
        "insert into answers values(?,?,?,?)", (q, e, payload, geo.sha(q + e + payload))
    )
    return len(features)


def _partition(
    root: Path,
    db: sqlite3.Connection,
    profile: capture.Profile,
    kind: str,
    campaign: bytes,
    number: int,
    cores: list[tuple[bytes, bytes]],
    new: bool,
    hit: Hit,
) -> tuple[str, int]:
    key = f"{number:06d}"
    prefix = "capture/" + key
    begin = prefix + ".started"
    seal = prefix + ".json"
    path = prefix + ".parquet"
    items = [(q, core, capture.materialize(q, core, profile)) for q, core in cores]
    intent = dict(
        partition=number,
        campaign=campaign.hex(),
        count=len(items),
        inventory=geo.digest(cores).hex(),
    )
    if new:
        check(
            not (root / begin).exists()
            and not (root / seal).exists()
            and not (root / path).exists(),
            "LOST_INTENT",
        )
    intent_sha = record(root, begin, intent, new)

    def expected() -> Iterator[Row]:
        for offset, (q, core, work) in enumerate(items):
            if new:
                hit("dispatch")
            yield _response(campaign, number, offset, q, core, work, kind)

    if new:
        # Outside the partition tree, sync one independent reservation before
        # any dispatch. Missing either side never authorizes another attempt.
        with os.fdopen(
            os.open(root / "dispatch.log", os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW),
            "ab",
        ) as log:
            check(log.tell() == number * 32, "DISPATCH_POSITION")
            log.write(bytes.fromhex(intent_sha))
            log.flush()
            os.fsync(log.fileno())
        hit("reserved")
        run._write_parquet(root / path, list(expected()), SCHEMA)
        run._fsync_dir(root / "capture")
    else:
        check((root / seal).is_file(), "UNSETTLED_PARTITION_NO_REDISPATCH")
    actual = snapshot.inside(root, path)
    private_file(actual)
    check(actual.stat().st_size <= 8 * 1024**2, "PARTITION_BYTES")
    receipt = dict(intent_sha256=intent_sha, path=path, sha256=run._sha(actual))
    pin = record(root, seal, receipt, new)
    proof = dict(partition=number, receipt_sha256=pin, part=path)
    with pq.ParquetFile(actual, page_checksum_verification=True) as reader:
        check(
            reader.schema_arrow.equals(SCHEMA)
            and reader.metadata.num_rows == len(items),
            "PARTITION_SCHEMA",
        )
        rows = reader.read(use_threads=False).to_pylist()
    features = 0
    for ordinal, (row, (q, core, work)) in enumerate(zip(rows, items, strict=True)):
        check(
            row == _response(campaign, number, row["ordinal"], q, core, work, kind)
            and row["ordinal"] == ordinal,
            "PARTITION_BINDING",
        )
        features += _merge(db, profile, work, row, proof)
    hit("partition" if new else "checked-partition")
    return pin, features


def _maps(
    root: Path,
    snap: snapshot.Snapshot,
    work: Mapping[bytes, capture.Work],
    outcomes: Mapping[bytes, capture.Outcome],
    writing: bool,
    hit: Hit,
) -> tuple[Row, Row]:
    sources: Row = {s["source_file"]: {"chunks": []} for s in snap.manifests}
    counts: Counter[str] = Counter()
    links_count: Counter[str] = Counter()
    if writing:
        run._directory(root / "files")
    for name, original, rows, planned in snapshot.chunks(snap):
        path = root / "files" / geo.sha(name.encode()).hex()
        key = f"chunk-{original['first_record']:016d}"
        links = responses._overlay(
            rows, planned, work, outcomes, capture.FIXTURE_ORIGIN
        )
        if writing:
            run._directory(path)
            parts = responses._publish_parts(
                root,
                path,
                key,
                {
                    "rows": (rows, ROW_SCHEMA),
                    "request_map": (links, responses.LINKS),
                },
            )
        else:
            parts = json.loads(
                snapshot.read_checked(
                    root, str((path / (key + ".json")).relative_to(root))
                )
            )
        check(set(parts) == {"rows", "request_map"}, "RESPONSE_MAP_PARTS")
        record(root, str((path / (key + ".json")).relative_to(root)), parts, False)
        sources[name]["chunks"].append(
            dict(
                first_record=original["first_record"],
                last_record=original["last_record"],
                **parts,
            )
        )
        hit("merge")
        counts.update(row["processing_status"] for row in rows)
        links_count.update(link["processing_status"] for link in links)
    return sources, dict(
        row_statuses=dict(counts),
        source_rows=counts.total(),
        request_link_statuses=dict(links_count),
        request_links=links_count.total(),
    )


def reopen(
    root: Path, plan: Plan, config: Row, db: sqlite3.Connection, writing: bool, hit: Hit
) -> artifact.Admitted:
    offline = root / "offline"
    raw = snapshot.read_checked(offline, "manifest.json")
    check(
        json_text(json.loads(raw)["binding"]) == json_text(run._binding(plan)),
        "PLAN_CHANGED",
    )
    snap = snapshot.open_snapshot(
        offline, geo.sha(raw).hex(), SYNTHETIC_SCOPE, scratch=db
    )
    kind = config["workload"]
    profile = file_fixture.PROFILE if kind == "equivalence" else diversity.PROFILE
    count = len(snap.requests)
    check(
        config["profile"] == profile.binding()
        and 0 < count <= 2 * sum(s.rows for s in plan.sources),
        "CAMPAIGN_SCOPE",
    )
    statuses: Counter[str] = Counter()
    for source in snap.manifests:
        for chunk in source["chunks"]:
            statuses.update(chunk["statuses"])
    expected_summary = dict(
        scope=plan.scope,
        response_mode=plan.response_mode,
        source_files=len(plan.sources),
        published_source_files=len(plan.sources),
        checkpointed_rows=statuses.total(),
        uncheckpointed_source_rows=0,
        row_statuses=dict(statuses),
        unique_semantic_requests=count,
        unique_request_executions=0,
    )
    record(
        offline,
        "manifest.json",
        dict(
            binding=run._binding(plan),
            summary=expected_summary,
            source_manifests=[
                f"files/{source.key}/manifest.json" for source in plan.sources
            ],
        ),
        False,
    )
    capture_dir = root / "capture"
    if writing:
        run._directory(capture_dir)
    intent = dict(
        settings=geo.digest(config).hex(),
        snapshot=snap.binding_sha256,
        count=count,
        role="PARTITIONED_SYNTHETIC_FINAL",
        width=WIDTH,
        window=config["window"],
    )
    closed = (root / "closed.json").exists()
    if writing and not (root / "intent.json").exists():
        check(not closed and not any(capture_dir.iterdir()), "LOST_CAMPAIGN_INTENT")
        if not (root / "dispatch.log").exists():
            os.close(run._create(root / "dispatch.log", os.O_EXCL))
            run._fsync_dir(root)
        check(not snapshot.read_checked(root, "dispatch.log"), "LOST_CAMPAIGN_INTENT")
    intent_sha = record(root, "intent.json", intent, writing and not closed)
    campaign = bytes.fromhex(intent_sha)
    db.execute(
        "create table answers(q blob primary key,e blob unique,body blob,sha blob) without rowid"
    )
    parts: list[str] = []
    features = 0
    cursor = db.execute("select q,payload from cores order by q")
    locked = closed or (capture_dir / "closure.json").exists()
    check(not (root / "files").exists() or closed, "MISSING_MERGE")
    check(not (capture_dir / "files").exists() or locked, "MISSING_CLOSURE")
    reserved = snapshot.read_checked(root, "dispatch.log")
    started, remainder = divmod(len(reserved), 32)
    check(not remainder and started <= (count + WIDTH - 1) // WIDTH, "DISPATCH_LOG")
    expected_names = {
        f"{i:06d}.{ext}"
        for i in range(started)
        for ext in ("json", "parquet", "started")
    }
    actual_names = {p.name for p in capture_dir.iterdir() if p.name[0].isdigit()}
    check(actual_names == expected_names, "UNSETTLED_PARTITION_NO_REDISPATCH")

    def high_water(n: int) -> bytes:
        return b"".join(
            bytes.fromhex(run._sha(capture_dir / f"{i:06d}.started")) for i in range(n)
        )

    check(reserved == high_water(started), "DISPATCH_LOG")
    while batch := list(islice(cursor, WIDTH)):
        pin, n = _partition(
            root,
            db,
            profile,
            kind,
            campaign,
            len(parts),
            batch,
            writing and not locked and len(parts) >= started,
            hit,
        )
        parts.append(pin)
        features += n
    expected = {
        f"{i:06d}." + ext
        for i in range(len(parts))
        for ext in ("json", "parquet", "started")
    }
    check(
        {p.name for p in capture_dir.iterdir() if p.name[0].isdigit()} == expected,
        "PARTITION_INVENTORY",
    )
    fetch = _lookup(db)
    work = Lookup(db, fetch, lambda answer: answer[0])
    outcomes = Lookup(db, fetch, lambda answer: answer[1])
    check(len(work) == count, "MISSING_EXECUTION")
    ledger = high_water(len(parts))
    check(ledger == snapshot.read_checked(root, "dispatch.log"), "DISPATCH_LOG")
    closure = dict(
        dispatch_sha256=geo.sha(ledger).hex(),
        campaign=intent_sha,
        partitions=parts,
        requests=count,
        features=features,
    )
    stamp = record(root, "capture/closure.json", closure, writing and not closed)
    hit("captured")
    sources, summary = _maps(
        capture_dir, snap, work, outcomes, writing and not closed, hit
    )
    summary.update(candidate_rows=features, partitions=len(parts))
    projection = dict(
        version=VERSION,
        response_origin=capture.FIXTURE_ORIGIN,
        closure=stamp,
        sources=geo.digest(sources).hex(),
    )
    projection["projection_id"] = geo.digest(projection).hex()
    record(root, "closed.json", projection, writing and not closed)
    hit("merged")
    return artifact.Admitted(
        capture_dir,
        snap,
        projection,
        profile.binding(),
        closure,
        intent_sha,
        Lookup(db, fetch, lambda x: x[2]),
        Lookup(db, fetch, lambda x: list(x[1].candidates), execution=True),
        outcomes,
        work,
        sources,
        summary,
        {name: geo.digest(value).hex() for name, value in sources.items()},
    )
