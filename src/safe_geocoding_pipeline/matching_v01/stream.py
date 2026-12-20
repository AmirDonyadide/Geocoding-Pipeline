"""Disk-backed, full-occurrence checks and projection-wide point grouping."""

from __future__ import annotations

import hashlib
import sqlite3
from functools import lru_cache
from dataclasses import replace
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, closing
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ..delivery_v01.inputs import reject_holdout
from ..scoring_v01.policy import CandidateScore
from . import authority, boundary, spatial
from .engine import decide
from .model import (
    Authority,
    Occurrence,
    Feed,
    Geography,
    Packet,
    Receipt,
    Result,
    Row,
    check,
    decode,
    digest,
    encode,
    unpack,
    ref,
    Invalid,
    verify_contracts,
)


def aggregate(records: Iterable[Any]) -> bytes:
    h = hashlib.sha256()
    for r in records:
        h.update(digest(r))
    return h.digest()


def fingerprint(packet: Packet) -> tuple[bytes, bytes, bytes]:
    row = packet.row
    return (
        digest(row.source),
        digest((row.links, row.stage12_executions, row.reference_attempts, row.score)),
        digest(packet),
    )


def fixture_feed(
    factory: Callable[[], Iterable[Packet]], domain: str = "SYNTHETIC"
) -> Feed:
    """Pin the finite, independently generated expected fixture inventory.

    Only used by the small demo and tests. The streaming consumer takes an
    external Receipt, never an expectation calculated on its live input.
    """
    check(domain in ("SYNTHETIC", "DIAGNOSTIC"), "DOMAIN")
    planned = iter(factory())
    first = next(planned)
    binding = first.row.binding
    records = [(first.r, *fingerprint(first))]
    for item in planned:
        check(item.row.binding == binding, "MIXED_BINDING")
        records.append((item.r, *fingerprint(item)))
    records.sort()
    totals = [aggregate((r[0], r[n]) for r in records) for n in (1, 2, 3)]
    return Feed(Receipt(domain, dict(binding), len(records), *totals), factory)


def physical_key(c: CandidateScore) -> bytes:
    return digest(spatial.physical(spatial.coords(c)))


class GeographicIndex:
    """Projection-wide reuse and conflict checks shared by both checked readers."""

    def __init__(self, db: sqlite3.Connection) -> None:
        self.db = db
        # Temporary data spills to files so memory stays bounded. SQLite
        # places them under TMPDIR, which the caller must set to a private
        # directory. No statement needs a temporary sort (tested).
        db.executescript("""
        pragma cache_size=-4096;
        pragma temp_store=file;
        create table members(point blob, occurrence blob, exec blob, rank integer, target text,
            primary key(point,occurrence,exec,rank)) without rowid;
        create table groups(point blob primary key, blocked integer, size integer);
        create table definitions(gid blob, field text, value text,primary key(gid,field,value)) without rowid;
        create table quarantine(gid blob primary key);
        create table placements(target text, point blob, x real, y real, method text, entrance text, limit_m real, radius real, conflict integer,
           primary key(target,point)) without rowid;
        create table disputed(target text primary key);
        create index target_index on members(target,point);
        create index observations on members(point,exec,rank);
        create table observed(point blob, exec blob, rank integer, lo text, hi text, n integer,
           primary key(point,exec,rank)) without rowid;
        """)

    def finish(self) -> None:
        db = self.db
        db.execute("""insert or ignore into quarantine select gid from definitions
            group by gid,field having min(value)<>max(value)""")
        # A map-back to a rejected row isn't a second observation. Keep
        # incompatible positive targets even within a repeated execution.
        # Staged through a keyed table so both groupings read in key order
        # instead of sorting the population in temporary storage.
        db.execute("""insert into observed
          select point,exec,rank,min(nullif(target,'')),max(target),count(*)
          from members group by point,exec,rank""")
        db.execute("""insert into groups
          select point, coalesce(min(lo)<>max(hi),0) or
             (count(*)>1 and min(hi)=''),sum(n) from observed group by point""")
        self.check_positions()
        self.membership = aggregate(
            db.execute("select * from members order by point,occurrence,exec,rank")
        )
        db.commit()

    def check_positions(self) -> None:
        """Compare distinct placements for one target at a time, never across targets."""
        db = self.db
        db.execute("""insert into disputed select target from placements group by target
          having max(conflict) or min(entrance)<>max(entrance) or min(method)<>max(method)""")
        for (target,) in db.execute(
            "select target from placements group by target having count(*)>1"
        ):
            if self.incompatible(target):
                db.execute("insert or ignore into disputed values(?)", (target,))
        db.execute("""update groups set blocked=1 where point in
          (select point from disputed d join members m on m.target=d.target)""")

    def incompatible(self, target: str) -> bool:
        sql = "select point,x,y,limit_m,radius from placements where target=?"
        for point, x, y, limit, radius in self.db.execute(sql, (target,)):
            for _, u, v, other, bound in self.db.execute(
                sql + " and point>?", (target, point)
            ):
                distance = spatial.metres((x, y), (u, v))
                if (
                    limit is None
                    or other is None
                    or distance > min(limit, other)
                    or (
                        radius is not None
                        and bound is not None
                        and distance > radius + bound
                    )
                ):
                    return True
        return False

    def position(
        self, c: CandidateScore, g: Geography, target: str, epoch: str | None
    ) -> None:
        if not target or not g.exact_key or g.record != "OBSERVED":
            return
        x, y = spatial.physical(spatial.coords(c))
        errors, _ = spatial.point_test(c, g, epoch, {})
        conflict = bool(
            errors & {"SPATIAL_CONFLICT", "TARGET_AMBIGUOUS", "BOUNDARY_UNCERTAIN"}
        )
        u = g.uncertainty
        radius = u.metres if u and u.kind == "HARD_BOUND" else None
        ctl = g.controls[0] if g.controls else None
        entrance = next((name for ctrl in g.controls for name in ctrl.entrances), None)
        tolerance = spatial.pair_allowance(g, errors)
        self.db.execute(
            """insert into placements values(?,?,?,?,?,?,?,?,?)
            on conflict(target,point) do update set
            conflict=conflict or excluded.conflict or coalesce(method<>excluded.method,0) or coalesce(entrance<>excluded.entrance,0),
            method=coalesce(method,excluded.method),entrance=coalesce(entrance,excluded.entrance),
            limit_m=min(limit_m,excluded.limit_m),
            radius=coalesce(min(radius,excluded.radius),radius,excluded.radius)""",
            (
                target,
                physical_key(c),
                x,
                y,
                ctl.method if ctl else None,
                entrance,
                tolerance,
                radius,
                conflict,
            ),
        )

    def quarantined(self, c: CandidateScore) -> bool:
        gid = authority.gid_key(c)
        return bool(
            gid
            and self.db.execute(
                "select 1 from quarantine where gid=?", (digest(gid),)
            ).fetchone()
        )

    def index_candidates(
        self, r: Occurrence, candidates: Iterable[CandidateScore], facts: Authority
    ) -> None:
        db = self.db
        lookup = dict(facts.by_feature)
        for c in candidates:
            geo = lookup.get(c.key, Geography())
            gid = authority.gid_key(c)
            if gid:
                db.executemany(
                    "insert or ignore into definitions values(?,?,?)",
                    (
                        (digest(gid), field, value)
                        for field, value in authority.defining(c, geo).items()
                    ),
                )
            target = spatial.reuse_key(c, geo)
            self.position(c, geo, target, facts.epoch)
            db.execute(
                "insert into members values(?,?,?,?,?)",
                (physical_key(c), encode(r), *c.key, target),
            )

    def reuse(self, c: CandidateScore) -> tuple[bool, Row]:
        point = physical_key(c)
        (blocked,) = self.db.execute(
            "select blocked from groups where point=?", (point,)
        ).fetchone()
        return bool(blocked), ref(self.membership, "reuse", (point,))


class Inventory(GeographicIndex):
    def __init__(self, db: sqlite3.Connection, feed: Feed) -> None:
        super().__init__(db)
        self.expected = feed.expected
        self.project = lru_cache(maxsize=8)(boundary.project)
        check(
            self.expected.domain in ("SYNTHETIC", "DIAGNOSTIC")
            and self.expected.count > 0,
            "DOMAIN",
        )
        boundary.check_binding(self.expected.binding)
        db.executescript("""
        pragma cache_size=-4096;
        pragma temp_store=file;
        create table files(name text primary key, hash blob not null);
        create table packets(name text, n text, sid blob, source blob, score blob, hash blob, body blob,
          primary key(name,n)) without rowid;
        create table requests(q blob primary key,e blob unique, outcome blob not null);
        create table raw(q blob primary key, body blob);
        """)
        self.originals: dict[tuple[str, int, bytes], bytes] = {}
        count = 0
        for item in feed.rows():
            self.add(item)
            count += 1
        check(count == self.expected.count, "INCOMPLETE_STREAM")
        if "fictional_geography" in self.expected.binding:
            check(
                self.expected.domain == "SYNTHETIC"
                and len(self.originals) == count
                and aggregate(sorted(self.originals.items())).hex()
                == self.expected.binding["fictional_geography"]["original"],
                "ORIGINAL_INVENTORY",
            )
        totals = []
        for field in ("source", "score", "hash"):
            totals.append(
                aggregate(
                    ((name, int(n), sid), value)
                    for name, n, sid, value in db.execute(
                        f"select name,n,sid,{field} from packets order by name,n"
                    )
                )
            )
        check(
            totals
            == [
                self.expected.source_digest,
                self.expected.score_digest,
                self.expected.input_digest,
            ],
            "INVENTORY_MISMATCH",
        )
        self.project.cache_clear()
        self.finish()

    def add(self, item: Packet) -> None:
        prior = boundary.validate(item, self.expected.binding, self.project)
        if prior is not None:
            check(len(self.originals) < 100, "EXPERIMENT_SIZE")
            self.originals[item.r] = prior
        authority.validate(item)
        row = item.row
        name, n, sid = item.r
        reject_holdout(Path(name))
        db = self.db
        file_hash = row.source["source_file_sha256"]
        db.execute("insert or ignore into files values(?,?)", (name, file_hash))
        check(
            db.execute("select hash from files where name=?", (name,)).fetchone()
            == (file_hash,),
            "FILE_CHANGED",
        )
        source, score, record = fingerprint(item)
        db.execute(
            "insert into packets values(?,?,?,?,?,?,?)",
            (
                name,
                f"{n:020d}",
                sid,
                source,
                score,
                record,
                encode(replace(item, raw={q: b"" for q in item.raw})),
            ),
        )
        for semantic, body in item.raw.items():
            db.execute("insert or ignore into raw values(?,?)", (semantic, body))
        seen = set()
        for link in row.links:
            q = link["query_semantic_id"]
            if q is None or q in seen:
                continue
            seen.add(q)
            e = link["request_execution_id"]
            payload = digest((link["processing_status"], row.stage12_executions.get(q)))
            db.execute("insert or ignore into requests values(?,?,?)", (q, e, payload))
            check(
                db.execute("select e,outcome from requests where q=?", (q,)).fetchone()
                == (e, payload),
                "SHARED_EXECUTION",
            )
        self.index_candidates(item.r, row.score.candidates, item.authority)

    def restore(self, body: bytes, expected: bytes) -> Packet:
        try:
            item = decode(body)
        except (ValueError, TypeError, KeyError, IndexError) as exc:
            raise Invalid("SPILL_CHANGED") from exc
        raw = {}
        for q in item.raw:
            row = self.db.execute("select body from raw where q=?", (q,)).fetchone()
            check(row, "RAW_SPILL")
            raw[q] = row[0]
        item = replace(item, raw=raw)
        check(digest(item) == expected, "SPILL_CHANGED")
        return item

    def rows(self) -> Iterator[tuple[int, Packet]]:
        for ordinal, (name,) in enumerate(
            self.db.execute("select name from files order by name")
        ):
            for body, expected in self.db.execute(
                "select body,hash from packets where name=? order by n", (name,)
            ):
                yield ordinal, self.restore(body, expected)

    def results(self) -> Iterator[tuple[int, Result]]:
        for ordinal, p in self.rows():
            yield (
                ordinal,
                decide(
                    p,
                    self.expected.domain,
                    self.reuse,
                    self.expected.input_digest,
                    self.expected.score_digest,
                    self.quarantined,
                ),
            )

    def resolve(self, reference: Row) -> Iterator[Row]:
        """Resolve a typed assessment Ref against the verified spool, without file lookups."""
        import json

        values = json.loads(reference["key"])
        relation = reference["relation"]
        if relation == "reuse":
            point = bytes.fromhex(values[0])
            check(reference == ref(self.membership, "reuse", (point,)), "GROUP_REF")
            found = False
            for occurrence, execution, rank, target in self.db.execute(
                "select occurrence,exec,rank,target from members where point=? order by occurrence,exec,rank",
                (point,),
            ):
                found = True
                yield dict(
                    occurrence=unpack(json.loads(occurrence)),
                    request_execution_id=execution,
                    pelias_rank=rank,
                    target=target,
                )
            check(found, "MISSING_GROUP")
            return
        check(relation in ("authority", "score"), "REF_RELATION")
        name, number, sid, execution, rank = values
        result = self.db.execute(
            "select body,hash from packets where name=? and n=? and sid=?",
            (name, f"{int(number):020d}", bytes.fromhex(sid)),
        ).fetchone()
        check(result, "MISSING_PACKET")
        p = self.restore(*result)
        asset = (
            self.expected.input_digest
            if relation == "authority"
            else self.expected.score_digest
        )
        key = (bytes.fromhex(execution), int(rank))
        check(reference == ref(asset, relation, (*p.r, *key)), "REF_BINDING")
        matches = [c for c in p.row.score.candidates if c.key == key]
        check(len(matches) == 1, "MISSING_CANDIDATE")
        yield dict(
            occurrence=p.r,
            key=key,
            record=p.authority if relation == "authority" else matches[0],
        )

    def views(self) -> Iterator[tuple[str, Row]]:
        for _, p in self.rows():
            yield from boundary.views(p)
            for c in p.row.score.candidates:
                yield (
                    "reuse",
                    dict(
                        occurrence=p.r,
                        key=c.key,
                        group=self.reuse(c)[1],
                        blocked=self.reuse(c)[0],
                    ),
                )


@contextmanager
def admitted(feed: Feed, scratch: Path) -> Iterator[Inventory]:
    verify_contracts()
    reject_holdout(scratch)
    reject_holdout(scratch.resolve())
    feed.protect(scratch)
    with TemporaryDirectory(dir=scratch) as root:
        path = Path(root) / "inventory.sqlite"
        from ..preprocessing.stages import s12_storage as storage

        storage.write(path, b"")
        with closing(sqlite3.connect(path)) as db:
            yield Inventory(db, feed)
