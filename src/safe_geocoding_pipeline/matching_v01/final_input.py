"""Cross-window checks and a synthetic handoff from independently reopened scores.

The registered Stage 12A catalogue and live execution guard remain outside
this consumer. Every scoring traversal checks its own publication originals.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from collections.abc import Callable, Iterator
from contextlib import ExitStack, closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from ..preprocessing.stages import s12_b2_contract as b2
from . import boundary
from .model import Feed, Packet, Receipt, Row, check, digest

if TYPE_CHECKING:
    from ..scoring_v01.registered import VerifiedScores

OWNER = "61472f4bb860e2956e69a4b468e61e4b5ae887e33625b46d17748b639ca07eb3"
COMPLETION = "2cb6c1a2302a6598b8f0f8f1ee753fd0e10b2f72881e983b135cf43c7971a910"
DEVELOPMENT = (OWNER, COMPLETION, 35_000, 105_805)


@dataclass(frozen=True)
class FinalInput:
    """Expected pins for a fully drained R × K projection, including empty R."""

    scope: str
    population: tuple[str, str, int, int]
    publication: bytes
    evidence: bytes
    capabilities: bytes

    def verify(self, receipt: Receipt, requests: int, capabilities: Row) -> None:
        if self.scope != b2.SYNTHETIC:
            check(self.population == DEVELOPMENT, "ACCEPTED_12A_REQUIRED")
            check(False, "DEVELOPMENT_READER_DISABLED")
        b = receipt.binding
        check(
            receipt.domain == "SYNTHETIC" and b["projection_kind"] != boundary.FIXTURE,
            "B2_FINAL_ONLY",
        )
        boundary.check_binding(b)
        check(
            self.population
            == (
                b["catalog_sha256"],
                b["lineage_binding_sha256"],
                receipt.count,
                requests,
            )
            and 0 < receipt.count <= 100
            and 0 < requests <= 8,
            "INCOMPLETE_POPULATION",
        )
        check(
            digest(b) == self.publication and digest(receipt) == self.evidence,
            "FINAL_OR_WINDOW_CHANGED",
        )
        check(
            bool(capabilities) and digest(capabilities) == self.capabilities,
            "CAPABILITY_MISMATCH",
        )


def _receipt(
    factory: Callable[[], Iterator[Packet]], counts: Row, scratch: Path
) -> Receipt:
    """Drain independently verified scoring through a disk-backed occurrence join.

    When counts carry the Stage 13 handoff totals, the source rows and scores
    received here must reproduce them exactly.
    """
    from . import stream
    from ..preprocessing.stages import s12_storage as storage
    from ..scoring_v01.registered import handoff_totals, occurrence_digests

    handoff_keys = ("occurrence_sources_sha256", "occurrence_scores_sha256")
    handoff = any(k in counts for k in handoff_keys)
    check(
        not handoff or all(k in counts for k in handoff_keys), "STAGE13_HANDOFF_TOTALS"
    )

    storage.private_directory(scratch)
    with TemporaryDirectory(prefix="stage14-inventory-", dir=scratch) as temporary:
        path = Path(temporary) / "inventory.sqlite"
        # Create with private permissions before SQLite opens the existing file.
        storage.write(path, b"")
        with closing(sqlite3.connect(path)) as db:
            # Temporary structures stay in memory so nothing outside the
            # controlled scratch is written; every query uses a key (tested).
            db.executescript("""
                pragma cache_size=-4096; pragma temp_store=memory;""")
            check(db.execute("pragma temp_store").fetchone() == (2,), "TEMP_STORE")
            db.executescript("""
                create table occurrences(name text,n text,sid blob,source blob,score blob,packet blob,
                    source13 blob,score13 blob,primary key(name,n)) without rowid;
                create table requests(q blob primary key) without rowid;
                create table candidates(e blob,rank integer,primary key(e,rank)) without rowid;
            """)
            binding: Row | None = None
            sources = associations = 0
            with ExitStack() as cleanup:
                packets = factory()
                close = getattr(packets, "close", None)
                if close is not None:
                    cleanup.callback(close)
                for packet in packets:
                    if binding is None:
                        binding = dict(packet.row.binding)
                        boundary.check_binding(binding)
                    check(packet.row.binding == binding, "MIXED_BINDING")
                    boundary.validate(packet, binding)
                    name, ordinal, stable = packet.r
                    source13 = score13 = None
                    if handoff:
                        key, source13, score13 = occurrence_digests(packet.row)
                        check(key == packet.r, "STAGE13_HANDOFF_KEY")
                    db.execute(
                        "insert into occurrences values(?,?,?,?,?,?,?,?)",
                        (
                            name,
                            f"{ordinal:020d}",
                            stable,
                            *stream.fingerprint(packet),
                            source13,
                            score13,
                        ),
                    )
                    for link in packet.row.links:
                        if link["query_semantic_id"] is not None:
                            db.execute(
                                "insert or ignore into requests values(?)",
                                (link["query_semantic_id"],),
                            )
                    for candidate in packet.row.score.candidates:
                        db.execute(
                            "insert or ignore into candidates values(?,?)",
                            candidate.key,
                        )
                    sources += 1
                    associations += len(packet.row.score.candidates)
            check(binding is not None and sources > 0, "INCOMPLETE_POPULATION")
            assert binding is not None
            check(
                sources == counts["sources"]
                and associations == counts["associations"]
                and db.execute("select count(*) from requests").fetchone()[0]
                == counts["requests"]
                and db.execute("select count(*) from candidates").fetchone()[0]
                == counts["candidates"],
                "INCOMPLETE_POPULATION",
            )
            totals = [
                stream.aggregate(
                    ((name, int(n), sid), value)
                    for name, n, sid, value in db.execute(
                        f"select name,n,sid,{field} from occurrences order by name,n"
                    )
                )
                for field in ("source", "score", "packet")
            ]
            if handoff:
                received = handoff_totals(
                    ((name, int(n), sid), source13, score13)
                    for name, n, sid, source13, score13 in db.execute(
                        "select name,n,sid,source13,score13 from occurrences order by name,n"
                    )
                )
                check(
                    all(received[k] == counts[k] for k in received),
                    "STAGE13_HANDOFF_MISMATCH",
                )
            return Receipt("SYNTHETIC", binding, sources, *totals)


def registered_feed(scores: VerifiedScores, scratch: Path) -> Feed:
    """Bind Stage 14 to a reopened Stage 13 publication with its original B2 evidence.

    Every traversal repeats the verified scoring reader and its terminal checks.
    Real admission stays at the upstream reader's closed site boundary.
    """
    from ..delivery_v01.inputs import reject_holdout
    from ..scoring_v01.registered import VerifiedScores
    from ..preprocessing.stages import s12_storage as storage

    # Refuse a holdout location before anything is created or admitted.
    reject_holdout(scratch)
    check(isinstance(scores, VerifiedScores), "VERIFIED_SCORES_REQUIRED")
    check(len(bytes.fromhex(scores.sha256)) == 32, "STAGE13_PUBLICATION")
    check(scores.manifest["population_scope"] == b2.SYNTHETIC, "SYNTHETIC_ONLY")
    scores.projection.admit()
    originals = (scores.root.resolve(), *scores.projection.originals())
    check(
        scratch.resolve() == scratch
        and all(not scratch.is_relative_to(root) for root in originals),
        "INPUT_OVERLAP",
    )
    check(
        all(
            k in scores.manifest
            for k in ("occurrence_sources_sha256", "occurrence_scores_sha256")
        ),
        "STAGE13_HANDOFF_TOTALS",
    )
    storage.reserve(scratch)
    pin = scores.sha256

    def packets() -> Iterator[Packet]:
        check(scores.sha256 == pin, "STAGE13_PUBLICATION_CHANGED")
        with TemporaryDirectory(prefix="stage14-source-", dir=scratch) as temporary:
            with ExitStack() as cleanup:
                rows = scores.rows(Path(temporary) / "scores")
                cleanup.callback(getattr(rows, "close", lambda: None))
                projection = scores.projection
                attached = boundary.attach_b2(
                    projection.reader,
                    rows,
                    projection.lineage,
                    projection.expected_n_decision_sha256,
                )
                cleanup.callback(getattr(attached, "close", lambda: None))
                for _, packet in attached:
                    row = replace(
                        packet.row,
                        binding={
                            **packet.row.binding,
                            "stage13_publication_sha256": pin,
                        },
                    )
                    yield boundary.bind(
                        row, packet.raw, packet.anchors, packet.authority
                    )
        check(scores.sha256 == pin, "STAGE13_PUBLICATION_CHANGED")

    expected = _receipt(packets, scores.manifest, scratch)
    return Feed(expected, packets, originals)
