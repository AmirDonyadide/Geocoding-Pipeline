"""Externally pinned B2 evidence, score publication and streaming replay.

Only the invented full-line projection is executable locally. No path, digest
or successful replay can issue protected input permission or a site release.
"""

from __future__ import annotations

from collections.abc import Generator, Iterable, Iterator, Mapping
from itertools import chain
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
from typing import Any, BinaryIO

from ..delivery_v01.inputs import DeliveryError, Row, reject_holdout
from ..execution_policy import require_goethe_nhr_slurm
from ..preprocessing.stages import s12_b2_contract as b2
from ..preprocessing.stages import s12_b2_publication as publication
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages.s01_identity import stable_source_row_id_v1
from ..preprocessing.stages.s02_harmonization import (
    NATIVE_ADDRESS_COLUMNS,
    STANDARD_ADDRESS_COLUMNS,
)
from ..preprocessing.stages.s10_query_input import AcceptedInputs
from ..preprocessing.stages.s11_semantic_input import Inputs
from ..preprocessing.stages.s12_b2_evidence import Records
from ..preprocessing.stages.s12_b2_lineage import LineageProjection
from . import controlled_input, development, policy, source_trace

VERSION = "stage13_registered_occurrences_v2"
MAX_FRAME = 16 * 1024 * 1024


def _check(ok: object, reason: str) -> None:
    if not ok:
        raise DeliveryError("STAGE13_REGISTERED_" + reason)


def _anchors(value: object) -> Iterator[str]:
    """Every approved publication root recorded anywhere in an input binding."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            if key == "approved_anchor" and isinstance(item, str):
                yield item
            else:
                yield from _anchors(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _anchors(item)


@dataclass(frozen=True)
class FinalProjection:
    """Inputs from an independently checked B2 final reader and external pins."""

    reader: publication.ArtifactReader
    lineage: LineageProjection
    stage10: Inputs
    stage10_root: Path
    stage11_root: Path
    records: Records
    expected_n_decision_sha256: str
    expected_manifest_sha256: str
    expected_profile_sha256: str
    expected_limit: int
    handoff_pins: controlled_input.FinalHandoffPins | None = None

    @classmethod
    def from_handoff(
        cls,
        *,
        pins: controlled_input.FinalHandoffPins,
        reader: publication.ArtifactReader,
        lineage: LineageProjection,
        stage10: Inputs,
        stage10_root: Path,
        stage11_root: Path,
        records: Records,
    ) -> FinalProjection:
        """Bind supplied external pins without opening any additional input.

        DEVELOPMENT remains closed even with complete pins and a passing site
        guard. Synthetic callers still use the full scientific B2 reopener.
        """
        if pins.final.population_scope == b2.DEVELOPMENT:
            controlled_input.pre_admit_controlled_input(pins.final)
        pins.validate()
        projection = cls(
            reader,
            lineage,
            stage10,
            stage10_root,
            stage11_root,
            records,
            pins.final.n_decision_sha256,
            pins.final.manifest_sha256,
            pins.final.profile_sha256,
            pins.final.result_limit,
            pins,
        )
        projection.admit()
        return projection

    def originals(self) -> tuple[Path, ...]:
        """Every immutable input root, plus individually pinned relations.

        Accepted Stage 6, Stage 9 and public-pack roots are kept only as
        approved anchors in the binding, so add those. A sibling inside an
        accepted run is then refused. Synthetic bindings carry no anchors.
        """
        accepted = self.lineage.accepted
        roots = (
            self.reader.root,
            self.reader.catalog.path,
            self.records.root,
            self.stage10_root,
            self.stage11_root,
            accepted.stage08.root,
            *self.stage10.hypotheses,
            *self.stage10.decisions,
            *(p for group in accepted.paths.values() for p in group),
            *(Path(a) for a in _anchors(accepted.binding)),
        )
        return tuple(dict.fromkeys(path.resolve() for path in roots))

    def admit(self) -> None:
        reader = self.reader
        manifest = reader.manifest
        if manifest["population_scope"] == b2.DEVELOPMENT:
            require_goethe_nhr_slurm("stage13_registered_input")
            raise DeliveryError("STAGE13_DEVELOPMENT_RELEASE_UNISSUED")
        _check(
            manifest["population_scope"] == b2.SYNTHETIC
            and reader.catalog.binding["population_scope"] == b2.SYNTHETIC
            and self.lineage.population_scope == b2.SYNTHETIC
            and type(self.lineage.accepted) is AcceptedInputs
            and self.lineage.accepted.binding == {"SYNTHETIC_ONLY": True}
            and self.stage10.binding.get("binding_version") == "SYNTHETIC_ONLY",
            "SCOPE",
        )
        _check(manifest["kind"] == b2.SYNTHETIC + "_" + publication.FINAL, "FINAL_ONLY")
        binding = manifest["publication_bindings"]
        for pin in (
            self.expected_manifest_sha256,
            self.expected_n_decision_sha256,
            self.expected_profile_sha256,
        ):
            b2.validate_type(pin, "D")
        _check(
            reader.expected_hash.hex() == self.expected_manifest_sha256
            and binding["owner_freeze_sha256"] == self.expected_n_decision_sha256
            and binding["profile_sha256"] == self.expected_profile_sha256
            and type(self.expected_limit) is int
            and reader.observation.size == self.expected_limit
            and manifest["planned"]
            == manifest["completed"]
            == reader.catalog.binding["semantic_count"]
            and manifest["failures"] == manifest["unprocessed"] == 0,
            "FINAL_PINS",
        )
        final_pins = controlled_input.FinalMetadataPins(
            b2.SYNTHETIC,
            self.expected_manifest_sha256,
            self.expected_n_decision_sha256,
            self.expected_profile_sha256,
            self.expected_limit,
        )
        if self.handoff_pins is not None:
            self.handoff_pins.verify(
                final_pins,
                catalog_sha256=reader.catalog.file_sha256,
                lineage_binding_sha256=self.lineage.binding_sha256,
            )
        controlled_input.validate_final_metadata(
            final_pins,
            manifest=manifest,
            observed_manifest_sha256=reader.expected_hash.hex(),
            catalog_binding=reader.catalog.binding,
            lineage_scope=self.lineage.population_scope,
            lineage_binding=self.lineage.binding,
            lineage_binding_sha256=self.lineage.binding_sha256,
            observed_limit=reader.observation.size,
        )
        _check(
            hashlib.sha256(
                (
                    Path(__file__).resolve().parents[3]
                    / "docs/stages/STAGE13_SCORING_CONTRACT.md"
                ).read_bytes()
            ).hexdigest()
            == policy.CONTRACT_SHA256,
            "SCORING_CONTRACT",
        )

    def stream(
        self, scratch: Path
    ) -> Generator[tuple[development.DevelopmentRow, Row]]:
        """Fully drain both the scientific reader and its original-line join."""
        self.admit()
        from . import trace_join

        scored = development.score_development_fixture(
            self.reader,
            lineage=self.lineage,
            stage10=self.stage10,
            stage10_root=self.stage10_root,
            stage11_root=self.stage11_root,
            records=self.records,
            expected_n_decision_sha256=self.expected_n_decision_sha256,
            scratch=scratch / "score",
        )
        with closing(scored):
            # Run upstream path, scope, physical binding and publication checks
            # before opening an additional view over the full original lines.
            first = next(scored, None)
            _check(first is not None, "EMPTY_POPULATION")
            assert first is not None
            yield from trace_join.attach(
                self.lineage, chain((first,), scored), scratch / "trace"
            )
        self.admit()


@dataclass(frozen=True)
class VerifiedScores:
    """Every traversal checks original scores and evidence through the last byte."""

    root: Path
    projection: FinalProjection
    sha256: str
    manifest: Row

    def rows(self, scratch: Path) -> Iterator[development.DevelopmentRow]:
        self.projection.admit()
        _check(b2.digest(self.manifest) == self.sha256, "MANIFEST_PIN")
        _paths(self.root, scratch, self.projection)
        yield from _replay(self, scratch, sealed=True)

    def review_addresses(self, scratch: Path) -> dict[tuple[Key, bytes, bytes], Row]:
        """Release only address fields after a complete, verified synthetic replay."""
        self.projection.admit()
        _check(b2.digest(self.manifest) == self.sha256, "MANIFEST_PIN")
        _paths(self.root, scratch, self.projection)
        addresses: dict[tuple[Key, bytes, bytes], Row] = {}
        for _ in _replay(self, scratch, sealed=True, addresses=addresses):
            pass
        return addresses


def _paths(root: Path, scratch: Path, projection: FinalProjection) -> None:
    originals = projection.originals()
    for path in (root, scratch):
        reject_holdout(path)
        _check(path.is_absolute() and path.resolve() == path, "CANONICAL_PATH")
        _check(
            all(
                not path.is_relative_to(src) and not src.is_relative_to(path)
                for src in originals
            ),
            "INPUT_OVERLAP",
        )
        storage.private_directory(path.parent)
    _check(
        not (root.is_relative_to(scratch) or scratch.is_relative_to(root)), "OVERLAP"
    )


def _default(value: Any) -> str:
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(type(value).__name__)


def _frame(record: Row) -> bytes:
    raw = (
        json.dumps(
            record,
            default=_default,
            sort_keys=True,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode()
        + b"\n"
    )
    _check(len(raw) <= MAX_FRAME, "FRAME_LIMIT")
    return raw


def _frames(row: development.DevelopmentRow, dossier: Row) -> Iterator[bytes]:
    """Emit one source, then its role traces, family links and ranked hits."""
    source = row.source
    key = [
        source["source_file"],
        source["source_logical_record_number"],
        source["stable_source_row_id_v1"],
    ]
    _check(
        stable_source_row_id_v1(source["source_file_sha256"], key[1]) == key[2],
        "SOURCE_ID",
    )

    def record(kind: str, **content: Any) -> bytes:
        return _frame(dict(occurrence_key=key, kind=kind, **content))

    status = (
        "CANDIDATES_RETURNED"
        if row.score.candidates
        else "NO_RETURNED_RESULT"
        if row.stage12_executions
        else "NO_ELIGIBLE_QUERY"
    )
    yield record(
        "source", source=source, original=dossier["original_lines"], status=status
    )
    for role in dossier["representations"]:
        yield record(
            "representation",
            **{k: v for k, v in role.items() if k != "component_traces"},
        )
        for trace in role["component_traces"]:
            yield record("component", trace=trace)
    for link in row.links:
        yield record(
            "family",
            decision={**link, "upstream_channels": tuple(link["upstream_channels"])},
        )
    for attempt in row.reference_attempts:
        yield record("reference", attempt=attempt)
    for q, execution in sorted(row.stage12_executions.items()):
        yield record("execution", semantic=q, execution=execution)
    for position, candidate in enumerate(row.score.candidates, 1):
        yield record(
            "candidate", position=position, score=candidate.score, **asdict(candidate)
        )
    yield record(
        "summary", convergence=row.score.convergence, agreements=row.score.agreements
    )


Key = tuple[str, int, bytes]


def occurrence_digests(row: development.DevelopmentRow) -> tuple[Key, bytes, bytes]:
    """Full occurrence key with digests of its source row and its score.

    Stage 13 records sorted totals of these at publication. Stage 14 recomputes
    them from the packets it receives, so a source value or score changed by
    the Stage 14 boundary fails the handoff instead of passing silently. Links,
    executions and reference attempts are outside these totals.
    """
    source = row.source
    key = (
        source["source_file"],
        source["source_logical_record_number"],
        source["stable_source_row_id_v1"],
    )
    # One frame per candidate, as in the published records, so a large pool
    # cannot exceed the frame limit.
    score = hashlib.sha256()
    for candidate in row.score.candidates:
        score.update(_frame(asdict(candidate)))
    score.update(
        _frame(dict(convergence=row.score.convergence, agreements=row.score.agreements))
    )
    return key, hashlib.sha256(_frame(source)).digest(), score.digest()


def handoff_totals(ordered: Iterable[tuple[Key, bytes, bytes]]) -> Row:
    """Totals over occurrences in (file, record number, stable ID) order."""
    sources, scores = hashlib.sha256(), hashlib.sha256()
    previous: Key | None = None
    for key, source, score in ordered:
        _check(previous is None or previous < key, "HANDOFF_ORDER")
        previous = key
        frame = _frame(dict(file=key[0], n=key[1], sid=key[2]))
        sources.update(hashlib.sha256(frame + source).digest())
        scores.update(hashlib.sha256(frame + score).digest())
    return dict(
        occurrence_sources_sha256=sources.hexdigest(),
        occurrence_scores_sha256=scores.hexdigest(),
    )


class _Inventory:
    """SQLite stores one fingerprint per request and occurrence, independent of fanout."""

    def __init__(self, path: Path) -> None:
        storage.write(path, b"")
        self.db = sqlite3.connect(path)
        # Temporary structures stay in memory so nothing outside the
        # controlled scratch is written; every query uses a key (tested).
        self.db.executescript("""
            pragma temp_store=memory;
            pragma cache_size=-2048;""")
        _check(self.db.execute("pragma temp_store").fetchone() == (2,), "TEMP_STORE")
        self.db.executescript("""
            create table requests(q blob primary key, execution text unique,
                fingerprint blob, hits integer) without rowid;
            create table sources(file text, n text, sid blob, source blob,
                score blob, primary key(file,n)) without rowid;
        """)
        self.sources = self.associations = self.links = 0

    def add(self, row: development.DevelopmentRow) -> None:
        (file, n, sid), source_digest, score_digest = occurrence_digests(row)
        # Zero padding keeps text order equal to numeric record order.
        self.db.execute(
            "insert into sources values (?,?,?,?,?)",
            (file, f"{n:020d}", sid, source_digest, score_digest),
        )
        self.sources += 1
        self.associations += len(row.score.candidates)
        self.links += len(row.links)
        seen = set()
        for link in row.links:
            q = link["query_semantic_id"]
            if q is not None:
                _check(
                    row.stage12_executions[q]["request_execution_id"]
                    == link["request_execution_id"].hex(),
                    "LINK",
                )
                seen.add(q)
        _check(seen == row.stage12_executions.keys(), "LINK_COVERAGE")
        hits: dict[bytes, dict[int, bytes]] = {q: {} for q in seen}
        for c in row.score.candidates:
            e, rank = c.key
            execution = row.stage12_executions[c.semantic_id]
            pool = hits[c.semantic_id]
            _check(
                e.hex() == execution["request_execution_id"]
                and c.feature["response_sha256"].hex() == execution["response_sha256"]
                and type(rank) is int
                and rank not in pool
                and 1 <= rank <= execution["candidate_count"],
                "RANK",
            )
            pool[rank] = hashlib.sha256(_frame(c.feature)).digest()
        for q, pool in hits.items():
            execution = row.stage12_executions[q]
            _check(len(pool) == execution["candidate_count"], "RANK_COVERAGE")
            event = execution["request_execution_id"]
            fingerprint = hashlib.sha256(
                _frame(execution) + b"".join(pool[k] for k in sorted(pool))
            ).digest()
            self.db.execute(
                "insert or ignore into requests values (?,?,?,?)",
                (q, event, fingerprint, len(pool)),
            )
            _check(
                self.db.execute(
                    "select execution,fingerprint from requests where q=?", (q,)
                ).fetchone()
                == (event, fingerprint),
                "SHARED_REQUEST",
            )

    def summary(self, projection: FinalProjection) -> Row:
        requests, candidates = self.db.execute(
            "select count(*),coalesce(sum(hits),0) from requests"
        ).fetchone()
        binding = projection.reader.catalog.binding
        _check(
            self.sources == binding["source_count"]
            and self.sources > 0
            and requests == binding["semantic_count"]
            and self.links == projection.stage10.population["decisions"],
            "POPULATION",
        )
        handoff = handoff_totals(
            ((file, int(n), sid), source, score)
            for file, n, sid, source, score in self.db.execute(
                "select file,n,sid,source,score from sources order by file,n"
            )
        )
        return dict(
            sources=self.sources,
            requests=requests,
            candidates=candidates,
            associations=self.associations,
            family_links=self.links,
            **handoff,
        )


def _identity(st: os.stat_result) -> tuple[int, ...]:
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


@contextmanager
def _data(root: Path, writing: bool) -> Iterator[BinaryIO]:
    path = root / "scores.jsonl"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL if writing else os.O_RDONLY
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(fd, "wb" if writing else "rb") as stream:
        before = os.fstat(stream.fileno())
        _check(
            stat.S_ISREG(before.st_mode)
            and before.st_nlink == 1
            and stat.S_IMODE(before.st_mode) == 0o600,
            "PRIVATE_FILE",
        )
        yield stream
        if writing:
            stream.flush()
            os.fsync(stream.fileno())
        else:
            _check(
                not stream.read(1)
                and _identity(before) == _identity(os.fstat(stream.fileno())),
                "DATA_CHANGED",
            )
        after = os.fstat(stream.fileno())
        _check(
            os.path.samestat(after, path.lstat()) and after.st_nlink == 1,
            "DATA_REPLACED",
        )


def _process(
    projection: FinalProjection,
    scratch: Path,
    stream: BinaryIO,
    manifest: Row,
    *,
    writing: bool,
    addresses: dict[tuple[Key, bytes, bytes], Row] | None = None,
) -> Iterator[development.DevelopmentRow]:
    storage.reserve(scratch)
    inventory = _Inventory(scratch / "index.sqlite")
    digest = hashlib.sha256()
    size = 0
    binding = None
    try:
        with closing(projection.stream(scratch)) as rows:
            for row, dossier in rows:
                if binding is None:
                    binding = dict(row.binding)
                _check(binding == row.binding, "MIXED_BINDING")
                inventory.add(row)
                for frame in _frames(row, dossier):
                    if writing:
                        stream.write(frame)
                    else:
                        _check(stream.read(len(frame)) == frame, "REPLAY_MISMATCH")
                    size += len(frame)
                    digest.update(frame)
                if addresses is not None:
                    original = dossier["original_lines"]
                    addresses[occurrence_digests(row)] = dict(
                        country=row.source["country_iso_code"],
                        postcode=row.source["postcode"],
                        locality=row.source["city"],
                        admin=row.source["region_in_country"],
                        standard_lines=[original[k] for k in STANDARD_ADDRESS_COLUMNS],
                        native_lines=[original[k] for k in NATIVE_ADDRESS_COLUMNS],
                    )
                yield row
        manifest.update(
            inventory.summary(projection),
            version=VERSION,
            population_scope=b2.SYNTHETIC,
            binding=binding,
            trace_version=source_trace.VERSION,
            contract_sha256=policy.CONTRACT_SHA256,
            score_version=policy.VERSION,
            bytes=size,
            sha256=digest.hexdigest(),
        )
    finally:
        inventory.db.close()


def _metadata(root: Path, expected: str, *, sealed: bool) -> Row:
    storage.private_directory(root)
    names = {"scores.jsonl", "manifest.json"}
    if sealed:
        names.add("_COMMITTED")
        _check(storage.read(root / "_COMMITTED", limit=0) == b"", "SEAL")
    _check(set(os.listdir(root)) == names, "INVENTORY")
    raw = storage.read(root / "manifest.json", limit=2**20)
    _check(hashlib.sha256(raw).hexdigest() == expected, "MANIFEST_PIN")
    return storage.metadata(raw)


def _replay(
    scores: VerifiedScores,
    scratch: Path,
    *,
    sealed: bool,
    addresses: dict[tuple[Key, bytes, bytes], Row] | None = None,
) -> Iterator[development.DevelopmentRow]:
    before = _metadata(scores.root, scores.sha256, sealed=sealed)
    rebuilt: Row = {}
    with _data(scores.root, False) as stream:
        yield from _process(
            scores.projection,
            scratch,
            stream,
            rebuilt,
            writing=False,
            addresses=addresses,
        )
    _check(
        before
        == rebuilt
        == scores.manifest
        == _metadata(scores.root, scores.sha256, sealed=sealed),
        "INVENTORY_CHANGED",
    )


def reopen(
    root: Path, projection: FinalProjection, expected_sha256: str, scratch: Path
) -> VerifiedScores:
    projection.admit()
    _paths(root, scratch, projection)
    scores = VerifiedScores(
        root, projection, expected_sha256, _metadata(root, expected_sha256, sealed=True)
    )
    for _ in scores.rows(scratch):
        pass
    return scores


def publish(root: Path, projection: FinalProjection, scratch: Path) -> str:
    """Publish only after independent regeneration from the original reader."""
    projection.admit()
    _paths(root, scratch, projection)
    storage.reserve(scratch)
    storage.reserve(root)
    manifest: Row = {}
    with _data(root, True) as stream:
        for _ in _process(
            projection, scratch / "writer", stream, manifest, writing=True
        ):
            pass
    storage.write(root / "manifest.json", b2.canonical(manifest))
    pin = b2.digest(manifest)
    scores = VerifiedScores(root, projection, pin, manifest)
    for _ in _replay(scores, scratch / "verify", sealed=False):
        pass
    storage.write(root / "_COMMITTED", b"")
    return pin
