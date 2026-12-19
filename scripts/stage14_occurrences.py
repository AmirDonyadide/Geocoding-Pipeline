"""Checked, finite synthetic join from B2 occurrences to S14.2 publication."""

# mypy: disallow-untyped-calls=False
from __future__ import annotations

import argparse
import fcntl
import json
import os
import resource
import shutil
import sys
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, BinaryIO

import pyarrow.parquet as pq
import pytest

from stage12_14_offline import workspace
import stage12_offline as original
from test_stage12_public_operations_v2 import offline
from safe_geocoding_pipeline.preprocessing.stages import s12_transport as transport
import stage13_handoff as hand
import stage13_offline as upstream
from safe_geocoding_pipeline.matching_v01 import (
    boundary,
    fixtures,
    model,
    publication,
    stream,
)
from safe_geocoding_pipeline.matching_v01.__main__ import synthetic
from safe_geocoding_pipeline.matching_v01.model import (
    Feed,
    Packet,
    Receipt,
    Row,
    check,
    sha,
)
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as storage
from safe_geocoding_pipeline.preprocessing.stages.s12_retrieval_contract import (
    canonical,
)
from safe_geocoding_pipeline.scoring_v01 import development

PINS = {
    "direct": (
        "5723e02b8a1c9e563267048086eddbaacfefc90c7752e517c62f12c572b59c9d",
        "05c42b61fd5a743fd6c597cbc77ac9b57f1116a1f0a2f412a3f4efacc0a0a25a",
    ),
    "reuse": (
        "f94bd11cdab740419c26c00acba85a15903c50c0115c782582e73e871e3ea786",
        "6281a21bf6adcfec2a85eda7d91cd49ebc2f31133ef6b7709a94915d06f9fa07",
    ),
}
CASES = (*PINS, "controls")


def timing(phase: str, started: float) -> None:
    print(
        json.dumps({"phase": phase, "seconds": round(time.monotonic() - started, 4)}),
        flush=True,
    )


class Batch:
    """Private replay buffer for the two pinned populations or the small control.

    Retain only fixed-length per-row commitments in memory. The prebound
    inventory is recomputed again by Stage 14 on every spool consumption.
    """

    def __init__(self, path: Path, count: int) -> None:
        self.path = path
        self.count = count
        self.binding: Row = {}
        self.hashes: dict[model.Occurrence, tuple[bytes, bytes, bytes]] = {}

    def add(self, dest: BinaryIO, item: Packet) -> None:
        check(
            len(self.hashes) < self.count and item.r not in self.hashes, "SOURCE_SPINE"
        )
        if not self.hashes:
            self.binding = dict(item.row.binding)
        check(self.binding == item.row.binding, "MIXED_BINDING")
        self.hashes[item.r] = stream.fingerprint(item)
        data = model.encode(item) + b"\n"
        check(len(data) <= hand.LIMIT and dest.write(data) == len(data), "PACKET_WRITE")

    def read(self) -> Iterator[Packet]:
        with self.path.open("rb") as f:
            for expected_r, expected_hash in self.hashes.items():
                data = f.readline(hand.LIMIT + 1)
                check(len(data) <= hand.LIMIT and data.endswith(b"\n"), "PACKET_LENGTH")
                item = model.decode(data)
                check(
                    item.r == expected_r and expected_hash == stream.fingerprint(item),
                    "PACKET_CHANGED",
                )
                yield item
            check(not f.read(1), "PACKET_EXTRA")

    def feed(self) -> Feed:
        check(len(self.hashes) == self.count > 0, "INCOMPLETE_OCCURRENCES")

        def column(i: int) -> bytes:
            return stream.aggregate((r, self.hashes[r][i]) for r in sorted(self.hashes))

        return Feed(
            Receipt(
                "SYNTHETIC", self.binding, self.count, column(0), column(1), column(2)
            ),
            self.read,
        )


def match_occurrence(
    source: BinaryIO, row: development.DevelopmentRow, representation: Row
) -> None:
    """Require byte parity with the complete original record, including tie explanations."""
    line = source.readline(hand.LIMIT + 1)
    check(
        len(line) <= hand.LIMIT
        and line == hand.encode(hand.occurrence(row, representation)),
        "OCCURRENCE_PARITY",
    )


def verified_batch(case: str, evidence: Path, scratch: Path) -> tuple[Feed, Row]:
    """One full old-runtime verification. Only release the typed replay after closure."""
    checkpoint, pin = PINS[case]
    size, _, _ = hand.CASES[checkpoint]
    root = evidence / "stage12-local-19.5k3xsAiJ" / f"final{size}"
    scores = evidence / "stage13-offline-20.JVxZDtlH" / f"scored{size}" / "artifact"
    publication.path_check(root)
    publication.path_check(scores)
    begin = time.monotonic()
    manifest, _ = hand.reopen(scores, checkpoint, pin)
    timing(case + " Stage 13 inventory", begin)
    batch = Batch(scratch / "verified.rows", size)
    score = development.score_development_fixture
    closed = False
    start = time.monotonic()

    def observe(reader: Any, **kw: Any) -> Iterator[development.DevelopmentRow]:
        nonlocal closed
        representations = upstream._lines(root, size)
        registry: Row = {}
        link = boundary.attach_b2(
            reader, score(reader, **kw), kw["lineage"], kw["expected_n_decision_sha256"]
        )
        with (
            os.fdopen(
                os.open(
                    scores / "occurrences.jsonl",
                    os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                ),
                "rb",
            ) as src,
            batch.path.open("xb") as dest,
        ):
            first = last = 0.0
            for row, item in link:
                if not first:
                    first = time.monotonic()
                check(row.binding == manifest["binding"], "ROW_PROFILE")
                match_occurrence(src, row, representations.pop(item.r[2]))
                for q, ex in row.stage12_executions.items():
                    key = q.hex()
                    if key not in registry:
                        registry[key] = dict(
                            core=reader.catalog.core(q), execution=ex, linked_rows=0
                        )
                    check(registry[key]["execution"] == ex, "SHARED_EXECUTION")
                    registry[key]["linked_rows"] += 1
                batch.add(dest, item)
                last = time.monotonic()
                yield row
            print(
                json.dumps(
                    {
                        "phase": case + " first through last typed row",
                        "seconds": round(last - first, 4),
                    }
                ),
                flush=True,
            )
            check(not src.read(1) and not representations, "OCCURRENCE_TOTALITY")
            check(
                hand.encode(registry)
                == storage.read(scores / "requests.json", limit=1 << 20),
                "REQUEST_PARITY",
            )
        closed = True

    def denied(*a: Any, **kw: Any) -> None:
        raise RuntimeError("OFFLINE_TRANSPORT_FORBIDDEN")

    setattr(original, "START", original.interval())
    with ExitStack() as stack:
        storage.private_directory(root / "points")
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, fd)
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        mp = stack.enter_context(pytest.MonkeyPatch.context())
        getattr(offline, "__wrapped__")(mp)
        mp.setattr(transport, "send", denied)
        # Observe the real scorer iterator without replacing any validation or
        # result. The original exporter still consumes the identical typed rows.
        mp.setattr(development, "score_development_fixture", observe)
        checked = original.run(
            argparse.Namespace(action="verify", pin=checkpoint), root, scratch, stack
        )
        check(closed and checked is not None, "UPSTREAM_NOT_DRAINED")
        assert checked is not None
        state, _, report = checked
        check(
            state["code"] == manifest["stage12_runtime"] == original.fingerprint(),
            "PRODUCER",
        )
        check(hand.encode(report) == hand.encode(manifest["counts"]), "CONSERVATION")
        check(hand.reopen(scores, checkpoint, pin)[0] == manifest, "UPSTREAM_CHANGED")
    timing(case + " verified Stage 12 and replayed Stage 13", start)
    return batch.feed(), dict(
        checkpoint=checkpoint, occurrences_sha256=pin, schema=hand.SCHEMA, counts=report
    )


def controls() -> Iterator[Packet]:
    registry = fixtures.walkthrough_registry()
    used = set()
    for packet in _walkthrough():
        facts = []
        for hit in packet.row.score.candidates:
            lookup = (hit.semantic_id, hit.key[1])
            if lookup in registry:
                facts.append((hit.key, registry[lookup]))
                used.add(lookup)
        authority = model.Authority(
            "DE", fixtures.EPOCH, tuple(facts), street_supplied=True
        )
        yield boundary.bind(packet.row, packet.raw, packet.anchors, authority)
    check(used == registry.keys(), "ORPHAN_SURVEY")


def _walkthrough() -> Iterator[Packet]:
    yield from synthetic()
    # Same exact source bytes as file 02, with a different filename.
    yield fixtures.make(
        (fixtures.Request(1, (fixtures.Feature(exact="unit1", controlled=True),)),),
        tag="walkthrough",
        name="15-identical-file.csv",
        provider="0002",
    )
    for i, feature in enumerate(
        (
            fixtures.Feature(
                gid="interpolated", record="INTERPOLATED", point=(13.0, 51.0)
            ),
            fixtures.Feature(
                gid="unsupported", fields="C", layer="country", point=(14.0, 51.0)
            ),
        ),
        13,
    ):
        yield fixtures.make(
            (fixtures.Request(i, (feature,)),),
            tag="walkthrough",
            name=f"{i}-{feature.gid}.csv",
        )


def control_batch(scratch: Path) -> tuple[Feed, Row]:
    expected = stream.fixture_feed(controls).expected
    batch = Batch(scratch / "controlled.rows", expected.count)
    with batch.path.open("xb") as out:
        for item in controls():
            batch.add(out, item)
    feed = batch.feed()
    check(feed.expected == expected, "CONTROL_INPUTS")
    return feed, dict(
        schema=boundary.FIXTURE,
        authority_sha256=model.digest(fixtures.walkthrough_registry()).hex(),
    )


def relation(root: Path, manifest: Row, name: str) -> Iterator[Row]:
    for part in manifest["files"]:
        if part["relation"] == name:
            path = root / part["path"]
            with pq.ParquetFile(path) as reader:
                for block in reader.iter_batches(64):
                    yield from block.to_pylist()
            check(publication.file_hash(path).hex() == part["sha256"], "SHARD_CHANGED")


def conserve(root: Path, manifest: Row, feed: Feed) -> Row:
    """Compare complete keys and score positions in both directions after replay."""
    sources = {}
    hits = {}
    qs: dict[bytes, int] = {}
    links = 0
    for packet in feed.rows():
        r = packet.r
        row = packet.row
        check(r not in sources, "DUPLICATE_R")
        sources[r] = (
            row.source["id"],
            row.source["source_file_sha256"],
            boundary.counts(row),
            len(row.score.candidates),
        )
        links += len(row.links)
        for q, ex in row.stage12_executions.items():
            qs[q] = ex["candidate_count"]
        ties: set[tuple[int, ...]] = set()
        for position, c in enumerate(row.score.candidates, 1):
            ties.add(c.score)
            key = (r, c.key)
            check(key not in hits, "DUPLICATE_K")
            hits[key] = (
                position,
                len(ties),
                c.semantic_id,
                c.feature["raw_feature_sha256"],
                c.feature["response_sha256"],
            )

    by_file: dict[str, Counter[str]] = {}
    total: Counter[str] = Counter()
    for d in relation(root, manifest, "decision"):
        r = model.identity(d)
        check(
            sources.pop(r, None)
            == (
                d["id"],
                d["source_file_sha256"],
                d["request_counts"],
                d["candidate_count"],
            ),
            "DECISION_SPINE",
        )
        count = by_file.setdefault(r[0], Counter())
        count.update(["decisions", d["decision_status"], d["granularity"]])
        count["assessments"] += d["candidate_count"]
        count["simulated_points"] += int(d["point_usable"])
        count["manual_review"] += int(d["manual_review"])
    for counts in by_file.values():
        total.update(counts)
    for h in relation(root, manifest, "assessment"):
        k = h["request_execution_id"], h["pelias_rank"]
        check(
            hits.pop((model.identity(h), k), None)
            == (
                h["score_position"],
                h["evidence_tie_group"],
                h["query_semantic_id"],
                h["raw_feature_sha256"],
                h["response_sha256"],
            ),
            "ASSESSMENT_LINK",
        )
    check(
        not sources and not hits and total["decisions"] == feed.expected.count,
        "INCOMPLETE_RESULTS",
    )
    return dict(
        by_file={name: dict(count) for name, count in by_file.items()},
        totals=dict(total),
        family_decisions=links,
        requests=len(qs),
        zero_results=sum(n == 0 for n in qs.values()),
        original_features=sum(qs.values()),
        scopes=manifest["counts"]["scope"],
    )


def report(case: str, root: Path, feed: Feed, binding: Row, saved: str | None) -> Row:
    start = time.monotonic()
    if saved is None:
        pin = publication.publish(
            root, feed
        )  # includes the independent sealed readback
        raw = storage.read(root / "manifest.json")
        check(sha(raw).hex() == pin, "CHILD_CHANGED")
        manifest = storage.metadata(raw)
    else:
        pin = saved
        manifest = publication.reopen(root, feed, pin)
    timing(
        case + (" publish and reopen" if saved is None else " independent reopen"),
        start,
    )
    summary = conserve(root, manifest, feed)
    if case in PINS:
        numbers = binding["counts"]
        totals = summary["totals"]
        check(
            totals["decisions"] == numbers["mapped_sources"]
            and totals["NO_QUERY"] == numbers["no_query_sources"]
            and totals["assessments"] == numbers["mapped_candidates"]
            and summary["family_decisions"]
            == numbers["eligible_links"] + numbers["ineligible_links"]
            and summary["requests"] == numbers["successful"]
            and summary["zero_results"] == numbers["zero_results"]
            and summary["original_features"] == numbers["raw_candidates"],
            "HANDOFF_TOTALS",
        )
    return dict(upstream=binding, manifest_sha256=pin, summary=summary)


def describe(reports: Row) -> bytes:
    lines = [
        "Synthetic address decisions only. No scientific acceptance or research export."
    ]
    for name, item in reports.items():
        summary = item["summary"]
        lines.append(
            f"{name} | {summary['family_decisions']} family decisions | {summary['requests']} distinct requests | {summary['zero_results']} empty | {summary['original_features']} features"
        )
        for group, counts in [
            ("Total", summary["totals"]),
            *summary["by_file"].items(),
        ]:
            lines.append(
                group
                + " | "
                + " | ".join(f"{key} {counts[key]}" for key in sorted(counts))
            )
        if name != "controls":
            lines.append(
                "The upstream evidence supplies no certified scope, exact address key or placement controls. See each assessment for the geographic tests."
            )
    return ("\n".join(lines) + "\n").encode()


def check_children(root: Path, reports: Row) -> None:
    """Close the gap while later cases run. Check hashes before opening Parquet."""
    for case, record in reports.items():
        child = root / case
        publication.path_check(child)
        raw = storage.read(child / "manifest.json", limit=1 << 20)
        check(
            sha(raw).hex() == record["manifest_sha256"]
            and storage.read(child / "registration.json")
            == publication.registration(raw)
            and publication.file_hash(child / "_COMMITTED") == sha(b""),
            "CHILD_RECEIPT",
        )
        manifest = storage.metadata(raw)
        members = {p.name for p in child.iterdir()} - {
            "_COMMITTED",
            "manifest.json",
            "registration.json",
        }
        for part in manifest["files"]:
            name = part["path"]
            check(
                name in members
                and publication.file_hash(child / name).hex() == part["sha256"],
                "CHILD_SHARD",
            )
            members.remove(name)
        check(
            not members
            and manifest["run_id"] == case
            and manifest["executable_git_sha"] == publication.executable(),
            "CHILD_BINDING",
        )


def receipt(root: Path, cases: tuple[str, ...], pin: str) -> Row:
    publication.path_check(root)
    check(
        {f.name for f in root.iterdir()}
        == {*cases, "receipt.json", "summary.txt", "_COMMITTED"},
        "RUN_MEMBERSHIP",
    )
    raw = storage.read(root / "receipt.json", limit=1 << 20)
    check(
        sha(raw).hex() == pin
        and publication.file_hash(root / "_COMMITTED") == sha(b""),
        "RUN_PIN_OR_SEAL",
    )
    result = storage.metadata(raw)
    check(
        set(result["reports"]) == set(cases)
        and sha(storage.read(root / "summary.txt")).hex() == result["summary_sha256"],
        "SUMMARY",
    )
    check_children(root, result["reports"])
    return result


def execute(args: argparse.Namespace, producer: str, tree: str) -> None:
    start = time.monotonic()
    workspace(args.run_dir)
    root = args.run_dir.absolute()
    evidence = args.evidence.absolute()
    cases = CASES if args.case == "all" else (args.case,)
    for path in (root, evidence):
        check(
            path == path.resolve()
            and "holdout" not in str(path).lower()
            and path.parts[1:2] not in [("panfs",), ("work",), ("scratch",)],
            "OFFLINE_PATH",
        )
    publication.path_check(root.parent)
    check(shutil.disk_usage(root.parent).free >= 8 * 2**30, "HEADROOM")
    model.verify_contracts()
    writing = args.action == "demo"
    if writing:
        storage.reserve(root)
        prior = {}
    else:
        prior = receipt(root, cases, args.sha256)["reports"]
    reports = {}
    for case in cases:
        with TemporaryDirectory(
            dir=root.parent, prefix="synthetic-" + case + "-"
        ) as work:
            scratch = Path(work)
            feed, binding = (
                control_batch(scratch)
                if case == "controls"
                else verified_batch(case, evidence, scratch)
            )
            saved = None if writing else prior[case]["manifest_sha256"]
            reports[case] = report(case, root / case, feed, binding, saved)
    summary = describe(reports)
    raw = canonical(
        dict(
            version="S12_14_OFFLINE_V1",
            producer=producer,
            producer_tree=tree,
            revision=publication.executable(),
            run_id=root.name,
            simulation_only=True,
            research_export=False,
            integration_sha256={
                p.name: sha(p.read_bytes()).hex()
                for p in (
                    Path(__file__),
                    Path(__file__).with_name("stage12_14_offline.py"),
                )
            },
            reports=reports,
            summary_sha256=sha(summary).hex(),
        )
    )
    pin = sha(raw).hex()
    if writing:
        storage.write(root / "summary.txt", summary)
        storage.write(root / "receipt.json", raw)
        check(
            storage.read(root / "receipt.json") == raw
            and storage.read(root / "summary.txt") == summary,
            "PRESEAL",
        )
        check_children(root, reports)
        print("Provisional receipt", pin, flush=True)
        publication.seal(root)
    else:
        check(pin == args.sha256, "REPLAY")
    check(canonical(receipt(root, cases, pin)) == raw, "RECEIPT")
    usage = resource.getrusage(resource.RUSAGE_SELF)
    print(summary.decode(), end="")
    print(
        json.dumps(
            dict(
                verified=pin,
                seconds=round(time.monotonic() - start, 4),
                peak_rss_bytes=usage.ru_maxrss
                * (1 if sys.platform == "darwin" else 1024),
                retained_bytes=sum(
                    p.stat().st_size for p in root.rglob("*") if p.is_file()
                ),
            )
        )
    )
