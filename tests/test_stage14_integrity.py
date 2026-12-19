"""Independent corruption, spill, projection and recovery checks."""

from __future__ import annotations
from typing import Any, Iterator, cast
from safe_geocoding_pipeline.preprocessing.stages.s12_b2_publication import ArtifactReader
from pathlib import Path
from dataclasses import replace
import hashlib
import json
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.preprocessing.stages import s09_reference_publication
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
from safe_geocoding_pipeline.preprocessing.stages import s12_storage
from safe_geocoding_pipeline.scoring_v01 import development
from safe_geocoding_pipeline.matching_v01 import boundary, publication, stream, model
from safe_geocoding_pipeline.matching_v01.__main__ import workflow
from safe_geocoding_pipeline.matching_v01.fixtures import (
    example,
    Feature,
    Request,
    make,
)


def plan(n: int=1) -> Any:
    return stream.fixture_feed(lambda: example(n))


def rejects(scratch: Any, feed: Any, reason: str) -> None:
    with pytest.raises(model.Invalid, match=reason):
        with stream.admitted(feed, scratch):
            pytest.fail("invalid feed was admitted")


def test_source_and_closure(tmp_path: Path) -> None:
    p, q = example(21)
    feed = plan(21)
    rejects(tmp_path, replace(feed, rows=lambda: [p]), "INCOMPLETE_STREAM")
    with (
        pytest.raises(sqlite3.IntegrityError),
        stream.admitted(replace(feed, rows=lambda: [q, q]), tmp_path),
    ):
        pytest.fail()

    def missing_terminal() -> Iterator[Any]:
        yield p
        yield q
        raise model.Invalid("NO_CLOSURE")

    rejects(tmp_path, replace(feed, rows=missing_terminal), "NO_CLOSURE")
    rejects(tmp_path, replace(feed, rows=lambda: [p, example(22)[0]]), "INPUT_BINDING")
    rejects(
        tmp_path,
        replace(feed, expected=replace(feed.expected, domain="SCIENTIFIC")),
        "DOMAIN",
    )


@pytest.mark.parametrize(
    "kind,reason",
    [
        ("duplicate", "SCORE_REPLAY"),
        ("rank", "SCORE_REPLAY"),
        ("missing", "SCORE_REPLAY"),
        ("original", "RAW_RECEIPT"),
        ("feature", "SCORE_REPLAY"),
        ("credit", "SCORE_REPLAY"),
        ("link", "LINK_OWNER"),
        ("orphan", "EXECUTION_TOTALITY"),
        ("role", "LINK_ID"),
        ("authority", "INPUT_BINDING"),
        ("run", "INPUT_BINDING"),
        ("policy", "INPUT_BINDING"),
        ("execution", "EXECUTION"),
        ("hypothesis", "HYPOTHESIS"),
        ("projection", "FINAL_REQUIRED"),
        ("contract", "SCORE_POLICY"),
        ("inventory", "INVENTORY_MISMATCH"),
        ("provider", "SOURCE_FIELDS"),
        ("anchor", "SOURCE_CLAIM"),
    ],
)
def test_corrupt_inputs(tmp_path: Path, kind: str, reason: str) -> None:
    feed = plan(10)
    p = example(10)[0]
    row = p.row
    c = row.score.candidates[0]
    q = c.semantic_id
    link = row.links[0]
    if kind in ("missing", "duplicate"):
        hits = tuple(row.score.candidates[:1]) if kind == "missing" else (c, c)
        p = replace(p, row=replace(row, score=replace(row.score, candidates=cast(list[Any], hits))))
        p = replace(p, attachment=p.proof())
    if kind == "rank":
        c.feature["rank"] = 4
        p = replace(p, attachment=p.proof())
    if kind == "original":
        p.raw[q] += b" "
    if kind == "feature":
        c.feature["longitude"] += 1
    if kind == "credit":
        c.evidence["house"]["exact_points"] = 0
    if kind == "link":
        link["family_decision_id"] = bytes(32)
    if kind == "orphan":
        p = replace(p, row=replace(row, links=()))
    if kind == "role":
        link["representation"] = "UNAPPROVED"
    if kind == "authority":
        p = replace(p, authority=replace(p.authority, by_feature=()))
    if kind == "run":
        row.binding["window_closure_sha256"] = "ff" * 32
    if kind == "policy":
        row.binding["retrieval_policy_id"] = "ff" * 32
    if kind == "execution":
        row.stage12_executions[q]["request_execution_id"] = "ab" * 32
    if kind == "hypothesis":
        link["hypothesis_id"] = bytes(32)
    if kind == "provider":
        row.source["id"] = "elsewhere"
    if kind == "anchor":
        p = replace(p, anchors=replace(p.anchors, assertions=()))
    if kind in ("projection", "contract"):
        field = "projection_kind" if kind == "projection" else "scorer"
        feed = replace(
            feed,
            expected=replace(feed.expected, binding={**row.binding, field: "wrong"}),
        )
    if kind == "inventory":
        feed = replace(feed, expected=replace(feed.expected, score_digest=bytes(32)))
    rejects(tmp_path, replace(feed, rows=lambda: [p]), reason)


@pytest.mark.parametrize(
    "pair",
    [
        "null",
        "[1]",
        "[0,0,0]",
        "[0,91]",
        "[181,0]",
        "[0,-91]",
        "[-181,0]",
        "[true,0]",
        "[NaN,0]",
        "[1e309,0]",
        "[180.0000000000000001,90.0000000000000001]",
        "[-180.0000000000000001,0]",
    ],
)
def test_invalid_original_geometry(pair: str) -> None:
    p = example(1)[0]
    c = p.row.score.candidates[0]
    raw = p.raw[c.semantic_id].replace(b"[10.125,50.25]", pair.encode())
    assert raw != p.raw[c.semantic_id]
    with pytest.raises(ValueError):
        boundary.project(raw, c.key[0], 5, frozenset({"fiction"}), boundary.LAYERS)


def test_reuse_spill_and_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def generate(reverse: bool=False) -> Iterator[Any]:
        for i in sorted(range(130), reverse=reverse):
            yield make(
                (Request(1, (Feature(exact="unit1", controlled=True),)),),
                provider=str(i),
                name=f"{i:04}.csv",
            )

    feed = stream.fixture_feed(generate)
    calls = 0
    original = boundary.project

    def spy(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(boundary, "project", spy)
    with stream.admitted(feed, tmp_path) as inv:
        assert calls == 1 and inv.db.execute("select count(*) from raw").fetchone() == (
            1,
        )
        assert inv.db.execute("pragma temp_store").fetchone() == (1,)
        assert inv.db.execute("select count(*) from requests").fetchone() == (1,)
        assert inv.db.execute("select size,blocked from groups").fetchone() == (130, 0)
        decisions = [r.decision for _, r in inv.results()]
        assert len(decisions) == 130 and all(
            r["point_usable"] and not r["manual_review"] for r in decisions
        )
        assert len({r["id"] for r in decisions}) == 130
        inv.db.execute("update packets set body=x'00' where name='0000.csv'")
        with pytest.raises(model.Invalid, match="SPILL_CHANGED"):
            next(inv.results())
    with stream.admitted(stream.fixture_feed(lambda: generate(True)), tmp_path) as inv:
        assert [r.decision for _, r in inv.results()] == decisions
    assert not list(tmp_path.iterdir())


def test_immutable_replay_and_equal_files(tmp_path: Path) -> None:
    folder = tmp_path / "bound"
    feed = plan(46)
    pin = publication.publish(folder, feed)
    inverse = replace(feed, rows=lambda: reversed(example(46)))
    manifest = publication.reopen(folder, inverse, pin)
    assert (folder / "_COMMITTED").stat().st_size == 0
    assert manifest["counts"] == dict(decision=2, scope=1, assessment=2)
    assert manifest["simulation_only"] and not manifest["research_export"]
    assert folder.stat().st_mode & 0o777 == 0o700
    for part in manifest["files"]:
        path = folder / part["path"]
        assert path.stat().st_mode & 0o777 == 0o600
        assert hashlib.sha256(path.read_bytes()).hexdigest() == part["sha256"]
        assert pq.read_table(path).schema.equals(
            publication.SCHEMAS[part["relation"]], check_metadata=True
        )
    again = tmp_path / "again"
    other = publication.reopen(again, inverse, publication.publish(again, inverse))
    assert manifest["files"] == other["files"]
    with pytest.raises(FileExistsError):
        publication.publish(folder, feed)
    assert publication.reopen(folder, feed, pin) == manifest


@pytest.mark.parametrize(
    "change",
    ["truncated", "contents", "manifest", "seal", "extra", "pin", "permissions"],
)
def test_reopen_tampering(tmp_path: Path, change: str) -> None:
    root = tmp_path / "run"
    feed = plan()
    pin = publication.publish(root, feed)
    path = next(root.glob("*-decision.parquet"))
    if change == "truncated":
        path.write_bytes(path.read_bytes()[:50])
    if change == "contents":
        table = pq.read_table(path)
        edited = [{**table.to_pylist()[0], "longitude": 35.0}]
        pq.write_table(pa.Table.from_pylist(edited, schema=table.schema), path)
    if change == "manifest":
        (root / "manifest.json").write_bytes(b"{}")
    if change == "seal":
        (root / "_COMMITTED").write_bytes(bytes(32))
    if change == "extra":
        (root / "unexpected").touch()
    if change == "pin":
        pin = "ff" * 32
    if change == "permissions":
        path.chmod(0o644)
    with pytest.raises((model.Invalid, pa.ArrowInvalid)):
        publication.reopen(root, feed, pin)


def test_preseal_interruption(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = tmp_path / "attempt"

    def interrupt(path: Path, fd: int) -> None:
        raise InterruptedError()

    with monkeypatch.context() as m:
        m.setattr(s09_reference_publication, "create_seal", interrupt)
        with pytest.raises(InterruptedError):
            publication.publish(folder, plan())
    assert not (folder / "_COMMITTED").exists()
    assert (folder / "manifest.json").exists()
    with pytest.raises(FileExistsError):
        publication.publish(folder, plan())
    publication.publish(tmp_path / "replacement", plan())


def test_walkthrough(tmp_path: Path) -> None:
    root = tmp_path / "example"
    digest = workflow(root)
    assert workflow(root, digest) == digest
    assert (
        json.loads((root / "diagnostic" / "manifest.json").read_text())["counts"][
            "decision"
        ]
        == 3
    )
    with pytest.raises(model.Invalid, match="DEMO_PIN"):
        workflow(root, "00" * 32)


def test_changed_preseal_replay(tmp_path: Path) -> None:
    root = tmp_path / "interrupted-replay"
    calls = 0

    def rows() -> Any:
        nonlocal calls
        calls += 1
        return example(1) if calls == 1 else []

    with pytest.raises(model.Invalid, match="INCOMPLETE_STREAM"):
        publication.publish(root, replace(plan(), rows=rows))
    assert not (root / "_COMMITTED").exists()


def test_campaign_read_must_follow_reader_admission(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    class Refused(Exception):
        pass

    def refuse(*args: Any, **kwargs: Any) -> None:
        raise Refused

    monkeypatch.setattr(development, "score_development_fixture", refuse)
    monkeypatch.setattr(
        s12_storage, "read", lambda *a, **kw: pytest.fail("premature read")
    )
    # An intentionally incomplete reader exercises rejection before any file read.
    stub = SimpleNamespace(
        manifest={
            "population_scope": s12_b2_contract.SYNTHETIC,
            "publication_bindings": {},
        },
        root=None,
    )
    with pytest.raises(Refused):
        next(boundary.b2_packets(cast(ArtifactReader, stub), lineage=None))
