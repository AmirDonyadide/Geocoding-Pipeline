"""Adversarial tests for the integrated synthetic command and full occurrence join."""

from __future__ import annotations
from typing import Any, Iterator
import argparse
import io
import json
import sys
from pathlib import Path
from dataclasses import replace

import pytest
from safe_geocoding_pipeline.matching_v01 import boundary
from safe_geocoding_pipeline.matching_v01 import publication as _fixture_publication
from test_stage13_offline import content, fixture
from safe_geocoding_pipeline.matching_v01 import model, stream
from safe_geocoding_pipeline.matching_v01.fixtures import Feature, Request, make

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
try:
    import stage12_14_offline as cli
    import stage13_handoff
    import stage14_occurrences as app
finally:
    sys.path.pop(0)


def invoke(root: Path, pin: Any=None) -> Any:
    args = argparse.Namespace(
        run_dir=root,
        evidence=root.parent,
        case="controls",
        action="verify" if pin is not None else "demo",
        sha256=pin,
    )
    app.execute(args, cli.PRODUCER, cli.TREE)
    return model.sha((root / "receipt.json").read_bytes()).hex()


@pytest.mark.parametrize(
    "change",
    ["score", "rank", "feature", "name", "ties", "evidence", "link", "truncated"],
)
def test_scored_line(change: str) -> None:
    row = content(*fixture())
    claim = stage13_handoff.occurrence(row, row.source)
    good = stage13_handoff.encode(claim)
    app.match_occurrence(io.BytesIO(good), row, row.source)
    hit = claim["ranking"][0]
    if change == "score":
        hit["score"] = (9999,)
    elif change == "rank":
        hit["feature"] = {**hit["feature"], "rank": 1}
    elif change == "feature":
        hit["feature"] = {**hit["feature"], "raw_feature_sha256": bytes(32)}
    elif change == "name":
        claim["source"] = {**row.source, "source_file": "another.csv"}
    elif change == "ties":
        hit["evidence_tie_group"] += 1
    elif change == "evidence":
        hit["evidence"] = {}
    elif change == "link":
        claim["links"] *= 2
    edited = good[:-1] if change == "truncated" else stage13_handoff.encode(claim)
    with pytest.raises(model.Invalid, match="OCCURRENCE_PARITY"):
        app.match_occurrence(io.BytesIO(edited), row, row.source)


@pytest.mark.parametrize(
    "change", ["missing", "duplicate", "extra", "reverse", "raw", "changed", "orphan"]
)
def test_bounded_buffer(tmp_path: Path, change: str) -> None:
    feed, _ = app.control_batch(tmp_path)
    path = tmp_path / "controlled.rows"
    lines = path.read_bytes().splitlines(keepends=True)
    if change == "missing":
        lines.pop()
    elif change == "extra":
        lines.append(lines[-1])
    elif change == "reverse":
        lines.reverse()
    elif change == "duplicate":
        lines[1] = lines[0]
    else:
        p = model.decode(lines[0])
        if change == "raw":
            q = next(iter(p.raw))
            p.raw[q] += b" "
            p.row.stage12_executions[q]["response_sha256"] = model.sha(p.raw[q]).hex()
        elif change == "changed":
            p = replace(p, authority=model.Authority())
        else:
            p = replace(p, row=replace(p.row, links=()))
        lines[0] = model.encode(replace(p, attachment=p.proof())) + b"\n"
    path.write_bytes(b"".join(lines))
    with pytest.raises(model.Invalid, match="PACKET_"):
        list(feed.rows())


def test_complete_controls(tmp_path: Path) -> None:
    root = tmp_path / "complete"
    pin = invoke(root)
    assert invoke(root, pin) == pin
    manifest = json.loads((root / "controls/manifest.json").read_bytes())
    rows = list(app.relation(root / "controls", manifest, "decision"))
    assert [r["granularity"] for r in rows[:8]] == ["EXACT_ADDRESS"] * 3 + [
        "STREET_ADDRESS",
        "STREET",
        "POSTCODE",
        "LOCALITY",
        "ADMIN",
    ]
    assert rows[0]["point_usable"] and not rows[2]["point_usable"]
    assert rows[9]["manual_review"] and rows[9]["candidate_count"] == 2
    assert [r["decision_status"] for r in rows[10:12]] == ["NO_QUERY", "EMPTY"]
    assert rows[12]["granularity"] == "STREET_ADDRESS" and not rows[12]["point_usable"]
    assert rows[13]["granularity"] == "UNRESOLVED"
    assert model.identity(rows[1])[1:] == model.identity(rows[-1])[1:]
    assert len(set(map(model.identity, rows))) == len(rows) == 15
    with pytest.raises(FileExistsError):
        invoke(root)
    other = tmp_path / "other"
    assert invoke(other) != pin
    assert (other / "controls/manifest.json").read_bytes() == (
        root / "controls/manifest.json"
    ).read_bytes()


def test_company_metadata_only(tmp_path: Path) -> None:
    req = Request(1, (Feature(exact="same", controlled=True),))

    def example(provider: Any, metadata: Any) -> Any:
        return make((req,), provider=provider, metadata=metadata)

    outcomes = []
    for p in (
        example("a", {}),
        example("b", {"name": "fiction", "type": "office", "dates": "unknown"}),
    ):
        batch = app.Batch(tmp_path / p.row.source["id"], 1)
        with batch.path.open("xb") as out:
            batch.add(out, p)
        with stream.admitted(batch.feed(), tmp_path) as inv:
            ((_, result),) = list(inv.results())
            d = result.decision
            assert d["id"] == p.row.source["id"]
            outcomes.append(
                {
                    k: v
                    for k, v in d.items()
                    if k
                    not in (
                        "id",
                        "stable_source_row_id_v1",
                        "source_file_sha256",
                        "uncertainty",
                    )
                }
            )
    assert outcomes[0] == outcomes[1]


def test_interrupted_outer_seal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "cut"
    real = _fixture_publication.seal

    def interrupt(directory: Path) -> None:
        if directory == root:
            raise OSError("interrupted")
        real(directory)

    with monkeypatch.context() as mp:
        mp.setattr(_fixture_publication, "seal", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            invoke(root)
    assert (root / "controls/_COMMITTED").exists() and not (
        root / "_COMMITTED"
    ).exists()
    with pytest.raises(model.Invalid, match="RUN_MEMBERSHIP"):
        invoke(root, model.sha((root / "receipt.json").read_bytes()).hex())
    invoke(tmp_path / "replacement")


@pytest.mark.parametrize(
    "suffix",
    [
        "_COMMITTED",
        "controls/_COMMITTED",
        "summary.txt",
        "controls/file-00000000-00000000-assessment.parquet",
    ],
)
def test_late_change(tmp_path: Path, suffix: str) -> None:
    root = tmp_path / "sealed"
    pin = invoke(root)
    with pytest.raises(model.Invalid, match="RUN_PIN"):
        invoke(root, "0" * 64)
    with (root / suffix).open("ab") as out:
        out.write(b"changed")
    with pytest.raises(model.Invalid):
        invoke(root, pin)


def test_late_rejection_prevents_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real = app.control_batch

    def reject(scratch: Any) -> tuple[Any, Any]:
        feed, binding = real(scratch)

        def unfinished() -> Iterator[Any]:
            yield from feed.rows()
            raise model.Invalid("MISSING_EPILOGUE")

        return replace(feed, rows=unfinished), binding

    monkeypatch.setattr(app, "control_batch", reject)
    with pytest.raises(model.Invalid, match="MISSING_EPILOGUE"):
        invoke(tmp_path / "late")
    assert not (tmp_path / "late/receipt.json").exists()
    assert not (tmp_path / "late/controls/_COMMITTED").exists()


@pytest.mark.parametrize(
    "segment",
    [
        "stage12-local-19.5k3xsAiJ",
        "stage13-offline-20.JVxZDtlH",
        "STAGE14-ENGINEERING.VXHRZNZ5",
    ],
)
def test_inputs_are_reserved_even_with_wrong_evidence(tmp_path: Path, segment: str) -> None:
    parent = tmp_path / segment / "scored6" / "artifact"
    parent.mkdir(parents=True, mode=0o700)
    with pytest.raises(ValueError, match="OUTPUT_OVERLAP"):
        invoke(parent / "attempt")
    assert not list(parent.iterdir())


def test_prior_publication_is_read_only(tmp_path: Path) -> None:
    root = tmp_path / "prior"
    pin = invoke(root)
    for path in (root, root / "controls"):
        with pytest.raises(ValueError, match="IMMUTABLE_PARENT"):
            invoke(path / "attempt")
    assert invoke(root, pin) == pin


def test_survey_is_fixed_independently_of_feature(tmp_path: Path) -> None:
    packet = next(app.controls())
    ((_, geo),) = packet.authority.by_feature
    survey = geo.controls[0]
    c = packet.row.score.candidates[0]
    assert survey.location != (c.feature["longitude"], c.feature["latitude"])
    displaced = make(
        (Request(1, (Feature(exact="unit1", point=(13.0, 55.0)),)),), tag="walkthrough"
    )
    packet = boundary.bind(
        displaced.row, displaced.raw, displaced.anchors, packet.authority
    )
    with stream.admitted(stream.fixture_feed(lambda: [packet]), tmp_path) as inv:
        ((_, result),) = list(inv.results())
        assert not result.decision["point_usable"]
        assert "SPATIAL_CONFLICT" in result.decision["reasons"]
