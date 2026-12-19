"""Whole-file synthetic closure, conservation and durable restart boundaries."""

from __future__ import annotations
from pathlib import Path
from typing import Any
import json
import os
import sqlite3
from contextlib import closing

import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01 import files, run
from safe_geocoding_pipeline.delivery_v01 import file_publication as outputs
from safe_geocoding_pipeline.matching_v01.model import Invalid, identity
from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError


def stop(boundary: Any, nth: int=1) -> Any:
    def interrupt(event: Any) -> None:
        nonlocal nth
        if event == boundary:
            nth -= 1
            if nth == 0:
                raise InterruptedError(event)

    return interrupt


def load(path: Path) -> Any:
    return json.loads(path.read_bytes())


def rows(root: Any, entry: Any, name: str) -> Any:
    return pq.ParquetFile(root / entry["parts"][name]["path"]).read().to_pylist()


def test_whole_files(tmp_path: Path) -> None:
    root = tmp_path / "run"
    report = files.execute(root, 8)
    pin = report["manifest_sha256"]
    assert files.verify(root, pin)["totals"] == report["totals"]
    manifest = outputs.sealed(root, pin)
    t = manifest["totals"]
    assert t["rows"] == 32 and t["eligible"] == 28
    assert t["statuses"] == dict(NO_QUERY=4, EMPTY=4, ABSTAINED=24)
    assert t["features"] == 14 and t["associations"] == 64
    assert (
        t["distinct_requests"]
        == report["events"]["dispatch"]
        == t["shared_across_files"]
        == 8
    )
    assert t["request_links"] == 40 and t["occurrence_requests"] == 36
    assert t["counts"]["score_candidate_link"] == 72
    assert t["blocked_groups"] == t["physical_groups"] == 2
    assert (
        len(set((root / "inputs" / name).read_bytes() for name in manifest["files"]))
        == 3
    )
    with closing(
        sqlite3.connect(f"file:{root}/offline/registry.sqlite?mode=ro", uri=True)
    ) as db:
        assert db.execute("select count(*) from semantic_requests").fetchone() == (8,)
    requests: dict[str, Any] = {}
    keys = set()
    ranks = []
    for name, file in manifest["files"].items():
        (batch,) = file["chunks"]
        scores = rows(root, batch, "score_candidate")
        assessments = rows(root, batch, "assessment")
        decisions = rows(root, batch, "decision")
        assert [d["source_logical_record_number"] for d in decisions] == list(
            range(1, 9)
        )
        assert [d["decision_status"] for d in decisions][2:6] == [
            "EMPTY",
            "ABSTAINED",
            "ABSTAINED",
            "NO_QUERY",
        ]
        assert decisions[0]["id"] == decisions[4]["id"] == "000"
        for d in decisions:
            assert d["source_file"] == name and not d["point_usable"]
            assert d["latitude"] is d["longitude"] is d["selected_entity"] is None
            assert identity(d) not in keys
            keys.add(identity(d))

        def candidate(r: Any) -> tuple[Any, Any, Any, Any]:
            return (
                identity(r),
                r["request_execution_id"],
                r["pelias_rank"],
                r["score_position"],
            )

        assert [candidate(c) for c in scores] == [candidate(a) for a in assessments]
        assert len({candidate(c)[:3] for c in scores}) == 16
        for c in scores:
            q = c["query_semantic_id"]
            assert (
                requests.setdefault(q, c["request_execution_id"])
                == c["request_execution_id"]
            )
            assert c["candidate"]["rank"] == c["pelias_rank"]
        # The first pair differs only in provider ID. Neither ranking nor geographic status changes.
        assert [(c["pelias_rank"], c["exact_points"]) for c in scores[:2]] == [
            (c["pelias_rank"], c["exact_points"]) for c in scores[2:4]
        ]
        assert decisions[0]["reasons"] == decisions[1]["reasons"]
        ranks.append([candidate(c)[1:] for c in scores])
    assert len(keys) == 32 and len({r[2] for r in keys}) == 24
    assert ranks[0] == ranks[1]
    normal = outputs.inspect(root, pin, "east.csv", 1, False)
    assert "alternatives" not in normal
    audit = outputs.inspect(root, pin, "east.csv", 1, True)
    winner = audit["alternatives"][0]
    assert winner["original_rank"] == 2 and winner["score_position"] == 1
    assert winner["audit_only_point"] == [0.25, -0.25]
    assert (root / "capture" / winner["capture"]["attempt_path"] / "raw.zst").is_file()
    assert not audit["research_export"] and not audit["decision"]["selected_entity"]
    assert load(root / "status.json")["remaining_in_phase"] == 0
    with pytest.raises(Invalid):
        files.verify(root, "0" * 64)
    with pytest.raises(Invalid, match="ALREADY_SEALED"):
        files.execute(root, None)
    with pytest.raises(InterruptedError):
        files.verify(root, pin, stop("verification"))
    assert files.verify(root, pin)["verified"]


@pytest.mark.parametrize(
    "event",
    [
        "source",
        "before-commit",
        "after-commit",
        "mapping",
        "scoring",
        "publication",
        "file",
        "verification",
        "closure",
    ],
)
def test_restart(tmp_path: Path, event: str) -> None:
    root = tmp_path / "run"
    with pytest.raises(InterruptedError, match=event):
        files.execute(root, 8, stop(event))
    assert not (root / "_COMMITTED").exists()
    assert list(root.glob("failure-*.json"))
    done = {
        p: (p.stat().st_ino, run._sha(p))
        for p in root.glob("files/*/*/part-*/*.parquet")
    }
    status = load(root / "status.json")
    assert status["phase"] == "stopped" and status["boundary"] == event
    if event.endswith("-commit"):
        with closing(sqlite3.connect(root / "offline/registry.sqlite")) as db:
            assert db.execute("select count(*) from chunks").fetchone() == (
                int(event == "after-commit"),
            )
            assert bool(
                db.execute("select count(*) from semantic_requests").fetchone()[0]
            ) == (event == "after-commit")
    result = files.execute(root, None)
    assert result["totals"]["associations"] == 64
    assert (
        status["events"].get("dispatch", 0) + result["events"].get("dispatch", 0) == 8
    )
    assert result["events"].get("reused", 0) == len(done) // 9
    for p, pair in done.items():
        assert (p.stat().st_ino, run._sha(p)) == pair


def test_uncertain_campaign(tmp_path: Path) -> None:
    root = tmp_path / "run"
    with pytest.raises(InterruptedError, match="dispatch"):
        files.execute(root, 8, stop("dispatch", 2))
    begins = list(root.glob("capture/attempts/*/begin.parquet"))
    assert len(begins) == 2 and not (root / "_COMMITTED").exists()
    with pytest.raises(Invalid, match="UNSETTLED"):
        files.execute(root, None, stop("dispatch"))
    assert list(root.glob("capture/attempts/*/begin.parquet")) == begins


def test_large_map_preserves_boundaries(tmp_path: Path) -> None:
    root = tmp_path / "large"
    with pytest.raises(InterruptedError):
        files.execute(root, 520, stop("file", 3))
    assert load(root / "status.json")["rows_checked_in_phase"] == 1560
    report = files.execute(root, None)
    assert report["events"]["reused"] == 15
    assert report["totals"]["associations"] == 4160
    assert report["totals"]["distinct_requests"] == 32
    assert report["totals"]["shared_across_files"] == 16
    source = next((root / "offline" / "files").glob("*/manifest.json"))
    spans = load(source)["chunks"]
    assert len(spans) == 5 and max(c["rows"]["records"] for c in spans) == 128
    clean = (
        pq.ParquetFile(root / "offline" / spans[0]["rows"]["path"])
        .read()
        .to_pylist()[3]
    )
    assert (
        clean["postcode"] == "01234"
        and clean["street_address_line_1_native"] == "東京通り 八"
    )
    assert clean["location_information"] == "Δ,\n" + "界" * 32000


def test_interrupted_part_preserved(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "parts"
    original = run._write_parquet

    def damaged(path: Path, *args: Any) -> Any:
        if path.name == "decision.parquet":
            # Private like the real writer's file, whatever the caller's umask.
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(b"partial")
            raise OSError("write failed")
        return original(path, *args)

    with monkeypatch.context() as patch:
        patch.setattr(run, "_write_parquet", damaged)
        with pytest.raises(OSError, match="write failed"):
            files.execute(root, 8)
    (partial,) = root.glob("files/*/*/part-*/decision.parquet")
    assert not list(root.glob("files/*/*/parts.json"))
    assert files.execute(root, None)["verified"]
    assert partial.read_bytes() == b"partial"


@pytest.mark.parametrize(
    "target",
    [
        "run.json",
        "inputs/east_copy.csv",
        "closed.json",
        "capture/campaign/closure.json",
        "files/east.csv/*/part-*/assessment.parquet",
    ],
)
def test_changed_prefix_rejected(tmp_path: Path, target: str) -> None:
    root = tmp_path / "run"
    with pytest.raises(InterruptedError):
        files.execute(root, 8, stop("file"))
    (path,) = root.glob(target)
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises((Invalid, DeliveryError)):
        files.execute(root, None)
    assert not (root / "_COMMITTED").exists()


def test_substitution_and_limits(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "run"
    pin = files.execute(root, 8)["manifest_sha256"]
    (part,) = root.glob("files/east.csv/*/part-*/score_candidate.parquet")
    (replacement,) = root.glob("files/north.csv/*/part-*/score_candidate.parquet")
    part.write_bytes(replacement.read_bytes())
    with pytest.raises(Invalid):
        files.verify(root, pin)
    with pytest.raises(Invalid):
        outputs.inspect(root, pin, "east.csv", 1, True)
    monkeypatch.setattr(files, "peak", lambda: 4 * files.GIB)
    with pytest.raises(Invalid, match="MEMORY_STOP"):
        files.execute(tmp_path / "limited", 8)
    assert not (tmp_path / "limited").exists()


def test_capture_gap_and_control_integrity(tmp_path: Path) -> None:
    root = tmp_path / "gap"
    with pytest.raises(InterruptedError):
        files.execute(root, 8, stop("captured"))
    assert not (root / "closed.json").exists()
    closure = root / "capture/campaign/closure.json"
    changed = load(closure)
    changed["verification_sha256"] = "0" * 64
    closure.write_bytes(outputs.encoded(changed))
    with pytest.raises(Invalid, match="RECORD_MISMATCH"):
        files.execute(root, None, stop("dispatch"))
    assert not (root / "closed.json").exists()
    assert not (root / "_COMMITTED").exists()


@pytest.mark.parametrize(
    "relative", ["replay-index.json", "candidate-index.json", "files/*/chunk*.json"]
)
def test_original_indices_are_checked_across_restart(tmp_path: Path, relative: str) -> None:
    root = tmp_path / "index"
    with pytest.raises(InterruptedError):
        files.execute(root, 8, stop("captured"))
    index = next((root / "capture").glob(relative))
    index.write_bytes(outputs.encoded({}))
    with pytest.raises(Invalid, match="RECORD_MISMATCH"):
        files.execute(root, None, stop("dispatch"))
    assert not (root / "_COMMITTED").exists()


def test_index_coverage_and_no_path_redirection(tmp_path: Path) -> None:
    root = tmp_path / "private"
    with pytest.raises(InterruptedError):
        files.execute(root, 8, stop("captured"))
    pin = files.execute(root, None, stop("dispatch"))["manifest_sha256"]
    assert files.verify(root, pin)["verified"]
    for index in ("candidate-index.json", "replay-index.json"):
        path = root / "capture" / index
        original = path.read_bytes()
        path.write_bytes(b"{}")
        with pytest.raises(Invalid):
            files.verify(root, pin)
        path.write_bytes(original)
    part = next((root / "files/east.csv").glob("*/part-*"))
    part.chmod(0o755)
    with pytest.raises(Invalid):
        files.verify(root, pin)
    with pytest.raises(Invalid):
        outputs.inspect(root, pin, "east.csv", 1, True)
    part.chmod(0o700)
    inputs = root / "inputs"
    inputs.rename(tmp_path / "redirect")
    inputs.symlink_to(tmp_path / "redirect", target_is_directory=True)
    with pytest.raises(Invalid, match="PRIVATE_TREE"):
        files.verify(root, pin)
