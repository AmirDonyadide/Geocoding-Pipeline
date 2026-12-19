"""Lossless row-first Stage 13 handoff for the two sealed Prompt 19 fixtures only."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from collections import Counter
from pathlib import Path
from typing import Any

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_contract as b,
    s12_b2_publication as pub,
    s12_storage as io,
)
from safe_geocoding_pipeline.preprocessing.stages.s01_identity import (
    stable_source_row_id_v1,
)
from safe_geocoding_pipeline.scoring_v01 import development, evaluation as ev, policy

Row = dict[str, Any]
SCHEMA = "STAGE13_SYNTHETIC_B2_OCCURRENCES_V1"
# Checkpoints bind the exact inventory, profile, N decision and original runtime.
CASES = {
    "5723e02b8a1c9e563267048086eddbaacfefc90c7752e517c62f12c572b59c9d": (6, 3, 28),
    "f94bd11cdab740419c26c00acba85a15903c50c0115c782582e73e871e3ea786": (100, 5, 468),
}
FILES = {
    "occurrences.jsonl",
    "requests.json",
    "study.json",
    "labels.json",
    "plan.json",
    "blinding.json",
    "groups.json",
    "summary.md",
}
# Independently checked against each external checkpoint. The final manifest
# also binds campaign, observation, extraction, schema and execution policy.
FINAL_INPUTS = {
    3: (
        "e3bfe57a63da2a0cb2c373a8d037779c1da9c56e1076b655f569682ff54764f3",
        "dce92c909e794e9fcf40f2f6312480de2c2df489ad438f6df2cbb6451e25ed95",
    ),
    5: (
        "a82af1c863117b09bbfa362fe21b8bd2a0a5f41c9bfc52ecd71bbd0732eccfae",
        "a9217446343160bd730e5ff041d39448adf1d01cc018eb125199376eb37ef858",
    ),
}
LIMIT = 16 * 1024 * 1024


def _binary(value: Any) -> str:
    if isinstance(value, bytes):
        return value.hex()
    raise TypeError(type(value).__name__)


def encode(value: Any) -> bytes:
    return (
        json.dumps(
            value,
            default=_binary,
            allow_nan=False,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        + b"\n"
    )


def require(ok: object, message: str) -> None:
    if not ok:
        raise ValueError("S13_" + message)


def software() -> Row:
    root = Path(__file__).resolve().parent
    contract = root.parent / "docs/stages/STAGE13_SCORING_CONTRACT.md"
    require(
        hashlib.sha256(contract.read_bytes()).hexdigest() == policy.CONTRACT_SHA256,
        "SCORING_CONTRACT",
    )
    return {
        "scoring": policy.VERSION,
        "scorer_sha256": hashlib.sha256(Path(policy.__file__).read_bytes()).hexdigest(),
        "contract": policy.CONTRACT_SHA256,
        "scripts": {
            name: hashlib.sha256((root / name).read_bytes()).hexdigest()
            for name in (
                "stage13_handoff.py",
                "stage13_study.py",
                "stage13_offline.py",
                "stage13_anchors.py",
            )
        },
    }


def validate_key(key: ev.SourceKey) -> None:
    require(
        type(key) is tuple
        and len(key) == 3
        and type(key[0]) is str
        and bool(key[0])
        and type(key[1]) is int
        and 1 <= key[1] < 2**64
        and type(key[2]) is bytes
        and len(key[2]) == 32,
        "OCCURRENCE_KEY",
    )


def occurrence(row: development.DevelopmentRow, representation: Row) -> Row:
    source = row.source
    key = ev._source(source)
    validate_key(key)
    require(
        stable_source_row_id_v1(source["source_file_sha256"], key[1])
        == key[2]
        == representation["stable_source_row_id_v1"],
        "SOURCE_PREIMAGE",
    )
    for role in ("standard", "native"):
        col = f"stage06_{role}_exact_candidate_id"
        require(source[col] == representation[col], "REPRESENTATION")
    links = []
    decisions: set[bytes] = set()
    members: dict[bytes, list[bytes]] = {}
    counts: Counter[str] = Counter()
    for link in row.links:
        decision = link["family_decision_id"]
        require(
            decision not in decisions and link["stable_source_row_id_v1"] == key[2],
            "DECISION",
        )
        decisions.add(decision)
        q = link["query_semantic_id"]
        if q is not None:
            require(
                link["request_execution_id"].hex()
                == row.stage12_executions[q]["request_execution_id"],
                "FOREIGN_EXECUTION",
            )
            members.setdefault(q, []).append(decision)
        counts[str(link["processing_status"])] += 1
        links.append({**link, "upstream_channels": list(link["upstream_channels"])})
    require(members.keys() == row.stage12_executions.keys(), "EXECUTION_COVERAGE")
    ranking = []
    seen: set[tuple[bytes, int]] = set()
    previous = None
    tie = 0
    for pos, score in enumerate(row.score.candidates, 1):
        execution = row.stage12_executions[score.semantic_id]
        require(
            score.key not in seen
            and score.key[0].hex() == execution["request_execution_id"]
            and type(score.key[1]) is int
            and 1 <= score.key[1] <= execution["candidate_count"]
            and score.feature["response_sha256"].hex() == execution["response_sha256"]
            and score.evidence.keys() == policy.WEIGHTS.keys(),
            "CANDIDATE",
        )
        seen.add(score.key)
        require(previous is None or previous.order < score.order, "ORDER")
        if previous is None or previous.score != score.score:
            tie += 1
        deciding = (
            "FIRST_IN_ROW"
            if previous is None
            else next(
                name
                for name, a, z in zip(
                    policy.ORDER_FIELDS, previous.order, score.order, strict=True
                )
                if a != z
            )
        )
        ranking.append(
            dict(
                position=pos,
                score=score.score,
                order=score.order,
                query_semantic_id=score.semantic_id,
                feature=score.feature,
                family_decision_ids=members[score.semantic_id],
                evidence_tie_group=tie,
                first_deciding_dimension=deciding,
                evidence=score.evidence,
                values=score.values,
                independent_reference=score.independent,
                convergence=score.convergence,
            )
        )
        previous = score
    require(
        len(seen)
        == sum(ex["candidate_count"] for ex in row.stage12_executions.values()),
        "RANK_TOTALITY",
    )
    return dict(
        source=source,
        representations=representation,
        links=links,
        status=(
            "CANDIDATES_RETURNED"
            if ranking
            else "NO_RETURNED_RESULT"
            if members
            else "NO_ELIGIBLE_QUERY"
        ),
        link_counts=counts,
        executions={q.hex(): ex for q, ex in row.stage12_executions.items()},
        reference_attempts=row.reference_attempts,
        ranking=ranking,
        convergence=row.score.convergence,
        agreements=row.score.agreements,
    )


def _identity(p: Path) -> os.stat_result:
    st = p.lstat()
    require(
        stat.S_ISREG(st.st_mode)
        and st.st_uid == os.getuid()
        and st.st_nlink == 1
        and not st.st_mode & 0o077
        and st.st_size <= 64 * 1024 * 1024,
        "FILE",
    )
    return st


def _scan(p: Path, key: ev.SourceKey | None = None) -> tuple[Row, Row | None]:
    if key is not None:
        validate_key(key)
    st = _identity(p)
    digest = hashlib.sha256()
    match = None
    with os.fdopen(os.open(p, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
        require(os.path.samestat(st, os.fstat(stream.fileno())), "FILE_CHANGED")
        if key is None:
            for chunk in iter(lambda: stream.read(1 << 18), b""):
                digest.update(chunk)
        else:
            while line := stream.readline(LIMIT + 1):
                require(len(line) <= LIMIT and line.endswith(b"\n"), "LINE")
                digest.update(line)
                row = json.loads(line)
                if ev._source(row["source"], json_input=True) == key:
                    require(match is None, "DUPLICATE_OCCURRENCE")
                    match = row
        require(stream.tell() == st.st_size, "SIZE")
    # Reading an immutable member may itself update atime.
    after = _identity(p)
    require(
        os.path.samestat(st, after)
        and (st.st_size, st.st_mtime_ns, st.st_ctime_ns)
        == (after.st_size, after.st_mtime_ns, after.st_ctime_ns),
        "FILE_CHANGED",
    )
    return {"bytes": st.st_size, "sha256": digest.hexdigest()}, match


def _inventory(root: Path, key: ev.SourceKey | None = None) -> tuple[Row, Row | None]:
    inventory = {}
    found = None
    for name in sorted(FILES):
        item, row = _scan(root / name, key if name == "occurrences.jsonl" else None)
        inventory[name] = item
        if row is not None:
            found = row
    return inventory, found


def check_binding(checkpoint: str, binding: Row, report: Row) -> None:
    require(checkpoint in CASES, "INPUT")
    count, n, hits = CASES[checkpoint]
    require(
        report["mapped_sources"] == count
        and report["mapped_candidates"] == hits
        and report["raw_candidates"] == 14
        and report["unique_requests"] == 8
        and report["manifest"] == binding["stage12_manifest_sha256"]
        and binding["population_scope"] == b.SYNTHETIC
        and binding["projection_kind"] == b.SYNTHETIC + "_" + pub.FINAL
        and report["fixture_n"] == binding["result_limit"] == n
        and (report["manifest"], binding["owner_freeze_sha256"]) == FINAL_INPUTS[n],
        "PROFILE",
    )


def build_manifest(
    root: Path, checkpoint: str, runtime: str, binding: Row, report: Row
) -> Row:
    check_binding(checkpoint, binding, report)
    return dict(
        version=SCHEMA,
        checkpoint=checkpoint,
        stage12_runtime=runtime,
        software=software(),
        binding=binding,
        counts=report,
        files=_inventory(root)[0],
    )


def reopen(
    root: Any, checkpoint: str, pin: Any, key: ev.SourceKey | None = None
) -> tuple[Row, Row | None]:
    """Read only a trusted independent pin. The CLI verify action also replays upstream."""
    if key is not None:
        validate_key(key)
    require(
        checkpoint in CASES
        and root.absolute() == root.resolve()
        and "holdout" not in str(root).lower(),
        "INPUT",
    )
    io.private_directory(root)
    require(
        {p.name for p in root.iterdir()} == FILES | {"manifest.json", "_COMMITTED"},
        "MEMBERSHIP",
    )
    raw = io.read(root / "manifest.json", limit=65536)
    require(
        b.sha(raw).hex() == pin
        and io.read(root / "_COMMITTED", limit=64) == pin.encode(),
        "PIN",
    )
    manifest = json.loads(raw)
    require(
        manifest["checkpoint"] == checkpoint
        and manifest["version"] == SCHEMA
        and manifest["software"] == software(),
        "DOMAIN",
    )
    check_binding(checkpoint, manifest["binding"], manifest["counts"])
    files, match = _inventory(root, key)
    require(manifest["files"] == files, "INVENTORY")
    return manifest, match


def read_occurrence(root: Path, checkpoint: str, pin: str, key: ev.SourceKey) -> Row:
    """Full R = (original filename, logical record number, stable identity bytes)."""
    validate_key(key)
    manifest, found = reopen(root, checkpoint, pin, key)
    if found is None:
        raise KeyError(key)
    raw = io.read(root / "requests.json", limit=1 << 20)
    require(
        b.sha(raw).hex() == manifest["files"]["requests.json"]["sha256"], "REQUESTS"
    )
    registry = json.loads(raw)
    cores = {}
    for q, ex in found["executions"].items():
        require(registry[q]["execution"] == ex, "EXECUTION")
        cores[q] = registry[q]["core"]
    return {
        "binding": manifest["binding"],
        "checkpoint": checkpoint,
        "semantic_cores": cores,
        **found,
    }
