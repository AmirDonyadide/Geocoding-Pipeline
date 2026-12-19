"""Immutable per-file checkpoints, whole-set verification and pinned point lookup."""

from __future__ import annotations

import json
import os
import stat
import re
import sqlite3
from collections import Counter
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from ..matching_v01 import model as geo, stream
from ..matching_v01.model import Row, check
from ..scoring_v01 import artifact
from ..preprocessing.stages import (
    s12_campaign as campaign,
    s12_retrieval_contract as contract,
)
from . import suggestions, demo_responses, response_capture, responses
from . import file_adapter as adapter
from . import file_fixture, model, response_snapshot as snapshot, run
from .inputs import private_file

Progress = Callable[[str, int, int], None]


def encoded(value: Row) -> bytes:
    return (model.json_text(value) + "\n").encode()


def record(root: Path, relative: str, value: Row, writing: bool) -> str:
    if writing:
        run._publish_once(root / relative, value)
    raw = snapshot.read_checked(root, relative)
    check(raw == encoded(value), "RECORD_MISMATCH")
    return geo.sha(raw).hex()


def validate_capture(a: artifact.Admitted, settings: Row) -> None:
    """Reconstruct fixture controls and every published index from original attempts."""
    start = json.loads(snapshot.read_checked(a.root, "campaign/start.json"))
    workload = bytes.fromhex(a.workload_sha256)
    profile = geo.sha(contract.canonical(a.profile)).hex()
    if not isinstance(a.work, dict):
        raise geo.Invalid("LEGACY_CAPTURE_REQUIRED")
    planned = responses.Planned(
        a.snapshot, file_fixture.PROFILE, a.profile, profile, a.work, workload
    )
    controls = demo_responses._fixture_driver(planned, []).controls
    check(
        start["executable_sha"] == settings["revision"]
        and start["runtime_inventory_sha256"] == geo.digest(settings).hex()
        and start["authorization_sha256"] == controls.authorize(workload).hex(),
        "CAMPAIGN_CONTEXT",
    )
    inventory = geo.sha(
        snapshot.read_checked(a.root, "campaign/attempt-inventory.json")
    )
    verification = controls.verify_closure(workload, inventory).hex()
    closure = record(
        a.root,
        "campaign/closure.json",
        dict(
            workload_sha256=a.workload_sha256,
            attempt_inventory_sha256=inventory.hex(),
            verification_sha256=verification,
        ),
        False,
    )
    captures = {}
    for q, work in a.work.items():
        evidence = a.outcomes[q].evidence
        if evidence is None:
            raise geo.Invalid("MISSING_CAPTURE_EVIDENCE")
        captures[work.execution_id.hex()] = {
            **evidence,
            "binding": campaign.checkpoint_binding(start, work.execution),
            "verification_sha256": verification,
        }
    record(
        a.root,
        "replay-index.json",
        dict(
            profile_sha256=profile,
            capture_origin=response_capture.FIXTURE_ORIGIN,
            campaign_start_sha256=a.campaign["start_sha256"],
            closure_sha256=closure,
            captures=captures,
        ),
        False,
    )
    manifest = json.loads(snapshot.read_checked(a.root, "manifest.json"))
    record(a.root, "candidate-index.json", manifest["candidate_artifacts"], False)
    for name, file in a.sources.items():
        folder = "files/" + geo.sha(name.encode()).hex()
        for chunk in file["chunks"]:
            record(
                a.root,
                f"{folder}/chunk-{chunk['first_record']:016d}.json",
                {k: chunk[k] for k in ("rows", "request_map")},
                False,
            )


def private_directory(path: Path) -> None:
    info = path.lstat()
    check(
        stat.S_ISDIR(info.st_mode)
        and stat.S_IMODE(info.st_mode) == 0o700
        and info.st_uid == os.getuid()
        and path.resolve(strict=True) == path,
        "PRIVATE_DIRECTORY_REQUIRED",
    )


def private_tree(root: Path) -> None:
    """Reject redirected inputs and parts before any replay. Never follow links."""
    private_directory(root)

    def visit(folder: Path) -> None:
        for path in folder.iterdir():
            info = path.lstat()
            directory = stat.S_ISDIR(info.st_mode)
            check(
                info.st_uid == os.getuid()
                and (directory or stat.S_ISREG(info.st_mode))
                and stat.S_IMODE(info.st_mode) == (0o700 if directory else 0o600),
                "PRIVATE_TREE",
            )
            if directory:
                visit(path)

    visit(root)


def schemas(binding: Row) -> Row:
    return (
        {**adapter.SCHEMAS, "suggestion": suggestions.SCHEMA}
        if binding["settings"].get("suggestions")
        else adapter.SCHEMAS
    )


def checked_parts(root: Path, folder: Path, expected: Row = adapter.SCHEMAS) -> Row:
    private_directory(folder)
    marker = str((folder / "parts.json").relative_to(root))
    raw = snapshot.read_checked(root, marker)
    parts: Row = json.loads(raw)
    check(
        encoded(parts) == raw and parts.keys() == expected.keys(),
        "PART_INVENTORY",
    )
    parents = set()
    for name, p in parts.items():
        path = snapshot.inside(root, p["path"])
        private_file(path)
        check(
            path.parent.parent == folder
            and re.fullmatch("part-[a-f0-9]{32}", path.parent.name)
            and path.name == name + ".parquet"
            and run._sha(path) == p["sha256"],
            "PART_SUBSTITUTION",
        )
        parents.add(path.parent)
    check(len(parents) == 1, "MIXED_CHUNK")
    private_directory(next(iter(parents)))
    return parts


def _file(
    root: Path,
    a: artifact.Admitted,
    spatial: stream.GeographicIndex,
    binding: Row,
    source: Row,
    writing: bool,
    hit: adapter.Hit,
    progress: Progress,
    ordinal: int,
) -> Row:
    name = source["source_file"]
    folder = root / "files" / name
    if writing:
        run._directory(folder)
    types = schemas(binding)
    suggested: Counter[str] = Counter()
    receipts = []
    counts: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    for original, published in zip(
        source["chunks"], a.sources[name]["chunks"], strict=True
    ):
        first, last = original["first_record"], original["last_record"]
        part = folder / f"{first:08d}"
        marker = part / "parts.json"
        if writing and marker.exists():
            parts = checked_parts(root, part, types)
            decisions = artifact.read_part(
                root, parts["decision"], adapter.SCHEMAS["decision"]
            )
            if "suggestion" in types:
                experimental = artifact.read_part(
                    root, parts["suggestion"], types["suggestion"]
                )
            hit("reused")
        else:
            if writing:
                run._directory(part)
            else:
                check(marker.is_file(), "MISSING_COMMIT")
            rows, links = snapshot.read_chunk(a.snapshot.root, original)
            chunk = adapter.project(
                a, spatial, binding, original, published, rows, links, hit
            )
            decisions = chunk["decision"]
            if "suggestion" in types:
                experimental = suggestions.project(
                    rows, chunk, binding["settings"]["alignment"]["parser"]
                )
                chunk["suggestion"] = experimental
            tables = {k: (chunk[k], s) for k, s in types.items()}
            if writing:
                responses._publish_parts(root, part, "parts", tables)
                hit("publication")
            parts = checked_parts(root, part, types)
            if not writing:
                for key, (expected, schema) in tables.items():
                    responses._part(
                        root, parts[key], expected, schema, check_schema_metadata=False
                    )
        check(
            [d["source_logical_record_number"] for d in decisions]
            == list(range(first, last + 1))
            and all(d["source_file"] == name for d in decisions),
            "FILE_ROW_COVERAGE",
        )
        if "suggestion" in types:
            check(
                [geo.identity(r) for r in experimental]
                == [geo.identity(d) for d in decisions],
                "SUGGESTION_COVERAGE",
            )
            suggested.update(r["resolution"] for r in experimental)
        statuses.update(d["decision_status"] for d in decisions)
        counts.update({k: v["records"] for k, v in parts.items()})
        receipts.append(dict(first=first, last=last, parts=parts))
        progress("publishing" if writing else "reopening", ordinal, last)
    check(
        counts["decision"] == counts["score_row"] == source["expected_source_rows"]
        and counts["assessment"] == counts["score_candidate"]
        and counts["score_evidence"] == 6 * counts["assessment"],
        "FILE_CONSERVATION",
    )
    file = dict(
        source_file=name,
        source_file_sha256=source["source_file_sha256"],
        binding_sha256=geo.digest(binding).hex(),
        counts=dict(counts),
        statuses=dict(statuses),
        chunks=receipts,
    )
    if "suggestion" in types:
        file["suggestions"] = dict(suggested)
    record(root, str((folder / "file.json").relative_to(root)), file, writing)
    hit("file" if writing else "verification")
    progress("publishing" if writing else "reopening", ordinal + 1, 0)
    return file


def project(
    root: Path,
    plan: model.Plan,
    settings: Row,
    writing: bool,
    hit: adapter.Hit,
    progress: Progress,
) -> tuple[Row, str]:
    from . import partitions

    partitioned = settings["version"] == partitions.VERSION

    def pins() -> Row:
        if not partitioned:
            return adapter.pins(root)
        return {
            key: run._sha(root / key)
            for key in (
                "capture/closure.json",
                "dispatch.log",
                "offline/manifest.json",
                "closed.json",
                "intent.json",
            )
        }

    with (
        TemporaryDirectory(prefix="v01-index-") as work,
        closing(sqlite3.connect(Path(work) / "spatial.sqlite")) as db,
    ):
        if partitioned:
            db.execute("pragma cache_size=-16384")
            a = partitions.reopen(root, plan, settings, db, writing, hit)
            saved = pins()
            if writing:
                run._directory(root / "files")
        else:
            saved = adapter.pins(root)
            if not writing or (root / "closed.json").exists():
                record(root, "closed.json", saved, False)
            else:
                check(not (root / "files").exists(), "CLOSED_BINDING_MISSING")
            a = adapter.admit(root, plan, saved)
            validate_capture(a, settings)
            if writing:
                record(root, "closed.json", saved, True)
                run._directory(root / "files")
        spatial = stream.GeographicIndex(db)
        totals = adapter.index(a, plan, spatial, hit, verify=not writing)
        if partitioned:
            totals["partitions"] = a.summary["partitions"]
        binding = dict(
            settings=settings,
            upstream=saved,
            snapshot=a.snapshot.binding_sha256,
            projection=a.projection,
            campaign=a.campaign,
            workload=a.workload_sha256,
            source_manifests=a.source_manifest_hashes,
            membership=spatial.membership.hex(),
            geographic_authority="NONE",
            research_export=False,
        )
        files = {}
        for i, source in enumerate(a.snapshot.manifests):
            files[source["source_file"]] = _file(
                root, a, spatial, binding, source, writing, hit, progress, i
            )
    check(tuple(files) == file_fixture.FILES, "FILE_INVENTORY")
    counts: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    for details in files.values():
        counts.update(details["counts"])
        statuses.update(details["statuses"])
    check(
        counts["decision"] == totals["rows"]
        and counts["score_request_link"] == totals["request_links"]
        and counts["assessment"] == totals["associations"],
        "GLOBAL_CONSERVATION",
    )
    totals.update(counts=dict(counts), statuses=dict(statuses))
    if settings.get("suggestions"):
        summary: Counter[str] = Counter()
        for details in files.values():
            summary.update(details["suggestions"])
        check(
            summary.total() == counts["suggestion"] == totals["rows"],
            "SUGGESTION_CONSERVATION",
        )
        totals["suggestions"] = dict(summary)
    manifest = dict(binding=binding, totals=totals, files=files)
    check(saved == pins(), "UPSTREAM_CHANGED")
    pin = record(root, "manifest.json", manifest, writing)
    return totals, pin


def sealed(root: Path, pin: str) -> Row:
    check(re.fullmatch("[a-f0-9]{64}", pin), "EXPECTED_SHA256_REQUIRED")
    record(root, "_COMMITTED", {"manifest_sha256": pin}, False)
    value: Row = json.loads(snapshot.read_checked(root, "manifest.json", pin))
    return value


def inspect(root: Path, pin: str, name: str, number: int, audit: bool) -> Row:
    """Indexed consultation of a pinned result. Full upstream replay is a separate command."""
    private_directory(root)
    manifest = sealed(root, pin)
    check(name in file_fixture.FILES, "FILE_NAME")
    private_directory(root / "files")
    private_directory(root / "files" / name)
    source = manifest["files"][name]
    record(root, f"files/{name}/file.json", source, False)
    span = [c for c in source["chunks"] if c["first"] <= number <= c["last"]]
    check(len(span) == 1, "RECORD_NUMBER")
    chunk = span[0]
    types = schemas(manifest["binding"])
    parts = checked_parts(root, root / "files" / name / f"{chunk['first']:08d}", types)
    check(parts == chunk["parts"], "INSPECTION_PART")

    def select(relation: str) -> list[Row]:
        return [
            r
            for r in artifact.read_part(root, parts[relation], types[relation])
            if r["source_file"] == name and r["source_logical_record_number"] == number
        ]

    (decision,) = select("decision")
    result: Row = dict(
        domain=manifest["binding"]["settings"]["version"],
        research_export=False,
        decision=decision,
    )
    if "suggestion" in types:
        (suggestion,) = select("suggestion")
        check(geo.identity(suggestion) == geo.identity(decision), "SUGGESTION_JOIN")
        result["experimental_suggestion"] = suggestion
    if audit:
        candidates = []
        for r in select("score_candidate"):
            check(geo.identity(r) == geo.identity(decision), "INSPECTION_JOIN")
            feature = r["candidate"]
            candidates.append(
                dict(
                    original_rank=r["pelias_rank"],
                    score_position=r["score_position"],
                    execution=r["request_execution_id"],
                    exact_points=r["exact_points"],
                    layer=feature["layer"],
                    components={
                        key: feature[key]
                        for key in (
                            "country_a",
                            "postalcode",
                            "locality",
                            "street",
                            "housenumber",
                        )
                    },
                    provider_confidence=feature["confidence"],
                    tie_group=r["evidence_tie_group"],
                    contradictions=r["strong_contradictions"],
                    source=feature["source"],
                    audit_only_point=[feature["longitude"], feature["latitude"]],
                    capture=json.loads(r["capture_evidence_json"]),
                    raw_feature_sha256=feature["raw_feature_sha256"],
                    response_sha256=feature["response_sha256"],
                    offset=feature["feature_byte_offset"],
                    length=feature["feature_byte_length"],
                )
            )
        check(len(candidates) == decision["candidate_count"], "INSPECTION_COVERAGE")
        result.update(
            warning="Synthetic candidates only. Audit geometry is unverified. No research use.",
            alternatives=candidates,
        )
    return result
