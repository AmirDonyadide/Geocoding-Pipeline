"""Bound the accepted Stage 1 offline pilot and independently reopen its coverage."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import shutil
import sqlite3
import sys
from collections import Counter
from collections.abc import Iterator, Sequence
from pathlib import Path
from time import perf_counter

import pyarrow.parquet as pq

from ..execution_policy import require_goethe_nhr_slurm
from ..preprocessing.stages import s11_semantic_contract as semantic
from ..preprocessing.stages.s01_constants import STAGING_COLUMNS
from ..preprocessing.stages.s03_cleaning import (
    clean_stage03_text,
    validate_stage03_runtime,
)
from . import inputs, model, run

ROW_BUDGET = 20_000
APPROVED_PAIR = (48_582, 100_000)
CHUNK_ROWS = 1024
CHUNK_BYTES = 8 * 1024 * 1024


class NoPairWithinBudget(inputs.DeliveryError):
    def __init__(self, source_rows: tuple[int, int]) -> None:
        self.source_rows = source_rows
        super().__init__(f"NO_PAIR_WITHIN_BUDGET_MINIMUM_ROWS={sum(source_rows)}")


class WrongApprovedPair(inputs.DeliveryError):
    def __init__(self, source_rows: tuple[int, int]) -> None:
        self.source_rows = source_rows
        super().__init__("APPROVED_PAIR_ROW_COUNTS_MISMATCH")


def _eligible_pair(
    entries: Sequence[inputs.Row], *, approved_pair: bool = False
) -> tuple[inputs.Row, inputs.Row]:
    eligible = []
    for entry in entries:
        rows = entry["source_rows"]
        if type(rows) is not int or rows <= 0 or entry["staging_rows"] != rows:
            continue
        if entry["status"] != "PASS":
            continue
        try:
            inputs.source_name(entry["source_file"])
            artifact = inputs.source_name(entry["output_file"])
        except inputs.DeliveryError:
            continue
        if (
            len(artifact.parts) == 2
            and artifact.parts[0] == "data"
            and artifact.suffix.lower() == ".parquet"
        ):
            eligible.append(entry)
    eligible.sort(key=lambda entry: (entry["source_rows"], entry["source_file"]))
    if len(eligible) < 2:
        raise inputs.DeliveryError("INSUFFICIENT_ELIGIBLE_COMPLETE_FILES")
    first, second = eligible[:2]
    row_counts = (first["source_rows"], second["source_rows"])
    row_budget = sum(APPROVED_PAIR) if approved_pair else ROW_BUDGET
    if sum(row_counts) > row_budget:
        raise NoPairWithinBudget(row_counts)
    if approved_pair and row_counts != APPROVED_PAIR:
        raise WrongApprovedPair(row_counts)
    return first, second


def _load_pair(
    stage1_root: Path, *, approved_pair: bool = False
) -> tuple[inputs.Source, ...]:
    inputs.reject_holdout(stage1_root)
    stage1_root = stage1_root.resolve(strict=True)
    inputs.reject_holdout(stage1_root)
    path = stage1_root / "dataset_manifest.json"
    inputs.private_file(path)
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != inputs.PRODUCTION_MANIFEST:
        raise inputs.DeliveryError("STAGE1_PRODUCTION_MANIFEST_HASH_MISMATCH")
    manifest = json.loads(raw)
    success_path = stage1_root / "_SUCCESS.json"
    inputs.private_file(success_path)
    success = json.loads(success_path.read_bytes())
    if (
        success.get("dataset_manifest_sha256") != inputs.PRODUCTION_MANIFEST
        or success.get("run_id") != manifest["run_id"]
        or success.get("phase02_completion_gate") != "PASS"
    ):
        raise inputs.DeliveryError("STAGE1_SUCCESS_BINDING_INVALID")
    selected = _eligible_pair(manifest["files"], approved_pair=approved_pair)
    if approved_pair and selected[0]["source_sha256"] == selected[1]["source_sha256"]:
        raise inputs.DeliveryError("APPROVED_PAIR_SOURCE_IDENTITIES_NOT_DISTINCT")
    return inputs.load_stage1_sources(
        stage1_root,
        [entry["source_file"] for entry in selected],
        sum(APPROVED_PAIR) if approved_pair else ROW_BUDGET,
    )


def _footers(sources: Sequence[inputs.Source], parent: Path) -> inputs.Row:
    sizes, uncompressed, max_column_chunks, max_row_groups = [], [], [], []
    for source in sources:
        inputs.private_file(source.path)
        if run._sha(source.path) != source.artifact_sha256:
            raise inputs.DeliveryError("INPUT_ARTIFACT_HASH_MISMATCH")
        sizes.append(source.path.stat().st_size)
        with pq.ParquetFile(source.path, page_checksum_verification=True) as shard:
            metadata = shard.metadata
            if metadata.num_rows != source.rows:
                raise inputs.DeliveryError("STAGE1_SHARD_ROW_COUNT_MISMATCH")
            groups = [metadata.row_group(i) for i in range(metadata.num_row_groups)]
            uncompressed.append(sum(group.total_byte_size for group in groups))
            max_row_groups.append(max(group.total_byte_size for group in groups))
            max_column_chunks.append(
                max(
                    group.column(i).total_uncompressed_size
                    for group in groups
                    for i in range(group.num_columns)
                )
            )
    free = shutil.disk_usage(parent).free
    # Admit only the observed workload with room for copies of raw/derived text,
    # Parquet overhead, registries and one interrupted attempt.
    estimated_required = 512 * 1024**2 + 12 * (sum(sizes) + sum(uncompressed))
    if free < estimated_required:
        raise inputs.DeliveryError("INSUFFICIENT_SPACE_FOR_PILOT_ESTIMATE")
    return {
        "selected_shard_bytes": sizes,
        "parquet_declared_uncompressed_bytes": uncompressed,
        "largest_declared_column_chunk_bytes": max_column_chunks,
        "largest_declared_row_group_bytes": max_row_groups,
        "available_output_filesystem_bytes": free,
        "estimated_working_space_bytes": estimated_required,
    }


def _countries(
    sources: Sequence[inputs.Source], *, singleton_bytes: int | None
) -> tuple[str, ...]:
    countries = set()
    for source in sources:
        for row in inputs.verified_rows(source, inputs.STAGE1_SCOPE):
            run._admitted_row_bytes(row, CHUNK_BYTES, singleton_bytes)
            cleaned = clean_stage03_text(row["country_iso_code"]).value
            if (country := model.normalized_country(cleaned)) is not None:
                countries.add(country)
    return tuple(sorted(countries))


def _read_parquet(root: Path, receipt: inputs.Row, key: str) -> Iterator[inputs.Row]:
    with pq.ParquetFile(
        root / receipt[key]["path"], page_checksum_verification=True
    ) as table:
        if table.metadata.num_rows != receipt[key]["records"]:
            raise inputs.DeliveryError("PILOT_RECEIPT_COUNT_MISMATCH")
        for batch in table.iter_batches(batch_size=32):
            yield from batch.to_pylist()


def _verify_source(
    source: inputs.Source,
    root: Path,
    receipts: Sequence[inputs.Row],
    countries: Sequence[str],
    counts: Counter[str],
    reasons: Counter[str],
) -> Counter[bytes]:
    originals = inputs.verified_rows(source, inputs.STAGE1_SCOPE)
    semantic_links: Counter[bytes] = Counter()
    seen = 0
    for receipt in receipts:
        run._verify_receipt(root, receipt)
        rows = _read_parquet(root, receipt, "rows")
        links = _read_parquet(root, receipt, "request_map")
        if receipt["first_record"] != seen + 1:
            raise inputs.DeliveryError("PILOT_ROW_COVERAGE_MISMATCH")
        for observed in rows:
            expected = next(originals, None)
            if expected is None or any(
                expected[name] != observed[name] for name in STAGING_COLUMNS
            ):
                raise inputs.DeliveryError("PILOT_ORIGINAL_ROW_MISMATCH")
            seen += 1
            base, requests = model.project(expected, countries)
            status = (
                model.Status.NOT_YET_PROCESSED
                if requests
                else model.Status.NO_ELIGIBLE_QUERY
            )
            reason = "OFFLINE_NO_RESPONSE_SOURCE" if requests else base["reason"]
            if observed != base | {
                "processing_status": status,
                "reason": reason,
                "query_count": len(requests),
                "response_mode": model.ResponseMode.NONE,
            }:
                raise inputs.DeliveryError("PILOT_DERIVED_ROW_MISMATCH")
            counts[status] += 1
            reasons[reason] += 1
            for request in requests:
                if next(links, None) != {
                    "source_file": source.source_file,
                    "source_logical_record_number": seen,
                    "stable_source_row_id_v1": expected["stable_source_row_id_v1"],
                    "query_semantic_id": request.semantic_id,
                    "request_execution_id": None,
                    "representation": request.representation,
                    "processing_status": model.Status.NOT_YET_PROCESSED,
                    "reason": "OFFLINE_NO_RESPONSE_SOURCE",
                    "response_origin": model.ResponseMode.NONE,
                    "geographic_candidates": [],
                }:
                    raise inputs.DeliveryError("PILOT_REPRESENTATION_MAP_MISMATCH")
                semantic_links[request.semantic_id] += 1
        if next(links, None) is not None or receipt["last_record"] != seen:
            raise inputs.DeliveryError("PILOT_ROW_OR_LINK_COVERAGE_MISMATCH")
    if seen != source.rows or next(originals, None) is not None:
        raise inputs.DeliveryError("PILOT_ROW_COVERAGE_MISMATCH")
    return semantic_links


def _verify_offline(root: Path, plan: model.Plan, summary: inputs.Row) -> inputs.Row:
    summary_path = root / "manifest.json"
    inputs.private_file(summary_path)
    manifest = json.loads(summary_path.read_bytes())
    binding_sha = hashlib.sha256(
        model.json_text(manifest["binding"]).encode()
    ).hexdigest()
    paths = [
        f"files/{source.key}/manifest.json"
        for source in sorted(plan.sources, key=lambda source: source.source_file)
    ]
    if manifest["summary"] != summary or manifest["source_manifests"] != paths:
        raise inputs.DeliveryError("PILOT_MANIFEST_BINDING_MISMATCH")
    counts: Counter[str] = Counter()
    reasons: Counter[str] = Counter()
    per_file = []
    file_chunks = []
    parquet_bytes = 0
    for source in plan.sources:
        path = root / "files" / source.key / "manifest.json"
        inputs.private_file(path)
        source_manifest = json.loads(path.read_bytes())
        receipts = source_manifest.pop("chunks")
        if source_manifest != {
            "scope": plan.scope,
            "response_mode": model.ResponseMode.NONE,
            "binding_sha256": binding_sha,
            **source.binding(),
        }:
            raise inputs.DeliveryError("PILOT_SOURCE_MANIFEST_MISMATCH")
        per_file.append(
            _verify_source(source, root, receipts, plan.countries, counts, reasons)
        )
        file_chunks.append(len(receipts))
        parquet_bytes += sum(
            (root / receipt[key]["path"]).stat().st_size
            for receipt in receipts
            for key in ("rows", "request_map")
        )
    chunk_count = sum(file_chunks)
    first, second = per_file
    all_links = first + second
    shared = first.keys() & second.keys()
    registry = root / "registry.sqlite"
    inputs.private_file(registry)
    db = sqlite3.connect(registry.as_uri() + "?mode=ro", uri=True)
    try:
        registered = set()
        for request_id, raw in db.execute(
            "SELECT semantic_id,core FROM semantic_requests"
        ):
            if semantic.semantic_id(raw) != request_id:
                raise inputs.DeliveryError("PILOT_REGISTRY_CORE_MISMATCH")
            registered.add(request_id)
        if registered != all_links.keys():
            raise inputs.DeliveryError("PILOT_REGISTRY_COVERAGE_MISMATCH")
        if db.execute("SELECT COUNT(*) FROM chunks").fetchone()[0] != chunk_count:
            raise inputs.DeliveryError("PILOT_CHECKPOINT_COVERAGE_MISMATCH")
    finally:
        db.close()
    if (
        counts != summary["row_statuses"]
        or sum(counts.values()) != summary["checkpointed_rows"]
        or summary["checkpointed_rows"] != sum(source.rows for source in plan.sources)
        or summary["uncheckpointed_source_rows"] != 0
        or summary["published_source_files"] != len(plan.sources)
        or summary["unique_semantic_requests"] != len(all_links)
        or summary["unique_request_executions"] != 0
    ):
        raise inputs.DeliveryError("PILOT_COVERAGE_SUMMARY_MISMATCH")
    return {
        "commit_manifest_sha256": run._sha(summary_path),
        "checkpoints": chunk_count,
        "verified_file_row_counts": [source.rows for source in plan.sources],
        "file_checkpoint_counts": file_chunks,
        "committed_parquet_bytes": parquet_bytes,
        "registry_bytes": registry.stat().st_size,
        "representation_links": sum(all_links.values()),
        "file_request_counts": [len(first), len(second)],
        "file_link_counts": [sum(first.values()), sum(second.values())],
        "cross_file_shared_requests": len(shared),
        "cross_file_shared_request_links": sum(all_links[key] for key in shared),
        "row_reasons": dict(reasons),
    }


def execute_pilot(
    stage1_root: Path,
    campaign: Path,
    *,
    commit: str,
    approved_pair: bool = False,
) -> inputs.Row:
    require_goethe_nhr_slurm("delivery_v01_bounded_offline_pilot")
    validate_stage03_runtime()
    inputs.reject_holdout(campaign)
    if (
        campaign.resolve(strict=True) != campaign
        or not campaign.is_dir()
        or campaign.stat().st_mode & 0o777 != 0o700
    ):
        raise inputs.DeliveryError("PRIVATE_PILOT_CAMPAIGN_DIR_REQUIRED")
    started = perf_counter()
    row_budget = sum(APPROVED_PAIR) if approved_pair else ROW_BUDGET
    job_id = os.environ["SLURM_JOB_ID"]
    try:
        sources = _load_pair(stage1_root, approved_pair=approved_pair)
    except (NoPairWithinBudget, WrongApprovedPair) as exc:
        evidence: inputs.Row = {
            "pilot_outcome": (
                "BLOCKED_BY_ROW_CEILING"
                if isinstance(exc, NoPairWithinBudget)
                else "BLOCKED_BY_APPROVED_PAIR_MISMATCH"
            ),
            "source_row_budget": row_budget,
            "minimum_pair_source_rows": list(exc.source_rows),
            "minimum_combined_source_rows": sum(exc.source_rows),
            "protected_shards_opened": 0,
            "published_source_files": 0,
            "service_calls": 0,
            "available_output_filesystem_bytes": shutil.disk_usage(campaign).free,
            "job_id": job_id,
            "implementation_git_sha": commit,
            "stage1_manifest_sha256": inputs.PRODUCTION_MANIFEST,
        }
        run._publish_once(
            campaign / f"verification-{evidence['job_id']}.json", evidence
        )
        return evidence
    if approved_pair:
        run._publish_once(
            campaign / "selected-inputs.json",
            {
                "implementation_git_sha": commit,
                "stage1_manifest_sha256": inputs.PRODUCTION_MANIFEST,
                "source_row_budget": row_budget,
                "sources": [source.binding() for source in sources],
            },
        )
    # A selection receipt remains stable across resumes. Storage observations are
    # recorded with the actual verifying job because free capacity is mutable.
    storage = _footers(sources, campaign)
    singleton_bytes = model.SINGLETON_MAX_BYTES if approved_pair else None
    if singleton_bytes is not None:
        # Row groups can dominate native decoding even when Python chunks
        # are small. Reserve headroom for decoder workspaces, output
        # conversion, and the per-file request counters during verification.
        requested_memory = int(os.environ["SLURM_MEM_PER_NODE"]) * 1024**2
        estimated_memory = (
            1024**3
            + 8 * max(storage["largest_declared_row_group_bytes"])
            + 32 * (CHUNK_BYTES + singleton_bytes)
            + 2 * row_budget * 1024
        )
        storage.update(
            requested_memory_bytes=requested_memory,
            estimated_working_memory_bytes=estimated_memory,
        )
        run._publish_once(campaign / f"resource-check-{job_id}.json", storage)
        if estimated_memory > requested_memory:
            raise inputs.DeliveryError("INSUFFICIENT_MEMORY_FOR_PILOT_ESTIMATE")
    countries = _countries(sources, singleton_bytes=singleton_bytes)
    plan = model.Plan(
        sources,
        inputs.STAGE1_SCOPE,
        model.ResponseMode.NONE,
        countries,
        chunk_rows=CHUNK_ROWS,
        chunk_bytes=CHUNK_BYTES,
        singleton_bytes=singleton_bytes,
    )
    root = campaign / "cleaned-with-planned-requests"
    run._publish_once(
        campaign / "selection.json",
        {
            "implementation_git_sha": commit,
            "stage1_manifest_sha256": inputs.PRODUCTION_MANIFEST,
            "source_selection_rule": "nonempty_eligible_pass_stage1_by_rows_then_source_file",
            "source_row_budget": row_budget,
            "output_scope": "CLEANED_COMPLETE_SOURCE_FILES_WITH_PLANNED_REQUESTS",
            "input_scope": inputs.STAGE1_SCOPE,
            "country_allowlist": list(countries),
            "country_reference_sha256": model.country_reference().sha256,
            "sources": [source.binding() for source in sources],
            "chunk_rows": CHUNK_ROWS,
            "chunk_bytes": CHUNK_BYTES,
            "oversized_record_policy": plan.singleton_policy(),
        },
    )
    ready = perf_counter()
    summary = run.stage1_offline(plan, root)
    published = perf_counter()
    result = _verify_offline(root, plan, summary)
    verified = perf_counter()
    if (
        run.stage1_offline(plan, root) != summary
        or _verify_offline(root, plan, summary) != result
    ):
        raise inputs.DeliveryError("PILOT_RESUME_CHANGED_COMMITTED_OUTPUTS")
    evidence = {
        "pilot_outcome": "PILOT_VERIFIED",
        **summary,
        **result,
        **storage,
        "selected_source_row_counts": [source.rows for source in sources],
        "derived_country_count": len(countries),
        "job_id": os.environ["SLURM_JOB_ID"],
        "implementation_git_sha": commit,
        "stage1_manifest_sha256": inputs.PRODUCTION_MANIFEST,
        "output_scope": "CLEANED_COMPLETE_SOURCE_FILES_WITH_PLANNED_REQUESTS",
        "service_calls": 0,
        "verified_originals_links_and_resume": True,
        "preflight_seconds": round(ready - started, 3),
        "publish_seconds": round(published - ready, 3),
        "verify_seconds": round(verified - published, 3),
        "resume_and_reverify_seconds": round(perf_counter() - verified, 3),
        "processing_peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        * 1024,
    }
    run._publish_once(campaign / f"verification-{evidence['job_id']}.json", evidence)
    return evidence


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage1-root", required=True, type=Path)
    parser.add_argument("--campaign", required=True, type=Path)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--approved-148582-pair", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        evidence = execute_pilot(
            args.stage1_root,
            args.campaign,
            commit=args.commit,
            approved_pair=args.approved_148582_pair,
        )
    except inputs.DeliveryError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except Exception as exc:
        # Protected object names or row values must stay out of scheduler logs.
        print("PILOT_EXECUTION_ERROR", type(exc).__name__, file=sys.stderr)
        return 1
    print(model.json_text(evidence))
    return int(
        args.approved_148582_pair and evidence["pilot_outcome"] != "PILOT_VERIFIED"
    )


if __name__ == "__main__":
    sys.exit(main())
