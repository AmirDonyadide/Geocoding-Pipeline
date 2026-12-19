"""Reconcile and publish the exact retained DEVELOPMENT 12A catalog, without a build."""
from . import s12_b2_catalog as catalog

import argparse
from contextlib import ExitStack, closing
import hashlib
from itertools import zip_longest
import os
import re
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import time

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from typing import Any, Callable, Iterable
    from . import s12_public_operations as public

from ...execution_policy import require_goethe_nhr_slurm
from . import s11_semantic_assets as upstream_assets
from . import s11_semantic_input as upstream
from . import s12_b2_allocation_limits as limits
from . import s12_b2_contract as _export_b
from . import s12_b2_lineage as lineage
from . import s12_b2_publication as publication
from . import s12_storage as _export_io
from . import s12a_local_preparation as local
from . import s12a_retained_cost as cost
from . import s12a_retained_state as retained
from .s12_b2_runtime import OfflineGuard
from .s12a_public_object_validation import PublicObjectValidation
b = _export_b
io = _export_io

VERSION = "stage12a_retained_reconciliation_v1"
PROOF_PATH = local.CONTROLLED_ROOT / (
    "artifacts/stage12a_cost_20261213T193800Z_aae2c28c9e98/result.json"
)
EVIDENCE: dict[str, Any] = {
    "job_id": 1829328,
    "source_sha": "fd60ff699fe4b9832bf4173605c316370dbc3f7d",
    "result_sha256": "65d50e7def119092f0acb3a78d0d6c8bb1b32c3a4fe3188ca94d26ace5bc2571",
    "catalog_sha256": cost.SELECTED_CATALOG_SHA,
    "temporary_policy": cost.TEMP_POLICY,
}
PHASES = ("RECONCILIATION", "PUBLICATION", "REOPENING")
CODES = {
    "S12A_RECONCILE_CONTROL",
    "S12A_RECONCILE_PROOF",
    "S12A_RECONCILE_TOTALITY",
    "S12A_RECONCILE_SOURCE",
    "S12A_RECONCILE_CONTEXT",
    "S12A_RECONCILE_CHANNEL",
    "S12A_RECONCILE_HYPOTHESIS",
    "S12A_RECONCILE_FAMILY",
    "S12A_RECONCILE_SEMANTIC",
    "S12A_RECONCILE_MAPPING",
    "S12A_RECONCILE_COPY",
    "S12A_RECONCILE_REOPEN",
    "S12A_RECONCILE_TEMP",
    "S12A_CONTROLLED_LOCATION",
    "S12A_DISK_LIMIT",
    "S12A_FREE_SPACE",
    "S12A_RUNTIME_LIMIT",
    "S12A_SOURCE_BINDING",
    "S12A_ARTIFACT_SEAL",
    "S12A_ARTIFACT_CHANGED",
    "B2_CATALOG_INTEGRITY",
    "B2_CATALOG_RELATIONS",
    "B2_CATALOG_TOTALITY",
    "B2_CATALOG_HASH",
    "B2_CATALOG_MEMBERSHIP",
    "B2_SOURCE_LINEAGE",
    "B2_LINEAGE_MISMATCH",
}
BLOCK = 8 * 2**20


def authorization(config: 'dict[str, Any]') -> 'dict[str, Any]':
    return {
        "schema_version": VERSION,
        "operation": local.RETAINED_OPERATION,
        "population_scope": b.DEVELOPMENT,
        "authorization_source": "EXPLICIT_PROJECT_OWNER_INSTRUCTION_FOR_ONE_OFFLINE_ALLOCATION",
        "reviewed_evidence": EVIDENCE,
        "prior_timed_out_job_id": 1829359,
        "application_seconds": config["operating_policy"]["application_seconds"],
        "scheduler_seconds": config["operating_policy"]["scheduler_seconds"],
        "configuration_core_sha256": b.digest(
            {
                k: v
                for k, v in config.items()
                if k not in {"authorization_record_path", "authorization_record_sha256"}
            }
        ),
    }


def operating_successor(original: 'dict[str, Any]') -> 'dict[str, Any]':
    """Preserve the accepted operating-record reference and pin the new interval."""
    return {
        **original["operating_policy"],
        "schema_version": local.RETAINED_OPERATING_POLICY,
        "application_seconds": local.RETAINED_APPLICATION_SECONDS,
        "scheduler_seconds": local.RETAINED_SCHEDULER_SECONDS,
    }


def validate_config(config: 'dict[str, Any]', original: 'dict[str, Any]') -> None:
    local.validate_config(config)
    # The original frozen configuration supplies the exact accepted roots and policies.
    allowed_updates = {
        "source_git_sha",
        "authorization_record_path",
        "authorization_record_sha256",
        "output_path",
        "scratch_path",
        "operation",
        "resources",
        "retained_evidence",
        "operating_policy",
    }
    b.require(
        config["operation"] == local.RETAINED_OPERATION
        and config["retained_evidence"] == EVIDENCE
        and config["operating_policy"] == operating_successor(original)
        and {k: v for k, v in config.items() if k not in allowed_updates}
        == {k: v for k, v in original.items() if k not in allowed_updates}
        and config["resources"]
        == {
            **original["resources"],
            "max_duration_seconds": local.RETAINED_APPLICATION_SECONDS,
            "max_generated_disk_bytes": 256 * 2**30,
            "minimum_free_bytes": 512 * 2**30,
        },
        "S12A_RECONCILE_CONTROL",
    )


def validate_run_paths(config: 'dict[str, Any]', config_path: 'Path') -> None:
    root = local.CONTROLLED_ROOT
    run_id = config_path.parent.name
    b.require(
        re.fullmatch(r"stage12a_reconcile_[0-9]{8}T[0-9]{6}Z_[a-f0-9]{12}", run_id)
        is not None
        and config_path == root / "controls" / run_id / "CONFIGURATION.record"
        and Path(config["authorization_record_path"])
        == config_path.with_name("AUTHORIZATION.record")
        and Path(config["output_path"]) == root / "artifacts" / run_id
        and Path(config["scratch_path"]) == root / "scratch" / run_id,
        "S12A_RECONCILE_CONTROL",
    )


def compare_rows(expected: 'Any', actual: 'Iterable[Any]', code: 'str') -> 'Any':
    absent = object()
    count = 0
    for left, right in zip_longest(expected, actual, fillvalue=absent):
        b.require(left is not absent and right is not absent and left == right, code)
        count += 1
    return count


def compare_lineage(db: 'Any', sources: 'Any', contexts: 'Any', authority: 'public.Authority') -> 'Any':
    """Compare every canonical byte, including ordered channels and zero-query contexts."""
    totals = {
        "sources": compare_rows(
            (
                (bytes.fromhex(row["stable_source_row_id_v1"]), b.canonical(row))
                for row in sources
            ),
            db.execute("select source,body from source_lineage order by source"),
            "S12A_RECONCILE_SOURCE",
        ),
        "contexts": 0,
        "channels": 0,
    }
    seen = set()
    for row in contexts:
        uid = bytes.fromhex(row["query_context_id"])
        source = bytes.fromhex(row["stable_source_row_id_v1"])
        meta = {**row, "channels": []}
        authority.require("lineage_context", row["origin_sha256"], meta)
        b.require(
            uid not in seen
            and db.execute(
                "select source,metadata from context where u=?", (uid,)
            ).fetchone()
            == (source, b.canonical(meta)),
            "S12A_RECONCILE_CONTEXT",
        )
        seen.add(uid)
        totals["channels"] += compare_rows(
            (
                (idx, b.canonical(channel))
                for idx, channel in enumerate(row["channels"])
            ),
            db.execute(
                "select ordinal,body from channel where u=? order by ordinal", (uid,)
            ),
            "S12A_RECONCILE_CHANNEL",
        )
    totals["contexts"] = len(seen)
    for count, table in (("contexts", "context"), ("channels", "channel")):
        b.require(
            db.execute(f"select count(*) from {table}").fetchone() == (totals[count],),
            "S12A_RECONCILE_TOTALITY",
        )
    return totals


def compare_stage10(db: 'Any', stage10: 'Any') -> 'dict[str, Any]':
    s11 = catalog.s11
    return {
        "hypothesis_links": compare_rows(
            (
                (
                    row["hypothesis_id"],
                    s11.semantic_id(
                        s11.core_bytes(
                            s11.project(row["intent"], row["selection_status"])
                        )
                    ),
                    row["query_context_id"],
                    row["stable_source_row_id_v1"],
                    row["stage08_representation"],
                )
                for row in publication.sql_rows(
                    stage10, "select * from h order by hypothesis_id"
                )
            ),
            (
                (h, q, uid, source, io.metadata(raw)["representation"])
                for h, q, uid, source, raw in db.execute(
                    "select h.h,h.q,h.u,c.source,c.metadata "
                    "from hypothesis h join context c on c.u=h.u order by h.h"
                )
            ),
            "S12A_RECONCILE_HYPOTHESIS",
        ),
        "family_decisions": compare_rows(
            (
                (row["query_context_id"], row["family"], row["hypothesis_id"])
                for row in publication.sql_rows(
                    stage10, "select * from d order by query_context_id,family"
                )
            ),
            db.execute("select u,name,h from family order by u,name"),
            "S12A_RECONCILE_FAMILY",
        ),
    }


def compare_stage11(db: 'Any', relations: 'dict[str, Callable[..., Any]]') -> 'dict[str, Any]':
    return {
        "semantic_requests": compare_rows(
            (
                (
                    row["query_semantic_id"],
                    catalog.s11.core_bytes(row["core"]),
                    row["core"]["search_mode"],
                    row["core"]["boundary_country"],
                )
                for row in relations["semantic_request"]()
            ),
            db.execute("select q,core,mode,country from semantic order by q"),
            "S12A_RECONCILE_SEMANTIC",
        ),
        "mapping_links": compare_rows(
            (
                (row["hypothesis_id"], row["query_semantic_id"])
                for row in relations["hypothesis_request_map"]()
            ),
            db.execute("select h,q from mapping order by h"),
            "S12A_RECONCILE_MAPPING",
        ),
    }


def reconcile(db: 'Any', config: 'dict[str, Any]', repo: 'Any', scratch: 'Path', authority: 'local.Authority', progress: 'Callable[..., Any]') -> 'tuple[Any, ...]':
    binding = config["input_binding"]
    roots = {key: Path(path) for key, path in config["accepted_roots"].items()}
    memory = config["resources"]["duckdb_memory_bytes"]
    with ExitStack() as stack:
        public = stack.enter_context(
            closing(PublicObjectValidation(config["source_git_sha"]))
        )
        project = stack.enter_context(
            closing(
                lineage.LineageProjection.open(
                    stage06_root=roots["stage06"],
                    stage08_root=roots["stage08"],
                    stage09_root=roots["stage09"],
                    scratch=scratch / "lineage",
                    memory_bytes=memory,
                    authority=authority,
                    interpretation=local.INTERPRETATION,
                    interpretation_sha256=b.digest(local.INTERPRETATION),
                    progress=progress,
                    public_object_validation=public,
                )
            )
        )
        project.freeze_reference_inputs(scratch / "lineage", memory)
        project.index_reference_objects(scratch / "lineage", hot_path=True)
        authority.bind_projection(project)
        project.assert_accepted_chain()
        stage11 = catalog.load_stage11(roots["stage11"], binding, authority)
        authority.require(
            "lineage_projection", project.binding_sha256, {"input": binding}
        )
        project.validate()
        stage10 = upstream.load_accepted(repo, upstream_assets.verify(repo))
        b.require(
            (project.accepted.context_binding, project.accepted.identifier)
            == stage10.identity_arguments[:2],
            "S12A_RECONCILE_CONTROL",
        )
        stage10_scratch = scratch / "stage10"
        io.reserve(stage10_scratch)
        with closing(
            limits.duck_connect(
                catalog.s11io.connect,
                stage10_scratch,
                memory=str(memory) + "B",
                threads=1,
            )
        ) as inputs:
            stage10.register(inputs)
            upstream.validate(stage10, inputs)
            counts = compare_lineage(
                db, project.source_rows(), project.rows(), authority
            )
            counts.update(compare_stage10(db, inputs))
            counts.update(compare_stage11(db, stage11))
        for key in counts.keys() & local.EXPECTED_COUNTS.keys():
            b.require(
                counts[key] == local.EXPECTED_COUNTS[key], "S12A_RECONCILE_TOTALITY"
            )
        provenance = {
            "stage11_manifest": stage11.manifest,
            "stage10_binding": dict(stage10.binding),
            "lineage_binding": dict(project.accepted.binding),
            "lineage_projection_sha256": project.binding_sha256,
        }
        local.validate_provenance(provenance, config)
        graph = local.input_graph(provenance)
        b.require(
            config["resources"]["max_generated_disk_bytes"]
            >= 32 * sum(x["bytes"] for x in graph),
            "S12A_DISK_LIMIT",
        )
        # Keep the five, bracketed accepted-input passes required by the 12A contract.
        project.validate()
        project.validate()
        return provenance, counts, public.report(provenance), b.digest(graph)


def retained_identity(bound: 'retained.BoundFile', expected: 'Any') -> None:
    bound.check()
    retained.no_sidecars(bound.path)
    # Linux device numbers can differ across compute nodes. The mount-local
    # descriptor/device identity is separately held by BoundFile throughout.
    b.require(
        {k: v for k, v in bound.expected.items() if k != "device"}
        == {k: v for k, v in expected.items() if k != "device"},
        "S12A_RECONCILE_PROOF",
    )


def hash_or_copy(bound: 'retained.BoundFile', check: 'Callable[[], None]', destination: 'Path | None'=None) -> 'str':
    digest = hashlib.sha256()
    size = 0
    fd = None
    try:
        if destination is not None:
            fd = os.open(
                destination, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600
            )
        assert bound.fd is not None
        while block := os.pread(bound.fd, BLOCK, size):
            check()
            size += len(block)
            b.require(size <= bound.expected["bytes"], "S12A_RECONCILE_COPY")
            digest.update(block)
            if fd is not None:
                remaining = memoryview(block)
                while remaining:
                    written = os.write(fd, remaining)
                    b.require(written > 0, "S12A_RECONCILE_COPY")
                    remaining = remaining[written:]
        if fd is not None:
            os.fsync(fd)
        bound.check()
        b.require(size == bound.expected["bytes"], "S12A_RECONCILE_COPY")
        return digest.hexdigest()
    finally:
        if fd is not None:
            os.close(fd)


def publish(out: 'Path', config: 'dict[str, Any]', bound: 'retained.BoundFile', expected_identity: 'Iterable[Any]', provenance: 'dict[str, Any]', check: 'Callable[[], None]', expected_sha: 'str') -> 'Any':
    pending, artifact = out / "pending", out / "artifact"
    io.reserve(pending)
    retained_identity(bound, expected_identity)
    b.require(
        hash_or_copy(bound, check, pending / "catalog.sqlite") == expected_sha
        and catalog.s11.sha256_file(pending / "catalog.sqlite") == expected_sha,
        "S12A_RECONCILE_COPY",
    )
    retained_identity(bound, expected_identity)
    raw = b.canonical(provenance)
    io.write(pending / "binding.json", b.canonical(config["input_binding"]))
    io.write(pending / "accepted_inputs.json", raw)
    seal = local.artifact_seal(config, expected_sha, b.sha(raw).hex())
    io.write(pending / "_COMMITTED", b.canonical(seal))
    b.require(
        not artifact.exists() and not artifact.is_symlink(), "S12A_RECONCILE_COPY"
    )
    check()
    os.rename(pending, artifact)
    io.fsync_directory(out)
    retained_identity(bound, expected_identity)
    return seal


def configure_temp(db: 'Any') -> None:
    b.require(db.execute("pragma temp_store").fetchone() == (1,), "S12A_RECONCILE_TEMP")
    db.execute("pragma temp.auto_vacuum=NONE")
    b.require(
        db.execute("pragma temp.auto_vacuum").fetchone() == (0,)
        and db.execute("pragma temp.page_count").fetchone() == (0,)
        and db.execute("pragma temp.freelist_count").fetchone() == (0,),
        "S12A_RECONCILE_TEMP",
    )
    page = db.execute("pragma temp.page_size").fetchone()[0]
    b.require(page == 4096, "S12A_RECONCILE_TEMP")
    cap = cost.MAX_NAMED_TEMP // page
    b.require(
        db.execute(f"pragma temp.max_page_count={cap}").fetchone() == (cap,),
        "S12A_RECONCILE_TEMP",
    )
    db.set_authorizer(cost._authorize)


def read_proof() -> 'Any':
    proof = retained.read_record(PROOF_PATH, EVIDENCE["result_sha256"])
    return validate_proof(proof)


def validate_proof(proof: 'dict[str, Any]') -> 'Any':
    temp = cost.decode_temporary_storage(proof["temporary_storage"])
    b.require(
        proof["source_git_sha"] == EVIDENCE["source_sha"]
        and proof["catalog_sha256"] == EVIDENCE["catalog_sha256"]
        and proof["hash_bytes_read"] == retained.EXPECTED["bytes"]
        and proof["closure_complete"] is True
        and proof["input_after_verified"] is True
        and proof["input_identity_before"] == proof["input_identity_after"]
        and proof["outcomes"]["VALIDATE_RELATIONS"]["status"] == "COMPLETE"
        and temp["compared_mask"] == 63
        and temp["policy"] == EVIDENCE["temporary_policy"]
        and proof["temp_page_cap_bytes"] == cost.MAX_NAMED_TEMP,
        "S12A_RECONCILE_PROOF",
    )
    return proof


def run(config: 'dict[str, Any]', repository: 'Path', guard: 'Any', mode: 'str', started: 'float') -> None:
    out, scratch = Path(config["output_path"]), Path(config["scratch_path"])
    anchor = local.CONTROLLED_ROOT
    if mode == "publish":
        io.reserve(out)
        io.reserve(scratch)
        io.reserve(scratch / "sqlite_spill")
    spill = scratch / "sqlite_spill"
    parents = retained.parents(out / "_", anchor) + retained.parents(
        spill / "_", anchor
    )
    b.require(os.environ.get("SQLITE_TMPDIR") == str(spill), "S12A_RECONCILE_CONTROL")
    initial_free = {
        role: shutil.disk_usage(path).free
        for role, path in (("artifact", out), ("temporary", spill))
    }
    last_scan = float("-inf")
    bounds = config["resources"]

    def check(force: bool=False) -> None:
        nonlocal last_scan
        now = local.check_duration(started, bounds["max_duration_seconds"])
        guard.assert_active()
        if force or now - last_scan >= 10:
            last_scan = now
            for path, identity in parents:
                current = retained.identity(path.lstat())
                b.require(
                    path.resolve(strict=True) == path
                    and all(
                        current[k] == identity[k]
                        for k in ("device", "inode", "uid", "mode")
                    ),
                    "S12A_CONTROLLED_LOCATION",
                )
            local._generated_disk_bytes(
                out, scratch, bounds["max_generated_disk_bytes"]
            )
            for path in (out, spill):
                b.require(
                    shutil.disk_usage(path).free >= bounds["minimum_free_bytes"],
                    "S12A_FREE_SPACE",
                )

    first_guard_failure: 'list[Any]' = []
    check = local.remember_guard_failure(check, first_guard_failure)

    common = {
        "schema_version": VERSION,
        "job_id": int(os.environ["SLURM_JOB_ID"]),
        "source_git_sha": config["source_git_sha"],
        "configuration_sha256": b.digest(config),
    }

    def emit(row: 'Any') -> None:
        print(b.canonical(row).decode("utf-8").rstrip("\n"), flush=True)

    def phase(name: 'str', action: 'Callable[..., Any]') -> None:
        begin = time.monotonic()
        marker = {
            **common,
            "phase": name,
            "started_after_ms": int((begin - started) * 1000),
        }
        io.write(out / (name.lower() + ".start"), b.canonical(marker))
        emit(marker)
        try:
            values = action()
            check(True)
        except Exception as failure:
            try:
                local.restore_sqlite_guard(failure, first_guard_failure)
            except Exception as error:
                write_failure(name, marker, begin, error)
                raise
        receipt = {
            **marker,
            "status": "PASS",
            "elapsed_ms": int((time.monotonic() - begin) * 1000),
            **values,
        }
        io.write(out / (name.lower() + ".json"), b.canonical(receipt))
        emit(receipt)

    def write_failure(name: 'str', marker: 'dict[str, Any]', begin: 'float', error: 'BaseException') -> None:
        code = error.args[0] if error.args and type(error.args[0]) is str else None
        receipt = {
            **marker,
            "status": "FAIL",
            "elapsed_ms": int((time.monotonic() - begin) * 1000),
            "code": code
            if code in CODES
            else local.safe_failure(error, "CONFIGURATION")["code"],
            "sqlite_errorcode": getattr(error, "sqlite_errorcode", None)
            if isinstance(error, sqlite3.Error)
            else None,
        }
        io.write(out / (name.lower() + ".json"), b.canonical(receipt))
        emit(receipt)

    check(True)
    proof = read_proof()
    sha = EVIDENCE["catalog_sha256"]
    if mode == "publish":
        with closing(retained.BoundFile(retained.CATALOG_PATH)) as bound:
            checked = {}

            def reconcile_phase() -> 'dict[str, Any]':
                retained_identity(bound, proof["input_identity_after"])
                b.require(hash_or_copy(bound, check) == sha, "S12A_RECONCILE_PROOF")
                authority = local.Authority(config, guard, check)
                with (
                    io.cooperative_io(check),
                    closing(catalog.connect(bound.path, read_only=True)) as db,
                ):
                    db.execute("pragma query_only=ON")
                    db.set_authorizer(cost._authorize)
                    provenance, counts, public, graph_digest = reconcile(
                        db,
                        config,
                        repository,
                        scratch,
                        authority,
                        lambda boundary: emit(
                            {
                                **common,
                                "boundary": boundary,
                                "elapsed_ms": int((time.monotonic() - started) * 1000),
                            }
                        ),
                    )
                retained_identity(bound, proof["input_identity_after"])
                checked["provenance"] = provenance
                return dict(
                    counts=counts,
                    selected_input_graph_sha256=graph_digest,
                    input_provenance_sha256=b.digest(provenance),
                    public_object_validation=public,
                    catalog_sha256=sha,
                    retained_identity_preserved=True,
                    relation_evidence=EVIDENCE,
                    initial_free_bytes=initial_free,
                )

            def publish_phase() -> 'dict[str, Any]':
                seal = publish(
                    out,
                    config,
                    bound,
                    proof["input_identity_after"],
                    checked["provenance"],
                    check,
                    sha,
                )
                return dict(
                    seal=seal,
                    seal_sha256=b.digest(seal),
                    catalog_bytes=retained.EXPECTED["bytes"],
                    retained_identity_preserved=True,
                )

            phase("RECONCILIATION", reconcile_phase)
            phase("PUBLICATION", publish_phase)
    else:

        def reopen_phase() -> 'dict[str, Any]':
            records = {
                name: io.metadata(io.read(out / (name.lower() + ".json"), limit=8192))
                for name in PHASES[:2]
            }
            for name, receipt in records.items():
                b.require(
                    all(receipt.get(k) == v for k, v in common.items())
                    and receipt["phase"] == name
                    and receipt["status"] == "PASS",
                    "S12A_RECONCILE_REOPEN",
                )
            reconciliation, published = (records[name] for name in PHASES[:2])
            artifact = out / "artifact"
            seal = local.artifact_seal(
                config, sha, reconciliation["input_provenance_sha256"]
            )
            b.require(
                published["seal"] == seal
                and published["seal_sha256"] == b.digest(seal)
                and io.read(artifact / "_COMMITTED", limit=8192) == b.canonical(seal),
                "S12A_RECONCILE_REOPEN",
            )
            additional = {}

            def configure_and_count(db: 'Any') -> None:
                configure_temp(db)
                for table in ("channel", "occurrence_tuple", "stratum"):
                    additional[table] = db.execute(
                        f"select count(*) from {table}"
                    ).fetchone()[0]

            with io.cooperative_io(check):
                result = local.reopen_artifact(
                    artifact,
                    config,
                    check=check,
                    expected_catalog_sha256=sha,
                    configure_connection=configure_and_count,
                )
            b.require(
                result["catalog_sha256"] == sha
                and result["counts"] == proof["outcomes"]["VALIDATE_RELATIONS"]["value"]
                and additional["channel"] == reconciliation["counts"]["channels"]
                and all(
                    additional[key] == proof["observations"][key]["rows"]
                    for key in ("occurrence_tuple", "stratum")
                ),
                "S12A_RECONCILE_REOPEN",
            )
            return {
                **result,
                "additional_counts": additional,
                "seal_sha256": b.digest(seal),
                "named_temp_bytes": cost.MAX_NAMED_TEMP,
                "initial_free_bytes": initial_free,
            }

        phase("REOPENING", reopen_phase)


def main(argv: 'list[str] | None'=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", type=Path, required=True)
    parser.add_argument("--phase", choices=("publish", "reopen"), required=True)
    args = parser.parse_args(argv)
    guard = None
    try:
        require_goethe_nhr_slurm("scientific Stage12A retained catalog reconciliation")
        os.umask(0o077)
        lineage.s10.require_runtime()
        path = args.configuration
        raw = retained.read_bytes(
            path, os.environ["STAGE12A_CONFIGURATION_SHA"], maximum=16384
        )
        config = io.metadata(raw)
        b.require(raw == b.canonical(config), "S12A_RECONCILE_CONTROL")
        original = retained.read_record(retained.CONFIG_PATH, retained.ORIGINAL_CONFIG)
        validate_config(config, original)
        validate_run_paths(config, path)
        local.validate_operating_entry(config, os.environ)
        repo = Path(__file__).resolve().parents[4]
        sha = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=repo, text=True
        ).strip()
        b.require(sha == config["source_git_sha"], "S12A_SOURCE_BINDING")
        dirty = subprocess.check_output(
            ["git", "status", "--porcelain"], cwd=repo, text=True
        )
        b.require(not dirty, "S12A_SOURCE_BINDING")
        guard = OfflineGuard()
        for file, digest in (
            (config["owner_instruction_record_path"], local.OWNER_INSTRUCTION_SHA256),
            (
                config["operating_policy"]["decision_record_path"],
                local.OPERATING_DECISION_SHA256,
            ),
            (
                config["authorization_record_path"],
                config["authorization_record_sha256"],
            ),
        ):
            data = retained.read_bytes(Path(file), digest, maximum=16384)
            if file == config["authorization_record_path"]:
                b.require(
                    data == b.canonical(authorization(config)), "S12A_RECONCILE_CONTROL"
                )
        age = time.time() - int(os.environ["STAGE12A_STARTED_EPOCH"])
        b.require(
            0 <= age < config["resources"]["max_duration_seconds"], "S12A_RUNTIME_LIMIT"
        )
        run(config, repo, guard, args.phase, time.monotonic() - age)
    except Exception as error:
        code = error.args[0] if error.args and type(error.args[0]) is str else None
        print(
            b.canonical(
                {
                    "schema_version": VERSION,
                    "status": "FAILED",
                    "step": args.phase,
                    "code": code
                    if code in CODES
                    else local.safe_failure(error, "CONFIGURATION")["code"],
                }
            )
            .decode("utf-8")
            .rstrip("\n"),
            flush=True,
        )
        return 1
    finally:
        if guard is not None:
            guard.close()
    return 0


def stop_at_deadline(_signum: 'int', _frame: 'Any') -> None:
    b.require(False, "S12A_RUNTIME_LIMIT")


if __name__ == "__main__":
    signal.signal(signal.SIGUSR1, stop_at_deadline)
    raise SystemExit(main())
