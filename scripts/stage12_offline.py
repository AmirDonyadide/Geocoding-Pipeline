"""Checkout-only Stage 12 synthetic developer command. No endpoint or input switches."""

# ruff: noqa: E402 -- isolate checkout imports before loading the synthetic ports.
# mypy: disallow-untyped-calls=False
from __future__ import annotations

import argparse
from typing import Any, Iterator, NoReturn
import csv
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import stat
import shutil
import sys
import tempfile
import time
from collections import Counter
from contextlib import ExitStack, closing
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path[:0] = [str(ROOT / "src"), str(ROOT / "tests")]

import duckdb
import pyarrow
import pytest
from stage12_b2_synthetic import H, World
from test_stage12_public_operations_v2 import offline
from test_stage09_reference_evaluator import invented_reference
from test_stage10_context_pipeline import invented_inputs
from test_stage11_pipeline import run as publish11
from test_stage12_b2_lineage import project
from test_stage12_b2_publication import close_campaign
from test_stage13_development_handoff import (
    _stage10,
    synthetic_world,
    install_responses,
)
from safe_geocoding_pipeline.scoring_v01 import development
from safe_geocoding_pipeline.preprocessing import stage12_development_cli as cli
from safe_geocoding_pipeline.preprocessing.stages import (
    s09_reference_input as a8,
    s09_reference_io as durable,
    s10_query_input as inputs,
    s10_query_io as s10io,
    s10_query_contexts as contexts,
    s11_semantic_input as s11_input,
    s11_semantic_publication as pub11,
    s12_b2_catalog as catalogs,
    s12_b2_contract as b,
    s12_b2_depth_report as depth,
    s12_b2_evidence as evidence,
    s12_b2_phase_io as phase,
    s12_b2_publication as pub,
    s12_retrieval_contract as c,
    s12_storage as io,
    s12_transport as transport,
)


Record = dict[str, Any]


def emit(**values: Any) -> None:
    print(json.dumps({"scope": b.SYNTHETIC, **values}, sort_keys=True), flush=True)


def fingerprint() -> str:
    files = [
        Path(__file__).resolve(),
        *(ROOT / "src/safe_geocoding_pipeline").rglob("*.py"),
    ]
    files.extend(f for f in (ROOT / "tests").glob("*.py") if f.stem in sys.modules)
    return str(
        b.digest(
            [
                sys.version,
                duckdb.__version__,
                pyarrow.__version__,
                [
                    [str(p.relative_to(ROOT)), b.sha(p.read_bytes()).hex()]
                    for p in sorted(files)
                ],
            ]
        )
    )


def members(root: Path) -> Iterator[Path]:
    # rglob can silently skip inaccessible directories on some Python versions.
    with os.scandir(root) as entries:
        children = sorted(Path(e.path) for e in entries)
    for child in children:
        yield child
        if stat.S_ISDIR(child.lstat().st_mode):
            yield from members(child)


def inventory(root: Path) -> Record:
    """Hash every persistent member, including intermediate and zero-length files."""
    digest = hashlib.sha256()
    sizes: Counter[str] = Counter()
    io.private_directory(root)
    for path in members(root):
        st = path.lstat()
        folder = stat.S_ISDIR(st.st_mode)
        b.require(
            st.st_uid == os.getuid()
            and not st.st_mode & 0o077
            and (folder or (stat.S_ISREG(st.st_mode) and st.st_nlink == 1)),
            "OFFLINE_MEMBER",
        )
        name = path.relative_to(root).as_posix()
        if folder:
            digest.update(c.canonical([name]))
            continue
        with path.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        digest.update(c.canonical([name, st.st_size, checksum]))
        sizes["bytes"] += st.st_size
        sizes["files"] += 1
        if path.suffix in (".sqlite", ".parquet", ".duckdb"):
            sizes[path.suffix[1:]] += st.st_size
    return dict(sizes, sha256=digest.hexdigest())


def checkpoint(root: Path, state: Record, world: World) -> str:
    current = inventory(root / "data")
    if state["stage"] == "COMPLETE":
        b.require(current == state["contents"], "OFFLINE_EVIDENCE_CHANGED")
    state.update(counter=world.counter, clock=world.clock.value, contents=current)
    raw = c.canonical(state)
    pin = b.sha(raw).hex()
    path = root / "points" / (pin + ".json")
    pending = root / ("pending-" + pin)
    io.write(pending, raw)
    os.link(pending, path)
    pending.unlink()
    io.fsync_directory(path.parent)
    io.fsync_directory(root)
    b.require(io.read(path) == raw, "OFFLINE_READBACK")
    if state["stage"] == "COMPLETE":
        # A caller must have the trusted digest even if marker creation is
        # followed immediately by process loss. Only verify decides success.
        emit(provisional_pin=pin, stage="PENDING_MARKER")
        io.write(root / ("complete-" + pin), b"")
    emit(
        checkpoint=pin,
        stage=state["stage"],
        calibration_completed=len(state["closures"]),
        storage=state["contents"],
        elapsed_ms=elapsed(),
    )
    return str(pin)


def interval() -> int:
    return time.perf_counter_ns() // 1_000_000


def elapsed() -> int:
    return interval() - START


def read_catalog(data: Path, state: Record) -> catalogs.Catalog:
    return catalogs.Catalog(
        data / "b2/catalog.sqlite",
        state["binding"],
        read_only=True,
        expected_file_sha256=state["catalog_sha256"],
    )


def prepare(
    data: Path, scratch: Path, stack: ExitStack, state: Record
) -> tuple[World, Any, Any]:
    upstream = data / "invented-upstream"
    restore = "binding" in state
    if restore:
        paths = {p.name: (p / "synthetic.parquet",) for p in upstream.iterdir()}
        flags = {"SYNTHETIC_ONLY": True}
        previous = a8.AcceptedStage08(
            upstream, {}, {k: paths[k] for k in inputs.STAGE08_SCHEMAS}, flags
        )
        accepted = inputs.AcceptedInputs(previous, {}, {}, {}, paths, flags)
        original = pub11.validate_terminal(
            data / "stage11/candidate", state["binding"]["manifest_sha256"], True
        )
        binding = original["input_binding"]
        parts = {r["name"]: r for r in binding["relations"]}
        stage10 = s11_input.Inputs(
            s10io.validate_relation(
                data / "stage10-relations", parts["query_hypothesis"]
            ),
            s10io.validate_relation(
                data / "stage10-relations", parts["query_family_decision"]
            ),
            binding,
            state["population"],
            parts["query_hypothesis"]["logical_sha256"],
            (
                accepted.context_binding,
                accepted.identifier,
                bytes.fromhex(state["science"]),
            ),
        )
    else:
        with invented_reference() as ref:
            accepted = invented_inputs(
                ref,
                data,
                {"offline_rows": state["rows"], "complete_source_identity": True},
            )
        with closing(
            contexts.ContextWorkspace(accepted, scratch / "private-work", b"s" * 32)
        ) as work:
            work.prepare()
            stage10 = _stage10(data, work)
        stage11 = publish11(data / "stage11", stage10)
        state.update(
            population=stage10.population, science=stage10.identity_arguments[2].hex()
        )
    lineage = stack.enter_context(
        closing(project(accepted, scratch, namespace="ISO_ALPHA2"))
    )
    location = data / "b2"
    if restore:
        private = scratch / "restore"
        io.reserve(private)
        world = World(
            private,
            catalog_factory=lambda *_: read_catalog(data, state),
            lineage_hash=lineage.binding_sha256,
        )
        world.root = location
        world.gate.records = world.records = evidence.Records(location / "records")
        world.counter = state["counter"]
        world.clock.value = state["clock"]
    else:
        io.reserve(location)
        world = synthetic_world(location, stage10, stage11, lineage)
        state.update(
            binding=world.catalog.binding,
            catalog_sha256=world.catalog.file_sha256,
            lineage=lineage.binding_sha256,
            selection=world.selection_hash,
            window=world.window_hash,
        )
        world.catalog.close()
        durable.fsync_tree(data)
        world.catalog = read_catalog(data, state)
    stack.callback(world.catalog.close)
    b.require(
        world.selection_hash == state["selection"]
        and world.window_hash == state["window"]
        and lineage.binding_sha256 == state["lineage"]
        and world.catalog.binding["source_count"] == state["rows"],
        "OFFLINE_INPUT_CHANGED",
    )
    world.catalog.verify()
    world.gate.selection_hash = world.selection_hash
    install_responses(world)
    return world, stage10, lineage


def port_for(world: World) -> SimpleNamespace:
    return SimpleNamespace(
        test_only=True,
        population_scope=b.SYNTHETIC,
        authority=world.gate.authority,
        gate=world.gate,
        records=world.records,
        response_rules=world.rules,
        control_adapters={},
        open_catalog=lambda: world.catalog,
    )


def campaign(
    world: World, name: str, closure: str, scratch: Path
) -> phase.CampaignReader:
    return phase.CampaignReader(
        world.root / name,
        catalog=world.catalog,
        rules=world.rules,
        gate=world.gate,
        closure_hash=closure,
        scratch=scratch,
        control_adapters={},
    )


def collect(world: World, state: Record, scratch: Path, i: int, intent: Record) -> None:
    name = f"segment_{i}"
    boot = world.inputs(
        size=intent["size"],
        kind=intent["kind"],
        repetition=intent["repetition"],
        subset=intent["subset"],
    )
    world.run(name, inputs=boot)
    closure = close_campaign(world, world.root / name, boot[1], boot[3])
    output = world.root / f"published_{i}"
    with closing(campaign(world, name, closure, scratch / f"campaign_{i}")) as reader:
        key = pub.publish_campaign(
            output,
            scratch / f"publication_{i}",
            segment=reader.segment,
            start=reader.start,
            scientific_start=reader.science,
            profile=reader.profile,
            plan=reader.plan,
            catalog=world.catalog,
            rules=world.rules,
            gate=world.gate,
            campaign_closure_hash=closure,
            verify_campaign=reader.validate,
            memory_bytes=state["config"]["external_sort_memory_bytes"],
        )
    state["config"]["calibration_publications"].append(
        {"path": str(output), "manifest_sha256": key.hex()}
    )
    state["closures"].append(closure)
    if intent["kind"] == "FULL_C":
        state["full"] = i


def calibrate(
    world: World, state: Record, port: SimpleNamespace, scratch: Path
) -> None:
    from test_stage12_b2_calibration import fixture_decision, close_window

    config = state["config"]
    size = state["fixture_n"]
    with ExitStack() as stack:
        io.reserve(scratch / "depth")
        readers = cli.open_readers(
            cli.Session(port, config, world.root, scratch / "depth", H),
            world.catalog,
            stack,
        )
        report = depth.summarize(
            world.catalog,
            world.selection,
            readers,
            window_hash=world.window_hash,
            selection_hash=world.selection_hash,
            authority=world.gate,
        )
        adequacy = report["adequacy"]
        b.require(
            size in adequacy["eligible_limits"]
            and adequacy["scientific_N_selected"] is False,
            "OFFLINE_DEPTH_INELIGIBLE",
        )
        inventory_rows, decision = fixture_decision(
            world, [r.observation for r in readers], adequacy, size
        )
    io.write(world.root / "depth.json", b.canonical(report))
    emit(depth_complete_ms=elapsed(), eligible=adequacy["eligible_limits"])
    reuse = size == world.selection["C"]
    if reuse:
        name = f"segment_{state['full']}"
        closure = state["closures"][state["full"]]
    else:
        name = "direct"
        boot = world.inputs(size=size, kind="DIRECT_N")
        world.run(name, inputs=boot)
        closure = close_campaign(world, world.root / name, boot[1], boot[3])
    config.update(
        N_decision_sha256=world.put(decision),
        campaign_closure_sha256=closure,
        calibration_inventory=inventory_rows,
        window_closure_sha256=close_window(world, state["closures"], reuse, closure),
    )
    state.update(final_segment=name, stage="OBSERVATIONS_CLOSED")


def export(
    reader: pub.ArtifactReader, rows: Any, folder: Path, state: Record
) -> Record:
    io.reserve(folder)
    totals: Counter[str] = Counter()
    for q in reader.ids():
        execution = reader.execution(q)
        count = execution["candidate_count"]
        expected = "SUCCESS_WITH_CANDIDATES" if count else "SUCCESS_ZERO_CANDIDATES"
        b.require(execution["terminal_state"] == expected, "OFFLINE_UNFINISHED")
        totals["unique_requests"] += 1
        totals["raw_candidates"] += count
        totals["zero_results"] += int(count == 0)
    with ExitStack() as stack:

        def table(name: str, header: str) -> Any:
            stream = stack.enter_context(
                (folder / (name + ".csv")).open("x", encoding="utf-8", newline="")
            )
            writer = csv.writer(stream)
            writer.writerow(header.split())
            return writer.writerow

        source = table(
            "sources", "source_id file record eligible_links scored_candidates"
        )
        link = table(
            "links",
            "source_id representation family context decision hypothesis semantic execution status",
        )
        hit = table(
            "candidates",
            "source_id semantic execution pelias_rank stage13_position raw_feature_sha256 response_sha256",
        )
        for row in rows:
            sid = row.source["stable_source_row_id_v1"].hex()
            eligible = 0
            totals["mapped_sources"] += 1
            for item in row.links:
                eligible += int(item["query_semantic_id"] is not None)
                link(
                    [
                        sid,
                        item["representation"],
                        item["family"],
                        *(
                            (item[k] or b"").hex()
                            for k in (
                                "query_context_id",
                                "family_decision_id",
                                "hypothesis_id",
                                "query_semantic_id",
                                "request_execution_id",
                            )
                        ),
                        item["processing_status"],
                    ]
                )
            totals["eligible_links"] += eligible
            totals["ineligible_links"] += len(row.links) - eligible
            totals["no_query_sources"] += int(not eligible)
            source(
                [
                    sid,
                    row.source["source_file"],
                    row.source["source_logical_record_number"],
                    eligible,
                    len(row.score.candidates),
                ]
            )
            for order, score in enumerate(row.score.candidates, 1):
                totals["mapped_candidates"] += 1
                hit(
                    [
                        sid,
                        score.semantic_id.hex(),
                        score.key[0].hex(),
                        score.key[1],
                        order,
                        score.feature["raw_feature_sha256"].hex(),
                        score.feature["response_sha256"].hex(),
                    ]
                )
    b.require(
        totals["mapped_sources"] == state["rows"]
        and totals["eligible_links"] == state["binding"]["map_count"]
        and totals["unique_requests"] == state["binding"]["semantic_count"],
        "OFFLINE_MAP_BACK",
    )
    # Terminal publication validates durable success of every planned request.
    report = dict(
        totals,
        failed=0,
        uncertain=0,
        pending=0,
        successful=totals["unique_requests"],
        scope=b.SYNTHETIC,
        fixture_n=state["fixture_n"],
        campaign=state["final_segment"],
        manifest=reader.expected_hash.hex(),
        scientific_acceptance=False,
    )
    io.write(folder / "summary.json", c.canonical(report))
    for member in folder.iterdir():
        with member.open("rb") as stream:
            os.fsync(stream.fileno())
    io.fsync_directory(folder)
    return report


def finish(
    root: Path,
    world: World,
    stage10: Any,
    lineage: Any,
    state: Record,
    scratch: Path,
    port: SimpleNamespace,
    verify: bool,
) -> Record:
    config = state["config"]
    if verify:
        b.require(
            Path(state["view"]).name == state["view"]
            and state["view"].startswith("publication-"),
            "OFFLINE_LOCATION",
        )
        view = root / state["view"]
        b.require(inventory(view) == state["published"], "OFFLINE_PUBLICATION_CHANGED")
    else:
        view = Path(tempfile.mkdtemp(prefix="publication-", dir=root))
    output = view / "final"
    with ExitStack() as stack:
        original = stack.enter_context(
            closing(
                campaign(
                    world,
                    state["final_segment"],
                    config["campaign_closure_sha256"],
                    scratch / "selected",
                )
            )
        )
        port.segment = original.segment
        port.verify_campaign = original.validate
        port.campaign_inputs = lambda: (
            original.profile,
            original.plan,
            original.start,
            original.science,
            None,
            original.works,
        )
        if not verify:
            key = cli.execute(
                "publish", cli.Session(port, config, output, scratch / "publish", H)
            )
            config.update(publication_path=str(output), manifest_sha256=key.hex())
            emit(
                manifest=key.hex(), stage="SEALED_PENDING_REOPEN", elapsed_ms=elapsed()
            )
        b.require(config["publication_path"] == str(output), "OFFLINE_LOCATION")
        passes = 0
        start = interval()

        def reopen() -> Record:
            nonlocal passes
            passes += 1
            with tempfile.TemporaryDirectory(dir=scratch) as area:
                manifest = cli.execute(
                    "reopen",
                    cli.Session(port, config, output, Path(area) / "reopen", H),
                )
            emit(reopen_pass=passes, reopen_elapsed_ms=interval() - start)
            return dict(manifest)

        reader = stack.enter_context(
            closing(
                pub.ArtifactReader(
                    output,
                    bytes.fromhex(config["manifest_sha256"]),
                    scratch=scratch / "projection.sqlite",
                    catalog=world.catalog,
                    rules=world.rules,
                    validate_artifact=reopen,
                )
            )
        )
        data = root / "data"
        rows = development.score_development_fixture(
            reader,
            lineage=lineage,
            stage10=stage10,
            stage10_root=data / "stage10-relations",
            stage11_root=data / "stage11/candidate",
            records=world.records,
            expected_n_decision_sha256=config["N_decision_sha256"],
            scratch=scratch / "score",
        )
        dest = (scratch if verify else view) / "export"
        try:
            report = export(reader, rows, dest, state)
        finally:
            if hasattr(rows, "close"):
                rows.close()
    if verify:
        b.require(
            inventory(dest) == inventory(view / "export")
            and inventory(view) == state["published"],
            "OFFLINE_EXPORT_CHANGED",
        )
    else:
        io.fsync_directory(view)
        io.fsync_directory(root)
        state.update(stage="COMPLETE", view=view.name, published=inventory(view))
    b.require(inventory(data) == state["contents"], "OFFLINE_EVIDENCE_CHANGED")
    return report


def run(
    args: argparse.Namespace, root: Path, scratch: Path, stack: ExitStack
) -> tuple[Record, World, Record] | None:
    data = root / "data"
    if args.action == "run":
        io.reserve(data)
        io.reserve(root / "points")
        state: Record = dict(
            scope=b.SYNTHETIC,
            root=str(root),
            code=fingerprint(),
            stage="CALIBRATING",
            rows=args.rows,
            fixture_n=args.fixture_n,
            closures=[],
            config=dict(
                external_sort_memory_bytes=64 * 1024 * 1024, calibration_publications=[]
            ),
        )
    else:
        b.validate_type(args.pin, "D")
        done = list(root.glob("complete-*"))
        if args.action == "verify":
            b.require(
                done == [root / ("complete-" + args.pin)]
                and not io.read(done[0], limit=0),
                "OFFLINE_NOT_COMPLETE",
            )
        else:
            b.require(not done, "OFFLINE_ALREADY_COMPLETE")
        raw = io.read(root / "points" / (args.pin + ".json"))
        b.require(b.sha(raw).hex() == args.pin, "OFFLINE_PIN")
        state = io.metadata(raw)
        b.require(
            state["root"] == str(root)
            and state["scope"] == b.SYNTHETIC
            and state["code"] == fingerprint(),
            "OFFLINE_RUNTIME_CHANGED",
        )
        b.require(
            (args.action == "verify") == (state["stage"] == "COMPLETE"),
            "OFFLINE_WRONG_PHASE",
        )
        b.require(inventory(data) == state["contents"], "OFFLINE_EVIDENCE_CHANGED")
        if args.action == "resume" and args.stop_after is not None:
            b.require(
                state["stage"] == "CALIBRATING"
                and (args.stop_after == 0 or args.stop_after > len(state["closures"])),
                "OFFLINE_STOP_ALREADY_REACHED",
            )
    world, stage10, lineage = prepare(data, scratch, stack, state)
    port = port_for(world)
    emit(input_rows=state["rows"], unique_requests=world.count, input_ms=elapsed())
    if state["stage"] == "CALIBRATING":
        for i, intent in enumerate(world.selection["intents"]):
            if i < len(state["closures"]):
                continue
            with tempfile.TemporaryDirectory(dir=scratch) as area:
                collect(world, state, Path(area), i, intent)
            checkpoint(root, state, world)
            if args.stop_after == i + 1:
                return None
        calibrate(world, state, port, scratch)
        checkpoint(root, state, world)
        if args.stop_after == 0:
            return None
    report = finish(
        root, world, stage10, lineage, state, scratch, port, args.action == "verify"
    )
    return state, world, report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("run", "status", "resume", "verify"):
        command = sub.add_parser(action)
        command.add_argument("root", type=Path)
        if action == "run":
            command.add_argument("--rows", type=int, default=6)
            command.add_argument("--fixture-n", type=int, choices=(3, 5), default=3)
        if action in ("resume", "verify"):
            command.add_argument("--pin", required=True)
        if action in ("run", "resume"):
            command.add_argument(
                "--stop-after",
                type=int,
                choices=range(9),
                help="calibration campaign number, 0 before final publication",
            )
    args = parser.parse_args()
    root = args.root.absolute()
    b.require(
        root == root.resolve()
        and "holdout" not in str(root).lower()
        and root.parts[1:2] not in [("panfs",), ("work",), ("scratch",)],
        "OFFLINE_PATH",
    )
    if args.action == "run":
        b.require(3 <= args.rows <= 500, "OFFLINE_ROWS_3_TO_500")
        io.reserve(root)
    io.private_directory(root)
    with ExitStack() as stack:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, fd)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.action != "run":
            io.private_directory(root / "points")
        if args.action == "status":
            for path in sorted(
                (root / "points").glob("*.json"), key=lambda p: p.stat().st_mtime_ns
            ):
                raw = io.read(path, limit=1 << 20)
                b.require(b.sha(raw).hex() == path.stem, "OFFLINE_PIN")
                state = io.metadata(raw)
                emit(
                    unverified_checkpoint=path.stem,
                    recorded_stage=state["stage"],
                    completion_marker=(root / ("complete-" + path.stem)).is_file(),
                    campaigns=len(state["closures"]),
                    rows=state["rows"],
                )
            return
        # Leave space for the OS, scratch sorts and evidence even on the small Mac.
        b.require(shutil.disk_usage(root).free >= 8 * 2**30, "OFFLINE_DISK_HEADROOM")
        mp = stack.enter_context(pytest.MonkeyPatch.context())
        getattr(offline, "__wrapped__")(mp)

        def deny(*a: Any, **kw: Any) -> NoReturn:
            raise RuntimeError("OFFLINE_TRANSPORT_FORBIDDEN")

        mp.setattr(transport, "send", deny)
        scratch = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=root)))
        with ExitStack() as resources:
            result = run(args, root, scratch, resources)
        if result:
            state, world, report = result
            pin = (
                args.pin if args.action == "verify" else checkpoint(root, state, world)
            )
            emit(verified=pin, report=report, publication=state["view"])
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        emit(
            wall_ms=elapsed(),
            peak_rss_bytes=rss if sys.platform == "darwin" else rss * 1024,
            scratch_retained_bytes=sum(
                p.stat().st_size for p in scratch.rglob("*") if p.is_file()
            ),
        )


if __name__ == "__main__":
    os.umask(0o077)
    START = interval()
    try:
        main()
    except (Exception, KeyboardInterrupt) as error:
        emit(stage="INCOMPLETE", error=type(error).__name__, elapsed_ms=elapsed())
        raise
