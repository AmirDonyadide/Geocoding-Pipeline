"""Run or independently replay the two externally pinned synthetic B2 projections."""

# ruff: noqa: E402
# mypy: disallow-untyped-calls=False
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import resource
import shutil
import sys
import tempfile
import time
import unicodedata
from contextlib import ExitStack
from pathlib import Path
from typing import Any, Iterator

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "src"), str(ROOT / "tests")]

import pyarrow.parquet as pq
import pytest
from test_stage12_public_operations_v2 import offline
from safe_geocoding_pipeline.preprocessing.stages import s12_transport as transport
import stage12_offline as original
import stage13_handoff as hand
import stage13_study as study
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as io
from safe_geocoding_pipeline.scoring_v01 import development, evaluation as ev
from stage13_handoff import Row, encode, require


def _lines(root: Path, count: int) -> dict[bytes, Row]:
    parquet = pq.ParquetFile(
        root / "data/invented-upstream/stage06_row_map/synthetic.parquet"
    )
    require(parquet.metadata.num_rows == count, "REPRESENTATION_COUNT")
    rows = {
        r["stable_source_row_id_v1"]: r
        for batch in parquet.iter_batches(64)
        for r in batch.to_pylist()
    }
    require(len(rows) == count, "REPEATED_STABLE_ID_IN_B2")
    return rows


def _attributes(lines: Row) -> Row:
    scripts = {
        unicodedata.name(ch, "UNKNOWN").split()[0]
        for role in ("native", "standard")
        for ch in lines["stage05_" + role + "_candidate_lower"] or ""
        if ch.isalpha()
    }
    return dict(
        script="+".join(sorted(scripts)) or "NO_LETTERS",
        address_completeness="REPRESENTED" if scripts else "NO_REPRESENTATION",
        house_number_ambiguity="NO_AUTHORIZED_ATOMIC_ANCHOR",
    )


def _summary(counts: Row, study_report: Row) -> bytes:
    lines = [
        "# Stage 13 synthetic results",
        "",
        f"{counts['mapped_sources']} occurrences, {counts['no_query_sources']} without queries, "
        f"{counts['unique_requests']} executions, {counts['zero_results']} empty, "
        f"{counts['raw_candidates']} original features and {counts['mapped_candidates']} associations.",
        "",
        "| Fixed pool | Paired n | Baseline top 1 | Stage 13 top 1 | Baseline MRR | Stage 13 MRR |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for title, part in (
        (
            "Occurrence × request",
            study_report["primary_and_union_availability"]["request_level"],
        ),
        ("Within primary", study_report["paired"]["within_primary"]),
        (
            "Row union in semantic then rank order",
            study_report["paired"]["union_by_semantic_then_pelias"],
        ),
    ):
        top = part["paired_top_k"]["1"]
        rr = part["paired_first_relevant_reciprocal_rank"]
        lines.append(
            f"| {title} | {rr['paired_denominator']} | {top['pelias_mean']} | {top['stage13_mean']} | {rr['pelias_mean']} | {rr['stage13_mean']} |"
        )
    lines += [
        "",
        "Conditional on known relevance in a complete pool. The union baseline is a constructed order.",
        f"{study_report['groups']} connected group. No independent interval or split. Fictional labels only.",
        "See study.json for availability and groups.json for sensitivity. No scientific acceptance.",
    ]
    return ("\n".join(lines) + "\n").encode()


def process(root: Path, checkpoint: str, out: Path, scratch: Path) -> Row:
    count, _, hits = hand.CASES[checkpoint]
    runtime = original.fingerprint()
    before = hand.software()
    rows: list[development.DevelopmentRow] = []
    extras: dict[ev.SourceKey, Row] = {}
    pins: Row = {}
    export = original.export

    def observe(
        reader: Any,
        stream: Iterator[development.DevelopmentRow],
        dest: Path,
        state: Row,
    ) -> Row:
        # Decorate only the presentation sink. Every scorer row still passes
        # through the original CSV comparison and all post-stream validators.
        lines = _lines(root, count)
        pins.update(study.preregister(reader, out))
        queries: dict[str, Row] = {}
        associations = 0
        with (out / "occurrences.jsonl").open("xb") as file:

            def drain() -> Iterator[development.DevelopmentRow]:
                nonlocal associations
                for row in stream:
                    associations += len(row.score.candidates)
                    require(
                        len(rows) < count
                        and associations <= hits
                        and (not rows or row.binding == rows[0].binding),
                        "BOUND",
                    )
                    key = ev._source(row.source)
                    rep = lines.pop(key[2])
                    extras[key] = _attributes(rep)
                    raw = encode(hand.occurrence(row, rep))
                    require(len(raw) <= hand.LIMIT, "ROW_LIMIT")
                    file.write(raw)
                    for q, ex in row.stage12_executions.items():
                        item = queries.setdefault(
                            q.hex(),
                            dict(
                                core=reader.catalog.core(q), execution=ex, linked_rows=0
                            ),
                        )
                        require(ex == item["execution"], "SHARED_EXECUTION")
                        item["linked_rows"] += 1
                    rows.append(row)
                    yield row

            result = export(reader, drain(), dest, state)
            file.flush()
            os.fsync(file.fileno())
        require(not lines and associations == hits and len(queries) == 8, "TOTALITY")
        io.write(out / "requests.json", encode(queries))
        return result

    original.START = original.interval()
    with ExitStack() as stack:
        io.private_directory(root)
        io.private_directory(root / "points")
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, fd)
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        mp = stack.enter_context(pytest.MonkeyPatch.context())
        getattr(offline, "__wrapped__")(mp)

        def deny(*args: Any, **kw: Any) -> None:
            raise RuntimeError("OFFLINE_TRANSPORT_FORBIDDEN")

        mp.setattr(transport, "send", deny)
        mp.setattr(original, "export", observe)
        checked = original.run(
            argparse.Namespace(action="verify", pin=checkpoint), root, scratch, stack
        )
        if checked is None:
            raise ValueError("S13_INCOMPLETE")
        state, _, counts = checked
        require(
            state["code"] == runtime == original.fingerprint() and len(rows) == count,
            "RUNTIME",
        )
    start = time.monotonic()
    report = study.evaluate(rows, out, extras, pins)
    io.write(out / "summary.md", _summary(counts, report))
    require(before == hand.software(), "SOFTWARE_CHANGED")
    print(
        json.dumps(
            dict(
                study_seconds=time.monotonic() - start,
                associations=hits,
                scratch_retained_bytes=sum(
                    p.stat().st_size for p in scratch.rglob("*") if p.is_file()
                ),
            )
        ),
        flush=True,
    )
    return hand.build_manifest(out, checkpoint, runtime, rows[0].binding, counts)


def publish(out: Path, manifest: Row) -> str:
    raw = encode(manifest)
    io.write(out / "manifest.json", raw)
    pin = hashlib.sha256(raw).hexdigest()
    require(
        io.read(out / "manifest.json") == raw
        and hand._inventory(out)[0] == manifest["files"],
        "PRECOMMIT",
    )
    # Exclusive durable seal. Interrupted directories remain evidence.
    print(json.dumps(dict(provisional_pin=pin)), flush=True)
    io.write(out / "_COMMITTED", pin.encode())
    return pin


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("run", "verify"))
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--checkpoint", required=True, choices=hand.CASES)
    parser.add_argument("--pin")
    args = parser.parse_args()
    start = time.monotonic()
    root = args.input.absolute()
    out = args.output.absolute()
    replay = args.action == "verify"
    require(replay == (args.pin is not None), "EXPECTED_PIN")
    for p in (root, out):
        require(
            p == p.resolve()
            and "holdout" not in str(p).lower()
            and p.parts[1:2] not in [("panfs",), ("work",), ("scratch",)],
            "PATH",
        )
    require(not out.is_relative_to(root) and not root.is_relative_to(out), "OVERLAP")
    require(shutil.disk_usage(out.parent).free >= 8 * 2**30, "HEADROOM")
    if replay:
        hand.reopen(out, args.checkpoint, args.pin)
    else:
        io.reserve(out)
    with tempfile.TemporaryDirectory(dir=out.parent, prefix="s13-validation-") as area:
        scratch = Path(area)
        dest = out
        if replay:
            dest = scratch / "fresh"
            io.reserve(dest)
        manifest = process(root, args.checkpoint, dest, scratch)
        pin = args.pin if replay else publish(out, manifest)
        require(
            encode(hand.reopen(out, args.checkpoint, pin)[0]) == encode(manifest),
            "DETERMINISTIC_REPLAY",
        )
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(
        json.dumps(
            dict(
                action=args.action,
                verified=pin,
                seconds=time.monotonic() - start,
                peak_rss_bytes=rss if sys.platform == "darwin" else rss * 1024,
                output_bytes=sum(p.stat().st_size for p in out.iterdir()),
            )
        )
    )


if __name__ == "__main__":
    os.umask(0o077)
    main()
