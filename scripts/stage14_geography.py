"""Private, network-free replay of bounded geographic capability experiments."""

from __future__ import annotations

import argparse
from collections import Counter
import json
import lzma
import os
from pathlib import Path
import resource
import time

import pyarrow as pa
import pyarrow.parquet as pq
from stage12_14_offline import workspace
from stage14_occurrences import controls
from safe_geocoding_pipeline.matching_v01 import (
    geographic as geo,
    geographic_validation,
    model,
    publication,
    stream,
)
from safe_geocoding_pipeline.matching_v01.final_input import FinalInput
from safe_geocoding_pipeline.matching_v01.model import Packet, Row, check, sha, digest
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as storage
from safe_geocoding_pipeline.scoring_v01 import policy

# Byte pins for closed synthetic replay buffers. The independent logical
# pins in geographic.py cover the fully decoded R, K, bindings and raw bytes.
from typing import Any

CASES = {
    "direct": (
        "5e95c81ce70edc131b83d57120364118a5e06fbf8fbe8b38657cd962d93a32cc",
        geo.DIRECT,
        6,
        geo.POSTAL,
    ),
    "reuse": (
        "b3ad77120f83c4a1bed4d6eecf204dc40389950fe7c6f3dedd22d7e973a3a8d3",
        geo.REUSE,
        100,
        ("postal",),
    ),
    "survey": (
        "b0aeaba0a8913a0ff3349870ef956bb94a6b4318ae97f50a992262a38577afae",
        geo.SURVEY,
        6,
        geo.FINE,
    ),
    "coincident": (
        "b896923a38a9b192007269c06ac814ff17c7c3e8b7c405a8a6b03f0f90b22f07",
        geo.COINCIDENT,
        6,
        ("controlled",),
    ),
}


# Includes the full binding (window, observation, N, catalogue, lineage)
# and the independent source, score, and original-input digests.
RECEIPTS = {
    "direct": "6efe43f064d6c4ed4d1a2232b857bb0eaba40910a84838e3ef8769e37702ea25",
    "reuse": "aeabaeaf48f86dba098c4b631bbfe4d8839b8f40776222b831c6c639707877ba",
    "survey": "1d2b6035706c9b5ba59b39e9cb334cf7a13843891c76f2581633b6a80565411c",
    "coincident": "2bc99368600806f1f1e23e2db51eb0062c2e19a8e5d168b96e1299a0c32374e8",
}


def load(case: str, rows: Path | None) -> list[Packet]:
    if case == "controls":
        check(rows is None, "NO_EXTERNAL_CONTROLS")
        return list(controls())
    pin, logical, count, _ = CASES[case]
    if case == "survey" and rows is None:
        fixture = (
            Path(__file__).resolve().parents[1]
            / "tests/fixtures/stage14_synthetic_geography.jsonl.xz"
        )
        check(
            fixture.resolve() == fixture
            and fixture.is_file()
            and fixture.stat().st_size == 20_228,
            "VECTOR_FILE",
        )
        data = fixture.read_bytes()
        check(
            sha(data).hex()
            == "68e6b0af2398b5e4f05e57765320f214887e70e3caae3bfb34e27f44f5b0c323",
            "VECTOR_PIN",
        )
        raw = lzma.decompress(data, memlimit=32 * 1024 * 1024)
    else:
        check(rows is not None, "PINNED_ROWS_REQUIRED")
        assert rows is not None
        check(
            rows.absolute() == rows.resolve()
            and rows.name
            in ("verified.rows", "distinct.rows", "coincident.rows", "geographic.rows"),
            "REPLAY_PATH",
        )
        publication.path_check(rows.parent)
        raw = storage.read(rows, limit=16 * 1024 * 1024)
    check(sha(raw).hex() == pin, "REPLAY_PIN")
    packets = [model.decode(b) for b in raw.splitlines()]
    receipt = stream.fixture_feed(lambda: packets).expected
    check(
        receipt.count == count and receipt.input_digest.hex() == logical,
        "REPLAY_INVENTORY",
    )
    return packets


def audit_view(p: Packet, d: Row) -> Row:
    """Render on demand only. Never copy candidate coordinates to a result table."""
    check(p.r == model.identity(d), "INSPECTION_SOURCE")
    candidates = []
    ties: dict[tuple[int, int, int, int], int] = {}
    lookup = dict(p.authority.by_feature)
    for position, c in enumerate(p.row.score.candidates, 1):
        f = c.feature
        candidates.append(
            dict(
                position=position,
                original_rank=c.key[1],
                execution=c.key[0].hex(),
                response=f["response_sha256"].hex(),
                feature=f["raw_feature_sha256"].hex(),
                source=f["source"],
                layer=f["layer"],
                score=c.score,
                selected=c.key
                == (d["selected_request_execution_id"], d["pelias_rank"]),
                audit_only_lon_lat=[f["longitude"], f["latitude"]],
                provider_match_type=f["match_type"],
                geographic_record=lookup.get(c.key, model.Geography()).record,
                tie_group=ties.setdefault(c.score, len(ties) + 1),
                original_country_code=f["country_a"],
                accuracy_claim=f["accuracy"],
                components=c.values,
                comparisons={k: v["state"] for k, v in c.evidence.items()},
            )
        )
    s = p.row.source
    return dict(
        file=p.r[0],
        record=p.r[1],
        row=p.r[2].hex(),
        provider=s["id"],
        cleaned={k: s[v] for k, v in policy.SOURCE_FIELDS.items()},
        typed_or_parser=[
            (a.field, a.value, a.kind, a.pointer) for a in p.anchors.assertions
        ],
        ranked_alternatives=candidates,
        status=d["decision_status"],
        granularity=d["granularity"],
        entity=d["selected_entity"],
        reasons=d["reasons"],
        method=d["geometry_class"],
        simulated_point=d["point_usable"],
        simulated_lon_lat=[d["longitude"], d["latitude"]]
        if d["point_usable"]
        else None,
        uncertainty_metres=d["uncertainty"]["metres"] if d["uncertainty"] else None,
        research_export=False,
    )


def checked_file(root: Path, name: str, data: bytes, writing: bool) -> str:
    path = root / name
    if writing:
        storage.write(path, data)
    check(storage.read(path) == data, "CHANGED_" + name)
    return sha(data).hex()


def run(
    root: Any,
    case: str,
    rows: Path | None,
    expected: str | None = None,
    inspect: tuple[str, str, int] | None = None,
) -> tuple[str, Row]:
    workspace(root)
    check(os.environ.get("PROJ_NETWORK") == "OFF", "OFFLINE_REQUIRED")
    writing = expected is None
    check(not (writing and inspect), "INSPECTION_READ_ONLY")
    if not writing:
        publication.path_check(root)
        raw = storage.read(root / "receipt.json")
        check(
            sha(raw).hex() == expected
            and publication.file_hash(root / "_COMMITTED") == sha(b""),
            "RECEIPT_OR_SEAL",
        )
        previous = json.loads(raw)
        check(previous["case"] == case, "WRONG_CASE")
    packets = load(case, rows)
    base = stream.fixture_feed(lambda: packets)
    modes = () if case == "controls" else CASES[case][3]
    if writing:
        storage.reserve(root)
    report: Row = {}
    files = {"receipt.json", "_COMMITTED"}
    view = None
    for mode in ("original", *modes):
        directory = root / mode
        if mode == "original":
            feed = base
        else:
            binding = base.expected.binding
            _, pin, count, _ = CASES[case]
            profile = geo.declaration(pin, mode)
            contract = FinalInput(
                binding["population_scope"],
                (
                    binding["catalog_sha256"],
                    binding["lineage_binding_sha256"],
                    count,
                    8,
                ),
                digest(binding),
                bytes.fromhex(RECEIPTS[case]),
                digest(profile),
            )
            contract.verify(
                base.expected, len({q for p in packets for q in p.raw}), profile
            )
            feed = geo.experiment(base, mode)
        if writing:
            child = publication.publish(directory, feed)  # includes post-seal reopen
            blob = storage.read(directory / "manifest.json")
            manifest = json.loads(blob)
            check(
                sha(blob).hex() == child,
                "CHILD_CHANGED",
            )
        else:
            child = previous["experiments"][mode]["manifest"]
            manifest = publication.reopen(directory, feed, child)
        current = list(feed.rows())
        records = {}
        for part in manifest["files"]:
            if part["relation"] == "decision":
                content = storage.read(directory / part["path"])
                check(sha(content).hex() == part["sha256"], "DECISIONS_CHANGED")

                for d in pq.read_table(pa.BufferReader(content)).to_pylist():
                    key = model.identity(d)
                    check(key not in records, "DECISION_DUPLICATE")
                    records[key] = d
        check(
            set(records) == {p.r for p in current}
            and manifest["counts"]["assessment"]
            == sum(len(p.row.score.candidates) for p in packets),
            "CONSERVATION",
        )
        if inspect and inspect[0] == mode:
            selected = [p for p in current if p.r[:2] == inspect[1:]]
            check(len(selected) == 1, "INSPECTION_KEY")
            view = audit_view(selected[0], records[selected[0].r])
        # Exact scoped lookup/claim attachment, without duplicating raw geometry.
        evidence = model.encode(
            (
                feed.expected.binding,
                [(p.r, p.attachment, p.anchors, p.authority) for p in current],
            )
        )
        name = mode + ".evidence.json"
        files.update((mode, name))
        report[mode] = dict(
            manifest=child,
            evidence=checked_file(root, name, evidence, writing),
            counts=manifest["counts"],
            simulated_points=sum(d["point_usable"] for d in records.values()),
            classes=dict(Counter(d["granularity"] for d in records.values())),
            statuses=dict(Counter(d["decision_status"] for d in records.values())),
        )
        if case != "controls":
            report[mode]["validation"] = geographic_validation.evaluate(
                current, records, survey=case in ("survey", "coincident")
            )
    data: dict[str, Any] = dict(
        version=geo.VERSION,
        case=case,
        experiments=report,
        original=base.expected.input_digest.hex(),
        implementation=sha(Path(__file__).read_bytes()).hex(),
        research_export=False,
    )
    serialized = (
        json.dumps(
            data, ensure_ascii=False, allow_nan=False, sort_keys=True, indent=2
        ).encode()
        + b"\n"
    )
    receipt = checked_file(root, "receipt.json", serialized, writing)
    check(
        set(f.name for f in root.iterdir())
        == (files - {"_COMMITTED"} if writing else files),
        "EXTRA_OUTPUT",
    )
    if writing:
        publication.seal(root)
        check(publication.file_hash(root / "_COMMITTED") == sha(b""), "MISSING_SEAL")
    else:
        check(receipt == expected, "REPLAY")
    if inspect:
        check(view, "INSPECTION_MODE")
    return receipt, view or {
        k: {
            f: v
            for f, v in r.items()
            if f in ("counts", "classes", "statuses", "simulated_points")
        }
        for k, r in report.items()
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("demo", "verify", "inspect"))
    parser.add_argument("--case", choices=("controls", *CASES), default="survey")
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--rows", type=Path)
    parser.add_argument("--sha256")
    parser.add_argument("--mode", default="original")
    parser.add_argument("--file")
    parser.add_argument("--record", type=int, default=1)
    args = parser.parse_args()
    if (args.action == "demo") != (args.sha256 is None) or (
        args.action == "inspect"
    ) != (args.file is not None):
        parser.error("verify and inspect require --sha256. Only inspect takes --file.")
    started = time.monotonic()
    pin, summary = run(
        args.run_dir.absolute(),
        args.case,
        args.rows,
        args.sha256,
        (args.mode, args.file, args.record) if args.file else None,
    )
    print(
        json.dumps(
            dict(
                receipt=pin,
                result=summary,
                seconds=round(time.monotonic() - started, 3),
                maxrss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            ),
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
