"""Closed local demo and deterministic replay. No user-supplied data path."""

from __future__ import annotations

import argparse
import hashlib
from collections.abc import Iterator
from pathlib import Path
from dataclasses import replace

import pyarrow.parquet as pq

from ..delivery_v01.inputs import reject_holdout
from ..delivery_v01.model import Status
from ..preprocessing.stages import s12_storage as storage
from ..preprocessing.stages.s12_retrieval_contract import canonical
from .fixtures import Feature, Request, make
from .model import Packet, Row, check
from .publication import publish, reopen
from .stream import fixture_feed


def synthetic() -> Iterator[Packet]:
    point = Feature(exact="unit1", controlled=True)
    tag = "walkthrough"
    for file, provider in (
        ("01-exact-no-company.csv", "0001"),
        ("02-shared-address.csv", "0002"),
    ):
        yield make((Request(1, (point,)),), tag=tag, name=file, provider=provider)
    for i, (name, feature) in enumerate(
        (
            (
                "exact-withheld",
                Feature(point=(10.5, 50.0), exact="unit2", accuracy="rooftop"),
            ),
            ("numbered", Feature(point=(10.6, 50.0))),
            ("street", Feature("CLS", "street", point=(10.7, 50.0))),
            ("postal", Feature("CP", "postalcode", point=(10.8, 50.0))),
            ("locality", Feature("CL", "locality", point=(10.9, 50.0))),
            ("admin", Feature("CR", "region", point=(11.0, 50.0))),
            ("contradiction", Feature(point=(11.1, 50.0), values=(("C", "AUT"),))),
        ),
        3,
    ):
        yield make(
            (Request(i, (replace(feature, gid=name),)),),
            tag=tag,
            name=f"{i:02}-{name}.csv",
            source={"admin": "Delta"},
        )
    rival = Feature("CLSH", gid="b", town="other", point=(12.0, 51.0), assignment=False)
    yield make(
        (Request(10, (Feature(gid="ambiguous", point=(11.2, 50.0)), rival)),),
        tag=tag,
        name="10-ambiguous-top-score.csv",
    )
    yield make((), none=True, tag=tag, name="11-no-query.csv")
    yield make((Request(12),), tag=tag, name="12-empty.csv")


def diagnostic() -> Iterator[Packet]:
    for i, status in enumerate(
        (Status.NOT_YET_PROCESSED, Status.PROCESSING_FAILURE, Status.UNKNOWN_DELIVERY),
        1,
    ):
        yield make(
            (Request(i, status=status),), tag="diagnostic", name=f"diagnostic-{i}.csv"
        )


def workflow(root: Path, expected: str | None = None) -> str:
    reject_holdout(root)
    reject_holdout(root.resolve())
    if expected is None:
        storage.reserve(root)
    else:
        storage.private_directory(root)
    reports = []
    lines = [
        "S14.2 fictional address walkthrough. Point eligibility is simulated. No research export.",
        "Rows 01 and 02 share an address. The first has no company information.",
        "Row 10 keeps two geographic alternatives despite unequal scores.",
    ]
    for name, factory in (("synthetic", synthetic), ("diagnostic", diagnostic)):
        feed = fixture_feed(factory, name.upper())
        folder = root / name
        if expected is None:
            pin = publish(folder, feed)
        else:
            pin = read_receipt(root, expected)[name]
        manifest = reopen(folder, feed, pin)
        reports.append((name, pin))
        lines.append(name.upper())
        for part in manifest["files"]:
            if part["relation"] != "decision":
                continue
            for d in pq.read_table(folder / part["path"]).to_pylist():
                point = "simulated point" if d["point_usable"] else "point withheld"
                review = ", review" if d["manual_review"] else ""
                lines.append(
                    f"{d['source_file']}  {d['decision_status']}  {d['granularity']}  {point}{review}  {', '.join(d['reasons'])}"
                )
    summary = ("\n".join(lines) + "\n").encode()
    report = canonical(
        dict(reports, summary_sha256=hashlib.sha256(summary).hexdigest())
    )
    if expected is None:
        storage.write(root / "summary.txt", summary)
        storage.write(root / "receipt.json", report)
    check(
        storage.read(root / "summary.txt") == summary
        and storage.read(root / "receipt.json") == report,
        "DEMO_RECEIPT",
    )
    print(summary.decode(), end="")
    return hashlib.sha256(report).hexdigest()


def read_receipt(root: Path, pin: str) -> Row:
    raw = storage.read(root / "receipt.json")
    check(hashlib.sha256(raw).hexdigest() == pin, "DEMO_PIN")
    return storage.metadata(raw)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("demo", "verify"):
        command = commands.add_parser(name)
        command.add_argument("--run-dir", type=Path, required=True)
        if name == "verify":
            command.add_argument("--sha256", required=True)
    args = parser.parse_args()
    root = args.run_dir
    reject_holdout(root)
    pin = workflow(
        root.parent.resolve(strict=True) / root.name, getattr(args, "sha256", None)
    )
    print("Verified receipt SHA-256", pin)


if __name__ == "__main__":
    main()
