from __future__ import annotations

import argparse
import csv
import os
import sqlite3
import sys
from collections.abc import Callable
from pathlib import Path

import pyarrow as pa

from ..execution_policy import ExecutionPolicyError, require_goethe_nhr_slurm
from ..preprocessing.stages.s03_cleaning import Stage03ValidationError
from ..preprocessing.stages.s07_country_eligibility import (
    Stage07CountryEligibilityError,
)
from .inputs import (
    STAGE1_SCOPE,
    SYNTHETIC_SCOPE,
    DeliveryError,
    Source,
    load_stage1_sources,
)
from .model import Plan, ResponseMode, json_text, validate_countries
from .run import execute, stage1_offline

FIXTURES = (
    (
        "synthetic_v01_a.csv",
        "a879c84e5d99538425939b66895b308b76194f2ed3b223a974c9085bd8426243",
    ),
    (
        "synthetic_v01_b.csv",
        "1ab709a9d62b9c5e7d53323ce9ebc94ca7e6c1a79df0ec5fc35cc9ce817e5eaf",
    ),
)


def example_plan(
    fixtures: Path, *, chunk_rows: int = 2, chunk_bytes: int = 4096
) -> Plan:
    return Plan(
        tuple(
            Source(name, digest, 3, fixtures / name, digest)
            for name, digest in FIXTURES
        ),
        SYNTHETIC_SCOPE,
        ResponseMode.SYNTHETIC,
        ("DE", "JP"),
        chunk_rows,
        chunk_bytes,
    )


def _interrupt(boundary: str | None, chunk: int) -> Callable[[str], None]:
    seen = 0

    def check(point: str) -> None:
        nonlocal seen
        if point == boundary:
            seen += 1
            if seen == chunk:
                # Leave delivery files and any hot SQLite journal available to reopen.
                os._exit(75)

    return check


def main() -> int:
    parser = argparse.ArgumentParser(description="SAFE source-file delivery v0.1")
    commands = parser.add_subparsers(dest="command", required=True)
    example = commands.add_parser("example", help="run the two synthetic CSV fixtures")
    example.add_argument("--interrupt", choices=("before-commit", "after-commit"))
    parquet = commands.add_parser(
        "example-parquet", help="plan queries on two generated Stage 1 Parquet fixtures"
    )
    parquet.add_argument("--run-dir", type=Path, required=True)
    parquet.add_argument("--status", action="store_true")
    parquet.add_argument("--interrupt", choices=("before-commit", "after-commit"))
    pilot = commands.add_parser(
        "stage1-offline", help="plan queries on selected accepted shards"
    )
    pilot.add_argument("--stage1-root", type=Path, required=True)
    pilot.add_argument("--source", action="append", required=True)
    pilot.add_argument("--country", action="append", required=True)
    pilot.add_argument("--row-budget", type=int, required=True)
    pilot.add_argument("--single-record-bytes", type=int)
    for command, rows, size in ((example, 2, 4096), (pilot, 1024, 8 * 1024 * 1024)):
        command.add_argument("--run-dir", type=Path, required=True)
        command.add_argument("--chunk-rows", type=int, default=rows)
        command.add_argument("--chunk-bytes", type=int, default=size)
        command.add_argument("--status", action="store_true")
    excel = commands.add_parser(
        "excel-example", help="export a completed synthetic run"
    )
    excel.add_argument("--run-dir", type=Path, required=True)
    excel.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)

    try:
        if args.command == "excel-example":
            from .excel import export_example

            export_example(args.run_dir, args.output)
            return 0
        if args.command == "example":
            fixtures = Path(__file__).resolve().parents[3] / "tests" / "fixtures"
            plan = example_plan(
                fixtures, chunk_rows=args.chunk_rows, chunk_bytes=args.chunk_bytes
            )
            if not args.status and any(
                source.path.resolve() != source.path for source in plan.sources
            ):
                raise DeliveryError("SYNTHETIC_FIXTURE_SYMLINK_PROHIBITED")

            summary = execute(
                plan,
                args.run_dir,
                status_only=args.status,
                hook=_interrupt(args.interrupt, 1),
            )
        elif args.command == "example-parquet":
            from .demo_parquet import fixture_plan

            summary = execute(
                fixture_plan(),
                args.run_dir,
                status_only=args.status,
                hook=_interrupt(args.interrupt, 2),
            )
        else:
            require_goethe_nhr_slurm("delivery_v01_stage1_cli")
            validate_countries(args.country)
            plan = Plan(
                load_stage1_sources(args.stage1_root, args.source, args.row_budget),
                STAGE1_SCOPE,
                ResponseMode.NONE,
                tuple(args.country),
                args.chunk_rows,
                args.chunk_bytes,
                singleton_bytes=args.single_record_bytes,
            )
            summary = stage1_offline(plan, args.run_dir, status_only=args.status)
        print(json_text(summary))
    except (
        DeliveryError,
        ExecutionPolicyError,
        Stage03ValidationError,
        Stage07CountryEligibilityError,
    ) as error:
        print(str(error), file=sys.stderr)
        return 1
    except (
        OSError,
        sqlite3.Error,
        csv.Error,
        pa.ArrowException,
        UnicodeError,
        ValueError,
        KeyError,
        TypeError,
    ):
        print("DELIVERY_IO_OR_FORMAT_ERROR", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
