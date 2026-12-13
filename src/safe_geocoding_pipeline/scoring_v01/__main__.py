"""Rank candidates from a bound synthetic Stage 12 capture."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from ..delivery_v01.inputs import DeliveryError
from ..delivery_v01.model import json_text
from ..preprocessing.stages.s12_retrieval_contract import Stage12Error
from . import delivery


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    score = commands.add_parser("score", help="verify and score an existing capture")
    score.add_argument("--offline", type=Path, required=True)
    score.add_argument("--offline-sha256", required=True)
    score.add_argument("--stage12", type=Path, required=True)
    score.add_argument("--stage12-sha256", required=True)
    score.add_argument("--stage12-closure-sha256", required=True)
    score.add_argument("--output", type=Path, required=True)
    score.add_argument("--fixture-evidence", type=Path)
    score.add_argument("--fixture-evidence-sha256")
    demo = commands.add_parser(
        "demo", help="generate and score the synthetic worked example"
    )
    demo.add_argument("--run-dir", type=Path, required=True)
    evaluate = commands.add_parser(
        "evaluate",
        help="compare Pelias and Stage 13 order using supplied synthetic labels",
    )
    evaluate.add_argument("--ranking", type=Path, required=True)
    evaluate.add_argument("--ranking-sha256", required=True)
    evaluate.add_argument("--labels", type=Path, required=True)
    evaluate.add_argument("--labels-sha256", required=True)
    evaluate.add_argument("--plan", type=Path, required=True)
    evaluate.add_argument("--plan-sha256", required=True)
    evaluation_demo = commands.add_parser(
        "evaluation-demo",
        help="generate and compare the hand-checkable synthetic example",
    )
    evaluation_demo.add_argument("--run-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    previous_umask = os.umask(0o077)
    try:
        if args.command == "demo":
            from .demo import example

            summary = example(args.run_dir)
        elif args.command == "evaluation-demo":
            from .evaluation_demo import example

            summary = example(args.run_dir)
        elif args.command == "evaluate":
            from .evaluation import compare

            summary = compare(
                args.ranking,
                args.ranking_sha256,
                args.labels,
                args.labels_sha256,
                args.plan,
                args.plan_sha256,
            )
        else:
            result = delivery.execute(
                args.offline,
                args.offline_sha256,
                args.stage12,
                args.stage12_sha256,
                args.stage12_closure_sha256,
                args.output,
                fixture_path=args.fixture_evidence,
                fixture_sha=args.fixture_evidence_sha256,
            )
            summary = {
                "manifest": str(args.output.resolve() / "manifest.json"),
                "counts": result["counts"],
            }
        print(json_text(summary))
    except (DeliveryError, Stage12Error) as error:
        print(str(error), file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        print("STAGE13_ARTIFACT_INVALID", file=sys.stderr)
        return 1
    finally:
        os.umask(previous_umask)
    return 0


if __name__ == "__main__":
    sys.exit(main())
