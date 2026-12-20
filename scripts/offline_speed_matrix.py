"""Run matched local trials sequentially. Accept no dataset or result files."""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Iterator
import json
from pathlib import Path
import statistics
import subprocess
import sys
from typing import Any

import offline_speed_profile as profile

Row = dict[str, Any]
REPEATS = 3
ORDER = ("clean", "components", "references", "queries", "delivery", "parser")


def schedule() -> Iterator[tuple[str, str, str]]:
    for index in range(REPEATS):
        for name in ORDER:
            _, _, batches = profile.CASES[name]
            for size in ("small", "large"):
                layouts = ("small", "large") if len(batches) == 2 else ("large",)
                for layout in layouts[::-1] if index % 2 else layouts:
                    yield name, size, layout


def summary(trials: list[Row]) -> Row:
    groups: dict[tuple[str, str, int], list[Row]] = defaultdict(list)
    pins: dict[tuple[str, str], str] = {}
    machine: Row = {}
    for (name, size, layout), r in zip(schedule(), trials, strict=True):
        info = {
            key: r[key]
            for key in (
                "base_revision",
                "profile_sha256",
                "machine",
                "os",
                "logical_cpus",
                "python",
                "arrow",
                "cache",
            )
        }
        if not machine:
            machine = info
        _, sizes, batches = profile.CASES[name]
        batch = batches[0 if layout == "small" else -1]
        rows = sizes[int(size == "large")] * (4 if name == "delivery" else 1)
        if (
            r["scope"] != "OFFLINE_INVENTED_ONLY"
            or r["case"] != name
            or r["size"] != size
            or info != machine
            or r["rows"] != rows
            or r.get("batch", 0) != batch
        ):
            raise ValueError("Unmatched measurement")
        key = (name, size)
        if pins.setdefault(key, r["fingerprint"]) != r["fingerprint"]:
            raise ValueError("Output comparison failed")
        groups[(name, size, batch)].append(r)

    def describe(samples: list[float]) -> dict[str, float]:
        return {
            "min": min(samples),
            "median": statistics.median(samples),
            "max": max(samples),
        }

    results = []
    for (name, size, batch), items in sorted(groups.items()):
        labels = sorted(items[0]["inclusive_probes"])
        if any(sorted(r["inclusive_probes"]) != labels for r in items):
            raise ValueError("Incomplete timers")
        results.append(
            dict(
                case=name,
                size=size,
                rows=items[0]["rows"],
                batch=batch or None,
                repeats=len(items),
                fingerprint=pins[(name, size)],
                metrics={
                    k: describe([r[k] for r in items])
                    for k in (
                        "elapsed_ms",
                        "cpu_ms",
                        "peak_process_mib",
                        "retained_files",
                        "retained_bytes",
                        "retained_spill_bytes",
                    )
                },
                peak_spill_bytes=None,
                inclusive_ms={
                    k: describe(
                        [r["inclusive_probes"][k]["wall_ns"] / 1e6 for r in items]
                    )
                    for k in labels
                },
            )
        )
    return dict(
        scope="OFFLINE_INVENTED_ONLY",
        machine=machine,
        trials=len(trials),
        results=results,
    )


def main() -> None:
    argparse.ArgumentParser(description=__doc__, allow_abbrev=False).parse_args()
    path = Path(profile.__file__).resolve()
    trials = []
    for name, size, layout in schedule():
        output = subprocess.check_output(
            [sys.executable, "-B", str(path), name, "--size", size, "--batch", layout],
            cwd=path.parents[1],
        )
        trials.append(json.loads(output))
    print(json.dumps(summary(trials), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
