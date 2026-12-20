"""Bounded performance trials on generated inputs. Run one case per fresh process."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stdout
from collections import Counter
from io import StringIO
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import platform
import resource
import subprocess
import sys
import tempfile
import time
from typing import Any
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]


def fingerprint(value: Any) -> str:
    def encode(field: Any) -> str:
        if isinstance(field, bytes):
            return field.hex()
        raise TypeError("Unexpected field in synthetic projection")

    return hashlib.sha256(
        json.dumps(value, sort_keys=True, default=encode, allow_nan=False).encode()
    ).hexdigest()


class Meter:
    """The named probes can nest. Only elapsed_ms measures the whole trial."""

    def __init__(self) -> None:
        self.probes: dict[str, dict[str, int]] = {}

    @contextmanager
    def track(self, label: str) -> Iterator[None]:
        entry = self.probes.setdefault(label, dict(calls=0, wall_ns=0, cpu_ns=0))
        start, cpu = time.perf_counter_ns(), time.process_time_ns()
        try:
            yield
        finally:
            entry["cpu_ns"] += time.process_time_ns() - cpu
            entry["wall_ns"] += time.perf_counter_ns() - start
            entry["calls"] += 1

    def trace(self, owner: Any, name: str, label: str) -> Any:
        original = getattr(owner, name)

        def timed(*args: Any, **kwargs: Any) -> Any:
            with self.track(label):
                return original(*args, **kwargs)

        return patch.object(owner, name, timed)


def cleaning(root: Path, rows: int, batch: int, m: Meter) -> dict[str, Any]:
    import test_stage02_harmonization as fixtures
    from safe_geocoding_pipeline.preprocessing.stages import (
        s01_schema,
        s02_harmonization as s2,
        s03_cleaning as s3,
        s04_lowercase as s4,
        s05_reconstruction as s5,
    )

    path = root / "invented.parquet"
    examples = fixtures._scenario_rows() + [
        fixtures._raw_row(
            street_address_line_1="  Example   WAY  ",
            street_address_line_1_native="نمونه ۷",
            postcode="00123",
        ),
        fixtures._raw_row(street_address_line_1="invented " * 2048),
    ]
    fixtures._write_stage1_parquet(
        path,
        source_file="invented.csv",
        source_sha256="a" * 64,
        rows=[examples[i % len(examples)] for i in range(rows)],
    )
    outputs = []
    stats = s3._ProjectionStats()
    for data in pq.ParquetFile(path).iter_batches(batch_size=batch, use_threads=False):
        with m.track("02_schema"):
            two = s2._project_batch(data, input_kind="STAGE01", metadata={})
        with m.track("03_clean"):
            three = s3._project_batch(two, metadata={}, stats=stats)
        with m.track("04_lower"):
            four = s4._project_batch(three, metadata={})
        with m.track("05_reconstruct"):
            five = s5._project_batch(four, metadata={})
        outputs.append(five)
    table = pa.Table.from_batches(outputs)
    if table.num_rows != rows or not table.select(
        s01_schema.base_staging_schema().names
    ).equals(pq.read_table(path)):
        raise ValueError("Original input changed")
    return dict(rows=rows, batch=batch, fingerprint=fingerprint(table.to_pylist()))


def components(root: Path, rows: int, batch: int, m: Meter) -> dict[str, Any]:
    from safe_geocoding_pipeline.preprocessing.stages import (
        s07_libpostal_adapter as s7,
        s08_address_evidence as s8,
    )

    # Measure adapter and evidence projection independently of any native model.
    parser = s7.PypostalParser(
        lambda text: [(text, "road"), ("00123", "postcode"), (text, "road")]
    )
    sample = "οδός نمونه"
    with m.track("07_synthetic_adapter"):
        parsed = parser.parse(sample)
        for _ in range(rows - 1):
            if parser.parse(sample) != parsed:
                raise ValueError("Unstable parser fixture")
    values = pa.StructArray.from_arrays(
        [
            pa.array([p.label for p in parsed.components] * rows),
            pa.array([p.value for p in parsed.components] * rows),
        ],
        names=["label", "value"],
    )
    schema = s8.parser_component_evidence_schema()
    outputs = []
    with m.track("08_projection"):
        for i in range(0, len(values), batch):
            out, missing = s8._component_batch(
                b"c" * 32, 1 + i, values.slice(i, batch), schema
            )
            if missing:
                raise ValueError("Unmapped synthetic component")
            outputs.append(out)
    table = pa.Table.from_batches(outputs)
    return dict(
        rows=rows,
        batch=batch,
        components=table.num_rows,
        fingerprint=fingerprint(table.to_pylist()),
    )


def references(root: Path, rows: int, batch: int, m: Meter) -> dict[str, Any]:
    import io
    import test_stage09_reference_evaluator as ex
    from safe_geocoding_pipeline.preprocessing.stages import (
        s09_reference_io as rio,
        s09_reference_contract as contract,
        s09_reference_pack as pack,
        s09_reference_questions as questions,
        s09_reference_postal as postal,
    )

    with ex.invented_reference() as view:
        registry = view.registry[contract.GN]
        raw = "".join(
            f"US\t00123\tExampletown\tExample State\tEX\tCounty {i}\t{i}\tExample State\tEX\t0\t0\t4\n"
            for i in range(7)
        )
        index = rio.RelationWriter(root / "index", pack.GN_INDEX_SCHEMA)
        for obj in pack.geonames_objects(
            io.StringIO(raw), registry, registry["assets"][0]
        ):
            index.append(pack.geonames_index_row(obj))
        index.close()
        writer = rio.RelationWriter(root / "requests", postal.REQUEST_SCHEMA)
        with m.track("09_questions_and_small_lookup"):
            for i in range(rows):
                src = ex.source(postcode="00999" if i % 4 == 0 else "00123")
                src["stable_source_row_id_v1"] = (i + 1).to_bytes(32, "big")
                for question in questions.source_questions(src, ex.candidate()):
                    if question.question_id == "Q01":
                        iso = view.prepare(question, contract.ISO)
                        with m.track("09_lookup"):
                            view.lookup_small(iso)
                    if question.question_id in (
                        "Q05",
                        "Q06",
                        "Q07",
                        "Q09",
                        "Q10",
                        "Q11",
                    ):
                        writer.append(
                            postal.postal_request(
                                view.prepare(question, contract.GN),
                                profile=b"p" * 32,
                                stage08_logical=b"8" * 32,
                            )
                        )
        writer.close()
        with m.track("09_bounded_join_write"):
            evidence, members, metrics = postal.resolve_postal_requests(
                writer.paths,
                index.paths,
                root / "resolved",
                view.capabilities,
                memory="128MB",
                threads=1,
            )
        with m.track("09_parquet_readback"):
            results = list(rio.parquet_rows(evidence))
            witnesses = list(rio.parquet_rows(members))
        # Multiple questions may refer to a single immutable witness set.
        sizes = Counter(w["match_set_id"] for w in witnesses)
        if (
            len(results) != rows * 6
            or len({r["evidence_id"] for r in results}) != len(results)
            or len({(w["match_set_id"], w["member_ordinal"]) for w in witnesses})
            != len(witnesses)
            or any(sizes[r["match_set_id"]] != r["witness_count"] for r in results)
            or set(sizes) != {r["match_set_id"] for r in results if r["witness_count"]}
        ):
            raise ValueError("Unreconciled postal evidence")
        return dict(
            rows=rows,
            checks=len(results),
            witnesses=len(witnesses),
            lookups=metrics["distinct_lookups"],
            fingerprint=fingerprint([results, witnesses]),
        )


def queries(root: Path, rows: int, batch: int, m: Meter) -> dict[str, Any]:
    import test_stage09_reference_evaluator as ex
    import test_stage10_context_pipeline as fixture
    from test_stage10_query_families import SyntheticTransform
    from safe_geocoding_pipeline.preprocessing.stages import (
        s10_query_contract as query_contract,
        s10_query_contexts as contexts,
        s10_query_families as families,
        s10_query_materializer as material,
        s10_reference_store as store,
        s10_query_publication as publication,
    )

    with ex.invented_reference() as view:
        with m.track("10_fixture"):
            inputs = fixture.invented_inputs(
                view,
                root,
                {
                    "complete_source_identity": True,
                    "same_country": True,
                    "offline_rows": rows,
                },
            )
        runtime = SyntheticTransform()
        work = contexts.ContextWorkspace(
            inputs,
            root / "work",
            query_contract.science_fingerprint(runtime.asset_binding),
        )
        try:
            with m.track("10_prepare"):
                work.prepare()
            with (
                m.trace(store, "decode", "10_decode_reference"),
                m.trace(contexts.ContextWorkspace, "_context", "10_context"),
                m.trace(
                    contexts.ContextWorkspace, "checkpoint_database", "10_db_checkpoint"
                ),
                m.trace(families, "generate", "10_hypotheses"),
                m.trace(material, "replay", "10_scientific_replay"),
            ):
                with m.track("10_generate_catalog"):
                    records = material.generate_catalog(
                        work, runtime, "a" * 40, unit_contexts=batch
                    )
                with m.track("10_summary"):
                    artifact = material.CatalogArtifact(
                        work,
                        runtime,
                        records,
                        {"execution_git_sha": "a" * 40},
                        {"lock_sha256": "b" * 64},
                    )
                with m.track("10_publish_validate"):
                    result = publication.publish(
                        root / "final", artifact.build, artifact.validate
                    )
                with m.track("10_reopen"):
                    if (
                        result.disposition != "PASS"
                        or artifact.validate(result.path, result.manifest_sha256, True)
                        != result.manifest
                    ):
                        raise ValueError("Invalid catalogue")
                return dict(
                    rows=rows,
                    batch=batch,
                    wal_sample_bytes=work.progress.wal_high_water_bytes,
                    hypotheses=artifact.expected_summary["artifact_row_counts"][
                        "query_hypothesis"
                    ]["count"],
                    fingerprint=result.manifest["logical_sha256"],
                )
        finally:
            work.close()


def delivery(root: Path, rows: int, batch: int, m: Meter) -> dict[str, Any]:
    from safe_geocoding_pipeline.delivery_v01 import diversity, files, file_publication
    from safe_geocoding_pipeline.matching_v01.model import identity
    from safe_geocoding_pipeline.scoring_v01 import policy
    from safe_geocoding_pipeline.matching_v01 import engine
    from operational_reconciliation import reconcile, _read

    output = root / "published"
    original_plan = diversity.plan

    def chunks(*args: Any, **kwargs: Any) -> Any:
        return replace(original_plan(*args, **kwargs), chunk_rows=batch)

    # Scope the alternate layout to these newly generated synthetic files.
    with (
        patch.object(diversity, "plan", chunks),
        m.trace(policy, "score_row", "13_score"),
        m.trace(engine, "decide", "14_decide"),
    ):
        with m.track("delivery_and_seal"):
            result = files.execute(output, rows, workload="mixed")
        with m.track("independent_reopen"):
            counts = reconcile(output, result["manifest_sha256"])
    if (
        counts["rows"] != 4 * rows
        or counts["associations"] != result["totals"]["associations"]
    ):
        raise ValueError("Unreconciled delivery")
    ordered = []
    with m.track("decision_projection"):
        manifest = file_publication.sealed(output, result["manifest_sha256"])
        for name, file in sorted(manifest["files"].items()):
            for chunk in file["chunks"]:
                for decision in _read(output, chunk["parts"]["decision"]):
                    ordered.append(
                        (
                            name,
                            identity(decision),
                            decision["decision_status"],
                            decision["granularity"],
                            decision["point_usable"],
                        )
                    )
    if len(ordered) != counts["rows"]:
        raise ValueError("Missing decisions")
    return dict(
        batch=batch,
        rows=counts["rows"],
        links=counts["request_links"],
        distinct=counts["distinct_requests"],
        fingerprint=fingerprint([counts, ordered]),
    )


def native_parser(root: Path, rows: int, batch: int, m: Meter) -> dict[str, Any]:
    from safe_geocoding_pipeline.preprocessing.stages import s07_libpostal_adapter as s7

    samples = (
        "5 invented lane, exampleville 00123",
        "007 نمونه خیابان",
        "7 οδός παράδειγμα",
    )
    before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    with m.track("07_native_init"):
        parser = s7.PypostalParser()
    with m.track("07_native_parse"):
        checks = [
            s7.ordered_parse_sha256(parser.parse(samples[i % 3])) for i in range(rows)
        ]
    if checks[3:] != checks[:-3]:
        raise ValueError("Repeated native parses diverged")
    return dict(
        rows=rows,
        pre_init_peak_mib=round(
            before / (2**20 if sys.platform == "darwin" else 1024), 2
        ),
        fingerprint=fingerprint(checks),
    )


CASES = {
    "parser": (native_parser, (6, 24), (0,)),
    "clean": (cleaning, (48, 192), (8, 48)),
    "components": (components, (48, 192), (8, 144)),
    "references": (references, (8, 32), (0,)),
    "queries": (queries, (6, 24), (1, 32)),
    "delivery": (delivery, (16, 64), (8, 128)),
}


def trial(case: str, size: str, layout: str) -> dict[str, Any]:
    fn, sizes, batches = CASES[case]
    rows = sizes[("small", "large").index(size)]
    batch = batches[("small", "large").index(layout) % len(batches)]
    meter = Meter()
    with tempfile.TemporaryDirectory(prefix="safe-speed-") as directory:
        root = Path(directory).resolve(strict=True)
        started, cpu = time.perf_counter_ns(), time.process_time_ns()
        # Stage 10 publishes progress JSON. Keep the command's stdout one record.
        with redirect_stdout(StringIO()):
            detail = fn(root, rows, batch, meter)
        elapsed = time.perf_counter_ns() - started
        cpu_ns = time.process_time_ns() - cpu
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        files = [p for p in root.rglob("*") if p.is_file()]
        spill = sum(p.stat().st_size for p in files if "spill" in p.parts)
        return dict(
            scope="OFFLINE_INVENTED_ONLY",
            case=case,
            size=size,
            elapsed_ms=round(elapsed / 1e6, 3),
            cpu_ms=round(cpu_ns / 1e6, 3),
            peak_process_mib=round(
                peak / (2**20 if sys.platform == "darwin" else 1024), 2
            ),
            retained_files=len(files),
            retained_bytes=sum(p.stat().st_size for p in files),
            retained_spill_bytes=spill,
            peak_spill_bytes=None,
            inclusive_probes=meter.probes,
            **detail,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("case", choices=CASES)
    parser.add_argument("--size", choices=("small", "large"), default="small")
    parser.add_argument("--batch", choices=("small", "large"), default="large")
    args = parser.parse_args()
    if args.batch == "small" and len(CASES[args.case][2]) == 1:
        parser.error("No alternate batch in this case")
    os.umask(0o077)
    os.environ["PROJ_NETWORK"] = "OFF"
    sys.path[:0] = [str(ROOT / name) for name in ("src", "scripts", "tests")]
    head = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    result = trial(args.case, args.size, args.batch)
    result.update(
        base_revision=head,
        profile_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        machine=platform.machine(),
        os=platform.system(),
        logical_cpus=os.cpu_count(),
        python=platform.python_version(),
        arrow=pa.__version__,
        cache="fresh process, OS cache uncontrolled",
    )
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
