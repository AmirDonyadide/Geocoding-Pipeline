"""Cross-check synthetic timing, equivalence and scope. No network or physical source data."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
from typing import Any

import duckdb
import pytest
from test_stage09_reference_evaluator import (
    reference_view as reference_view,
    synthetic_stage08_db as synthetic_stage08_db,
)

from safe_geocoding_pipeline.preprocessing.stages import (
    s09_reference_execution as execution,
    s09_reference_io as rio,
    s10_query_contexts as cx,
    s12_public_journal as journal,
)
import offline_readback_trial as readback
import offline_speed_matrix as matrix
import offline_speed_profile as profile
import stage10_lookup_trial as pages
import stage12b_rate_benchmark as benchmark
import stage12_workload_rehearsal as workload


@pytest.mark.parametrize("workers", [1, 2, 4])
def test_bounded_order_and_worker_errors(workers: int) -> None:
    seen = []

    def inputs() -> Any:
        for i in range(10):
            seen.append(i)
            yield i

    sequence = readback.ordered_map(lambda x: x * x, inputs(), workers)
    assert next(sequence) == 0 and len(seen) == workers
    assert list(sequence) == [i * i for i in range(1, 10)]
    with pytest.raises(ZeroDivisionError):
        list(readback.ordered_map(lambda x: 1 // x, [1, 0, 2], workers))
    with pytest.raises(ValueError):
        list(readback.ordered_map(str, [1, 2], 8))


def test_compact_projection_is_ordered_and_bounded() -> None:
    one = ("b", "a" * 64, 2)
    two = ("a", "b" * 64, 1)
    assert list(readback.compact([one, two]).items()) == [
        ("b", one[1:]),
        ("a", two[1:]),
    ]
    with pytest.raises(ValueError):
        readback.compact([one, one])
    with pytest.raises(ValueError):
        readback.compact([])
    with pytest.raises(ValueError):
        readback.compact((str(i), one[1], 1) for i in range(513))


def test_time_windows_ignore_inter_block_stalls() -> None:
    ns = 1_000_000
    windows = benchmark.write_windows([n * ns for n in (1, 11, 101, 121, 501, 541)])
    assert [row["write_rps"] for row in windows] == [100, 50, 25]
    assert sum(row["writes"] for row in windows) == 6
    with pytest.raises(RuntimeError):
        benchmark.write_windows([1] * 9)


@pytest.mark.parametrize("public,count", [(False, 121), (True, 6)])
def test_bounded_scan_delay(public: bool, count: int) -> None:
    with pytest.raises(ValueError):
        benchmark.measure(
            60, 4, 0, count, public=public, sampled=not public, slow_scan=True
        )


def test_delay_patch_restores_writer() -> None:
    verify = journal.Journal.verify_storage
    execute = journal.Writer._execute
    measured = benchmark.measure(
        40, 2, 20, 6, features=2, sampled=True, page_entries=512, slow_scan=True
    )
    assert measured["sampling_complete"] and measured["simulated_scan_delay_ms"] == 10
    assert measured["max_mailbox_at_writer_entry"] >= 0
    for name in ("slot", "writer"):
        assert measured[name + "_p99_ms"] >= measured[name + "_p95_ms"] >= 0
    assert measured["timings"]["scan_admitted"]["calls"] == 6
    assert journal.Journal.verify_storage is verify
    assert journal.Writer._execute is execute


def case(name: str, layout: str = "large") -> dict[str, Any]:
    args = [
        sys.executable,
        "-B",
        str(Path(profile.__file__).resolve()),
        name,
        "--batch",
        layout,
    ]
    result: dict[str, Any] = json.loads(subprocess.check_output(args))
    assert result["scope"] == "OFFLINE_INVENTED_ONLY"
    assert (
        result["elapsed_ms"] > 0
        and result["cpu_ms"] > 0
        and result["peak_process_mib"] > 0
    )
    assert len(result["fingerprint"]) == 64
    assert result["peak_spill_bytes"] is None
    return result


@pytest.mark.parametrize("name", ["clean", "components", "queries", "delivery"])
def test_layout_invariance(name: str) -> None:
    small, large = case(name, "small"), case(name)
    assert small["batch"] < large["batch"]
    assert small["rows"] == large["rows"]
    assert small["fingerprint"] == large["fingerprint"]
    if name == "queries":
        assert small["hypotheses"] == large["hypotheses"] == 36
        assert small["inclusive_probes"]["10_scientific_replay"]["calls"] >= 3
    if name == "delivery":
        assert small["rows"] == 64 and small["distinct"] == 15 and small["links"] == 68


def test_reference_publication_timing(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Time the unmodified synthetic coordinator test, including reverse replay."""
    import test_stage09_reference_evaluator as fixture
    from safe_geocoding_pipeline.preprocessing.stages import (
        s09_reference_materializer as material,
    )

    from safe_geocoding_pipeline.preprocessing.stages import (
        s09_reference_contract as contract,
    )

    try:
        contract.require_runtime()
    except contract.Stage09Error as error:
        if str(error) != "STAGE09_EXACT_RUNTIME_REQUIRED":
            raise
        pytest.skip("Publication measurement requires the frozen Stage 9 runtime")

    meter = profile.Meter()
    group = execution.materialize_group
    publish = rio.publish
    validate = material.validate_candidate
    visits: dict[str, list[int]] = {"forward": [], "reverse": []}
    published = False

    def timed_group(*args: Any, **kwargs: Any) -> Any:
        mode = "reverse" if args[3].name.startswith("replay-") else "forward"
        visits[mode].append(kwargs["group"])
        with meter.track(mode):
            return group(*args, **kwargs)

    def timed_publish(*args: Any, **kwargs: Any) -> Any:
        nonlocal published
        if args[0].name != "candidate":
            return publish(*args, **kwargs)
        with meter.track("publish_including_build"):
            result = publish(*args, **kwargs)
        published = True
        return result

    def timed_validate(*args: Any, **kwargs: Any) -> Any:
        with meter.track("final_reopen" if published else "publication_checks"):
            return validate(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(execution, "materialize_group", timed_group)
        patch.setattr(rio, "publish", timed_publish)
        patch.setattr(material, "validate_candidate", timed_validate)
        with meter.trace(material, "_build_candidate", "build_and_replay"):
            fixture.test_complete_synthetic_candidate_publication_and_reopen(
                request.getfixturevalue("reference_view"),
                request.getfixturevalue("synthetic_stage08_db"),
                tmp_path,
                patch,
            )
    assert visits["forward"] == list(range(execution.SHARD_GROUPS))
    assert visits["reverse"] == visits["forward"][::-1]
    assert meter.probes["final_reopen"]["calls"] == 1
    assert meter.probes["publication_checks"]["calls"] >= 1
    print(
        "SYNTHETIC_09_MS",
        json.dumps({k: round(p["wall_ns"] / 1e6, 3) for k, p in meter.probes.items()}),
    )


def test_shared_witness_sets() -> None:
    x = case("references")
    assert x["checks"] == 48 and 0 < x["lookups"] < 48
    assert x["witnesses"] > 0 and x["inclusive_probes"]["09_lookup"]["calls"] == 8


def test_profile_refuses_path_and_invalid_batch(tmp_path: Path) -> None:
    base = [sys.executable, "-B", str(Path(profile.__file__).resolve())]
    for args in (
        ["clean", "--input=x"],
        ["references", "--batch", "small"],
        ["--execute"],
    ):
        result = subprocess.run([*base, *args], capture_output=True, cwd=tmp_path)
        assert not result.stdout and result.returncode == 2
    assert not list(tmp_path.iterdir())


def rows_for_matrix() -> list[dict[str, Any]]:
    rows = []
    for name, size, layout in matrix.schedule():
        _, sizes, batches = profile.CASES[name]
        rows.append(
            dict(
                case=name,
                size=size,
                rows=sizes[int(size == "large")] * (4 if name == "delivery" else 1),
                batch=batches[0 if layout == "small" else -1],
                machine="test",
                os="test",
                logical_cpus=2,
                profile_sha256="b" * 64,
                base_revision="a" * 40,
                python="3.14",
                arrow="25",
                cache="uncontrolled",
                fingerprint="0" * 64,
                scope="OFFLINE_INVENTED_ONLY",
                elapsed_ms=1,
                cpu_ms=1,
                peak_process_mib=2,
                retained_bytes=0,
                retained_files=0,
                retained_spill_bytes=0,
                inclusive_probes={},
            )
        )
    return rows


def test_repeated_layout_schedule_and_denominator() -> None:
    rows = rows_for_matrix()
    summary = matrix.summary(rows)
    assert len(rows) == 60 and len(summary["results"]) == 20
    assert all(r["repeats"] == 3 for r in summary["results"])
    with pytest.raises(ValueError):
        matrix.summary(rows[:-1])


@pytest.mark.parametrize(
    "key", ["rows", "fingerprint", "profile_sha256", "base_revision", "batch", "scope"]
)
def test_comparison_rejects_drift(key: str) -> None:
    rows = rows_for_matrix()
    rows[-1][key] = "different"
    with pytest.raises(ValueError):
        matrix.summary(rows)


def test_grouped_lookup_duplicates_absence_order_and_pair_identity() -> None:
    with duckdb.connect() as db:
        db.execute("""CREATE TABLE stage10_source_reference(
           stable_source_row_id_v1 BLOB,stage06_exact_candidate_id BLOB,evidence_id INTEGER)""")
        db.executemany(
            "INSERT INTO stage10_source_reference VALUES (?,?,?)",
            [(b"a", b"x", 2), (b"a", b"x", 1), (b"a", b"y", 3), (b"b", b"x", 4)],
        )
        a, b = (b"a", b"x"), (b"b", b"y")
        got = pages.fetch(db, [a, b, a])
        assert set(got) == {a, b} and not got[b]
        assert [x["evidence_id"] for x in got[a]] == [1, 2]
        for keys in ([], [a] * (pages.WIDTH + 1)):
            with pytest.raises(ValueError):
                pages.fetch(db, keys)


def test_lookup_uses_real_context_and_restores_reader() -> None:
    original = cx.sql_rows
    report = pages.compare(6, True)
    assert report["exact_match"] and report["hypotheses"] == 36
    assert report["contexts"] == 8 and report["family_decisions"] == 48
    assert report["group_queries"] == 1
    assert cx.sql_rows is original
    with pytest.raises(ValueError):
        pages.compare(1, False)


def test_publication_trial_reopens_with_original_reader() -> None:
    original = cx.ContextWorkspace.contexts
    reference = pages.publication_trial(False, "small")
    grouped = pages.publication_trial(True, "small")
    assert reference["fingerprint"] == grouped["fingerprint"]
    assert grouped["queries"] == 3 and grouped["contexts"] == 24
    assert reference["replays"] == grouped["replays"] == 4
    assert cx.ContextWorkspace.contexts is original


def test_omissions_have_distinct_quality_effects() -> None:
    result = workload.invented_value()
    assert result["pruning_authorized"] is False
    assert result["sources"] == 8 and result["judged"] == 6
    assert result["with_correct_candidate"] == 5 and result["missing_judgment"] == 2
    arms = result["comparisons"]
    costs = workload.rehearse()["omit_one_family"]
    assert all(
        arm["global_requests_saved"] == costs[f]["global_requests_saved"]
        for f, arm in arms.items()
    )
    assert arms["Q4"]["known_correct_rows_lost"] == 1
    assert arms["Q5"]["possible_loss_upper_count"] == 0
    assert arms["Q6"]["changed_rows_without_judgment"] == 1
    assert arms["Q6"]["possible_loss_upper_count"] == 1
    assert arms["Q3"]["global_requests_saved"] == 0
