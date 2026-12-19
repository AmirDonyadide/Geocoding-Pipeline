"""Actual default-off public seam and invocation-owned deterministic reuse."""

from __future__ import annotations
from typing import Any, cast
import ast
import inspect
import json
import os
from pathlib import Path
import time
from types import SimpleNamespace

import pytest

from safe_geocoding_pipeline.preprocessing.stages import s09_reference_contract
from safe_geocoding_pipeline.preprocessing.stages import s09_reference_publication
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract
from safe_geocoding_pipeline.preprocessing.stages import s12_storage
import pyarrow
from test_stage09_reference_evaluator import reference_view as reference_view
from test_stage10_context_pipeline import synthetic_inputs as synthetic_inputs
from test_stage12a_catalog_lineage import configuration
from stage12a_public_fixture import published
from stage12_b2_synthetic import Authority
from safe_geocoding_pipeline.preprocessing.stages import (
    s10_query_input as inputs,
    s12_b2_lineage as lineage,
    s12a_local_preparation as local,
    s12a_public_object_validation as validation,
)


def owner(root: Path, pin: Any, monkeypatch: pytest.MonkeyPatch, *, late: Any=None) -> Any:
    monkeypatch.setattr(
        inputs, "PUBLIC_MANIFEST", pin
    )  # TEST_ONLY synthetic manifest pin.

    def reader(*args: Any, _public_object_validation: Any=None) -> SimpleNamespace:
        manifest, paths = inputs._consume_stage09(
            root, pin, _public_object_validation=_public_object_validation
        )
        if late is not None:
            late()
        return SimpleNamespace(
            identifier=b"X" * 32,
            binding={"SYNTHETIC_ONLY": True},
            manifest=manifest,
            paths=paths,
        )

    return validation.PublicObjectValidation.synthetic(pin, reader)


def test_named_scope_is_default_off_and_not_a_generic_digest_callback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = configuration(tmp_path)
    assert local.validate_config(cfg) is cfg
    selected = {**cfg, "public_object_validation": validation.VERSION}
    assert local.validate_config(selected) is selected
    for value in (None, True, "UNKNOWN", dict[str, object]()):
        with pytest.raises(Exception, match="S12A_LOCAL_IMPLEMENTATION"):
            local.validate_config({**cfg, "public_object_validation": value})
    monkeypatch.setattr(
        s09_reference_publication,
        "validate_terminal",
        lambda *a: pytest.fail("Reject callback before read"),
    )
    with pytest.raises(Exception, match="STAGE10_12A_PUBLIC_REUSE_SCOPE"):
        inputs._consume_stage09(
            tmp_path, "0" * 64, _public_object_validation=cast(Any, lambda *a: "0" * 64)
        )


def test_five_whole_consumes_rehash_all_original_bytes_and_report_exactly(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, pin = published(synthetic_inputs, tmp_path, 64)
    default = inputs._consume_stage09(root, pin)
    session = owner(root, pin, monkeypatch)
    for _ in range(5):
        actual = session.consume(root, root, root)
        assert (actual.manifest, actual.paths) == default
    assert (
        session.stats["original_logical_fingerprints"] == 1
        and session.stats["reused_logical_fingerprints"] == 4
    )
    provenance = {
        "lineage_binding": {
            "stage09": {"reference_pack": {"relations": default[0]["relations"]}}
        }
    }
    report = session.report(provenance)
    assert validation.validate_report(report, provenance) is report
    assert report["fresh_original_files_hashed"] == 5
    assert report["fresh_original_bytes_hashed"] == 5 * sum(
        f["bytes"]
        for r in default[0]["relations"]
        if r["name"] == "reference_object"
        for f in r["files"]
    )
    session.close()
    assert session._ready is None and session._held == []
    assert session.report(provenance) == report
    for field in (
        "reused_logical_fingerprints",
        "fresh_original_files_hashed",
        "fresh_original_bytes_hashed",
    ):
        with pytest.raises(Exception, match="S12A_PUBLIC_OBJECT_BINDING"):
            validation.validate_report({**report, field: report[field] + 1}, provenance)


@pytest.mark.parametrize(
    "mutation",
    [
        "same_bytes",
        "changed_bytes",
        "hardlink",
        "symlink",
        "mode",
        "runtime",
        "late_failure",
    ],
)
def test_mutation_or_failed_crossbind_poison_and_never_reuse(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mutation: str
) -> None:
    root, pin = published(synthetic_inputs, tmp_path, 8)
    session = owner(root, pin, monkeypatch)
    session.consume(root, root, root)
    path = root / "reference_object/TEST_ONLY.parquet"
    if mutation == "same_bytes":
        replacement = tmp_path / "replacement"
        replacement.write_bytes(path.read_bytes())
        replacement.chmod(0o600)
        os.replace(replacement, path)
    elif mutation == "changed_bytes":
        raw = path.read_bytes()
        path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    elif mutation == "hardlink":
        os.link(path, tmp_path / "link")
    elif mutation == "symlink":
        target = tmp_path / "target"
        target.write_bytes(path.read_bytes())
        target.chmod(0o600)
        path.unlink()
        path.symlink_to(target)
    elif mutation == "mode":
        path.chmod(0o644)
    elif mutation == "runtime":
        monkeypatch.setattr(pyarrow, "__version__", "TEST_ONLY_CHANGED")
    elif mutation == "late_failure":
        previous = session._reader

        def failed(*args: Any, **kw: Any) -> None:
            previous(*args, **kw)
            raise OSError("TEST_ONLY_LATE_CROSS_BIND")

        session._reader = failed
    with pytest.raises(Exception):
        session.consume(root, root, root)
    assert session._poisoned and session._ready is None and session._held == []
    with pytest.raises(Exception, match="S12A_PUBLIC_OBJECT_STATE"):
        session.consume(root, root, root)


@pytest.mark.parametrize("caller_fails", [False, True])
def test_close_failure_does_not_commit_and_preserves_first_caller(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caller_fails: bool
) -> None:
    root, pin = published(synthetic_inputs, tmp_path, 8)
    primary = ValueError("TEST_ONLY_FIRST")
    secondary = OSError("TEST_ONLY_FD_CLOSE")

    def late() -> None:
        if caller_fails:
            raise primary

    session = owner(root, pin, monkeypatch, late=late)
    real = os.close

    # _teardown removes the FD before closing: use descriptors observed while held.
    def close(fd: int) -> None:
        target = any(value[1] == fd for value in session._observed)
        real(fd)
        if target:
            raise secondary

    monkeypatch.setattr(os, "close", close)
    with pytest.raises(Exception) as actual:
        session.consume(root, root, root)
    assert actual.value is (primary if caller_fails else secondary)
    assert session._poisoned and session._ready is None and session._held == []


def test_first_logical_computation_lifetime_rejects_replacement(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, pin = published(synthetic_inputs, tmp_path, 8)
    session = owner(root, pin, monkeypatch)
    original = s09_reference_contract.relation_fingerprint

    def fingerprint(name: str, *args: Any, **kwargs: Any) -> Any:
        result = original(name, *args, **kwargs)
        if name == "reference_object":
            path = root / "reference_object/TEST_ONLY.parquet"
            replacement = tmp_path / "replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.chmod(0o600)
            os.replace(replacement, path)
        return result

    monkeypatch.setattr(s09_reference_contract, "relation_fingerprint", fingerprint)
    with pytest.raises(Exception, match="S12A_PUBLIC_OBJECT_IDENTITY"):
        session.consume(root, root, root)
    assert session._poisoned and session._ready is None and session._held == []


def test_constructor_and_later_reload_failure_invalidate_owner(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # TEST_ONLY original-reader binding; no native path or accepted claim.
    def reader(*a: Any, _public_object_validation: Any) -> Any:
        _public_object_validation._pending = (
            "TEST_ONLY_KEY",
            "TEST_ONLY_DIGEST",
            (),
            False,
        )
        return inputs.AcceptedInputs(cast(Any, None), {}, {}, {}, {}, {"SYNTHETIC_ONLY": True})

    monkeypatch.setattr(inputs, "consume_inputs", reader)
    monkeypatch.setattr(validation, "require_goethe_nhr_slurm", lambda *a: None)
    session = validation.PublicObjectValidation("a" * 40)
    root = tmp_path
    primary = OSError("TEST_ONLY_CTOR")

    class Broken:
        def __init__(self, *a: Any, **kw: Any) -> None:
            kw["reload_accepted"]()
            raise primary

    args = dict(
        stage08_root=root,
        stage09_root=root,
        stage06_root=root,
        scratch=tmp_path / "unused",
        memory_bytes=64 * 2**20,
        authority=Authority(),
        interpretation={"SYNTHETIC_ONLY": True},
        interpretation_sha256="0" * 64,
        public_object_validation=session,
    )
    with pytest.raises(OSError) as actual:
        getattr(lineage.LineageProjection.open, "__func__")(Broken, **args)
    assert actual.value is primary and session._poisoned and session._ready is None
    # A successful owner still poisons when a later reload/progress fails.
    other = validation.PublicObjectValidation("a" * 40)

    class Opened:
        def __init__(self, accepted: Any, **kw: Any) -> None:
            self.reload = kw["reload_accepted"]

    obj = getattr(lineage.LineageProjection.open, "__func__")(
        Opened, **{**args, "public_object_validation": other}
    )

    def failed(*a: Any, **k: Any) -> None:
        raise primary

    setattr(other, "_reader", failed)
    with pytest.raises(OSError) as actual:
        obj.reload()
    assert actual.value is primary and other._poisoned and other._ready is None


@pytest.mark.parametrize(
    "kind", ["foreign", "synthetic", "closed", "poisoned", "active", "reader"]
)
def test_production_open_rejects_foreign_test_or_unavailable_owner_before_dispatch(
    tmp_path: Path, kind: str
) -> None:
    def forbidden(*a: Any, **k: Any) -> None:
        pytest.fail("No consumer or protected read may run")

    session: Any = validation.PublicObjectValidation("a" * 40)
    if kind == "foreign":
        session = SimpleNamespace(consume=forbidden)
    elif kind == "synthetic":
        session = validation.PublicObjectValidation.synthetic(cast(Any, "0" * 64), forbidden)
    elif kind == "reader":
        session._reader = forbidden
    else:
        setattr(session, "_" + kind, True)
    with pytest.raises(Exception, match="S12A_PUBLIC_OBJECT_STATE"):
        lineage.LineageProjection.open(
            stage08_root=tmp_path,
            stage09_root=tmp_path,
            stage06_root=tmp_path,
            scratch=tmp_path / "unused",
            memory_bytes=64 * 2**20,
            authority=Authority(),
            interpretation={"SYNTHETIC_ONLY": True},
            interpretation_sha256="0" * 64,
            public_object_validation=session,
        )


def test_native_site_failure_precedes_reads_and_poisons_existing_state(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    session = validation.PublicObjectValidation("a" * 40)
    setattr(session, "_ready", ("TEST_ONLY_PREVIOUS",))
    session._reader = lambda *a, **k: pytest.fail(
        "No input read before real native guard"
    )
    with pytest.raises(Exception):
        session.consume(Path("/TEST_ONLY"), Path("/TEST_ONLY"), Path("/TEST_ONLY"))
    assert session._poisoned and session._ready is None and not session._active


def test_every_non_object_logical_fingerprint_still_runs_each_pass(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, pin = published(synthetic_inputs, tmp_path, 8)
    original = s09_reference_contract.relation_fingerprint
    counts: dict[str, Any] = {}

    def fingerprint(name: str, *a: Any, **k: Any) -> Any:
        counts[name] = counts.get(name, 0) + 1
        return original(name, *a, **k)

    monkeypatch.setattr(s09_reference_contract, "relation_fingerprint", fingerprint)
    session = owner(root, pin, monkeypatch)
    for _ in range(5):
        session.consume(root, root, root)
    assert counts == {
        "reference_registry": 5,
        "reference_capability": 5,
        "reference_object": 1,
    }
    session.close()


@pytest.mark.parametrize("when", ["before_fstat", "after_fstat"])
def test_fresh_original_extent_is_checked_before_bounded_reads_and_one_eof(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    root, pin = published(synthetic_inputs, tmp_path, 8)
    session = owner(root, pin, monkeypatch)
    path = root / "reference_object/TEST_ONLY.parquet"
    extent = path.stat().st_size
    original_open, original_read = os.open, os.read
    requests: list[int]
    target, requests = [], []

    def grow() -> None:
        with path.open("ab") as stream:
            stream.write(b"TEST_ONLY_EXTRA")

    def opened(name: str, flags: Any, *a: Any, **k: Any) -> Any:
        fd = original_open(name, flags, *a, **k)
        if name == path.name and flags & os.O_NONBLOCK:
            target.append(fd)
            if when == "before_fstat":
                grow()
        return fd

    def read(fd: int, amount: int) -> Any:
        if fd in target:
            if not requests and when == "after_fstat":
                grow()
            requests.append(amount)
        return original_read(fd, amount)

    monkeypatch.setattr(os, "open", opened)
    monkeypatch.setattr(os, "read", read)
    with pytest.raises(Exception, match="S12A_PUBLIC_OBJECT_(IDENTITY|BINDING)"):
        session.consume(root, root, root)
    assert requests == ([] if when == "before_fstat" else [extent, 1])
    assert session._poisoned and session._ready is None and not session._held


@pytest.mark.parametrize("passes", [4, 5])
def test_actual_post_close_report_precedes_any_artifact_seal(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, passes: int
) -> None:
    root, pin = published(synthetic_inputs, tmp_path, 8)
    session = owner(root, pin, monkeypatch)
    for _ in range(passes):
        accepted = session.consume(root, root, root)
    provenance = {"lineage_binding": {"stage09": {"reference_pack": accepted.manifest}}}
    # Compile the actual contiguous final-validation/seal statements, rather
    # than a substitute publication implementation. All inputs are invented.
    tree = ast.parse(inspect.getsource(local.run))
    statement = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign)
        and any(
            isinstance(t, ast.Name) and t.id == "public_validation_report"
            for t in node.targets
        )
    )
    body = next(
        value
        for node in ast.walk(tree)
        for value in vars(node).values()
        if isinstance(value, list) and statement in value
    )
    start = body.index(statement) - 4
    end = body.index(statement) + 1
    while not (
        isinstance(body[end], ast.Assign)
        and any(
            isinstance(t, ast.Name) and t.id == "artifact" for t in body[end].targets
        )
    ):
        end += 1
    pending = tmp_path / "pending"
    pending.mkdir(mode=0o700)
    projection = SimpleNamespace(validate=lambda: None, close=session.close)
    namespace = dict(
        projection=projection,
        public_validation=session,
        provenance=provenance,
        pending=pending,
        config=configuration(tmp_path),
        catalog_sha="0" * 64,
        provenance_raw=s12_b2_contract.canonical(provenance),
        b=s12_b2_contract,
        io=s12_storage,
        artifact_seal=lambda *a: {"SYNTHETIC_ONLY": True},
    )
    code = compile(
        ast.fix_missing_locations(ast.Module(body=body[start:end], type_ignores=[])),
        "TEST_ONLY_ACTUAL_FINAL_SEAL_BLOCK",
        "exec",
    )
    if passes == 4:
        with pytest.raises(Exception, match="S12A_PUBLIC_OBJECT_BINDING"):
            exec(code, namespace)
        assert list(pending.iterdir()) == []
    else:
        exec(code, namespace)
        assert (pending / "_COMMITTED").is_file()
        assert namespace["public_validation_report"] == session.report(provenance)


@pytest.mark.parametrize("count", [1000, 4000])
def test_paired_actual_public_consumer_seam_retains_equal_complete_results(
    synthetic_inputs: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, count: int
) -> None:
    root, pin = published(synthetic_inputs, tmp_path, count)
    started = time.perf_counter()
    expected = [inputs._consume_stage09(root, pin) for _ in range(5)]
    original_seconds = time.perf_counter() - started
    session = owner(root, pin, monkeypatch)
    started = time.perf_counter()
    actual = [session.consume(root, root, root) for _ in range(5)]
    session.close()
    selected_seconds = time.perf_counter() - started
    assert [(row.manifest, row.paths) for row in actual] == expected
    provenance = {
        "lineage_binding": {"stage09": {"reference_pack": actual[0].manifest}}
    }
    report = session.report(provenance)
    print(
        json.dumps(
            dict(
                TEST_ONLY_ACTUAL_PUBLIC_SEAM=dict(
                    invented_added_rows=count,
                    original_seconds=original_seconds,
                    selected_seconds=selected_seconds,
                    report=report,
                    logical_sha256=next(
                        record["logical_sha256"]
                        for record in actual[0].manifest["relations"]
                        if record["name"] == "reference_object"
                    ),
                )
            ),
            sort_keys=True,
        )
    )
