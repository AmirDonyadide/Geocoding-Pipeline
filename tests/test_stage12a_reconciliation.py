"""Synthetic exact reconciliation and fresh publication of a retained catalog."""

from contextlib import closing
from copy import deepcopy
import os
import sqlite3

import pytest

from test_stage12a_catalog_lineage import population  # noqa: F401, F811
from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_catalog as catalog,
    s12_b2_contract as b,
    s12_storage as io,
    s12_retrieval_contract as contract,
    s12a_local_preparation as local,
    s12a_reconciliation as repair,
    s12a_retained_state as retained,
)


class ContextAuthority:
    def require(self, purpose, digest, context):
        assert purpose == "lineage_context" and digest == context["origin_sha256"]
        assert context["channels"] == []


@pytest.fixture
def lineage_rows(population):  # noqa: F811
    built, _, sources = population
    sources = sorted(sources, key=lambda row: row["stable_source_row_id_v1"])
    contexts = [
        io.metadata(raw)
        for (raw,) in built.db.execute("select metadata from context order by u desc")
    ]
    invented = [
        {"mode": "STANDARD", "label": "Candidate A"},
        {"mode": "NATIVE", "label": "Candidate B"},
    ]
    contexts[0]["channels"] = invented
    uid = bytes.fromhex(contexts[0]["query_context_id"])
    built.db.executemany(
        "insert into channel values(?,?,?)",
        (
            (uid, ordinal, b.canonical(channel))
            for ordinal, channel in enumerate(invented)
        ),
    )
    built.db.commit()
    return built, sources, contexts


@pytest.mark.parametrize(
    "damage",
    [
        "none",
        "altered_source",
        "missing_source",
        "duplicate_context",
        "altered_channel",
        "channel_order",
        "missing_channel",
        "unmatched_context",
        "unmatched_channel",
    ],
)
def test_exact_lineage_both_directions(lineage_rows, damage):
    built = lineage_rows[0]
    sources, contexts = deepcopy(lineage_rows[1:])
    # The input projections are independent expected streams. Mutations here
    # stand for disagreement between them and the SQLite relation.
    match = {
        "altered_source": "SOURCE",
        "missing_source": "SOURCE",
        "duplicate_context": "CONTEXT",
        "altered_channel": "CHANNEL",
        "channel_order": "CHANNEL",
        "missing_channel": "CHANNEL",
        "unmatched_context": "TOTALITY",
        "unmatched_channel": "CHANNEL",
    }
    if damage == "altered_source":
        sources[0]["source_file"] += ".changed"
    if damage == "missing_source":
        sources.pop()
    if damage == "duplicate_context":
        contexts.append(contexts[0])
    if damage == "altered_channel":
        contexts[0]["channels"][0]["label"] = "Changed evidence"
    if damage == "channel_order":
        contexts[0]["channels"].reverse()
    if damage == "missing_channel":
        contexts[0]["channels"].append({"label": "Expected extra"})
    if damage == "unmatched_context":
        contexts.pop(1)
    if damage == "unmatched_channel":
        contexts[0]["channels"].pop()
    if damage == "none":
        assert repair.compare_lineage(
            built.db, sources, contexts, ContextAuthority()
        ) == {
            "sources": 3,
            "contexts": 3,
            "channels": 2,
        }
    else:
        with pytest.raises(
            contract.Stage12Error, match="S12A_RECONCILE_" + match[damage]
        ):
            repair.compare_lineage(built.db, sources, contexts, ContextAuthority())


def test_independent_read_only_copy_and_reopen(population, tmp_path, monkeypatch):  # noqa: F811
    built, _, _ = population
    monkeypatch.setattr(retained, "ROOT", tmp_path)
    out = tmp_path / "run"
    io.reserve(out)
    config = {"input_binding": built.binding}
    with closing(retained.BoundFile(built.path, anchor=tmp_path)) as bound:
        original = bound.expected.copy()
        expected = catalog.s11.sha256_file(built.path)
        with pytest.raises(contract.Stage12Error, match="S12A_RECONCILE_COPY"):
            repair.publish(
                out,
                config,
                bound,
                original,
                {"SYNTHETIC_ONLY": True},
                lambda: None,
                "0" * 64,
            )
        assert not (out / "artifact").exists()
        assert not (out / "pending" / "_COMMITTED").exists()
        clean = tmp_path / "new"
        io.reserve(clean)
        repair.publish(
            clean,
            config,
            bound,
            original,
            {"SYNTHETIC_ONLY": True},
            lambda: None,
            expected,
        )
        assert retained.identity(os.fstat(bound.fd)) == original
        copy = clean / "artifact" / "catalog.sqlite"
        assert copy.stat().st_ino != original["inode"]
        assert copy.read_bytes() == built.path.read_bytes()

        assert local.reopen_artifact(
            copy.parent,
            config,
            expected_counts=None,
            expected_catalog_sha256=expected,
            configure_connection=repair.configure_temp,
        ) == {"catalog_sha256": expected, "counts": built.validate_relations()}
        with pytest.raises(contract.Stage12Error, match="S12A_ARTIFACT_SEAL"):
            local.reopen_artifact(
                copy.parent,
                config,
                expected_counts=None,
                expected_catalog_sha256="0" * 64,
            )
        with closing(catalog.connect(copy, read_only=True)) as reader:
            repair.configure_temp(reader)
            assert reader.execute("pragma temp.max_page_count").fetchone() == (4194304,)
            with pytest.raises(sqlite3.DatabaseError):
                reader.execute("delete from main.mapping")


def test_stage11_contents_even_when_counts_match(population):  # noqa: F811
    built, _, _ = population
    semantics = list(built.semantics())
    mapping = [
        {"hypothesis_id": h, "query_semantic_id": q}
        for h, q in built.db.execute("select h,q from mapping order by h")
    ]
    relations = {
        "semantic_request": lambda: iter(semantics),
        "hypothesis_request_map": lambda: iter(mapping),
    }
    assert repair.compare_stage11(built.db, relations) == {
        "semantic_requests": 1,
        "mapping_links": 2,
    }
    mapping[0]["query_semantic_id"] = b"\0" * 32
    with pytest.raises(contract.Stage12Error, match="S12A_RECONCILE_MAPPING"):
        repair.compare_stage11(built.db, relations)


def test_native_entry_requires_actual_guard_before_config(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.delenv("SAFE_EXECUTION_SITE", raising=False)
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    assert (
        repair.main(
            ["--configuration", str(tmp_path / "missing"), "--phase", "publish"]
        )
        == 1
    )
    assert "FAILED" in capsys.readouterr().out
    assert not list(tmp_path.iterdir())
