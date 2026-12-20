"""Reopen both final B2 branches through traced scores and Stage 14 publication."""

from __future__ import annotations

from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import socket
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.matching_v01 import final_input, publication as matches
from safe_geocoding_pipeline.matching_v01 import model, review_evaluation
from safe_geocoding_pipeline.preprocessing.stages import (
    s06_exact_deduplication as exact,
)
from safe_geocoding_pipeline.preprocessing.stages import s12_transport as transport
from safe_geocoding_pipeline.scoring_v01 import controlled_input, registered
from safe_geocoding_pipeline.preprocessing.stages import s12_b2_contract as b2
from safe_geocoding_pipeline.preprocessing.stages import s12_storage as storage
from safe_geocoding_pipeline.preprocessing.stages.s12_retrieval_contract import (
    Stage12Error,
)
from test_stage10_context_pipeline import (
    complete,
    invented_inputs,
    reference_view as reference_view,
    workspace as workspace,
)
from test_stage11_pipeline import run as publish_stage11
from test_stage13_development_handoff import (
    _stage10,
    install_responses,
    offline as offline,
    project,
    synthetic_final_publication,
    synthetic_world,
)


@pytest.fixture
def synthetic_inputs(reference_view: Any, tmp_path: Path) -> Any:
    # Generate complete originals before binding Stage 10. The legacy fixture
    # supplies a narrowed Stage 6 projection, which cannot supply literal spans.
    inputs = invented_inputs(
        reference_view, tmp_path, {"complete_source_identity": True}
    )
    sources = pq.read_table(inputs.paths["source_candidate_map"][0]).to_pylist()
    rows = pq.read_table(inputs.paths["stage06_row_map"][0]).to_pylist()
    schema = exact.row_map_schema()
    full = []
    for row, source in zip(rows, sources, strict=True):
        values = {**source, **row}
        for name, value in row.items():
            if name.startswith("stage04_lower_street_address_line_"):
                column = name.removeprefix("stage04_lower_")
                values[column] = values["stage03_clean_" + column] = value.upper()
        for role in ("standard", "native"):
            values[f"stage05_{role}_candidate_clean"] = row[
                f"stage05_{role}_candidate_lower"
            ].upper()
        full.append(complete(schema, values))
    original = tmp_path / "synthetic-stage06-full.parquet"
    pq.write_table(pa.Table.from_pylist(full, schema=schema), original)
    original.chmod(0o600)
    return replace(inputs, paths={**inputs.paths, "stage06_row_map": (original,)})


@pytest.mark.parametrize("depth", [3, 5], ids=["direct", "reuse"])
def test_final_to_verified_scores_and_match(
    tmp_path: Path, workspace: Any, monkeypatch: pytest.MonkeyPatch, depth: int
) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("No network or credentials in a registered fixture")

    for obj, name in (
        (socket.socket, "connect"),
        (socket, "create_connection"),
        (transport, "send"),
        (transport.Secret, "runtime"),
    ):
        monkeypatch.setattr(obj, name, forbidden)
    stage10 = _stage10(tmp_path, workspace)
    stage11 = publish_stage11(tmp_path / "stage11", stage10)
    path = tmp_path / "b2"
    path.mkdir(mode=0o700)
    with closing(
        project(workspace.accepted, tmp_path, namespace="ISO_ALPHA2")
    ) as lineage:
        world = synthetic_world(path, stage10, stage11, lineage)
        install_responses(world)
        calls = []

        def check(reader: Any, expected_n: str, calibration: Any) -> None:
            pins = controlled_input.FinalHandoffPins(
                controlled_input.FinalMetadataPins(
                    b2.SYNTHETIC,
                    reader.expected_hash.hex(),
                    expected_n,
                    reader.manifest["publication_bindings"]["profile_sha256"],
                    depth,
                ),
                world.catalog.file_sha256,
                lineage.binding_sha256,
            )
            p = registered.FinalProjection.from_handoff(
                pins=pins,
                reader=reader,
                lineage=lineage,
                stage10=stage10,
                stage10_root=tmp_path / "stage10-relations",
                stage11_root=stage11.path,
                records=world.records,
            )
            for wrong_pins in (
                replace(pins, catalog_sha256="f" * 64),
                replace(pins, lineage_binding_sha256="f" * 64),
            ):
                with pytest.raises(DeliveryError, match="HANDOFF_"):
                    registered.publish(
                        tmp_path / "pin-blocked",
                        replace(p, handoff_pins=wrong_pins),
                        tmp_path / "pin-blocked-work",
                    )
                assert not (tmp_path / "pin-blocked").exists()
                assert not (tmp_path / "pin-blocked-work").exists()
            for wrong in (
                replace(p, reader=calibration),
                replace(p, expected_limit=depth + 1),
                replace(p, expected_manifest_sha256="b" * 64),
                replace(p, expected_profile_sha256="d" * 64),
                replace(p, expected_n_decision_sha256="c" * 64),
            ):
                with pytest.raises(DeliveryError, match="FINAL_"):
                    registered.publish(
                        tmp_path / "blocked", wrong, tmp_path / "blocked-scratch"
                    )
            assert (
                not (tmp_path / "blocked").exists()
                and not (tmp_path / "blocked-scratch").exists()
            )
            for original in (
                reader.root,
                world.records.root,
                stage11.path,
                p.stage10_root,
                lineage.accepted.stage08.root,
            ):
                with pytest.raises(DeliveryError, match="INPUT_OVERLAP"):
                    registered.publish(
                        original / "forbidden", p, tmp_path / "never-created"
                    )
                with pytest.raises(DeliveryError, match="INPUT_OVERLAP"):
                    registered.publish(
                        tmp_path / "never-created", p, original / "forbidden"
                    )
                assert not (original / "forbidden").exists()
            assert not (tmp_path / "never-created").exists()
            root = tmp_path / "stage13"
            pin = registered.publish(root, p, tmp_path / "publish")
            scores = registered.reopen(root, p, pin, tmp_path / "independent-reopen")
            # Faults on the actual B2-backed writer and independent replay keep
            # failed runs immutable. Recovery is a fresh deterministic run.
            for boundary in ("manifest.json", "_COMMITTED"):
                failed = tmp_path / ("failed-" + boundary)
                write = storage.write

                def interrupted(path: Path, raw: bytes) -> None:
                    if path == failed / boundary:
                        raise InterruptedError("synthetic publication interruption")
                    write(path, raw)

                with monkeypatch.context() as patch:
                    patch.setattr(storage, "write", interrupted)
                    with pytest.raises(InterruptedError):
                        registered.publish(failed, p, tmp_path / ("work-" + boundary))
                assert not (failed / "_COMMITTED").exists()
                saved = (failed / "scores.jsonl").read_bytes()
                with pytest.raises(Stage12Error, match="S12_PRIVATE_FILE_INVALID"):
                    registered.reopen(failed, p, pin, tmp_path / ("read-" + boundary))
                with pytest.raises(FileExistsError):
                    registered.publish(failed, p, tmp_path / ("retry-" + boundary))
                assert (failed / "scores.jsonl").read_bytes() == saved
            rebuilt = tmp_path / "rebuilt"
            assert registered.publish(rebuilt, p, tmp_path / "rebuild-work") == pin
            assert (rebuilt / "scores.jsonl").read_bytes() == (
                root / "scores.jsonl"
            ).read_bytes()
            assert scores.manifest["sources"] == 3 and scores.manifest["requests"] == 8
            assert (
                scores.manifest["associations"] == 14
                and scores.manifest["family_links"] == 24
            )
            records = [
                json.loads(line)
                for line in (root / "scores.jsonl").read_bytes().splitlines()
            ]
            assert sum(r["kind"] == "component" for r in records) == 12
            assert sum(r.get("status") == "NO_ELIGIBLE_QUERY" for r in records) == 1
            assert sum(r["kind"] == "candidate" for r in records) == 14
            for wrong_pins in (
                replace(pins, catalog_sha256="f" * 64),
                replace(pins, lineage_binding_sha256="f" * 64),
            ):
                changed = replace(
                    scores, projection=replace(p, handoff_pins=wrong_pins)
                )
                with pytest.raises(DeliveryError, match="HANDOFF_"):
                    final_input.registered_feed(changed, tmp_path / "changed-input14")
                assert not (tmp_path / "changed-input14").exists()
            feed = final_input.registered_feed(scores, tmp_path / "input14")
            with pytest.raises(ValueError, match="INPUT_OVERLAP"):
                final_input.registered_feed(scores, root / "forbidden")
            with pytest.raises(ValueError, match="INPUT_OVERLAP"):
                matches.publish(root / "forbidden", feed)
            assert not (root / "forbidden").exists()
            out = tmp_path / "stage14"
            final = matches.publish(out, feed)
            roster = sorted(
                (name, number, bytes.fromhex(stable))
                for r in records
                if r["kind"] == "source"
                for name, number, stable in [r["occurrence_key"]]
            )
            checked = matches.reopen_delivery(
                out, feed, final, stage13_sha256=pin, occurrences=iter(roster)
            )
            result = checked["manifest"]
            assert result["upstream"]["stage13_publication_sha256"] == pin
            assert result["counts"]["decision"] == 3
            packets = list(feed.rows())
            decisions = {
                model.identity(d): d
                for item in checked["by_source"]
                for part in item["parts"]
                if part["relation"] == "decision"
                for d in pq.read_table(out / part["path"]).to_pylist()
            }
            assert list(decisions) == roster
            assert sum(i["rows"] for i in checked["by_source"]) == 3
            assert (
                sum(i["statuses"].get("NO_QUERY", 0) for i in checked["by_source"]) == 1
            )
            with pytest.raises(model.Invalid, match="REVIEW_ORIGINALS_REQUIRED"):
                review_evaluation.prepare(
                    packets, decisions, protocol_sha256="b" * 64, seed=4
                )
            forms, private = review_evaluation.prepare(
                packets,
                decisions,
                protocol_sha256="b" * 64,
                seed=4,
                registered_sources=(scores, tmp_path / "review-replay"),
            )
            originals = {
                tuple(r["occurrence_key"]): r["original"]
                for r in records
                if r["kind"] == "source"
            }
            assert len(forms["identity_cases"]) == 3
            for case in forms["identity_cases"]:
                f, n, stable = private["cases"][case["case_id"]]["occurrence"]
                original = originals[f, n, stable.hex()]
                assert case["supplied_address"] == {
                    "country": original["country_iso_code"],
                    "postcode": original["postcode"],
                    "locality": original["city"],
                    "admin": original["region_in_country"],
                    "standard_lines": [
                        original[f"street_address_line_{i}"] for i in range(1, 5)
                    ],
                    "native_lines": [
                        original[f"street_address_line_{i}_native"] for i in range(1, 5)
                    ],
                }
            # The terminal originals remain authoritative on a later reopen.
            with pytest.raises(DeliveryError, match="MANIFEST_PIN"):
                registered.reopen(root, p, "f" * 64, tmp_path / "wrong-pin")
            raw = root / "scores.jsonl"
            with raw.open("r+b") as f:
                f.write(b"!")
            with pytest.raises(DeliveryError, match="REPLAY_MISMATCH"):
                matches.reopen(out, feed, final)
            calls.append(True)

        try:
            synthetic_final_publication(path, world, check_final=check, fixture_n=depth)
        finally:
            world.catalog.close()
        assert calls == [True]
