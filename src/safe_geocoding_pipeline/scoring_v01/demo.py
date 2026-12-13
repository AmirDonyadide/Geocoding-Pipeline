"""Generate and score synthetic acceptance case A through the Stage 12 writer."""

from __future__ import annotations

import csv
from dataclasses import asdict, replace
from pathlib import Path

from ..delivery_v01 import demo_responses, response_capture as capture, responses, run
from ..delivery_v01.inputs import (
    SYNTHETIC_SCOPE,
    DeliveryError,
    Row,
    Source,
    reject_holdout,
)
from ..delivery_v01.model import Plan, ResponseMode, json_text
from ..preprocessing.stages import s12_transport as transport
from ..preprocessing.stages.s01_identity import stable_source_row_id_v1
from ..raw_csv import SOURCE_COLUMNS
from . import artifact, delivery, policy


def _feature(layer: str, properties: Row) -> Row:
    return {
        "type": "Feature",
        "properties": {"layer": layer, "source": "synthetic", **properties},
        "geometry": {"type": "Point", "coordinates": [0.125, -0.25]},
    }


def _driver(planned: responses.Planned) -> capture.Driver:
    # Reuse the sealed Stage 12 fixture controls. Replace its in-process fixture
    # callback with this case's response. Neither callback is a network client.
    base = demo_responses._fixture_driver(planned, [])
    target = next(iter(planned.work.values())).target

    def fake(target_bytes: bytes) -> transport.Capture:
        if target_bytes != target:
            raise DeliveryError("STAGE13_DEMO_FIXTURE_TARGET_MISMATCH")
        components = {
            "country_a": "DEU",
            "locality": "Teststadt",
            "postalcode": "01234",
        }
        features = [
            _feature("locality", {**components, "confidence": 0.99}),
            _feature(
                "address",
                {
                    **components,
                    "street": "Probeweg",
                    "housenumber": "07A",
                    "confidence": 0.35,
                },
            ),
        ]
        raw = json_text({"type": "FeatureCollection", "features": features}).encode()
        return transport.Capture(
            "VALIDATION_REQUIRED",
            "OK",
            200,
            "application/json",
            "identity",
            None,
            raw,
            len(raw),
            0,
        )

    return replace(base, dispatch=fake)


def prepare(root: Path) -> Row:
    """Write the Stage 12 inputs and a separately bound typed fixture sidecar."""
    reject_holdout(root)
    if root.is_symlink() or root.exists():
        raise DeliveryError("STAGE13_DEMO_REQUIRES_FRESH_DIRECTORY")
    root = root.resolve()
    reject_holdout(root)
    root.mkdir(mode=0o700)
    path = root / "synthetic_stage13.csv"
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=SOURCE_COLUMNS)
        writer.writeheader()
        writer.writerow(
            {
                "id": "case-a",
                "street_address_line_1": "Probeweg 07A",
                "postcode": "01234",
                "city": "Teststadt",
                "country_iso_code": "DE",
            }
        )
        writer.writerow({"id": "no-query", "country_iso_code": "DE"})
    digest = run._sha(path)
    offline = root / "offline"
    run.execute(
        Plan(
            (Source(path.name, digest, 2, path, digest),),
            SYNTHETIC_SCOPE,
            ResponseMode.NONE,
            ("DE",),
        ),
        offline,
    )
    offline_sha = run._sha(offline / "manifest.json")
    profile = replace(
        demo_responses._profile(),
        layers=frozenset({"address", "locality"}),
    )
    planned = responses._plan(offline, offline_sha, profile, 1, SYNTHETIC_SCOPE)
    stage12 = root / "stage12"
    responses.execute_fixture(
        offline, offline_sha, stage12, profile, 1, driver=_driver(planned)
    )
    stage12_sha = run._sha(stage12 / "manifest.json")
    sidecar = root / "typed-fixture.json"
    run._publish_once(
        sidecar,
        {
            "version": "STAGE13_TYPED_SYNTHETIC_EVIDENCE_V1",
            "offline_manifest_sha256": offline_sha,
            "rows": [
                {
                    "source_file": path.name,
                    "source_logical_record_number": 1,
                    "stable_source_row_id_v1": stable_source_row_id_v1(
                        bytes.fromhex(digest), 1
                    ).hex(),
                    "assertions": [
                        asdict(
                            policy.Assertion(
                                field,
                                value,
                                f"fixture:case-a:{field}",
                                f"case-a:{field}",
                                ("synthetic_typed_source",),
                                country="DE",
                            )
                        )
                        for field, value in (("street", "Probeweg"), ("house", "07A"))
                    ],
                    "witnesses": [],
                    "footprints": [],
                    "provider_ancestry": {},
                    "admin_level": None,
                }
            ],
        },
    )
    return {
        "offline": offline,
        "offline_sha": offline_sha,
        "stage12": stage12,
        "stage12_sha": stage12_sha,
        "stage12_closure_sha": run._sha(stage12 / "campaign" / "closure.json"),
        "fixture_path": sidecar,
        "fixture_sha": run._sha(sidecar),
    }


def example(root: Path) -> Row:
    inputs = prepare(root)
    output = root.resolve() / "stage13"
    result = delivery.execute(**inputs, output=output)
    ranked_fields = (
        "pelias_rank",
        "score_position",
        "exact_points",
        "first_deciding_dimension",
    )
    return {
        "manifest": str(output / "manifest.json"),
        "worked_case": [
            {field: candidate[field] for field in ranked_fields}
            for chunk in result["parts"]
            for candidate in artifact.read_part(
                output,
                chunk["parts"]["score_candidate"],
                delivery.SCHEMAS["score_candidate"],
            )
        ],
        "stage12_projection": result["stage12_projection"],
        "counts": result["counts"],
    }
