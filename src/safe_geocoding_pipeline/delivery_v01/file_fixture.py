"""Invented whole files and in-process responses for the per-file workflow."""

from __future__ import annotations

import csv
import hashlib
import io
import os
import uuid
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path

from ..preprocessing.stages import s12_transport as transport
from ..raw_csv import SOURCE_COLUMNS
from . import demo_responses, responses, run
from .inputs import SYNTHETIC_SCOPE, DeliveryError, Source, private_file
from .model import Plan, ResponseMode, json_text

FILES = ("east.csv", "east_copy.csv", "north.csv", "west.csv")
MAX_KEYS = 32
PROFILE = demo_responses._profile()


def lines(file: int, count: int) -> Iterator[bytes]:
    """The first two files deliberately have identical bytes, including IDs."""
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, fieldnames=SOURCE_COLUMNS)
    writer.writeheader()
    for i in range(count):
        j = i % 8
        standard = (
            "Probeweg 07A",
            "Probeweg 07A",
            "Zero result",
            "Müllerstraße 8",
            "Shared 09",
            "Probeweg 07A",
            "Twin 4",
            "Single 2" if i < 8 else f"Spur {max(file, 1)}-{(i // 8) % 8}",
        )[j]
        native = ("", "", "", "東京通り 八", "Shared 09", "", "別の通り", "")[j]
        writer.writerow(
            dict(
                id=f"00{j % 4}",
                street_address_line_1=standard,
                street_address_line_1_native=native,
                city="Teststadt",
                postcode="01234",
                country_iso_code="" if j == 5 else "DE",
                location_information=(
                    "Δ,\n" + "界" * 32000 if i == 3 else f"group-{max(1, file)}"
                ),
            )
        )
        yield buf.getvalue().encode()
        buf.seek(0)
        buf.truncate()


def plan(
    root: Path,
    count: int,
    writing: bool,
    hit: Callable[[str], None],
    *,
    generate: Callable[[int, int], Iterator[bytes]] = lines,
) -> Plan:
    if type(count) is not int or not 8 <= count <= 2500:
        raise DeliveryError("SYNTHETIC_ROWS_PER_FILE_8_TO_2500")
    inputs = root / "inputs"
    if writing:
        run._directory(inputs)
    sources = []
    for i, name in enumerate(FILES):
        path = inputs / name
        expected = hashlib.sha256()
        if writing and not (root / "offline").exists() and not path.exists():
            pending = inputs / (".pending-" + uuid.uuid4().hex)
            with os.fdopen(run._create(pending, os.O_EXCL), "wb") as stream:
                for raw in generate(i, count):
                    expected.update(raw)
                    stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            hit("source")
            os.link(pending, path)
            pending.unlink()
            run._fsync_dir(inputs)
        else:
            for raw in generate(i, count):
                expected.update(raw)
        digest = expected.hexdigest()
        private_file(path)
        if run._sha(path) != digest:
            raise DeliveryError("SYNTHETIC_SOURCE_CHANGED")
        sources.append(Source(name, digest, count, path, digest))
    return Plan(
        tuple(sources), SYNTHETIC_SCOPE, ResponseMode.NONE, ("DE",), chunk_rows=128
    )


def body(target: bytes) -> bytes:
    features = []
    if b"text=zero%20result" not in target:
        for i in (1, 2):
            twin = b"text=twin" in target
            properties = dict(
                source="synthetic",
                layer="address",
                country_a="DEU",
                locality="Teststadt",
                street="Probeweg" if i == 2 else "Nebenweg",
                housenumber="07A",
                postalcode="01234" if i == 2 or twin else "09999",
                confidence=0.98 if i == 1 else 0.37,
            )
            features.append(
                dict(
                    type="Feature",
                    properties=properties,
                    geometry=dict(type="Point", coordinates=[0.125 * i, -0.25]),
                )
            )
    return json_text({"type": "FeatureCollection", "features": features}).encode()


def capture(
    offline: Path,
    pin: str,
    output: Path,
    budget: int,
    hit: Callable[[str], None],
    revision: str,
    runtime: bytes,
) -> None:
    planned = responses._plan(offline, pin, PROFILE, budget, SYNTHETIC_SCOPE)
    driver = demo_responses._fixture_driver(planned, [])
    targets = {w.target for w in planned.work.values()}

    def dispatch(target: bytes) -> transport.Capture:
        if target not in targets:
            raise DeliveryError("UNPLANNED_OR_REPEATED_TARGET")
        targets.remove(target)
        hit("dispatch")
        raw = body(target)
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

    responses._execute(
        planned,
        output,
        ResponseMode.FRESH_SERVICE_CALL,
        fixture=True,
        driver=replace(
            driver,
            dispatch=dispatch,
            controls=replace(
                driver.controls, executable_sha=revision, runtime_sha256=runtime
            ),
        ),
    )
