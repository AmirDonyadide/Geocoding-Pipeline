"""Independent invented source records and a deterministic offline response function."""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Iterator
from dataclasses import replace
from functools import partial
from pathlib import Path

from ..preprocessing.stages import s11_semantic_contract as semantic
from ..raw_csv import SOURCE_COLUMNS
from . import file_fixture
from .inputs import Row
from .model import Plan, json_text
from .file_adapter import Hit

PROFILE = replace(
    file_fixture.PROFILE, layers=frozenset({"address", "street", "locality"})
)
CASES = (
    "Fabelweg 007A",
    "Grenzweg 4",
    "Doppelweg 07 07",
    "Rasterweg 08",
    "Fehlweg 19",
    "Ohneland 12",
    "Leerweg 1",
    "Spanne 12-14",
    "Einheitweg 7 Apt 3",
    "PO Box 004",
    "Gabelweg 4",
    "Nordweg 6",
    "Straße Süd 08B",
    "Lindenpfad",
    "Indexweg 002",
    "Fabelweg 007A",
)


def street(number: int) -> str:
    # Invented alphabetic street names avoid embedding a second civic token.
    return "Weg" + "".join(chr(97 + number // 26**power % 26) for power in (3, 2, 1, 0))


def lines(file: int, count: int, *, mixed: bool) -> Iterator[bytes]:
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=SOURCE_COLUMNS)
    writer.writeheader()
    for i in range(count):
        serial = 2500 * file + i
        if mixed:
            # One equal-content file pair plus common and private requests
            # spread over the global key order, including later partitions.
            serial = i if file < 2 or i < len(CASES) or i % 2 == 0 else serial
        if serial < len(CASES):
            text = CASES[serial]
            city, postcode = "Teststadt", "01234"
        else:
            text = f"{street(serial)} {serial % 300 + 1:03d}A"
            city, postcode = f"Ort{serial % 13}", f"{serial:05d}"
        parts = text.rsplit(" ", 1) if serial == 12 else [text]
        writer.writerow(
            dict(
                id=f"{i % 7:03d}",
                street_address_line_1=parts[0],
                street_address_line_3=parts[1] if len(parts) == 2 else "",
                street_address_line_1_native={11: "Südweg 6", 12: "Straße Süd 08B"}.get(
                    serial, ""
                ),
                city=city,
                postcode=postcode,
                region_in_country="Testland",
                country_iso_code="" if serial == 5 else "DE",
                location_information="大,\n" + "ä" * 32000
                if i == 3
                else f"batch-{max(1, file)}",
            )
        )
        yield buffer.getvalue().encode()
        buffer.seek(0)
        buffer.truncate()


def plan(root: Path, count: int, writing: bool, hit: Hit, kind: str) -> Plan:
    generate = (
        file_fixture.lines
        if kind == "equivalence"
        else partial(lines, mixed=kind == "mixed")
    )
    return file_fixture.plan(root, count, writing, hit, generate=generate)


def body(core: bytes, target: bytes, kind: str) -> bytes:
    if kind == "equivalence":
        return file_fixture.body(target)
    text = semantic.decode_core(core)["text"]
    serial = re.match(r"weg([a-z]{4}) ", text)
    number = (
        sum((ord(c) - 97) * 26**i for i, c in enumerate(reversed(serial[1])))
        if serial
        else 0
    )
    city = f"Ort{number % 13}" if serial else "Teststadt"
    code = f"{number:05d}" if serial else "01234"
    common = dict(
        country_a="AUT" if text.startswith("grenzweg") else "DEU",
        region="Testland",
        locality=city,
        source="synthetic",
        match_type="exact",
    )
    street, civic = text.rsplit(" ", 1) if " " in text else (text, None)
    if text.startswith("doppelweg"):
        street = "doppelweg"
    if text.startswith("einheitweg"):
        street, civic = "einheitweg", "7"
    candidate = dict(
        common,
        street=street,
        postalcode=code,
        layer="address" if civic else "street",
        accuracy="interpolated" if street == "rasterweg" else "point",
    )
    if civic:
        candidate["housenumber"] = civic
    if street == "indexweg":
        candidate["match_type"] = "fallback"
    other = dict(common, layer="locality")
    if street == "gabelweg":
        other = dict(candidate, housenumber="4b")
    options = [] if text.startswith("leerweg") else [other, candidate]
    features: list[Row] = []
    for rank, entry in enumerate(options):
        features.append(
            dict(
                type="Feature",
                properties=entry,
                geometry=dict(
                    type="Point", coordinates=[1.0 + (number % 97) / 1000, 0.125 * rank]
                ),
            )
        )
    return json_text(dict(type="FeatureCollection", features=features)).encode()
