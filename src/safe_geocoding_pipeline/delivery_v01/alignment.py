"""Literal offsets for the invented per-file alphabet. Never a source of truth."""

from __future__ import annotations

import re
from functools import lru_cache
from importlib import metadata, util
from pathlib import Path

from ..matching_v01.model import Row, check, digest, identity, sha
from ..preprocessing.stages.s06_exact_deduplication import exact_candidate_id_v1
from ..preprocessing.stages.s07_libpostal_adapter import PypostalParser
from ..preprocessing.stages.s08_address_evidence import LIBPOSTAL_LABEL_MAPPING
from ..preprocessing.stages.s02_harmonization import (
    STANDARD_ADDRESS_COLUMNS,
    NATIVE_ADDRESS_COLUMNS,
)
from ..preprocessing.stages.s03_cleaning import clean_stage03_text
from ..preprocessing.stages.s04_lowercase import lower_stage04_text
from . import run

SCRIPT = "INVENTED_ORDERED_PARSE_V1"
LOCAL = "MAC_LIBPOSTAL_EXPERIMENT_V1"
POLICY = "SYNTHETIC_LITERAL_LOWER_V1"
Components = tuple[tuple[str, str], ...]


def local_binding() -> Row:
    """Identify local assets independently of the frozen Linux build."""
    lib = Path("/opt/homebrew/opt/libpostal")
    spec = util.find_spec("postal")
    check(spec is not None and spec.origin, "POSTAL_UNAVAILABLE")
    assert spec and spec.origin
    module = Path(spec.origin).parent
    (extension,) = module.glob("_parser.*.so")
    files = [extension, module / "parser.py", lib / "lib/libpostal.1.dylib"]
    files.extend(
        lib / "share/libpostal/address_parser" / f"address_parser_{key}"
        for key in ("crf.dat", "phrases.dat", "postal_codes.dat", "vocab.trie")
    )
    return dict(
        parser=LOCAL,
        binding=metadata.version("postal"),
        assets={p.name: run._sha(p) for p in files},
    )


@lru_cache(maxsize=1)
def _local() -> PypostalParser:
    return PypostalParser()


def parse(text: str, parser: str) -> Components:
    if parser == LOCAL:
        return tuple((c.label, c.value) for c in _local().parse(text).components)
    check(parser == SCRIPT, "SYNTHETIC_PARSER_ONLY")
    # Invented Stage 8-shaped tuples. No candidate or decision is consulted.
    if text.startswith("fehlweg "):
        return (("road", "fehl"), ("house_number", "19"))
    if text.startswith("po box "):
        return (("po_box", text),)
    unit = ""
    if " apt " in text:
        text, unit = text.split(" apt ", 1)
    if text.endswith(" 07 07"):
        return (("road", text[:-6]), ("house_number", "07"), ("unit", "07"))
    road, _, number = text.rpartition(" ")
    if not road or not re.fullmatch(r"[0-9][0-9a-z/-]*", number):
        return (("road", text),)
    items: Components = (("road", road), ("house_number", number))
    return items + (("unit", "apt " + unit),) if unit else items


def _spans(text: str, value: str) -> list[tuple[int, int]]:
    # Token endpoints only. Never accept a missing suffix or a numeric substring.
    if not value or value.strip() != value or value.lower() != value:
        return []
    return [
        (m.start(1), m.end(1))
        for m in re.finditer(
            r"(?=(?<![^\s,])(" + re.escape(value) + r")(?![^\s,]))", text
        )
    ]


def align(row: Row, role: str, parser: str, components: Components) -> Row:
    """Return original half-open Unicode offsets or an explicit inability to align."""
    check(role in ("standard", "native"), "REPRESENTATION")
    names = STANDARD_ADDRESS_COLUMNS if role == "standard" else NATIVE_ADDRESS_COLUMNS
    prefix = f"stage05_{role}"
    text = row[prefix + "_candidate_lower"]
    lines: list[Row] = []
    offset = 0
    unsupported = False
    for name in names:
        raw = row[name] or ""
        cleaned = clean_stage03_text(row[name]).value
        lower = lower_stage04_text(cleaned)
        check(
            row["stage03_clean_" + name] == cleaned
            and row["stage04_lower_" + name] == lower,
            "LINE_CHANGED",
        )
        if (
            raw != (cleaned or "")
            or raw.lower() != (lower or "")
            or any(len(c.lower()) != 1 for c in raw)
        ):
            unsupported = True
        if lower:
            lines.append(
                dict(
                    column=name,
                    original_sha256=sha(raw.encode()).hex(),
                    offset=offset,
                    raw=raw,
                    normalized=lower,
                )
            )
            offset += len(lower) + 1
    check(
        text
        and text == " ".join(line["normalized"] for line in lines)
        and row[prefix + "_contributing_line_mask"]
        == "".join("1" if row["stage04_lower_" + n] else "0" for n in names),
        "RECONSTRUCTION_CHANGED",
    )
    problems: set[str] = set()
    if unsupported:
        problems.add("UNSUPPORTED_TRANSFORM")
    covered: set[int] = set()
    seen: dict[str, list[str]] = {}
    entries = []
    for i, (label, value) in enumerate(components):
        entry: Row = dict(
            ordinal=i,
            label=label,
            value=value,
            typed=LIBPOSTAL_LABEL_MAPPING.get(label, "UNSUPPORTED"),
        )
        entries.append(entry)
        spans = _spans(text, value)
        if unsupported or len(spans) != 1:
            problems.add("AMBIGUOUS_SPAN" if len(spans) > 1 else "NO_LITERAL_SPAN")
            if label != "house_number" and label != "unit":
                problems.add("ROAD_NOT_PROVEN")
            continue
        start, end = spans[0]
        if covered.intersection(range(start, end)):
            problems.add("OVERLAPPING_ASSERTIONS")
            continue
        fragments: list[Row] = []
        for line in lines:
            lo = max(0, start - line["offset"])
            hi = min(len(line["raw"]), end - line["offset"])
            if lo < hi:
                fragments.append(
                    dict(
                        column=line["column"],
                        line_sha256=line["original_sha256"],
                        original=[lo, hi],
                        normalized=[lo, hi],
                        literal=line["raw"][lo:hi],
                    )
                )
        check(
            " ".join(f["literal"] for f in fragments).lower() == value, "OFFSET_CHANGED"
        )
        entry.update(candidate=[start, end], fragments=fragments)
        covered.update(range(start, end))
        seen.setdefault(label, []).append(value)
    leftover = "".join(
        c for i, c in enumerate(text) if i not in covered and c not in " ,"
    )
    if leftover:
        problems.add("UNPARSED_TEXT")
        if (
            not leftover.isascii()
            or not leftover.isdigit()
            or "AMBIGUOUS_SPAN" not in problems
        ):
            problems.add("ROAD_NOT_PROVEN")
    roads = seen.get("road", [])
    houses = seen.get("house_number", [])
    if (
        len(roads) != 1
        or not any(c.isalpha() for c in roads[0])
        or len(set(seen) - {"road", "house_number", "unit"})
        or re.search(r"\bp\.?\s*o\.?\s+box\b", text)
    ):
        problems.add("ROAD_NOT_PROVEN")
    # This experiment has no authority for numeric street names. Even a
    # unique road span may hide another number, unit or split range.
    if any(
        re.search(
            r"(?:\d|[/#]|(?:^|\s)(?:unit|apt|suite|flat|wohnung|building|haus|bis)(?:\s|$)|(?:^|\s)-(?:\s|$))",
            r,
        )
        for r in roads
    ):
        problems.update(("DISPUTED_ROAD_TOKENS", "ROAD_NOT_PROVEN"))
    if "unit" in seen:
        problems.add("UNIT_UNVERIFIED")
    if len(houses) != 1:
        problems.add("CIVIC_NOT_UNIQUE")
    elif not re.fullmatch("[0-9]+[a-z]?", houses[0]):
        problems.add("RANGE_OR_COMPOUND")
    road = (
        None
        if {"UNSUPPORTED_TRANSFORM", "ROAD_NOT_PROVEN", "OVERLAPPING_ASSERTIONS"}
        & problems
        else roads[0]
    )
    return dict(
        representation=role,
        policy=POLICY,
        parser=parser,
        occurrence_sha256=digest((identity(row), row["source_file_sha256"])).hex(),
        exact_candidate_id=exact_candidate_id_v1(text).hex(),
        reconstruction=text,
        mask=row[prefix + "_contributing_line_mask"],
        lines=lines,
        ordered_components=entries,
        road=road,
        civic=houses[0] if not problems else None,
        reasons=sorted(problems),
    )
