"""Conservative literal provenance for admitted Stage 8 components.

No file is opened here. Callers admit the originals and fully drain the iterator
before publication. Half-open spans use Unicode codepoint offsets.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
import hashlib
from typing import Any

from ..delivery_v01.inputs import DeliveryError
from ..preprocessing.stages.s02_harmonization import (
    NATIVE_ADDRESS_COLUMNS,
    STANDARD_ADDRESS_COLUMNS,
)
from ..preprocessing.stages.s03_cleaning import clean_stage03_text
from ..preprocessing.stages.s04_lowercase import lower_stage04_text
from ..preprocessing.stages.s05_reconstruction import reconstruct_candidate
from ..preprocessing.stages.s06_exact_deduplication import exact_candidate_id_v1
from ..preprocessing.stages.s08_address_evidence import LIBPOSTAL_LABEL_MAPPING

Row = dict[str, Any]
VERSION = "stage13_accepted_component_literal_trace_v1"
KEYS = (
    "id",
    "source_file",
    "source_logical_record_number",
    "stable_source_row_id_v1",
    "source_file_sha256",
)


def _need(value: object, reason: str) -> None:
    if not value:
        raise DeliveryError("STAGE13_SOURCE_TRACE_" + reason)


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def verify_lines(source: Row, lines: Row | None, role: str) -> Row:
    """Check original transformations even for an unavailable representation."""
    _need(role in ("STANDARD", "NATIVE"), "REPRESENTATION")
    _need(all(k in source for k in KEYS), "SOURCE_KEYS")
    result: Row = dict(
        status="ORIGINAL_LINES_UNAVAILABLE", lines=[], candidate=None, mask=None
    )
    if lines is None:
        return result
    _need(all(k in lines and lines[k] == source[k] for k in KEYS), "SOURCE_JOIN")
    names = STANDARD_ADDRESS_COLUMNS if role == "STANDARD" else NATIVE_ADDRESS_COLUMNS
    if not all(
        n in lines and "stage03_clean_" + n in lines and "stage04_lower_" + n in lines
        for n in names
    ):
        return result
    result["status"] = "LITERAL"
    lowered = []
    offset = 0
    for name in names:
        raw = lines[name]
        _need(raw is None or isinstance(raw, str), "ORIGINAL_TYPE")
        clean = clean_stage03_text(raw)
        lower = lower_stage04_text(clean.value)
        _need(
            lines["stage03_clean_" + name] == clean.value
            and lines["stage04_lower_" + name] == lower,
            "TRANSFORM_CHANGED",
        )
        lowered.append(lower)
        original = raw or ""
        if (
            original != clean.value
            or original.lower() != lower
            or any(len(c.lower()) != 1 for c in original)
        ):
            result["status"] = "UNSUPPORTED_TRANSFORM"
        if lower:
            result["lines"].append(
                dict(
                    column=name,
                    raw=original,
                    offset=offset,
                    original_sha256=_sha(original),
                    cleaned_sha256=_sha(clean.value),
                    lower_sha256=_sha(lower),
                    cleaning_reasons=list(clean.reason_codes),
                )
            )
            offset += len(lower) + 1
    rebuilt = reconstruct_candidate(lowered)
    prefix = "stage05_" + role.lower()
    _need(
        lines.get(prefix + "_candidate_lower") == rebuilt.candidate
        and lines.get(prefix + "_contributing_line_mask")
        == rebuilt.contributing_line_mask,
        "RECONSTRUCTION_CHANGED",
    )
    exact = exact_candidate_id_v1(rebuilt.candidate) if rebuilt.candidate else None
    _need(
        lines.get("stage06_" + role.lower() + "_exact_candidate_id") == exact
        and source.get("stage06_" + role.lower() + "_exact_candidate_id") == exact,
        "CANDIDATE",
    )
    result.update(candidate=rebuilt.candidate, mask=rebuilt.contributing_line_mask)
    return result


def _span(text: str, value: str) -> tuple[int, int] | None:
    if not value or value != value.strip():
        return None
    found = None
    at = 0
    while (start := text.find(value, at)) >= 0:
        end = start + len(value)
        if (start == 0 or text[start - 1].isspace() or text[start - 1] == ",") and (
            end == len(text) or text[end].isspace() or text[end] == ","
        ):
            if found is not None:
                return None
            found = (start, end)
        at = start + 1
    return found


def trace_components(
    source: Row,
    lines: Row | None,
    occurrence: Row,
    candidate: Row,
    components: Iterable[Row],
) -> Iterator[Row]:
    """Stream exact accepted parser rows and conservative literal alignment."""
    role = occurrence["stage08_representation"]
    traced = verify_lines(source, lines, role)
    ordinal = 0 if role == "STANDARD" else 1
    exact = occurrence["stage06_exact_candidate_id"]
    _need(
        occurrence["stable_source_row_id_v1"] == source["stable_source_row_id_v1"]
        and type(occurrence["stage08_source_row_ordinal"]) is int
        and occurrence["stage08_source_row_ordinal"] >= 0
        and occurrence["stage08_source_row_ordinal"]
        == source["stage08_source_row_ordinal"]
        and type(occurrence["stage08_representation_ordinal"]) is int
        and occurrence["stage08_representation_ordinal"] == ordinal
        and exact == source["stage06_" + role.lower() + "_exact_candidate_id"]
        and exact == candidate["stage06_exact_candidate_id"],
        "OCCURRENCE_JOIN",
    )
    text = candidate["stage06_candidate_lower"]
    _need(
        isinstance(text, str) and text and exact == exact_candidate_id_v1(text),
        "CANDIDATE",
    )
    _need(traced["candidate"] is None or traced["candidate"] == text, "CANDIDATE")
    count = candidate["stage08_raw_component_count"]
    _need(type(count) is int and count >= 0, "COMPONENT_COUNT")
    consumed = 0
    last_end = 0
    for consumed, component in enumerate(components, 1):
        _need(
            consumed <= count
            and component["stage06_exact_candidate_id"] == exact
            and type(component["stage08_component_ordinal"]) is int
            and component["stage08_component_ordinal"] == consumed - 1,
            "COMPONENT_JOIN",
        )
        label, value = (
            component["stage08_raw_libpostal_label"],
            component["stage08_raw_libpostal_value"],
        )
        _need(isinstance(label, str) and isinstance(value, str), "COMPONENT_TYPE")
        mapped = LIBPOSTAL_LABEL_MAPPING.get(label)
        _need(
            component["stage08_safe_parser_evidence_component"] == mapped
            and component["stage08_label_mapping_status"]
            == ("MAPPED" if mapped else "UNMAPPED_LABEL"),
            "COMPONENT_MAPPING",
        )
        result: Row = dict(
            version=VERSION,
            source={k: source[k] for k in KEYS},
            stage08_source_row_ordinal=source["stage08_source_row_ordinal"],
            representation=role,
            representation_ordinal=ordinal,
            exact_candidate_id=exact,
            component=dict(component),
            reconstruction_sha256=_sha(text),
            status=traced["status"],
            candidate_span=None,
            fragments=[],
            transformations=[
                {k: v for k, v in p.items() if k != "raw"} for p in traced["lines"]
            ],
        )
        if traced["status"] == "LITERAL":
            span = _span(text, value)
            if span is None:
                result["status"] = "MISSING_OR_AMBIGUOUS_LITERAL"
            elif span[0] < last_end:
                result["status"] = "NONMONOTONIC_OR_OVERLAPPING_LITERAL"
            else:
                start, end = span
                fragments = []
                for line in traced["lines"]:
                    lo, hi = (
                        max(0, start - line["offset"]),
                        min(len(line["raw"]), end - line["offset"]),
                    )
                    if lo < hi:
                        fragments.append(
                            dict(
                                column=line["column"],
                                original=[lo, hi],
                                line_sha256=line["original_sha256"],
                                literal=line["raw"][lo:hi],
                            )
                        )
                _need(
                    " ".join(f["literal"] for f in fragments).lower() == value,
                    "OFFSET_CHANGED",
                )
                result.update(candidate_span=[start, end], fragments=fragments)
                last_end = end
        yield result
    _need(consumed == count, "COMPONENT_COUNT")
