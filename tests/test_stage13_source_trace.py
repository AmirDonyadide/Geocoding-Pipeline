"""Invented originals exercise the admitted-record literal trace."""

from __future__ import annotations

from copy import deepcopy
from typing import Any
import pytest

from safe_geocoding_pipeline.scoring_v01.source_trace import (
    trace_components,
    verify_lines,
)
from safe_geocoding_pipeline.delivery_v01.inputs import DeliveryError
from safe_geocoding_pipeline.preprocessing.stages.s02_harmonization import (
    STANDARD_ADDRESS_COLUMNS,
    NATIVE_ADDRESS_COLUMNS,
)
from safe_geocoding_pipeline.preprocessing.stages.s03_cleaning import clean_stage03_text
from safe_geocoding_pipeline.preprocessing.stages.s04_lowercase import (
    lower_stage04_text,
)
from safe_geocoding_pipeline.preprocessing.stages.s05_reconstruction import (
    reconstruct_candidate,
)
from safe_geocoding_pipeline.preprocessing.stages.s06_exact_deduplication import (
    exact_candidate_id_v1,
)
from safe_geocoding_pipeline.preprocessing.stages.s08_address_evidence import (
    LIBPOSTAL_LABEL_MAPPING,
)

Row = dict[str, Any]


def fixture(
    raw: tuple[str, ...] = ("Main Road", "007", "", ""),
    role: str = "STANDARD",
    parsed: tuple[tuple[str, str], ...] = (
        ("road", "main road"),
        ("house_number", "007"),
    ),
) -> tuple[Row, Row, Row, Row, list[Row]]:
    source: Row = dict(
        id="original",
        source_file="invented.csv",
        source_logical_record_number=1,
        stable_source_row_id_v1=b"s" * 32,
        source_file_sha256=b"f" * 32,
        stage08_source_row_ordinal=0,
    )
    lines = dict(source)
    names = STANDARD_ADDRESS_COLUMNS if role == "STANDARD" else NATIVE_ADDRESS_COLUMNS
    lower = []
    for name, value in zip(names, raw, strict=True):
        clean = clean_stage03_text(value).value
        lowered = lower_stage04_text(clean)
        lines.update(
            {
                name: value,
                "stage03_clean_" + name: clean,
                "stage04_lower_" + name: lowered,
            }
        )
        lower.append(lowered)
    rebuilt = reconstruct_candidate(lower)
    exact = exact_candidate_id_v1(rebuilt.candidate) if rebuilt.candidate else None
    key = "stage06_" + role.lower() + "_exact_candidate_id"
    source[key] = lines[key] = exact
    lines["stage05_" + role.lower() + "_candidate_lower"] = rebuilt.candidate
    lines["stage05_" + role.lower() + "_contributing_line_mask"] = (
        rebuilt.contributing_line_mask
    )
    occurrence: Row = dict(
        stable_source_row_id_v1=source["stable_source_row_id_v1"],
        stage08_source_row_ordinal=0,
        stage08_representation=role,
        stage08_representation_ordinal=0 if role == "STANDARD" else 1,
        stage06_exact_candidate_id=exact,
    )
    candidate: Row = dict(
        stage06_exact_candidate_id=exact,
        stage06_candidate_lower=rebuilt.candidate,
        stage08_raw_component_count=len(parsed),
    )
    components = [
        dict(
            stage06_exact_candidate_id=exact,
            stage08_component_ordinal=i,
            stage08_raw_libpostal_label=label,
            stage08_raw_libpostal_value=value,
            stage08_safe_parser_evidence_component=LIBPOSTAL_LABEL_MAPPING.get(label),
            stage08_label_mapping_status="MAPPED"
            if label in LIBPOSTAL_LABEL_MAPPING
            else "UNMAPPED_LABEL",
        )
        for i, (label, value) in enumerate(parsed)
    ]
    return source, lines, occurrence, candidate, components


@pytest.mark.parametrize("role", ["STANDARD", "NATIVE"])
def test_literal_cross_line_and_source_identity(role: str) -> None:
    args = fixture(("MAIN", "Road", "007", ""), role)
    before = deepcopy(args)
    rows = list(trace_components(*args))
    assert rows[0]["candidate_span"] == [0, 9]
    assert [f["literal"] for f in rows[0]["fragments"]] == ["MAIN", "Road"]
    assert rows[1]["fragments"][0]["literal"] == "007"
    assert rows[0]["representation"] == role
    assert rows[0]["component"] == args[-1][0]
    assert args == before
    assert rows == list(trace_components(*args))


@pytest.mark.parametrize(
    "field",
    [
        "source_file",
        "source_logical_record_number",
        "stable_source_row_id_v1",
        "source_file_sha256",
        "id",
    ],
)
def test_wrong_source_join(field: str) -> None:
    args = fixture()
    args[1][field] = "changed"
    with pytest.raises(DeliveryError, match="SOURCE_JOIN"):
        list(trace_components(*args))


@pytest.mark.parametrize(
    "mutation",
    ["ordinal", "candidate", "component", "count", "clean", "lower", "mask", "mapping"],
)
def test_changed_accepted_evidence_rejected(mutation: str) -> None:
    a = fixture()
    if mutation == "ordinal":
        a[2]["stage08_representation_ordinal"] = 1
    if mutation == "candidate":
        a[3]["stage06_candidate_lower"] = "changed"
    if mutation == "component":
        a[4][1]["stage08_component_ordinal"] = 0
    if mutation == "count":
        a[3]["stage08_raw_component_count"] = 3
    if mutation == "clean":
        a[1]["stage03_clean_street_address_line_1"] = "changed"
    if mutation == "lower":
        a[1]["stage04_lower_street_address_line_1"] = "changed"
    if mutation == "mask":
        a[1]["stage05_standard_contributing_line_mask"] = "0000"
    if mutation == "mapping":
        a[4][0]["stage08_safe_parser_evidence_component"] = "PARSER_HOUSE_NUMBER"
    with pytest.raises(DeliveryError):
        list(trace_components(*a))


@pytest.mark.parametrize("raw", ["  Main Road  ", "Main\tRoad", "İ ROAD"])
def test_changed_or_expanding_transform_stays_unavailable(raw: str) -> None:
    a = fixture((raw, "007", "", ""))
    rows = list(trace_components(*a))
    assert all(
        r["status"] == "UNSUPPORTED_TRANSFORM" and r["fragments"] == [] for r in rows
    )


def test_missing_originals_do_not_infer_offsets() -> None:
    a = fixture()
    rows = list(trace_components(a[0], None, *a[2:]))
    assert all(r["status"] == "ORIGINAL_LINES_UNAVAILABLE" for r in rows)
    assert rows[1]["component"]["stage08_raw_libpostal_value"] == "007"


def test_repeated_numeric_token_not_disambiguated() -> None:
    a = fixture(
        ("Main Road", "007", "007", ""),
        parsed=(("road", "main road"), ("house_number", "007"), ("unit", "007")),
    )
    rows = list(trace_components(*a))
    assert rows[1]["status"] == rows[2]["status"] == "MISSING_OR_AMBIGUOUS_LITERAL"
    assert rows[1]["fragments"] == []


def test_overlap_never_claims_independence() -> None:
    a = fixture(
        parsed=(("road", "main road"), ("house", "main"), ("house_number", "007"))
    )
    rows = list(trace_components(*a))
    assert rows[1]["status"] == "NONMONOTONIC_OR_OVERLAPPING_LITERAL"


def test_same_content_different_file_occurrences_stay_distinct() -> None:
    a = fixture()
    b = fixture()
    b[0]["source_file"] = b[1]["source_file"] = "other.csv"
    first = list(trace_components(*a))
    second = list(trace_components(*b))
    assert first[0]["source"] != second[0]["source"]
    assert first[0]["exact_candidate_id"] == second[0]["exact_candidate_id"]


def test_company_metadata_does_not_change_traces() -> None:
    a = fixture()
    before = list(trace_components(*a))
    a[0]["company"] = "other"
    a[1]["company"] = "unknown"
    assert before == list(trace_components(*a))


def test_empty_representation_verifies_without_components() -> None:
    a = fixture(("", "", "", ""), parsed=())
    trace = verify_lines(a[0], a[1], "STANDARD")
    assert trace["candidate"] == "" and trace["mask"] == "0000"


def test_components_consumed_one_at_a_time_and_truncation_detected() -> None:
    a = fixture()
    consumed = []

    def stream() -> Any:
        consumed.append(0)
        yield a[4][0]
        consumed.append(1)

    reader = trace_components(*a[:4], stream())
    assert next(reader)["component"] == a[4][0]
    assert consumed == [0]
    with pytest.raises(DeliveryError, match="COMPONENT_COUNT"):
        next(reader)
    assert consumed == [0, 1]


def test_unicode_cross_line_literal() -> None:
    a = fixture(
        ("12 α", "Road", "unit 5", ""),
        parsed=(("house_number", "12"), ("road", "α road"), ("unit", "unit 5")),
    )
    rows = list(trace_components(*a))
    assert all(r["status"] == "LITERAL" for r in rows)
    assert [f["literal"] for f in rows[1]["fragments"]] == ["α", "Road"]
