"""Declared ancestry is structural evidence, never automatic independent truth."""

from dataclasses import replace

import pytest

from geographic_evidence import SyntheticReference, _audit, demonstration


def sources() -> tuple[SyntheticReference, ...]:
    return (
        SyntheticReference("synthetic-provider", ("synthetic-map",)),
        SyntheticReference("synthetic-control", ("synthetic-survey",)),
    )


def audit(references: tuple[SyntheticReference, ...]) -> dict[str, str]:
    return _audit(references, ("synthetic-provider",), ("synthetic-control",))


def test_worked_example() -> None:
    result = demonstration()
    assert result["findings"] == {
        "synthetic-civic-v1": "DISJOINT_DECLARED_ANCESTRY",
        "synthetic-mirror-v1": "SHARED_ANCESTRY",
        "synthetic-unknown-v1": "UNKNOWN_ANCESTRY",
    }
    assert result["reference_count"] == 4
    assert result["scientific_acceptance"] == "UNASSESSED"


def test_transitive_family_overlap() -> None:
    provider, control = sources()
    mirror = SyntheticReference(
        "synthetic-mirror", ("synthetic-intermediate",), (provider.reference_id,)
    )
    control = replace(control, parent_reference_ids=(mirror.reference_id,))
    assert audit((provider, mirror, control))[control.reference_id] == "SHARED_ANCESTRY"


def test_distinct_ids_do_not_establish_independence() -> None:
    provider, control = sources()
    control = replace(control, family_ids=provider.family_ids)
    assert audit((provider, control))[control.reference_id] == "SHARED_ANCESTRY"


@pytest.mark.parametrize("unknown_index", [0, 1])
def test_unknown_ancestry_on_either_side(unknown_index: int) -> None:
    references = list(sources())
    references[unknown_index] = replace(references[unknown_index], family_ids=None)
    assert audit(tuple(references))["synthetic-control"] == "UNKNOWN_ANCESTRY"


def test_unknown_parent_propagates() -> None:
    provider, control = sources()
    parent = SyntheticReference("synthetic-parent", None)
    control = replace(control, parent_reference_ids=(parent.reference_id,))
    assert audit((provider, control, parent))[control.reference_id] == "UNKNOWN_ANCESTRY"


def test_known_overlap_is_retained_with_unknown_parent() -> None:
    provider, control = sources()
    control = replace(
        control, family_ids=None, parent_reference_ids=(provider.reference_id,)
    )
    assert audit((provider, control))[control.reference_id] == "SHARED_ANCESTRY"


def test_duplicate_reference_rejected() -> None:
    with pytest.raises(ValueError, match="INVALID_SYNTHETIC_IDENTIFIERS"):
        audit(sources() + (sources()[0],))


def test_missing_parent_rejected() -> None:
    provider, control = sources()
    control = replace(control, parent_reference_ids=("synthetic-missing",))
    with pytest.raises(ValueError, match="UNRESOLVED_PARENT_REFERENCE"):
        audit((provider, control))


def test_missing_role_join_rejected() -> None:
    with pytest.raises(ValueError, match="UNRESOLVED_ROLE_REFERENCE"):
        _audit(sources(), ("synthetic-missing",), ("synthetic-control",))


@pytest.mark.parametrize("cyclic_unused", [False, True])
def test_cycles_rejected_even_when_unused(cyclic_unused: bool) -> None:
    provider, control = sources()
    references: tuple[SyntheticReference, ...]
    if cyclic_unused:
        other = SyntheticReference(
            "synthetic-other", ("synthetic-other-family",), ("synthetic-other",)
        )
        references = (provider, control, other)
    else:
        references = (
            replace(provider, parent_reference_ids=(control.reference_id,)),
            replace(control, parent_reference_ids=(provider.reference_id,)),
        )
    with pytest.raises(ValueError, match="CYCLIC_REFERENCE_ANCESTRY"):
        audit(references)


@pytest.mark.parametrize("families", [(), ("synthetic-map", "synthetic-map"), ("",)])
def test_empty_or_duplicate_family_claim_rejected(families: tuple[str, ...]) -> None:
    provider, control = sources()
    with pytest.raises(ValueError, match="INVALID_SYNTHETIC_IDENTIFIERS"):
        audit((provider, replace(control, family_ids=families)))


def test_reorder_replay_and_input_preservation() -> None:
    original = sources()
    expected = {"synthetic-control": "DISJOINT_DECLARED_ANCESTRY"}
    assert audit(original) == audit(tuple(reversed(original))) == expected
    assert audit(original) == expected
    assert original == sources()


def test_same_reference_used_for_truth_is_shared() -> None:
    assert _audit(sources(), ("synthetic-provider",), ("synthetic-provider",)) == {
        "synthetic-provider": "SHARED_ANCESTRY"
    }


def test_same_reference_with_unknown_family_is_shared() -> None:
    reference = SyntheticReference("synthetic-shared", None)
    assert _audit(
        (reference,), (reference.reference_id,), (reference.reference_id,)
    ) == {reference.reference_id: "SHARED_ANCESTRY"}


def test_descendants_of_unknown_family_parent_are_shared() -> None:
    provider, control = sources()
    parent = SyntheticReference("synthetic-shared-parent", None)
    references = (
        replace(provider, parent_reference_ids=(parent.reference_id,)),
        replace(control, parent_reference_ids=(parent.reference_id,)),
        parent,
    )
    assert audit(references) == {control.reference_id: "SHARED_ANCESTRY"}
