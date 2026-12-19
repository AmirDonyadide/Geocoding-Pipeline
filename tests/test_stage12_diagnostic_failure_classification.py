"""Failure classification remains usable when the diagnostic itself fails."""

import errno

import pytest

from stage12_wf_ap2_diagnostic import failure_record


@pytest.mark.parametrize(
    ("error", "family", "number"),
    [
        (ValueError("SENSITIVE_TEST_TEXT"), "UNCLASSIFIED", None),
        (TimeoutError("SENSITIVE_TEST_TEXT"), "TIMEOUT", None),
        (OSError(errno.ENOSPC, "SENSITIVE_TEST_TEXT"), "OS_ERROR", errno.ENOSPC),
        (KeyboardInterrupt(), "INTERRUPTED", None),
    ],
)
def test_failure_and_cleanup_records_are_sanitized(
    error: BaseException, family: str, number: int | None
) -> None:
    expected: dict[str, object] = dict(
        at_mono_ns=17, family=family, code=None, errno=number
    )
    failure = failure_record(error, at_mono_ns=17, phase_id=3)
    cleanup = failure_record(error, at_mono_ns=17)
    assert failure == dict(expected, phase_id=3)
    assert cleanup == expected
    assert "SENSITIVE_TEST_TEXT" not in repr((failure, cleanup))
