"""Regression for real DuckDB sum serialization and sanitized failure reporting."""
from __future__ import annotations
from safe_geocoding_pipeline.preprocessing.stages import s09_reference_io as io
from pathlib import Path
from typing import Any, TYPE_CHECKING
import json
from decimal import Decimal
import duckdb
import pytest
if TYPE_CHECKING:
    from review.stage09_independent import review
else:
    import review


def test_actual_duckdb_integer_sum_is_portable() -> None:
    with duckdb.connect() as db:
        rows = db.execute('select sum(i) n from range(3) t(i)').to_arrow_table().to_pylist()
    assert isinstance(rows[0]['n'], Decimal)
    assert json.loads(json.dumps(review.portable({'rows': rows}))) == {'rows': [{'n': 3}]}


@pytest.mark.parametrize('value', [Decimal('1.5'), Decimal('NaN'), b'synthetic-private', object()])
def test_unsupported_report_types_do_not_leak_values(value: Any) -> None:
    with pytest.raises((ValueError, TypeError)) as error:
        review.portable(value)
    assert str(error.value) in ('REVIEW_NONINTEGRAL_AGGREGATE', 'REVIEW_REPORT_TYPE_NOT_ALLOWLISTED')


def test_failure_receipt_survives_unserializable_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(review, 'OUT', tmp_path, raising=False)
    monkeypatch.setattr(review, 'REPORT', {'bad': object()})
    review.failure_report(TypeError('synthetic-private must never be emitted'))
    data = (tmp_path/'harness_failure.json').read_text()
    assert 'synthetic-private' not in data
    assert json.loads(data)['harness_exception_type'] == 'TypeError'
    assert capsys.readouterr().out == 'REVIEW_HARNESS_INCOMPLETE TypeError\n'


def test_failure_reporting_io_fault_does_not_escape(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(review, 'OUT', tmp_path, raising=False)
    def broken(*args: Any) -> None:
        raise OSError('synthetic-private')
    monkeypatch.setattr(io, 'write_json', broken)
    review.failure_report(TypeError('synthetic-private'))
    captured=capsys.readouterr()
    assert captured.out == 'REVIEW_HARNESS_INCOMPLETE TypeError\n'
    assert captured.err == ''
