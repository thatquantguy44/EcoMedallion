"""Contract checks for the PostgreSQL Power BI Parquet delivery job."""

from datetime import date
import importlib.util
import json
from pathlib import Path

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "export_powerbi_parquet.py"
spec = importlib.util.spec_from_file_location("export_powerbi_parquet", SCRIPT)
export = importlib.util.module_from_spec(spec)
spec.loader.exec_module(export)


class FakeCursor:
    def __init__(self, rows):
        self.rows = rows
        self.query = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, query):
        self.query = query

    def fetchmany(self, size):
        batch, self.rows = self.rows[:size], self.rows[size:]
        return batch


class FakeConnection:
    def __init__(self, rows):
        self.cursor_instance = FakeCursor(rows)

    def cursor(self, name):
        return self.cursor_instance


def test_export_writes_typed_batches_and_preserves_null(tmp_path):
    pa = pytest.importorskip("pyarrow")
    parquet = pytest.importorskip("pyarrow.parquet")
    pytest.importorskip("psycopg")
    source = FakeConnection([
        ("2026-11-16", "1.5", "42", "calm", 3),
        ("2026-11-17", None, "60", "normal", 3),
    ])

    result = export.export_table(source, pa, parquet, tmp_path, "FactFundingStress", 1)

    table = parquet.read_table(tmp_path / result["file"])
    assert result["rows"] == 2
    assert table.schema.field("observation_date").type == pa.date32()
    assert table.schema.field("stress_score").type == pa.float64()
    assert table.column("observation_date").to_pylist() == [date(2026, 11, 16), date(2026, 11, 17)]
    assert table.column("composite_z").to_pylist() == [1.5, None]


def test_export_preserves_schema_for_empty_table(tmp_path):
    pa = pytest.importorskip("pyarrow")
    parquet = pytest.importorskip("pyarrow.parquet")
    pytest.importorskip("psycopg")
    source = FakeConnection([])

    result = export.export_table(source, pa, parquet, tmp_path, "FactCredit", 10)

    table = parquet.read_table(tmp_path / result["file"])
    assert result["rows"] == 0
    assert table.schema.field("is_stress_episode").type == pa.bool_()
    assert table.num_rows == 0


def test_bad_boolean_fails_closed():
    with pytest.raises(ValueError, match="Unexpected boolean"):
        export.normalize("unknown", "bool")


def test_publishes_pointer_only_after_complete_export(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    psycopg = pytest.importorskip("psycopg")

    class EmptyConnection(FakeConnection):
        def __init__(self):
            super().__init__([])

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def execute(self, statement):
            assert "READ ONLY" in statement

    monkeypatch.setenv("TEST_POWERBI_DSN", "fake-dsn")
    monkeypatch.setattr(psycopg, "connect", lambda dsn: EmptyConnection())
    first = export.run(tmp_path, 10, "TEST_POWERBI_DSN")
    pointer = json.loads((tmp_path / "latest.json").read_text())
    assert pointer["directory"] == first.name
    assert len(list(first.glob("*.parquet"))) == len(export.EXPORTS)

    def fail_once(*_args):
        raise RuntimeError("source unavailable")

    monkeypatch.setattr(export, "export_table", fail_once)
    with pytest.raises(RuntimeError, match="source unavailable"):
        export.run(tmp_path, 10, "TEST_POWERBI_DSN")
    assert json.loads((tmp_path / "latest.json").read_text()) == pointer
    assert not list(tmp_path.glob(".*.partial"))
