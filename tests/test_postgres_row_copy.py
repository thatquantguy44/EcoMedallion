"""Bounded scalar Gold writes preserve the row adapter's exact output."""

# ruff: noqa: F811 - pytest injects the imported PostgreSQL fixture.
from datetime import date, timedelta
import threading

import pytest

from fred_pipeline.config import PipelineConfig
from fred_pipeline.io.postgres_store import PostgresWarehouse
from tests.test_postgres_warehouse import postgres_dsn  # noqa: F401


def scalar_rows(count):
    values = [
        -0.0,
        5e-324,
        1.0000000000000002,
        float("inf"),
        -float("inf"),
        float("nan"),
        None,
    ]
    return [
        {
            "series_id": ["", None, "\\N", 'a,"b"\nc', "é🦀"][i % 5],
            "observation_date": (date(2000, 1, 1) + timedelta(days=i)).isoformat(),
            "window": 12,
            "value": values[i % len(values)],
            "change": None,
            "pct_change": -0.0,
            "zscore": 1.25,
            "percentile": 50.0,
        }
        for i in range(count)
    ]


def test_scalar_gold_copy_is_bounded_on_owner_and_preserves_values(
    postgres_dsn, monkeypatch
):
    pl = pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        wh.conn.execute(
            "CREATE TABLE gold_row_reference (LIKE gold_fred_series_zscore_rolling)"
        )
        rows = scalar_rows(70001)
        wh._copy_rows(
            "gold.row_reference", list(rows[0]), ([r[c] for c in rows[0]] for r in rows)
        )
        wh.conn.commit()
        owner = threading.get_ident()
        original = pl.DataFrame.write_csv
        batches = []
        copies = []
        connection = wh._pg_conn

        class Cursor:
            def __init__(self, cursor):
                self.cursor = cursor

            def __enter__(self):
                self.cursor.__enter__()
                return self

            def __exit__(self, *args):
                return self.cursor.__exit__(*args)

            def __getattr__(self, name):
                return getattr(self.cursor, name)

            def copy(self, statement, *args, **kwargs):
                copies.append(statement)
                return self.cursor.copy(statement, *args, **kwargs)

        class Connection:
            def cursor(self, *args, **kwargs):
                return Cursor(connection.cursor(*args, **kwargs))

            def __getattr__(self, name):
                return getattr(connection, name)

        def observe(frame, *args, **kwargs):
            assert threading.get_ident() == owner
            batches.append(frame.height)
            return original(frame, *args, **kwargs)

        monkeypatch.setattr(pl.DataFrame, "write_csv", observe)
        monkeypatch.setattr(wh, "_pg_conn", Connection())
        assert wh._insert("gold_fred_series_zscore_rolling", rows) == len(rows)
        assert batches and sum(batches) == len(rows) and max(batches) <= 8192
        assert len(copies) == 1
        query = "SELECT series_id, observation_date, \"window\", encode(float8send(value), 'hex') AS bits, change, encode(float8send(pct_change), 'hex') AS pct_bits, zscore, percentile FROM {} ORDER BY observation_date"
        assert wh.query(query.format("gold_fred_series_zscore_rolling")) == wh.query(
            query.format("gold_row_reference")
        )
    finally:
        wh.close()


def test_scalar_gold_copy_failure_rolls_back_all_batches_and_retries(
    postgres_dsn, monkeypatch
):
    pl = pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        wh._insert("gold_fred_series_zscore_rolling", scalar_rows(1))
        original = pl.DataFrame.write_csv
        batches = []

        def fail_second(frame, *args, **kwargs):
            batches.append(frame.height)
            if len(batches) == 2:
                raise RuntimeError("injected scalar CSV failure")
            return original(frame, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(pl.DataFrame, "write_csv", fail_second)
            with pytest.raises(RuntimeError, match="injected scalar CSV"):
                wh._insert("gold_fred_series_zscore_rolling", scalar_rows(70001))
        assert wh.query("SELECT COUNT(*) n FROM gold_fred_series_zscore_rolling") == [
            {"n": 1}
        ]
        wh._insert("gold_fred_series_zscore_rolling", scalar_rows(2048))
        assert wh.query("SELECT COUNT(*) n FROM gold_fred_series_zscore_rolling") == [
            {"n": 2049}
        ]
    finally:
        wh.close()


def test_scalar_gold_copy_retains_unsupported_row_adaptation(postgres_dsn, monkeypatch):
    pl = pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        rows = scalar_rows(2048)
        for row in rows:
            row["series_id"] = {"payload": [1, 2]}

        def forbidden(*args, **kwargs):
            raise AssertionError("nested values must use original row adaptation")

        monkeypatch.setattr(pl.DataFrame, "write_csv", forbidden)
        wh._insert("gold_fred_series_zscore_rolling", rows)
        assert wh.query(
            "SELECT DISTINCT series_id FROM gold_fred_series_zscore_rolling"
        ) == [{"series_id": '{"payload": [1, 2]}'}]
    finally:
        wh.close()


def test_scalar_gold_copy_works_without_polars(postgres_dsn, monkeypatch):
    import builtins

    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        original = builtins.__import__

        def unavailable(name, *args, **kwargs):
            if name == "polars":
                raise ImportError("optional native runtime unavailable")
            return original(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", unavailable)
        wh._insert("gold_fred_series_zscore_rolling", scalar_rows(2048))
        assert wh.query("SELECT COUNT(*) n FROM gold_fred_series_zscore_rolling") == [
            {"n": 2048}
        ]
    finally:
        wh.close()


def test_scalar_gold_copy_can_switch_adapters_between_bounded_segments(postgres_dsn):
    pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        rows = scalar_rows(16385)
        for row in rows[8192:16384]:
            row["series_id"] = {"payload": [1, 2]}
        wh._insert("gold_fred_series_zscore_rolling", rows)
        assert wh.query("SELECT COUNT(*) n FROM gold_fred_series_zscore_rolling") == [
            {"n": 16385}
        ]
        assert wh.query(
            "SELECT COUNT(*) n FROM gold_fred_series_zscore_rolling WHERE series_id=?",
            ('{"payload": [1, 2]}',),
        ) == [{"n": 8192}]
    finally:
        wh.close()
