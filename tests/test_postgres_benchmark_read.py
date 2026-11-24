"""Benchmark reads retain every vintage and fail closed while bounding rows."""

from datetime import date
from types import SimpleNamespace

import pytest

from fred_pipeline.benchmark_as_of import select_benchmark_vintages
from fred_pipeline.io.local_store import LocalWarehouse
from fred_pipeline.io.postgres_store import PostgresWarehouse
from fred_pipeline.performance import PerformanceCollector
from tests.test_postgres_warehouse import postgres_dsn  # noqa: F401


def row(**changes):
    return {
        "source": "fred",
        "series_id": "SOFR",
        "observation_date": "2024-01-02",
        "value": 2.0,
        "realtime_start": "",
        "is_missing": 0,
        "ingested_at": "2024-01-03T03:00:00+00:00",
        **changes,
    }


class Cursor:
    def __init__(self, rows):
        self.rows = rows
        self.closed = False
        self.commands = []

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.closed = True

    def execute(self, command, params):
        self.commands.append((command, params))

    def __iter__(self):
        return iter(self.rows)

    def fetchall(self):
        raise AssertionError("Benchmark histories must not use fetchall")


def warehouse(rows):
    wh = object.__new__(PostgresWarehouse)
    cursor = Cursor(rows)
    calls = []

    def open_cursor(**kwargs):
        calls.append(kwargs)
        return cursor

    wh._pg_conn = SimpleNamespace(cursor=open_cursor)
    wh._defer_commits = True
    return wh, cursor, calls


def test_benchmark_read_bounds_cursor_and_keeps_ordered_vintage_semantics(
    monkeypatch, tmp_path
):
    rows = [
        row(),
        row(realtime_start="2024-01-03", value=4.0, ingested_at="2024-01-03T03:00:00Z"),
        row(realtime_start="2024-01-06", value=8.0),
        row(observation_date="2024-01-03", is_missing=1, value=None),
        row(observation_date="2024-01-04", ingested_at="2024-01-05T05:00:00Z"),
    ]
    expected = select_benchmark_vintages(
        [{**r, "is_missing": bool(r["is_missing"])} for r in rows], date(2024, 1, 4)
    )
    wh, cursor, calls = warehouse(rows)
    monkeypatch.setenv("FRED_GOLD_SQL_PROFILE", "1")
    collector = PerformanceCollector(output_dir=tmp_path, detailed=True)
    unsafe_id = "X'); SELECT 1 --"
    with collector.activate():
        actual = wh._read_benchmark_as_of(
            series_ids=["SOFR", unsafe_id, "SOFR"], as_of=date(2024, 1, 4)
        )
    assert actual == expected
    assert calls == [{"name": "gold_benchmark_as_of"}]
    assert cursor.itersize == 8192 and cursor.closed
    assert len(cursor.commands) == 1
    command, params = cursor.commands[0]
    assert params == ("SOFR", unsafe_id) and unsafe_id not in command
    assert "UNION ALL" in command
    assert command.rstrip().endswith(
        "ORDER BY series_id, observation_date, realtime_start"
    )
    profile = collector.finish("success")
    sql = [s for s in profile["spans"] if s["name"].startswith("gold.sql_")]
    assert len(sql) == 1 and sql[0]["name"] == "gold.sql_select"
    assert sql[0]["attributes"] == {"rows": len(rows)}


@pytest.mark.parametrize(
    "rows,match",
    [
        ([row(realtime_start="bad")], "Invalid benchmark date"),
        ([row(observation_date="bad")], "Invalid benchmark date"),
        ([row(ingested_at="2024-01-03T03:00:00")], "capture timestamp"),
        ([row(ingested_at="bad")], "capture timestamp"),
        ([row(), row()], "Ambiguous benchmark vintage"),
        # Validation of a malformed revision date precedes skipping future observations.
        (
            [row(observation_date="2025-01-01", realtime_start="bad")],
            "Invalid benchmark date",
        ),
    ],
)
def test_benchmark_read_closes_cursor_on_validation_failure(rows, match):
    wh, cursor, _ = warehouse(rows)
    with pytest.raises(ValueError, match=match):
        wh._read_benchmark_as_of(series_ids=["SOFR"], as_of=date(2024, 1, 4))
    assert cursor.closed


def test_empty_benchmark_read_does_not_connect():
    wh = object.__new__(PostgresWarehouse)
    assert wh._read_benchmark_as_of(series_ids=[], as_of=date(2024, 1, 4)) == []


def test_standalone_benchmark_read_retains_query_audit():
    wh, cursor, _ = warehouse([row()])
    wh._defer_commits = False
    logged = []
    wh._log_query = lambda command, **_kwargs: logged.append(command)
    wh._read_benchmark_as_of(series_ids=["SOFR"], as_of=date(2024, 1, 4))
    assert logged == [cursor.commands[0][0]]


def test_postgres_benchmark_read_matches_reference_and_recovers_after_failure(
    postgres_dsn,  # noqa: F811
    monkeypatch,
):
    from fred_pipeline.config import Environment, PipelineConfig
    from fred_pipeline.io import postgres_store
    from scripts.benchmark_postgres_gold import output_hashes
    from tests.test_gold_core_incremental import silver_row

    wh = PostgresWarehouse(
        PipelineConfig(environment=Environment.TEST, fred_api_key="k"), dsn=postgres_dsn
    )
    try:
        wh.merge_silver(
            [
                silver_row(
                    "DGS10",
                    "2024-01-02",
                    1.0,
                    stamp="2024-01-03T00:00:00Z",
                    vintage="2024-01-02",
                ),
                silver_row(
                    "DGS10",
                    "2024-01-02",
                    2.0,
                    stamp="2024-02-03T00:00:00Z",
                    vintage="2024-02-02",
                ),
                silver_row(
                    "DGS2",
                    "2024-01-02",
                    3.0,
                    stamp="2024-01-03T00:00:00Z",
                    vintage="2024-01-02",
                ),
            ]
        )
        args = {"series_ids": ["DGS10", "DGS2", "DGS10"], "as_of": date(2024, 1, 15)}
        assert wh._read_benchmark_as_of(**args) == LocalWarehouse._read_benchmark_as_of(
            wh, **args
        )
        wh.build_gold(benchmark_as_of=date(2024, 1, 15))
        before = output_hashes(wh._pg_conn)
        watermark = wh._get_build_watermark()
        wh._pg_conn.commit()
        wh.merge_silver(
            [
                silver_row(
                    "DGS10",
                    "2024-01-02",
                    5.0,
                    stamp="2024-03-03T00:00:00Z",
                    vintage="2024-01-02",
                )
            ]
        )
        original = postgres_store.select_benchmark_vintages

        def fail_during_stream(rows, as_of):
            next(iter(rows))
            raise ValueError("injected benchmark stream failure")

        with monkeypatch.context() as patch:
            patch.setattr(
                postgres_store, "select_benchmark_vintages", fail_during_stream
            )
            with pytest.raises(ValueError, match="injected benchmark stream failure"):
                wh.build_gold(benchmark_as_of=date(2024, 1, 15))
        assert output_hashes(wh._pg_conn) == before
        assert wh._get_build_watermark() == watermark
        wh._pg_conn.commit()
        assert postgres_store.select_benchmark_vintages is original
        wh.build_gold(benchmark_as_of=date(2024, 1, 15))
        incremental = output_hashes(wh._pg_conn)
        wh.build_gold(full=True, benchmark_as_of=date(2024, 1, 15))
        assert output_hashes(wh._pg_conn) == incremental
    finally:
        wh.close()
