"""Calendar batches are bounded and publish with all other Gold state."""

import sqlite3

import pytest

from fred_pipeline.config import Environment, PipelineConfig
from fred_pipeline.io.local_store import LocalWarehouse
from fred_pipeline.io.postgres_store import PostgresWarehouse
from fred_pipeline import terminal_views as terminal
from tests.test_gold_core_incremental import silver_row
from tests.test_postgres_warehouse import postgres_dsn as postgres_dsn


@pytest.fixture(params=["local", "postgres"])
def warehouse(request, tmp_path):
    config = PipelineConfig(environment=Environment.TEST, fred_api_key="test")
    if request.param == "postgres":
        dsn = request.getfixturevalue("postgres_dsn")
        wh = PostgresWarehouse(config, dsn=dsn)
    else:
        wh = LocalWarehouse(config, db_path=str(tmp_path / "calendars.db"))
    wh.merge_silver(
        [
            silver_row("CAL", "2018-11-29", 1.0),
            silver_row("CAL", "2026-01-08", 2.0),
        ]
    )
    try:
        yield wh
    finally:
        wh.close()


def _gold_snapshot(warehouse, *, include_progress=True):
    if isinstance(warehouse, PostgresWarehouse):
        tables = [
            "gold_" + row["table_name"]
            for row in warehouse.query(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema='gold' AND table_type='BASE TABLE'"
            )
        ]
    else:
        tables = [
            row["name"]
            for row in warehouse.query(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'gold_%'"
            )
        ]
    return {
        table: sorted(
            warehouse.query(f"SELECT * FROM {table}"),
            key=lambda row: repr(sorted(row.items())),
        )
        for table in tables
        if include_progress
        or table not in {"gold_build_watermark", "gold_incremental_checkpoint"}
    }


def _read_committed_calendar_counts(warehouse):
    if isinstance(warehouse, PostgresWarehouse):
        import psycopg

        connection = psycopg.connect(
            warehouse.settings.dsn, options="-c default_transaction_read_only=on"
        )
        tables = ("gold.dim_date", "gold.market_calendar")
    else:
        connection = sqlite3.connect(f"file:{warehouse.db_path}?mode=ro", uri=True)
        tables = ("gold_dim_date", "gold_market_calendar")
    try:
        return tuple(
            connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in tables
        )
    finally:
        connection.close()


def test_gold_streams_bounded_calendar_batches(warehouse, monkeypatch):
    expected_dates = terminal.build_dim_date("2018-11-29", "2026-01-08")
    expected_market = terminal.compute_market_calendar("2018-11-29", "2026-01-08")
    original = warehouse._insert
    sizes = {"gold_dim_date": [], "gold_market_calendar": []}

    def observe(table, rows, *args, **kwargs):
        if table in sizes:
            assert warehouse._defer_commits
            assert 0 < len(rows) <= 1024
            sizes[table].append(len(rows))
        return original(table, rows, *args, **kwargs)

    def reject_full_list(*args, **kwargs):
        raise AssertionError("Gold must generate calendar rows lazily")

    monkeypatch.setattr(warehouse, "_insert", observe)
    monkeypatch.setattr(terminal, "build_dim_date", reject_full_list)
    monkeypatch.setattr(terminal, "compute_market_calendar", reject_full_list)
    warehouse.build_gold()

    assert (
        warehouse.query("SELECT * FROM gold_dim_date ORDER BY date") == expected_dates
    )
    assert warehouse.query(
        "SELECT * FROM gold_market_calendar ORDER BY calendar_name, calendar_date"
    ) == sorted(
        expected_market, key=lambda row: (row["calendar_name"], row["calendar_date"])
    )
    assert sum(sizes["gold_dim_date"]) == len(expected_dates)
    assert sum(sizes["gold_market_calendar"]) == len(expected_market)
    assert all(len(batches) > 1 for batches in sizes.values())


def test_calendar_batches_refuse_to_publish_without_gold_transaction(warehouse):
    from fred_pipeline.io.local_store import _insert_calendar_rows

    def unexpected_generation():
        raise AssertionError("rows must not be consumed outside the Gold transaction")
        yield  # pragma: no cover

    with pytest.raises(RuntimeError, match="Gold transaction"):
        _insert_calendar_rows(warehouse, "gold_dim_date", unexpected_generation())
    assert _read_committed_calendar_counts(warehouse) == (0, 0)


@pytest.mark.parametrize("failed_batch", [1, 2])
def test_failed_calendar_batch_preserves_all_gold_and_progress_then_retries(
    warehouse, monkeypatch, failed_batch
):
    warehouse.build_gold()
    before = _gold_snapshot(warehouse)
    committed_counts = _read_committed_calendar_counts(warehouse)
    warehouse.merge_silver([silver_row("CAL", "2026-02-01", 3.0, stamp="2026-04-01")])
    original = warehouse._insert
    batches = 0

    def fail_after_copy(table, rows, *args, **kwargs):
        nonlocal batches
        result = original(table, rows, *args, **kwargs)
        if table == "gold_market_calendar":
            batches += 1
            assert len(rows) <= 1024
            assert _read_committed_calendar_counts(warehouse) == committed_counts
            if batches == failed_batch:
                raise RuntimeError("injected after calendar batch")
        return result

    monkeypatch.setattr(warehouse, "_insert", fail_after_copy)
    with pytest.raises(RuntimeError, match="injected after calendar batch"):
        warehouse.build_gold()
    assert batches == failed_batch
    assert warehouse._defer_commits is False
    assert _gold_snapshot(warehouse) == before

    monkeypatch.setattr(warehouse, "_insert", original)
    warehouse.build_gold()
    retried = _gold_snapshot(warehouse, include_progress=False)
    warehouse.build_gold(full=True)
    assert _gold_snapshot(warehouse, include_progress=False) == retried
