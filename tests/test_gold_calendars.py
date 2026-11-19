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
    generated = dict.fromkeys(sizes, 0)
    copied = dict.fromkeys(sizes, 0)
    copies = dict.fromkeys(sizes, 0)
    postgres = isinstance(warehouse, PostgresWarehouse)

    def count_generated(table, builder):
        def rows(*args, **kwargs):
            for row in builder(*args, **kwargs):
                generated[table] += 1
                yield row

        return rows

    for table, name in [
        ("gold_dim_date", "iter_dim_date"),
        ("gold_market_calendar", "iter_market_calendar"),
    ]:
        monkeypatch.setattr(
            terminal, name, count_generated(table, getattr(terminal, name))
        )

    if postgres:
        original_copy = warehouse._copy_rows

        def observe_copy(relation, columns, rows):
            table = "gold_" + relation.split(".")[-1].strip('"')
            if table not in copied:
                return original_copy(relation, columns, rows)
            assert warehouse._defer_commits
            assert generated[table] <= 1  # One peek, no pre-materialized row batch.
            copies[table] += 1

            def values():
                for row in rows:
                    copied[table] += 1
                    assert generated[table] <= copied[table] + 1
                    yield row

            return original_copy(relation, columns, values())

        monkeypatch.setattr(warehouse, "_copy_rows", observe_copy)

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
    if postgres:
        assert copies == {"gold_dim_date": 1, "gold_market_calendar": 1}
        assert copied == {
            "gold_dim_date": len(expected_dates),
            "gold_market_calendar": len(expected_market),
        }
    else:
        assert sum(sizes["gold_dim_date"]) == len(expected_dates)
        assert sum(sizes["gold_market_calendar"]) == len(expected_market)
        assert all(len(batches) > 1 for batches in sizes.values())


def test_calendar_batches_refuse_to_publish_without_gold_transaction(warehouse):
    def unexpected_generation():
        raise AssertionError("rows must not be consumed outside the Gold transaction")
        yield  # pragma: no cover

    with pytest.raises(RuntimeError, match="Gold transaction"):
        warehouse._insert_calendar_rows("gold_dim_date", unexpected_generation())
    assert _read_committed_calendar_counts(warehouse) == (0, 0)


@pytest.mark.parametrize("failed_batch", [1, 2])
def test_failed_calendar_batch_preserves_all_gold_and_progress_then_retries(
    warehouse, monkeypatch, failed_batch
):
    warehouse.build_gold()
    before = _gold_snapshot(warehouse)
    committed_counts = _read_committed_calendar_counts(warehouse)
    warehouse.merge_silver([silver_row("CAL", "2026-02-01", 3.0, stamp="2026-04-01")])
    postgres = isinstance(warehouse, PostgresWarehouse)
    original = warehouse._copy_rows if postgres else warehouse._insert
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

    def fail_during_copy(relation, columns, rows):
        if relation != '"gold"."market_calendar"':
            return original(relation, columns, rows)

        def values():
            nonlocal batches
            for index, row in enumerate(rows, 1):
                yield row
                if index % 1024 == 0:
                    batches += 1
                    assert (
                        _read_committed_calendar_counts(warehouse) == committed_counts
                    )
                    if batches == failed_batch:
                        raise RuntimeError("injected after calendar batch")

        return original(relation, columns, values())

    method = "_copy_rows" if postgres else "_insert"
    monkeypatch.setattr(
        warehouse, method, fail_during_copy if postgres else fail_after_copy
    )
    with pytest.raises(RuntimeError, match="injected after calendar batch"):
        # Exercise full multi-batch COPY even when the new append range is short.
        warehouse.build_gold(full=True)
    assert batches == failed_batch
    assert warehouse._defer_commits is False
    assert _gold_snapshot(warehouse) == before

    monkeypatch.setattr(warehouse, method, original)
    warehouse.build_gold()
    retried = _gold_snapshot(warehouse, include_progress=False)
    warehouse.build_gold(full=True)
    assert _gold_snapshot(warehouse, include_progress=False) == retried
