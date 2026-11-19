"""The real-data benchmark must own its targets and preserve its source."""

# ruff: noqa: F811 - pytest injects the imported PostgreSQL fixture.

import pytest

from fred_pipeline.io.postgres_store import PostgresWarehouse
from tests.test_postgres_warehouse import (
    _config,
    _silver_row,
    postgres_dsn as postgres_dsn,
)


@pytest.fixture
def benchmark():
    pytest.importorskip("psycopg")
    from scripts import benchmark_postgres_gold

    return benchmark_postgres_gold


def test_benchmark_refuses_unowned_targets_before_connecting(monkeypatch, benchmark):
    def unexpected_connection(*args, **kwargs):
        raise AssertionError("an unowned target must never be contacted")

    monkeypatch.setattr(benchmark.psycopg, "connect", unexpected_connection)
    owned = benchmark.OwnedDatabases("unused")
    with pytest.raises(ValueError, match="unowned"):
        owned.drop("macro_medallion")
    with pytest.raises(ValueError, match="owned"):
        owned.create("copy", template="macro_medallion")
    with pytest.raises(ValueError, match="owned"):
        owned.dsn("macro_medallion")


def test_revision_export_includes_configuration_for_relative_model_loaders(
    tmp_path, benchmark
):
    target = tmp_path / "revision"
    benchmark.export_source("HEAD", target)
    assert (target / "src/fred_pipeline/io/postgres_store.py").is_file()
    assert (target / "config/ml_features.yml").is_file()


def test_snapshot_copies_selected_complete_histories_without_source_changes(
    postgres_dsn,
    benchmark,
):
    psycopg = benchmark.psycopg
    source = PostgresWarehouse(_config(), dsn=postgres_dsn)
    owned = benchmark.OwnedDatabases(
        psycopg.conninfo.make_conninfo(postgres_dsn, dbname="postgres")
    )
    target = None
    try:
        source.merge_silver(
            [
                _silver_row("X", "2024-01-01", "2024-02-01", 1.0, 1),
                _silver_row("X", "2024-01-01", "2024-03-01", 2.0, 2),
                _silver_row("Y", "2024-01-01", "", 3.0, 1),
            ]
        )
        source.conn.execute(
            "INSERT INTO meta_fred_series(series_id,title) VALUES ('AAPL','Apple')"
        )
        source.conn.commit()
        before = source.query(
            "SELECT * FROM silver_fred_observation ORDER BY series_id, realtime_start"
        )
        name = owned.create("copy")
        target = PostgresWarehouse(_config(), dsn=owned.dsn(name))
        with pytest.raises(ValueError, match="row limit"):
            benchmark.copy_snapshot(postgres_dsn, owned.dsn(name), ["X"], max_rows=1)
        assert target.query("SELECT COUNT(*) AS n FROM silver_fred_observation") == [
            {"n": 0}
        ]
        report = benchmark.copy_snapshot(
            postgres_dsn, owned.dsn(name), ["X", "AAPL:close"]
        )
        assert target.query(
            "SELECT title FROM meta_fred_series WHERE series_id='AAPL'"
        ) == [{"title": "Apple"}]
        assert report["silver.fred_observation"] == 2
        assert (
            source.query(
                "SELECT * FROM silver_fred_observation ORDER BY series_id, realtime_start"
            )
            == before
        )
        assert target.query(
            "SELECT * FROM silver_fred_observation ORDER BY series_id, realtime_start"
        ) == [row for row in before if row["series_id"] == "X"]
        target.build_gold()
        first = benchmark.output_hashes(target._pg_conn)
        assert first == benchmark.output_hashes(target._pg_conn)
        assert first["fred_latest_observation"]["rows"] == 1
        assert "incremental_checkpoint" not in first
    finally:
        if target:
            target.close()
        source.close()
        owned.close()


def test_bootstrap_reset_clears_only_progress_not_gold_data(postgres_dsn, benchmark):
    wh = PostgresWarehouse(_config(), dsn=postgres_dsn)
    try:
        wh.merge_silver([_silver_row("DGS10", "2024-01-01", "", 4.0, 1)])
        wh.build_gold()
        before = benchmark.output_hashes(wh._pg_conn)
        assert wh._load_checkpoints("gold_core_features")
        benchmark.reset_bootstrap_progress(wh)
        assert not wh._load_checkpoints("gold_core_features")
        assert not wh._get_build_watermark()
        assert benchmark.output_hashes(wh._pg_conn) == before
    finally:
        wh.close()
