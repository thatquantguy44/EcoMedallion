"""Terminal comparison must retain distinct Latest and as-of Silver semantics."""

from datetime import date
import gzip
import json

from fred_pipeline.config import Environment, PipelineConfig
from fred_pipeline.io.postgres_store import PostgresWarehouse
from tests.test_gold_core_incremental import silver_row
from tests.test_postgres_warehouse import postgres_dsn as postgres_dsn


def test_snapshot_keeps_latest_dashboard_and_historical_board_inputs(
    postgres_dsn, tmp_path
):
    import psycopg
    from scripts.benchmark_terminal_snapshots import capture_inputs

    wh = PostgresWarehouse(
        PipelineConfig(environment=Environment.TEST, fred_api_key="k"), dsn=postgres_dsn
    )
    try:
        wh.merge_silver(
            [
                silver_row(
                    "DGS10",
                    "2024-01-01",
                    1.0,
                    stamp="2024-01-02T00:00:00+00:00",
                    vintage="2024-01-01",
                ),
                silver_row(
                    "DGS10",
                    "2024-01-01",
                    2.0,
                    stamp="2024-02-02T00:00:00+00:00",
                    vintage="2024-02-01",
                ),
            ]
        )
        wh._rebuild_gold_latest_observation_sql()
        wh.conn.commit()
        with psycopg.connect(postgres_dsn) as connection:
            connection.read_only = True
            connection.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            result = capture_inputs(
                connection, tmp_path, {"DGS10"}, {"DGS10"}, date(2024, 1, 15)
            )

        def load(name):
            with gzip.open(tmp_path / f"{name}.jsonl.gz", "rt") as handle:
                return [json.loads(line) for line in handle]

        assert result["dashboard"]["rows"] == result["benchmark_board"]["rows"] == 1
        assert load("dashboard")[0]["value"] == 2.0
        board = load("benchmark_board")[0]
        assert board["value"] == 1.0
        assert board["source"] == "fred"
        assert board["realtime_start"] == "2024-01-01"
        assert board["ingested_at"] == "2024-01-02T00:00:00+00:00"
    finally:
        wh.close()
