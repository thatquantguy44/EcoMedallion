# ruff: noqa: F811
"""Use the existing isolated database fixture for native Postgres audit proof."""

from fred_pipeline.config import PipelineConfig
from fred_pipeline.io.postgres_store import PostgresWarehouse
from fred_pipeline.performance import PerformanceCollector, span
from fred_pipeline.performance_store import PerformanceStore
from tests.test_postgres_warehouse import postgres_dsn as postgres_dsn


def test_postgres_performance_flush_and_final_snapshot_are_idempotent(
    tmp_path, postgres_dsn
):
    warehouse = PostgresWarehouse(PipelineConfig(fred_api_key=""), dsn=postgres_dsn)
    collector = PerformanceCollector(output_dir=tmp_path)
    store = PerformanceStore(warehouse)
    collector.attach_sink(store.write_spans)
    try:
        with collector.activate():
            with span("extract", kind="stage"):
                with span("extract.fetch", source="bea", series_id="test"):
                    pass
        collector.finish("success")
        store.save(collector)
        store.save(collector)
        assert (
            warehouse.query("SELECT count(*) AS n FROM audit.run_performance")[0]["n"]
            == 1
        )
        assert warehouse.query("SELECT count(*) AS n FROM audit.run_span")[0]["n"] == 2
        assert warehouse.query("SELECT DISTINCT status FROM audit.run_span") == [
            {"status": "succeeded"}
        ]
        assert store.baseline(collector)["count"] == 0
    finally:
        warehouse.close()


def test_postgres_sql_profile_records_only_operation_and_counts(
    monkeypatch, tmp_path, postgres_dsn
):
    monkeypatch.setenv("FRED_GOLD_SQL_PROFILE", "1")
    warehouse = PostgresWarehouse(PipelineConfig(fred_api_key=""), dsn=postgres_dsn)
    collector = PerformanceCollector(output_dir=tmp_path, detailed=True)
    try:
        with collector.activate():
            warehouse.conn.execute("DELETE FROM gold_dim_series")
            assert warehouse.query("SELECT 1 AS value") == [{"value": 1}]
        profile = collector.finish("success")
        spans = [
            span
            for span in profile["spans"]
            if span["name"] in {"gold.sql_delete", "gold.sql_select"}
        ]
        assert {span["name"] for span in spans} == {
            "gold.sql_delete",
            "gold.sql_select",
        }
        assert all("sql" not in span["attributes"] for span in spans)
        assert (
            next(span for span in spans if span["name"] == "gold.sql_select")[
                "attributes"
            ]["rows"]
            == 1
        )
    finally:
        warehouse.close()
