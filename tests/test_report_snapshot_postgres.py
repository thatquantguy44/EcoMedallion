"""Optional real PostgreSQL qualification in a uniquely named disposable DB."""

import os
import uuid

import pytest

from fred_pipeline.config import Environment, PipelineConfig
from fred_pipeline.report_snapshot import build_snapshot, read_history
from tests.test_report_snapshot import CONFIG, CUTOFF, event


def test_postgres_text_clocks_blank_vintage_and_sqlite_packet_parity(tmp_path):
    admin_dsn = os.environ.get("REPORT_SNAPSHOT_TEST_ADMIN_DSN")
    if not admin_dsn:
        pytest.skip(
            "Set REPORT_SNAPSHOT_TEST_ADMIN_DSN for disposable database qualification"
        )
    psycopg = pytest.importorskip("psycopg")
    from psycopg import sql
    from psycopg.conninfo import make_conninfo
    from fred_pipeline.io.local_store import LocalWarehouse
    from fred_pipeline.io.postgres_store import PostgresWarehouse

    name = "report_snapshot_test_" + uuid.uuid4().hex
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = make_conninfo(admin_dsn, dbname=name)
    postgres = local = None
    try:
        cfg = PipelineConfig(environment=Environment.DEV, fred_api_key="fixture")
        postgres = PostgresWarehouse(cfg, dsn=dsn)
        local = LocalWarehouse(cfg, db_path=str(tmp_path / "source.db"))
        for warehouse in [postgres, local]:
            warehouse.conn.execute(
                "INSERT INTO meta_fred_series (series_id,units) VALUES ('DGS2','Percent')"
            )
            warehouse.conn.commit()
            for value, captured in [
                (4, "2026-11-17T06:00:00-05:00"),
                (9, "2026-11-17T12:00:00Z"),
            ]:
                row = event("DGS2", "2026-11-16", value, captured, realtime_start="")
                row.update(row_hash=str(value), raw_value=str(value), run_id=str(value))
                warehouse.merge_silver([row])
        pg_packet = build_snapshot(
            read_history(CONFIG, dsn=dsn, as_of=CUTOFF), CONFIG, CUTOFF
        )
        local_packet = build_snapshot(
            read_history(CONFIG, sqlite_path=tmp_path / "source.db", as_of=CUTOFF),
            CONFIG,
            CUTOFF,
        )
        assert pg_packet == local_packet
        assert pg_packet["observations"][0]["value"] == 4
    finally:
        for warehouse in [postgres, local]:
            if warehouse is not None:
                warehouse.close()
        with psycopg.connect(admin_dsn, autocommit=True) as admin:
            admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )
