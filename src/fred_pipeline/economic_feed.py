"""Narrow, audited PostgreSQL economic-feed refresh (spec022)."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
import re
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import yaml


class EconomicFeedError(ValueError):
    """A safe-to-disclose economic-feed contract failure."""


def load_catalog(
    path: str | Path = "config/economic_solve_series.yml",
) -> dict[str, str]:
    data = yaml.safe_load(Path(path).read_text())
    if not isinstance(data, dict) or data.get("version") != 1:
        raise EconomicFeedError("invalid economic series catalog")
    catalog = data.get("series")
    if (
        not isinstance(catalog, dict)
        or len(catalog) != 13
        or any(
            not isinstance(sid, str)
            or not sid.isalnum()
            or basis not in {"act_360", "spread_pct", "discount_pct"}
            for sid, basis in catalog.items()
        )
    ):
        raise EconomicFeedError("invalid economic series catalog")
    return catalog


def _aware(value: Any) -> datetime:
    try:
        stamp = (
            value
            if isinstance(value, datetime)
            else datetime.fromisoformat(value.replace("Z", "+00:00"))
        )
    except (AttributeError, TypeError, ValueError):
        raise EconomicFeedError("source availability timestamp is invalid") from None
    if stamp.utcoffset() is None:
        raise EconomicFeedError("source availability timestamp is not timezone-aware")
    return stamp.astimezone(timezone.utc)


def build_economic_snapshot(
    source_rows: Iterable[dict[str, Any]],
    *,
    as_of: date,
    published_at: datetime,
    run_id: str,
    catalog: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    catalog = load_catalog() if catalog is None else catalog
    published_at = _aware(published_at)
    if as_of > published_at.date() or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", run_id
    ):
        raise EconomicFeedError("invalid economic publication boundary")
    latest: dict[
        tuple[str, date], tuple[tuple[date, datetime], float | None, datetime]
    ] = {}
    for index, row in enumerate(source_rows):
        if index >= 10000:
            raise EconomicFeedError("economic input exceeds its row bound")
        sid = row.get("series_id")
        if sid not in catalog:
            raise EconomicFeedError("economic input contains an unexpected series")
        if row.get("source") != "fred":
            raise EconomicFeedError("economic input source is not reviewed")
        try:
            observed = date.fromisoformat(str(row["observation_date"]))
        except (KeyError, ValueError):
            raise EconomicFeedError("source observation date is invalid") from None
        if observed > as_of:
            raise EconomicFeedError("source observation is future-dated")
        if (as_of - observed).days > 1:
            continue
        value = row.get("value")
        missing = bool(row.get("is_missing"))
        if not missing and (
            type(value) not in (float, int) or not math.isfinite(value)
        ):
            raise EconomicFeedError("source value is not a finite percent")
        value = None if missing else float(value)
        available = _aware(row.get("ingested_at"))
        if (
            available < datetime.combine(observed, time.min, timezone.utc)
            or available > published_at
        ):
            raise EconomicFeedError(
                "source availability is outside the publication boundary"
            )
        revision = row.get("realtime_start") or ""
        revision_date = date.min
        if revision:
            try:
                revision_date = date.fromisoformat(revision)
                if (
                    revision_date.isoformat() != revision
                    or revision_date > available.date()
                ):
                    raise EconomicFeedError("source revision is dated after ingestion")
            except (TypeError, ValueError):
                raise EconomicFeedError("source revision date is invalid") from None
        key = (sid, observed)
        rank = (revision_date, available)
        prior = latest.get(key)
        if prior and prior[0] == rank and prior[1] != value:
            raise EconomicFeedError("source has ambiguous latest revisions")
        if prior is None or rank > prior[0]:
            latest[key] = (rank, value, available)
    common: set[date] | None = None
    for sid in catalog:
        dates = {
            observed
            for (series, observed), record in latest.items()
            if series == sid and record[1] is not None
        }
        common = dates if common is None else common & dates
    if not common:
        raise EconomicFeedError(
            "required series have no common observation within one day"
        )
    observed = max(common)
    rows = []
    for sid, basis in sorted(catalog.items()):
        _, value, available = latest[(sid, observed)]
        rows.append(
            {
                "series_id": sid,
                "value_pct": value,
                "quoted_rate_pct": value,
                "rate_basis": basis,
                "observation_date": observed.isoformat(),
                "as_of_date": published_at.date().isoformat(),
                "selection_cutoff_date": as_of.isoformat(),
                "captured_at": published_at.isoformat(),
                "available_at": available.isoformat(),
                "status": "ok",
                "status_detail": None,
                "run_id": run_id,
            }
        )
    digest = hashlib.sha256(
        json.dumps(
            rows, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    ).hexdigest()
    return [{**row, "snapshot_hash": digest} for row in rows]


def _ensure_snapshot_table(connection: Any) -> None:
    connection.execute("""CREATE TABLE IF NOT EXISTS gold.economic_rate_snapshot (
        series_id TEXT PRIMARY KEY, value_pct DOUBLE PRECISION NOT NULL,
        quoted_rate_pct DOUBLE PRECISION NOT NULL, rate_basis TEXT NOT NULL,
        observation_date DATE NOT NULL, as_of_date DATE NOT NULL,
        selection_cutoff_date DATE, captured_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
        available_at TIMESTAMPTZ NOT NULL, status TEXT NOT NULL, status_detail TEXT,
        run_id TEXT NOT NULL, snapshot_hash TEXT NOT NULL)""")
    connection.execute(
        "ALTER TABLE gold.economic_rate_snapshot ADD COLUMN IF NOT EXISTS selection_cutoff_date DATE"
    )
    # For an existing accepted table, the migration time is a conservative
    # generation fence. A new source capture must happen after this transaction.
    connection.execute(
        "ALTER TABLE gold.economic_rate_snapshot ADD COLUMN IF NOT EXISTS captured_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP"
    )


@contextmanager
def _economic_writer_scope(connection: Any):
    from psycopg.pq import TransactionStatus

    if connection.info.transaction_status != TransactionStatus.IDLE:
        raise EconomicFeedError("refresh requires an idle database connection")
    connection.execute("SELECT pg_advisory_lock(hashtext('economic_rate_snapshot'))")
    connection.commit()
    try:
        with connection.transaction():
            _ensure_snapshot_table(connection)
        yield
    finally:
        connection.rollback()
        connection.execute(
            "SELECT pg_advisory_unlock(hashtext('economic_rate_snapshot'))"
        )
        connection.commit()


def _publish_economic_snapshot(connection: Any, rows: list[dict[str, Any]]) -> None:
    """Publish the complete small snapshot in one idle-connection transaction."""
    from psycopg.pq import TransactionStatus

    if connection.info.transaction_status != TransactionStatus.IDLE:
        raise EconomicFeedError("publication requires an idle database connection")
    if len(rows) != 13 or len({row["series_id"] for row in rows}) != 13:
        raise EconomicFeedError("publication requires the complete economic snapshot")
    columns = (
        "series_id",
        "value_pct",
        "quoted_rate_pct",
        "rate_basis",
        "observation_date",
        "as_of_date",
        "selection_cutoff_date",
        "captured_at",
        "available_at",
        "status",
        "status_detail",
        "run_id",
        "snapshot_hash",
    )
    with connection.transaction():
        connection.execute(
            "SELECT pg_advisory_xact_lock(hashtext('economic_rate_snapshot'))"
        )
        _ensure_snapshot_table(connection)
        watermark = connection.execute(
            "SELECT MAX(observation_date) AS observed, MAX(as_of_date) AS built, MAX(captured_at) AS captured, MAX(snapshot_hash) AS digest FROM gold.economic_rate_snapshot"
        ).fetchone()
        if watermark["observed"] is not None:
            incoming_observed = date.fromisoformat(str(rows[0]["observation_date"]))
            incoming_build = date.fromisoformat(str(rows[0]["as_of_date"]))
            incoming_capture = _aware(rows[0]["captured_at"])
            if (
                incoming_observed < watermark["observed"]
                or incoming_build < watermark["built"]
                or incoming_capture < watermark["captured"]
                or (
                    incoming_capture == watermark["captured"]
                    and rows[0]["snapshot_hash"] != watermark["digest"]
                )
            ):
                raise EconomicFeedError(
                    "publication is older than the accepted economic snapshot"
                )
        connection.execute("DELETE FROM gold.economic_rate_snapshot")
        with connection.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO gold.economic_rate_snapshot ("
                + ",".join(columns)
                + ") VALUES ("
                + ",".join(["%s"] * len(columns))
                + ")",
                [tuple(row[column] for column in columns) for row in rows],
            )


def refresh(
    config: Any, warehouse: Any, *, manifest_path: str, as_of: date
) -> dict[str, Any]:
    """Use the existing audited cohort extraction; publish only after success."""
    with _economic_writer_scope(warehouse._pg_conn):
        return _refresh_cohort(
            config, warehouse, manifest_path=manifest_path, as_of=as_of
        )


def _refresh_cohort(
    config: Any, warehouse: Any, *, manifest_path: str, as_of: date
) -> dict[str, Any]:
    from fred_pipeline.manifest import all_series, load_manifests
    from fred_pipeline.pipeline import FredPipeline

    catalog = load_catalog()
    manifests = load_manifests(manifest_path)
    specs = [
        spec
        for spec in all_series(manifests, active_only=True)
        if spec.series_id in catalog
    ]
    if (
        len(specs) != len(catalog)
        or {s.series_id for s in specs} != set(catalog)
        or any(s.source != "fred" for s in specs)
    ):
        raise EconomicFeedError("required economic manifests are missing or ambiguous")
    warehouse.sync_meta(manifests)
    pipeline = FredPipeline(
        config, warehouse=warehouse, safe_errors=True, plan_notifications=False
    )
    pipeline._defer_run_alerts = True
    run = pipeline.run(
        specs,
        triggered_by="economic-feed-refresh",
        build_gold_layer=False,
        skip_not_due=False,
    )
    if run.series_failed or run.series_succeeded != len(catalog):
        raise EconomicFeedError("economic cohort refresh did not succeed completely")
    if not pipeline._audit_persisted:
        raise EconomicFeedError("economic cohort audit was not persisted")
    placeholders = ",".join(["%s"] * len(catalog))
    captured_at = datetime.now(timezone.utc)
    source_rows = warehouse.query(
        "SELECT source, series_id, observation_date, value, is_missing, realtime_start, ingested_at "
        "FROM silver.fred_observation WHERE source = 'fred' AND series_id IN ("
        + placeholders
        + ") "
        "AND observation_date >= %s AND observation_date <= %s LIMIT 10001",
        tuple(sorted(catalog))
        + ((as_of - timedelta(days=1)).isoformat(), as_of.isoformat()),
    )
    rows = build_economic_snapshot(
        source_rows,
        as_of=as_of,
        published_at=captured_at,
        run_id=run.run_id,
        catalog=catalog,
    )
    warehouse._pg_conn.commit()
    _publish_economic_snapshot(warehouse._pg_conn, rows)
    return {
        "status": "published",
        "run_id": run.run_id,
        "series_succeeded": run.series_succeeded,
        "series_count": len(rows),
        "observation_date": rows[0]["observation_date"],
        "selection_cutoff_date": as_of.isoformat(),
        "as_of_date": rows[0]["as_of_date"],
        "snapshot_hash": rows[0]["snapshot_hash"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=None)
    parser.add_argument("--manifests", default="manifests")
    parser.add_argument(
        "--as-of", type=date.fromisoformat, default=datetime.now(timezone.utc).date()
    )
    parser.add_argument("--dsn-env", default="FRED_POSTGRES_LOCAL_DSN")
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    warehouse = None
    try:
        from fred_pipeline.config import PipelineConfig
        from fred_pipeline.io.postgres_store import PostgresWarehouse

        if not os.environ.get(args.dsn_env):
            raise EconomicFeedError(
                "explicit warehouse DSN environment input is required"
            )
        config = PipelineConfig.resolve(
            config_file=args.config, notify_on="never", alert_webhook_url=""
        )
        warehouse = PostgresWarehouse(
            config, initialize=False, dsn=os.environ[args.dsn_env]
        )
        result = refresh(
            config, warehouse, manifest_path=args.manifests, as_of=args.as_of
        )
        print(json.dumps(result, sort_keys=True))
        return 0
    except Exception as error:
        print(
            json.dumps(
                {
                    "status": "failed",
                    "safe_error_class": type(error).__name__,
                    "reason": str(error)
                    if isinstance(error, EconomicFeedError)
                    else "economic refresh failed; inspect source health without exposing credentials",
                }
            )
        )
        return 1
    finally:
        if warehouse is not None:
            warehouse.close()


if __name__ == "__main__":
    raise SystemExit(main())
