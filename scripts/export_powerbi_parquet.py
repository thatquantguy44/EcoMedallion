#!/usr/bin/env python3
"""Export the Securities Finance Power BI model from PostgreSQL to Parquet.

Each invocation reads one repeatable-read, read-only snapshot. It publishes a
versioned directory and atomically updates latest.json only after all files
have been written. Credentials are read from FRED_POSTGRES_SERVICE_DSN.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import json
import os
from pathlib import Path
import shutil
import sys
import uuid


# Explicit model contracts. A missing source column fails the job instead of
# silently changing a Power BI table's schema.
EXPORTS = {
    "DimDate": ("gold", "dim_date", "date:date year:int month:int year_month:str year_month_sort:int is_recession:bool"),
    "DimSeries": ("gold", "dim_series", "series_id:str title:str source:str frequency:str units:str econ_category:str"),
    "FactFundingTape": ("gold", "funding_tape_daily", "metric_name:str metric_type:str observation_date:date value:float zscore:float percentile:float"),
    "FactFundingStress": ("gold", "funding_stress_daily", "observation_date:date composite_z:float stress_score:float stress_bucket:str n_components:int"),
    "FactCredit": ("gold", "credit_spread_daily", "instrument:str series_id:str category:str observation_date:date oas_bps:float change_bps:float zscore:float percentile:float is_stress_episode:bool"),
    "FactCurveSpread": ("gold", "curve_spread_daily", "spread_name:str observation_date:date value_bps:float zscore:float percentile:float is_inverted:bool inversion_run:int"),
    "FactBenchmark": ("gold", "benchmark_rate_board", "series_id:str rate_label:str rate_category:str latest_date:date latest_value:float change_bps:float spread_to_benchmark_bps:float staleness_days:int"),
    "FactMoneyMarket": ("gold", "mmkt_rate_snapshot", "instrument_id:str label:str instrument_class:str tenor_days:int series_id:str quoted_basis:str quoted_rate_pct:float normalized_basis:str mm_yield_pct:float conversion:str observation_date:date as_of_date:date staleness_days:int status:str status_detail:str"),
    "FactMacroSnapshot": ("gold", "macro_indicator_dashboard", "series_id:str latest_date:date latest_value:float zscore:float staleness_days:int"),
    "FactEquityVol": ("gold", "realized_volatility", "ticker:str observation_date:date window:int realized_vol_pct:float"),
    "FactEquityReturns": ("gold", "equity_total_return_index", "ticker:str observation_date:date close:float price_return:float total_return:float price_return_index:float total_return_index:float"),
    "FactETFConstituents": ("gold", "index_constituents", "index_etf:str constituent:str observation_date:date weight_pct:float weight_rank:int is_latest_snapshot:bool"),
    "FactEquityFactors": ("gold", "equity_factor_attribution", "ticker:str observation_date:date window:int factor:int beta:float t_stat:float alpha:float r_squared:float n_obs:int"),
    "FactFactorImplied": ("gold", "equity_factor_implied_return", "ticker:str observation_date:date window:int implied_return:float factor_return:float alpha_return:float realized_return:float residual_return:float"),
    "FactVolGap": ("gold", "implied_realized_vol_gap_daily", "observation_date:date realized_window_sessions:int vix_implied_vol_pct:float spy_realized_vol_pct:float gap_pp:float"),
    "FactRegime": ("gold", "macro_regime_daily", "observation_date:date liquidity_score:float credit_score:float composite_score:float regime_name:str regime_confidence:float"),
    "FactRecessionProb": ("gold", "recession_probability_daily", "observation_date:date recession_prob:float prob_recession_3m:float prob_recession_6m:float prob_recession_12m:float logit_score:float n_features:int n_obs_training:int model_vintage:str is_backfilled:bool"),
    "FactSeriesCorrelation": ("gold", "series_correlation", "series_a:str series_b:str transform_a:str transform_b:str window:int observation_date:date correlation:float n_obs:int"),
    "FactCrossSeriesRevised": ("gold", "fred_cross_series_feature", "feature_name:str op:str observation_date:date value:float"),
    "FactCrossSeriesPIT": ("gold", "fred_cross_series_feature_pit", "feature_name:str op:str observation_date:date value:float basis:str"),
    "DimFedwire": ("gold", "market_calendar", "calendar_date:date is_business_day:bool holiday_name:str day_type:str"),
    "SeriesStaleness": ("meta", "series_staleness", "source:str series_id:str latest_observation_date:date days_since_last_observation:int is_stale:bool has_data:bool checked_at:str"),
    "AuditRun": ("audit", "etl_run", "run_id:str environment:str status:str started_at:str ended_at:str series_total:int series_succeeded:int series_failed:int error_message:str"),
    "SeriesRun": ("audit", "etl_series_run", "run_id:str series_id:str status:str ended_at:str error_message:str"),
}


def columns(spec: str) -> list[tuple[str, str]]:
    return [tuple(part.split(":", 1)) for part in spec.split()]


def normalize(value: object, kind: str) -> object:
    if value is None:
        return None
    if kind == "date":
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        return date.fromisoformat(str(value)[:10])
    if kind == "bool":
        if value in (True, 1, "1", "true", "t"):
            return True
        if value in (False, 0, "0", "false", "f"):
            return False
        raise ValueError(f"Unexpected boolean value: {value!r}")
    if kind == "int":
        return int(value)
    if kind == "float":
        return float(value)
    return str(value)


def arrow_schema(pa, spec: str):
    types = {"str": pa.string(), "date": pa.date32(), "bool": pa.bool_(),
             "int": pa.int64(), "float": pa.float64()}
    return pa.schema([(name, types[kind]) for name, kind in columns(spec)])


def export_table(connection, pa, parquet, output: Path, name: str, batch_size: int) -> dict:
    from psycopg import sql

    schema_name, table_name, spec = EXPORTS[name]
    fields = columns(spec)
    query = sql.SQL("SELECT {} FROM {}{}").format(
        sql.SQL(", ").join(sql.Identifier(col) for col, _ in fields),
        sql.Identifier(schema_name, table_name),
        sql.SQL(" WHERE calendar_name = 'FEDWIRE'") if name == "DimFedwire" else sql.SQL(""),
    )
    path = output / f"{name}.parquet"
    schema = arrow_schema(pa, spec)
    count = 0
    with connection.cursor(name=f"powerbi_{name.lower()}") as cursor:
        cursor.itersize = batch_size
        cursor.execute(query)
        with parquet.ParquetWriter(path, schema, compression="zstd") as writer:
            while rows := cursor.fetchmany(batch_size):
                arrays = [
                    pa.array([normalize(row[i], kind) for row in rows], type=schema.field(i).type)
                    for i, (_, kind) in enumerate(fields)
                ]
                writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
                count += len(rows)
    return {"file": path.name, "rows": count, "columns": [name for name, _ in fields]}


def run(output_root: Path, batch_size: int, dsn_env: str) -> Path:
    import psycopg
    import pyarrow as pa
    import pyarrow.parquet as parquet

    dsn = os.environ.get(dsn_env)
    if not dsn:
        raise ValueError(f"Set {dsn_env} to a read-only PostgreSQL DSN")
    if batch_size < 1:
        raise ValueError("batch-size must be positive")
    output_root.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    staging = output_root / f".{run_id}.partial"
    published = output_root / run_id
    staging.mkdir()
    try:
        with psycopg.connect(dsn) as connection:
            connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            tables = {
                name: export_table(connection, pa, parquet, staging, name, batch_size)
                for name in EXPORTS
            }
        manifest = {
            "run_id": run_id,
            "exported_at_utc": datetime.now(timezone.utc).isoformat(),
            "source": "PostgreSQL read-only repeatable-read snapshot",
            "tables": tables,
        }
        (staging / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        staging.rename(published)
        pointer_tmp = output_root / f".latest-{run_id}.json"
        pointer_tmp.write_text(json.dumps({"run_id": run_id, "directory": run_id}) + "\n")
        os.replace(pointer_tmp, output_root / "latest.json")
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return published


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--batch-size", type=int, default=50_000)
    parser.add_argument("--dsn-env", default="FRED_POSTGRES_SERVICE_DSN")
    args = parser.parse_args()
    try:
        published = run(args.output_dir, args.batch_size, args.dsn_env)
    except Exception as exc:
        print(f"Power BI export failed: {exc}", file=sys.stderr)
        return 1
    print(f"Published {published}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
