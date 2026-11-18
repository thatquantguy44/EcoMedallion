-- Run as the warehouse owner/admin with psql -X -1 -v ON_ERROR_STOP=1.
-- Fresh dedicated role. Set its password separately with psql \password;
-- keep passwords and DSNs out of SQL files and command arguments.
-- Column grants cover the ten Spec 019 report contracts plus the FEDWIRE filter.
-- calendar_name is read by the predicate even though it is not exported.
CREATE ROLE powerbi_export_ro LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
  NOINHERIT NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 4;

DO $$
BEGIN
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO powerbi_export_ro', current_database());
  EXECUTE format('ALTER ROLE powerbi_export_ro IN DATABASE %I SET default_transaction_read_only = on', current_database());
END $$;

GRANT USAGE ON SCHEMA gold, meta, audit TO powerbi_export_ro;

GRANT SELECT ("run_id", "environment", "status", "started_at", "ended_at", "series_total", "series_succeeded", "series_failed", "error_message") ON "audit"."etl_run" TO powerbi_export_ro;
GRANT SELECT ("date", "year", "month", "year_month", "year_month_sort", "is_recession") ON "gold"."dim_date" TO powerbi_export_ro;
GRANT SELECT ("calendar_date", "is_business_day", "holiday_name", "day_type", "calendar_name") ON "gold"."market_calendar" TO powerbi_export_ro;
GRANT SELECT ("series_id", "rate_label", "rate_category", "latest_date", "latest_value", "change_bps", "spread_to_benchmark_bps", "staleness_days") ON "gold"."benchmark_rate_board" TO powerbi_export_ro;
GRANT SELECT ("instrument", "series_id", "category", "observation_date", "oas_bps", "change_bps", "zscore", "percentile", "is_stress_episode") ON "gold"."credit_spread_daily" TO powerbi_export_ro;
GRANT SELECT ("feature_name", "op", "observation_date", "value", "basis") ON "gold"."fred_cross_series_feature_pit" TO powerbi_export_ro;
GRANT SELECT ("feature_name", "op", "observation_date", "value") ON "gold"."fred_cross_series_feature" TO powerbi_export_ro;
GRANT SELECT ("spread_name", "observation_date", "value_bps", "zscore", "percentile", "is_inverted", "inversion_run") ON "gold"."curve_spread_daily" TO powerbi_export_ro;
GRANT SELECT ("index_etf", "constituent", "observation_date", "weight_pct", "weight_rank", "is_latest_snapshot") ON "gold"."index_constituents" TO powerbi_export_ro;
GRANT SELECT ("ticker", "observation_date", "window", "factor", "beta", "t_stat", "alpha", "r_squared", "n_obs") ON "gold"."equity_factor_attribution" TO powerbi_export_ro;
GRANT SELECT ("ticker", "observation_date", "close", "price_return", "total_return", "price_return_index", "total_return_index") ON "gold"."equity_total_return_index" TO powerbi_export_ro;
GRANT SELECT ("ticker", "observation_date", "window", "realized_vol_pct") ON "gold"."realized_volatility" TO powerbi_export_ro;
GRANT SELECT ("ticker", "observation_date", "window", "implied_return", "factor_return", "alpha_return", "realized_return", "residual_return") ON "gold"."equity_factor_implied_return" TO powerbi_export_ro;
GRANT SELECT ("observation_date", "composite_z", "stress_score", "stress_bucket", "n_components") ON "gold"."funding_stress_daily" TO powerbi_export_ro;
GRANT SELECT ("metric_name", "metric_type", "observation_date", "value", "zscore", "percentile") ON "gold"."funding_tape_daily" TO powerbi_export_ro;
GRANT SELECT ("instrument_id", "label", "instrument_class", "tenor_days", "series_id", "quoted_basis", "quoted_rate_pct", "normalized_basis", "mm_yield_pct", "conversion", "observation_date", "as_of_date", "staleness_days", "status", "status_detail") ON "gold"."mmkt_rate_snapshot" TO powerbi_export_ro;
GRANT SELECT ("observation_date", "recession_prob", "prob_recession_3m", "prob_recession_6m", "prob_recession_12m", "logit_score", "n_features", "n_obs_training", "model_vintage", "is_backfilled") ON "gold"."recession_probability_daily" TO powerbi_export_ro;
GRANT SELECT ("observation_date", "liquidity_score", "credit_score", "composite_score", "regime_name", "regime_confidence") ON "gold"."macro_regime_daily" TO powerbi_export_ro;
GRANT SELECT ("series_a", "series_b", "transform_a", "transform_b", "window", "observation_date", "correlation", "n_obs") ON "gold"."series_correlation" TO powerbi_export_ro;
GRANT SELECT ("observation_date", "realized_window_sessions", "vix_implied_vol_pct", "spy_realized_vol_pct", "gap_pp") ON "gold"."implied_realized_vol_gap_daily" TO powerbi_export_ro;
GRANT SELECT ("run_id", "series_id", "status", "ended_at", "error_message") ON "audit"."etl_series_run" TO powerbi_export_ro;
GRANT SELECT ("source", "series_id", "latest_observation_date", "days_since_last_observation", "is_stale", "has_data", "checked_at") ON "meta"."series_staleness" TO powerbi_export_ro;
