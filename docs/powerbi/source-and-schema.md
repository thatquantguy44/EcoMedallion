# Source and schema map

## 1. Choose the analysis grain before loading

Build a report level semantic model. Use daily historical facts for trends, and keep latest snapshot tables separate. `gold.dim_date` is one row per calendar date; `gold.dim_series` is one row per `series_id`. `gold.market_calendar` has **one row per calendar and date**, so filter it to `FEDWIRE` before relating it to dates. A market observation date is not the same as a publication or ingestion timestamp.

| Power BI query | Gold object | Grain and key | Selected columns | Desk use |
|---|---|---|---|---|
| `DimDate` | `dim_date` | Date, `date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` | Common date axis; recession is nullable |
| `DimSeries` | `dim_series` | Series, `series_id` | `series_id`, `title`, `source`, `frequency`, `units`, `econ_category` | Names, units, provenance |
| `FactFundingTape` | `funding_tape_daily` | `metric_name` × `observation_date` | `metric_name`, `metric_type`, `observation_date`, `value`, `zscore`, `percentile` | Funding levels and spreads |
| `FactFundingStress` | `funding_stress_daily` | `observation_date` | `observation_date`, `composite_z`, `stress_score`, `stress_bucket`, `n_components` | Funding stress gauge |
| `FactCredit` | `credit_spread_daily` | `instrument` × `observation_date` | `instrument`, `series_id`, `category`, `observation_date`, `oas_bps`, `change_bps`, `zscore`, `percentile`, `is_stress_episode` | IG/HY and rating OAS |
| `FactCurveSpread` | `curve_spread_daily` | `spread_name` × `observation_date` | `spread_name`, `observation_date`, `value_bps`, `zscore`, `percentile`, `is_inverted`, `inversion_run` | Curve slope and inversion |
| `FactBenchmark` | `benchmark_rate_board` | Latest snapshot per `series_id` | `series_id`, `rate_label`, `rate_category`, `latest_date`, `latest_value`, `change_bps`, `spread_to_benchmark_bps`, `staleness_days` | Current rate board only |
| `FactMoneyMarket` | `mmkt_rate_snapshot` | Latest snapshot per `instrument_id` | `instrument_id`, `label`, `tenor_days`, `quoted_basis`, `quoted_rate_pct`, `mm_yield_pct`, `status`, dates and provenance | Comparable ACT/360 financing reference yields |
| `FactMacroSnapshot` | `macro_indicator_dashboard` | Latest snapshot per `series_id` | `series_id`, `latest_date`, `latest_value`, `zscore`, `staleness_days` | Context cards only |
| `FactEquityVol` | `realized_volatility` | `ticker` × `observation_date` × `window` | `ticker`, `observation_date`, `window`, `realized_vol_pct` | Volatility context for covered ETFs/tickers |
| `FactEquityReturns` | `equity_total_return_index` | `ticker` × `observation_date` | `ticker`, `observation_date`, `close`, `price_return`, `total_return`, `price_return_index`, `total_return_index` | Price and total return history for covered tickers |
| `FactETFConstituents` | `index_constituents` | `index_etf` × `constituent` × `observation_date` | `index_etf`, `constituent`, `observation_date`, `weight_pct`, `weight_rank`, `is_latest_snapshot` | ETF holdings look-through, not the firm's collateral book |
| `FactEquityFactors` | `equity_factor_attribution` | `ticker` × `observation_date` × `window` × `factor` | `ticker`, `observation_date`, `window`, `factor`, `beta`, `t_stat`, `alpha`, `r_squared`, `n_obs` | Monthly rolling PCA factor sensitivity |
| `FactFactorImplied` | `equity_factor_implied_return` | `ticker` × `observation_date` × `window` | `ticker`, `observation_date`, `window`, `implied_return`, `factor_return`, `alpha_return`, `realized_return`, `residual_return` | Factor return decomposition |
| `FactVolGap` | `implied_realized_vol_gap_daily` | `observation_date` × `realized_window_sessions` | `observation_date`, `realized_window_sessions`, `vix_implied_vol_pct`, `spy_realized_vol_pct`, `gap_pp` | Broad implied versus realized volatility context |
| `FactRegime` | `macro_regime_daily` | `observation_date` | `observation_date`, `liquidity_score`, `credit_score`, `composite_score`, `regime_name`, `regime_confidence` | Model context, not a desk limit |
| `FactRecessionProb` | `recession_probability_daily` | `observation_date` | `observation_date`, `prob_recession_3m`, `prob_recession_6m`, `prob_recession_12m`, `model_vintage`, `is_backfilled` | Macro model output; verify vintage before historical research |
| `FactSeriesCorrelation` | `series_correlation` | Series pair × transforms × window × `observation_date` | `series_a`, `series_b`, `transform_a`, `transform_b`, `window`, `observation_date`, `correlation`, `n_obs` | Curated rolling/expanding relationships |
| `FactCrossSeriesRevised` | `fred_cross_series_feature` | `feature_name` × `observation_date` | `feature_name`, `op`, `observation_date`, `value` | Latest revised feature comparison |
| `FactCrossSeriesPIT` | `fred_cross_series_feature_pit` | `feature_name` × `observation_date` × `basis` | `feature_name`, `op`, `observation_date`, `value`, `basis` | First-report feature variants for research |
| `DimFedwire` | `market_calendar` filtered to `calendar_name = 'FEDWIRE'` | `calendar_date` | `calendar_date`, `is_business_day`, `holiday_name`, `day_type` | Funding business day context |
| `SeriesStaleness` | `meta.series_staleness` | `source` × `series_id` at last check | `source`, `series_id`, `latest_observation_date`, `days_since_last_observation`, `is_stale`, `has_data`, `checked_at` | Freshness detail on Data Confidence page |
| `AuditRun` | `audit.etl_run` | `run_id` | `run_id`, `environment`, `status`, `started_at`, `ended_at`, `series_total`, `series_succeeded`, `series_failed`, `error_message` | Run success and completeness |
| `SeriesRun` | `audit.etl_series_run` | `run_id` × `series_id` | `run_id`, `series_id`, `status`, `ended_at`, `error_message` | Upstream failure detail; keep separate from market facts |

Import only the objects a page uses. `FactBenchmark` and `FactMacroSnapshot` are **current state** tables; do not connect their `latest_date` columns to `DimDate` and present them as historical snapshots. Likewise, `FactEquityVol[window]` must be selected explicitly; values for 21 and 63 sessions are distinct observations, not additive rows.

Logically, identifiers, metric names, labels, and categories are text; observation and calendar fields are dates; rates, spreads, scores, balances, and percentiles are floating point numbers; `n_components`, `window`, and staleness days are integers; flags such as `is_business_day` and `is_stress_episode` are booleans. The SQLite mirror stores dates as ISO text and flags as integers; a PostgreSQL database populated by `scripts/copy_sqlite_to_postgres.py` also stores those dates as text. The [export job](postgres-parquet-export.md) converts them to typed Parquet dates and booleans. Do not treat nullable flags as false.

## 2. Series and units that matter to the desk

| Series or metric | Location | Meaning / unit | Usage guardrail |
|---|---|---|---|
| `SOFR`, `EFFR`, `IORB`, `OBFR`, `TGCR` | `FactFundingTape`, `metric_type = rate` | Annualized rate in **percent units** | Difference of two rate values × 100 = bps |
| `SOFR_EFFR`, `SOFR_IORB`, `EFFR_IORB`, `SOFR_TGCR` | `FactFundingTape`, `metric_type = spread` | Long leg minus short leg in **percentage points** | × 100 for bps; negative values are valid |
| `FED_ASSETS` (`WALCL`), `RESERVES` (`WRESBAL`), `TGA` (`WTREGEN`), `ON_RRP` (`RRPONTSYD`) | `FactFundingTape`, `metric_type = balance` | Source series balance levels; check `DimSeries[units]` | Separate axes from rate/spread; do not add unlike stock measures |
| `SOFR`, `TGCRRATE`, `SOFR30DAYAVG`, `DGS2`, `DGS10` | `FactBenchmark` / `DimSeries` | Percent rate levels | Benchmark board's `change_bps` is already bps |
| `IG_OAS`, `HY_OAS`, `AAA_OAS` … `CCC_OAS` | `FactCredit` | `oas_bps` already in bps | OAS is an index spread, not a specific borrow fee |
| `T10Y2Y`, `T10Y3M`, other configured spreads | `FactCurveSpread` | `value_bps` already in bps | Inversion flag applies to spread, not a repo special |
| `VIXCLS` | `fred_latest_observation` or `macro_indicator_dashboard` when cataloged | VIX index points | Market volatility proxy, not borrow demand |

The funding composite is built from three spread components (`SOFR_EFFR`, `SOFR_IORB`, `SOFR_TGCR`) with configured weights 1, 1, and 0.5. `n_components` should therefore be **3 on a complete date**. Its `stress_score` is a 0–100 transformed composite of expanding z scores. It is neither a probability nor a lending utilization percentage. Missing component dates should remain gaps.

`config/funding.yml` has nine direct tape metrics and four spread metrics. `BGCRRATE` is declared **inactive** in `manifests/fed_funding.yml`, so a Broad General Collateral Rate line is not available by default. Existing report readiness prose predating this change may state otherwise. Check actual row coverage after each pipeline run.

## 3. PostgreSQL query pattern and export mapping

Use one PostgreSQL query per table with explicit columns. These examples are useful for checking the source of the Parquet export:

```sql
SELECT metric_name, metric_type, observation_date, value, zscore, percentile
FROM gold.funding_tape_daily
WHERE observation_date >= DATE '2020-01-01';
```

```sql
SELECT instrument, series_id, category, observation_date,
       oas_bps, change_bps, zscore, percentile, is_stress_episode
FROM gold.credit_spread_daily
WHERE instrument IN ('IG_OAS', 'HY_OAS', 'BBB_OAS', 'BB_OAS');
```

Generate the small dimensions from the same filtered facts that the report imports, then check for one row per key:

```sql
SELECT DISTINCT metric_name, metric_type
FROM gold.funding_tape_daily;

SELECT DISTINCT instrument, series_id, category
FROM gold.credit_spread_daily;
```

In Power Query, set source date columns to Date, numeric columns to Decimal Number, and booleans to True/False. Keep `value` and `zscore` numeric. Do display formatting in the model. Use a bounded history for first build, then widen after refresh performance is measured. Do not pivot a tidy fact into one column per metric.

The runnable [PostgreSQL export job](postgres-parquet-export.md) selects the explicit columns in the table above, casts date and boolean fields into logical Parquet types, and writes one file per Power BI query.

## 4. Optional internal lending extension: contract to request

No table below is part of EcoMedallion. Introduce it only after the desk approves definitions, entitlements, and retention. Keep it in a separate schema and semantic model source, with security level access controls.

| Proposed table | Required grain and fields | Question it enables |
|---|---|---|
| `FactLoanDaily` | `as_of_date`, `security_id`, `desk_id`, `currency`, `on_loan_quantity`, `on_loan_market_value`, `fee_rate_pct`, `counterparty_id` | On loan, weighted fee, counterparty mix |
| `FactInventoryDaily` | `as_of_date`, `security_id`, `desk_id`, `available_quantity`, `lendable_quantity`, `inventory_market_value` | Available supply, utilization with a documented denominator |
| `FactRecall` | `recall_id`, `security_id`, `notice_at`, `due_at`, `settled_at`, `quantity`, `status` | Recall timeliness and open exposure |
| `DimSecurity` | Stable `security_id`, effective dated ISIN/CUSIP/ticker mappings, currency | Safe joining across ticker changes and corporate actions |

Do not join a loan fact to EcoMedallion equity data on ticker alone. Require effective dated identifiers, currency, exchange, split adjustment, and an as of rule. Publish fees only with contractual unit, day count, and weighting rules. A public market backdrop can be shown beside internal KPIs through shared date and approved security dimensions, while their measures stay separate.
