# Report 9 — Prime Market Stress Scenario Context

**Audience:** prime risk and financing management. **Question:** Are macro, funding, credit, and equity volatility conditions jointly adverse? **Deliverable:** `Prime_MarketStressContext.pbip`. The report aligns market indicators for review; it is not a margin-call forecast or an internal stress-loss model.

## PostgreSQL export contract

The shared [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 files. Load these exact projections from one pinned run; `ExportManifest` comes from that run's `manifest.json`.

| Parquet query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `FactRecessionProb` | `gold.recession_probability_daily` | `observation_date`, `recession_prob`, `prob_recession_3m`, `prob_recession_6m`, `prob_recession_12m`, `logit_score`, `n_features`, `n_obs_training`, `model_vintage`, `is_backfilled` |
| `FactRegime` | `gold.macro_regime_daily` | `observation_date`, `liquidity_score`, `credit_score`, `composite_score`, `regime_name`, `regime_confidence` |
| `FactFundingStress` | `gold.funding_stress_daily` | `observation_date`, `composite_z`, `stress_score`, `stress_bucket`, `n_components` |
| `FactCredit` | `gold.credit_spread_daily` | `instrument`, `series_id`, `category`, `observation_date`, `oas_bps`, `change_bps`, `zscore`, `percentile`, `is_stress_episode` |
| `FactVolGap` | `gold.implied_realized_vol_gap_daily` | `observation_date`, `realized_window_sessions`, `vix_implied_vol_pct`, `spy_realized_vol_pct`, `gap_pp` |
| `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |

## Build sequence and semantic model

1. Export PostgreSQL, inspect row counts and latest dates for every fact, pin `pExportRunDir`, and create the named PBIP. Load the six Parquet files with `fnParquet` and a one-row `ExportManifest` query from [the ingestion guide](../postgres-parquet-export.md). Cast date fields to Date and `is_backfilled`/`is_stress_episode` to nullable True/False.
2. Mark `DimDate[date]` as the date table. Relate it one to many to each fact on `observation_date`, single direction only. Create `DimCreditInstrument` from distinct `instrument` in `FactCredit`, related one to many. Require a single `realized_window_sessions` selection for scalar VIX gap measures. Do not connect facts to each other or forward-fill the monthly recession model to daily dates.
3. Create one calculated column and the measures below. The recession model emits rows on USREC observation dates; its horizon probabilities are fractions in `[0,1]`. Funding stress is a 0–100 index, and credit OAS is bps.

```dax
-- Calculated column on FactRecessionProb
Training State =
IF ( FactRecessionProb[is_backfilled], "Below minimum training history",
     "Standard training history" )

-- Create each measure separately.
Recession Probability 3M := MAX ( FactRecessionProb[prob_recession_3m] )
Recession Probability 6M := MAX ( FactRecessionProb[prob_recession_6m] )
Recession Probability 12M := MAX ( FactRecessionProb[prob_recession_12m] )
Funding Stress Score := MAX ( FactFundingStress[stress_score] )
HY OAS Bps :=
CALCULATE ( MAX ( FactCredit[oas_bps] ), FactCredit[instrument] = "HY_OAS" )
VIX Minus SPY Realized Pp :=
IF ( HASONEVALUE ( FactVolGap[realized_window_sessions] ),
     MAX ( FactVolGap[gap_pp] ) )

Latest Model Date :=
CALCULATE ( MAX ( FactRecessionProb[observation_date] ), REMOVEFILTERS ( DimDate ) )

Latest 3M Probability :=
VAR d = [Latest Model Date]
RETURN CALCULATE ( MAX ( FactRecessionProb[prob_recession_3m] ),
    REMOVEFILTERS ( DimDate ), FactRecessionProb[observation_date] = d )
```

Format probability measures with Power BI's fraction percent format (`0.0%`). Keep stress, OAS, and volatility gap on separate axes. Display `model_vintage`, `n_obs_training`, `n_features`, and `Training State` beside a model card. `regime_confidence` is a z-unit threshold margin, not a probability.

## Report structure

| Page | Visual binding | Decision |
|---|---|---|
| 1. Cross-market watch | Top cards: latest 3M probability with model date, latest funding stress with components, HY OAS, regime name, VIX gap; each card has its own date. | Identify which market domain warrants review. |
| 2. Historical alignment | Four vertically aligned panels: recession probabilities (sparse model dates), funding score, HY OAS, and VIX/realized gap. One date slicer, no interpolation. | See co-occurrence without an invented composite score. |
| 3. Model and source coverage | `model_vintage`, backfill flag, training observations, latest date per source, and missing-row warnings. | Avoid acting on a stale or undertrained model output. |

**Operational extension:** a true prime stress report needs positions, collateral values, haircuts, funding tenors, counterparties, and approved shock rules. Only then can it estimate margin shortfalls or financing losses. The Gold recession probability estimates macro recession risk, not borrower default or recall probability.

## Acceptance and release

Match three model dates, HY OAS, and funding scores to PostgreSQL. Confirm a daily date with no recession-model row stays blank in the model panel. Force a backfilled-row filter and verify the training warning. Publish with separate source timestamps after [release checks](../validation-and-release.md).
