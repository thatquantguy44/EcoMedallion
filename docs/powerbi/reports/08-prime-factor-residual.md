# Report 8 — Prime Equity Factor and Residual Analytics

**Audience:** prime quantitative research and collateral risk. **Question:** How do covered ticker returns relate to the pipeline's macro PCA factors, and when is residual behavior unusually large? **Deliverable:** `Prime_FactorResidual.pbip`. This describes observed market exposures, not client or loan book exposure.

## PostgreSQL export contract

The shared [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 files. Import these exact projections from one version directory; `ExportManifest` comes from its `manifest.json`.

| Parquet query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `FactEquityFactors` | `gold.equity_factor_attribution` | `ticker`, `observation_date`, `window`, `factor`, `beta`, `t_stat`, `alpha`, `r_squared`, `n_obs` |
| `FactFactorImplied` | `gold.equity_factor_implied_return` | `ticker`, `observation_date`, `window`, `implied_return`, `factor_return`, `alpha_return`, `realized_return`, `residual_return` |
| `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |

## Build sequence and semantic model

1. Export PostgreSQL and inspect ticker, factor, and window coverage. Pin `pExportRunDir`, create the named PBIP, and load the three Parquet files plus `ExportManifest` using [the ingestion guide](../postgres-parquet-export.md). Convert dates to Date, `window`, `factor`, and `n_obs` to Whole Number, and model outputs to Decimal Number.
2. In Power Query, create `DimTicker` from distinct `ticker` values in the two fact files. Connect `DimTicker[ticker]` one to many to both facts; connect `DimDate[date]` one to many to each `observation_date`. Keep single direction filters and `ExportManifest` disconnected. A single ticker and single window must be selected for any scalar card; a factor selection is also required for beta.
3. Add the calculated columns and measures. `window` is **calendar months** (configured as 12, 36, 60), not sessions. Factors are numbered PCA components and must not be renamed to economic themes without a separate interpretation study.

```dax
-- Calculated columns on FactEquityFactors
Factor Label = "PCA " & FORMAT ( FactEquityFactors[factor], "0" )
Window Label = FORMAT ( FactEquityFactors[window], "0" ) & " months"

-- Calculated column on FactFactorImplied
Window Label = FORMAT ( FactFactorImplied[window], "0" ) & " months"

-- Add as separate measures; the date axis supplies one observation date.
Factor Beta :=
IF ( HASONEVALUE ( DimTicker[ticker] ) &&
     HASONEVALUE ( FactEquityFactors[window] ) &&
     HASONEVALUE ( FactEquityFactors[factor] ),
     MAX ( FactEquityFactors[beta] ) )

Model R Squared :=
IF ( HASONEVALUE ( DimTicker[ticker] ) &&
     HASONEVALUE ( FactEquityFactors[window] ), MAX ( FactEquityFactors[r_squared] ) )

Systematic Return :=
IF ( HASONEVALUE ( DimTicker[ticker] ) &&
     HASONEVALUE ( FactFactorImplied[window] ),
     MAX ( FactFactorImplied[factor_return] ) )

Alpha Return :=
IF ( HASONEVALUE ( DimTicker[ticker] ) &&
     HASONEVALUE ( FactFactorImplied[window] ),
     MAX ( FactFactorImplied[alpha_return] ) )

Residual Return :=
IF ( HASONEVALUE ( DimTicker[ticker] ) &&
     HASONEVALUE ( FactFactorImplied[window] ),
     MAX ( FactFactorImplied[residual_return] ) )
```

`factor_return`, `alpha_return`, `residual_return`, and `realized_return` are monthly decimal returns; use Power BI percent formatting. `beta` is unitless, `t_stat` is a test statistic, and `r_squared` is a fraction of explained variance. The Gold relation is `implied_return = factor_return + alpha_return` and `residual_return = realized_return - implied_return`; do not sum betas across factors as a portfolio exposure.

## Report structure

| Page | Visual binding | Decision |
|---|---|---|
| 1. Factor sensitivities | Ticker/window slicers, small-multiple `[Factor Beta]` lines by `Factor Label`; show `t_stat`, `n_obs`, and `[Model R Squared]` in tooltips. | Detect unstable exposures or weak fits. |
| 2. Return decomposition | Monthly `realized_return`, `[Systematic Return]`, `[Alpha Return]`, `[Residual Return]` on aligned charts; keep one window. | Separate modeled systematic and unexplained moves. |
| 3. Model coverage | Ticker × window matrix of first/last date, observation count, median `r_squared`, and missing output dates. | Decide whether a ticker/window is researchable. |

**Operational extension:** a position or loan exposure fact keyed by security, desk, client, date, and currency is needed to aggregate factor risk for a prime book. The ticker regressions alone cannot represent client exposures, haircut limits, or stock loan demand. Tiingo-derived equities are internal-use data under the current licensing configuration.

## Acceptance and release

Verify one ticker/window/factor beta and `n_obs` against PostgreSQL. On two monthly dates check `realized_return = implied_return + residual_return` within rounding. Test that selecting multiple windows blanks scalar cards. Pin the export run and complete [release checks](../validation-and-release.md) before publishing.
