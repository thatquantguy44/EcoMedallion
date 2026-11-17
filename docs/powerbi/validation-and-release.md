# Validation, refresh, and release checklist

## 1. Validate the warehouse before authoring

Run the following against PostgreSQL before the [Parquet export](postgres-parquet-export.md). These checks determine availability in **this** warehouse rather than relying on static manifest claims.

```sql
SELECT metric_name, metric_type, COUNT(*) AS rows,
       MIN(observation_date) AS first_date, MAX(observation_date) AS last_date
FROM gold.funding_tape_daily
GROUP BY metric_name, metric_type
ORDER BY metric_type, metric_name;

SELECT COUNT(*) AS rows, MAX(observation_date) AS last_date,
       MIN(n_components) AS min_components,
       MAX(n_components) AS max_components
FROM gold.funding_stress_daily;

SELECT instrument, COUNT(*) AS rows, MAX(observation_date) AS last_date
FROM gold.credit_spread_daily
GROUP BY instrument ORDER BY instrument;
```

Expected configured funding spread names are `SOFR_EFFR`, `SOFR_IORB`, `EFFR_IORB`, and `SOFR_TGCR`. The three stress components require a complete common date; there may be fewer stress rows than rate rows. `BGCRRATE` is inactive in the current manifest. A blank table is a deployment or ingestion issue, not a zero market value.

For the confidence page, read `meta.series_staleness` for each selected series and `audit.etl_series_run` for the most recent pipeline run. These tables have different grains: the former is a latest check snapshot, the latter is one row per run and series. Avoid joining either directly to a daily market fact, which would duplicate values.

## 2. Check relationship keys and units

```sql
SELECT metric_name, observation_date, COUNT(*) AS n
FROM gold.funding_tape_daily
GROUP BY metric_name, observation_date HAVING COUNT(*) > 1;

SELECT instrument, observation_date, COUNT(*) AS n
FROM gold.credit_spread_daily
GROUP BY instrument, observation_date HAVING COUNT(*) > 1;

SELECT calendar_date, COUNT(*) AS n
FROM gold.market_calendar
WHERE calendar_name = 'FEDWIRE'
GROUP BY calendar_date HAVING COUNT(*) > 1;
```

All three queries should return no rows. If they do, stop activating the proposed one to many relationship until the source grain is resolved. Check `gold.dim_series` uniqueness by `series_id` and `gold.dim_date` uniqueness by `date` as well. Compare a sample SOFR and SOFR_EFFR date to the underlying FRED observations: rate levels are percent, the tape spread is percentage points, and the displayed bps should equal spread × 100. Compare `FactCredit[oas_bps]` directly to the Gold column; never multiply it again.

## 3. Reconcile visuals to source rows

Use three nonholiday dates, including the most recent complete funding date. For each, compare the Power BI line tooltip against SQL for SOFR, SOFR_EFFR, stress score/component count, IG_OAS, HY_OAS, and T10Y2Y. Test the page with a single metric, multiple metrics, and no selection. A multi metric rate card should be blank or show a selection prompt, never a summed rate. Check that missing stress dates remain gaps.

Test the latest snapshot board while moving the historical date slicer. Its values and displayed `latest_date` should remain current. Conversely, historical charts must respond to the slicer. Test the rating curve order AAA→CCC, the `FactEquityVol[window]` selection, and the Fedwire calendar filter. Test a data refresh after an upstream failed run; the Data Confidence page should show the upstream issue even if Power BI refresh itself succeeds.

## 4. Refresh and governance

1. Run the Parquet export only after the PostgreSQL Gold build finishes. After `latest.json` points to the new complete export, pin `pExportRunDir` to that version directory and refresh Power BI. Keep source, export, and report refresh timestamps separately.
2. The provided job writes full snapshots. For larger history, measure disk, database, gateway, and refresh costs before designing partitioned incremental exports. Power BI incremental refresh does not automatically fold through local Parquet files; do not assume it works with this job.
3. Use a read only warehouse identity. Keep credentials in the connector or managed gateway, not in M query text or the PBIP repository.
4. Review source licensing before external sharing. FRED may redistribute third party series under separate terms, including ICE BofA credit and Cboe volatility data. Follow [governance guidance](../governance/ecb_eligible_assets_licensing_review.md) as a pattern and the actual source terms for each series.
5. If internal loan data is connected, use separate workspace permissions, row level security, export settings, and a classification label. Test with a restricted user account.

## 5. Acceptance criteria

- All loaded tables match the current warehouse schema, and every modeled dimension key is unique.
- Rate, spread, OAS, balance, volatility, and stress visuals show correct units and never aggregate incompatible values.
- Latest snapshot values remain independent of historical date filters and display their own observation dates.
- Stress score is displayed only when a complete Gold row exists, with a visible component count.
- The Data Confidence page identifies missing series, stale dates, and pipeline failures; it does not interpret missing data as calm conditions.
- The report states that no inventory, utilization, borrow fees, recalls, or security level lending positions are supplied by EcoMedallion.
- A sample of source values matches Power BI tooltips after refresh, and licensing/access review is complete for the intended audience.
- Each of the ten [report specifications](report-layouts.md) has its own model, verified field bindings, visible run ID, and source date; a cross report daily review uses one pinned export version.

## 6. Additional prime analytics gates

- **Report 6:** show `FactMoneyMarket[status]` and compare `mm_yield_pct` on the normalized ACT/360 basis. A stale or missing instrument cannot supply a rate card.
- **Report 7:** show each ETF's snapshot date and sum of observed `weight_pct`. Confirm iShares and Tiingo licensing before any external distribution; these sources are currently treated as internal-use inputs in the existing report plan.
- **Report 8:** label factor windows in calendar months, require one ticker/window for scalar measures, and verify the monthly return decomposition identity on sample rows. PCA factor numbers are not economic factor labels.
- **Report 9:** format recession probabilities as fractions converted to percent, show `model_vintage` and `is_backfilled`, and leave dates without model rows blank rather than interpolating to the daily market series.
- **Report 10:** show correlation transforms and window length in observations. Compare PIT and latest-revised features on the same observation date and document first-available release timing before using any feature in a lending backtest.
