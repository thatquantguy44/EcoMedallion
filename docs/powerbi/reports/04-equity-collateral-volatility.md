# Report 4 — Equity Collateral and Volatility Context

**Audience:** collateral management, lending risk, stock loan trading. **Question:** How have covered equity proxies moved, and is broad volatility repricing? **Deliverable:** `SecuritiesFinance_EquityCollateralContext.pbip`, its own Import semantic model and three pages.

## Data and model

Load `DimDate`, `FactEquityReturns`, `FactEquityVol`, `FactVolGap`, and `ExportManifest` from one pinned [Parquet run](../postgres-parquet-export.md). Build `DimTicker` from distinct ticker values in the return and volatility facts. Relate date to each fact and ticker to both ticker facts with single direction filtering. `FactVolGap` is a broad SPY/VIX comparison and has no ticker relationship. Require a single `FactEquityVol[window]` and `FactVolGap[realized_window_sessions]` selection for scalar cards.

## PostgreSQL export contract

The [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 shared files per run. This report imports only the files below. Each row shows the exact PostgreSQL projection for that Parquet file, in export order; the script defines its Parquet types. Use the [connection and refresh guide](../postgres-parquet-export.md) to generate a pinned snapshot.

| Parquet file / Power BI query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `DimDate.parquet` / `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |
| `FactEquityReturns.parquet` / `FactEquityReturns` | `gold.equity_total_return_index` | `ticker`, `observation_date`, `close`, `price_return`, `total_return`, `price_return_index`, `total_return_index` |
| `FactEquityVol.parquet` / `FactEquityVol` | `gold.realized_volatility` | `ticker`, `observation_date`, `window`, `realized_vol_pct` |
| `FactVolGap.parquet` / `FactVolGap` | `gold.implied_realized_vol_gap_daily` | `observation_date`, `realized_window_sessions`, `vix_implied_vol_pct`, `spy_realized_vol_pct`, `gap_pp` |

`ExportManifest` is a one-row Power Query table from the same snapshot's `manifest.json` (`run_id`, `exported_at_utc`); it is not a PostgreSQL export. Report-only dimensions are built from the listed fact files in Power Query and need no extra PostgreSQL query.

## Report structure

| Page | Layout and visual binding | User action |
|---|---|---|
| 1. Covered ticker performance | Ticker selector, `FactEquityReturns[total_return_index]` line, latest `total_return` and `price_return` values with their dates. | Compare price versus total return without calculating an additive return. |
| 2. Realized volatility | `FactEquityVol[realized_vol_pct]` history by selected ticker and window; 21/63 session selection if available. | Inspect a change in realized volatility with the window in the title. |
| 3. Implied versus realized | `FactVolGap[vix_implied_vol_pct]`, `spy_realized_vol_pct`, and `gap_pp` over time, with window and source dates. | Review broad volatility context; a positive gap is not a security level borrow signal. |

## Measures and limits

`price_return` and `total_return` are decimal period returns, while `realized_vol_pct`, `vix_implied_vol_pct`, and `spy_realized_vol_pct` are percentage values. Format returns as percentages using Power BI percent formatting; show volatility values with a percent suffix **without multiplying by 100**. `gap_pp` is already in percentage points.

The complete, report-specific DAX set appears in the build steps below. Use the Gold return indexes directly for history rather than calculating a cumulative product in DAX.

Only tickers with source coverage appear. This report has no lendable quantity, borrower position, collateral eligibility decision, or haircut policy. Do not label its volatility series as utilization or short interest. Check ticker history and corporate actions before joining to any future internal security master.

## Start-to-finish build

1. Export PostgreSQL using [the job](../postgres-parquet-export.md). Confirm `FactEquityReturns`, `FactEquityVol`, `FactVolGap`, and `DimDate` are in the same manifest; check which tickers and windows actually have rows. Create the named PBIP and set `pExportRunDir` to that completed run. Create `fnParquet` and `ExportManifest`, load only these four Parquet files, and cast all `observation_date` fields to Date and numeric fields to Decimal Number or Whole Number.
2. In Power Query, reference `FactEquityReturns` and `FactEquityVol`, retain only `ticker` from each, append them, Remove Duplicates, and name the result `DimTicker`. Check one row per ticker. Mark `DimDate[date]` as the date table. Create single direction relationships `DimDate[date]` → all three fact date fields and `DimTicker[ticker]` → each ticker fact. `FactVolGap` has no ticker link; keep `ExportManifest` disconnected.
3. Add the two window label columns below, then sort each by its numeric window field. The labels must not turn different window rows into an additive total.

```dax
-- Calculated column on FactEquityVol
Window Label = FORMAT ( FactEquityVol[window], "0" ) & " sessions"

-- Calculated column on FactVolGap
Gap Window Label = FORMAT ( FactVolGap[realized_window_sessions], "0" ) & " sessions"

-- Add the following as separate measures.
Price Return :=
IF ( HASONEVALUE ( DimTicker[ticker] ), MAX ( FactEquityReturns[price_return] ) )

Total Return :=
IF ( HASONEVALUE ( DimTicker[ticker] ), MAX ( FactEquityReturns[total_return] ) )

Latest Return Date :=
CALCULATE ( MAX ( FactEquityReturns[observation_date] ), REMOVEFILTERS ( DimDate ) )

Latest Total Return :=
VAR d = [Latest Return Date]
RETURN IF ( HASONEVALUE ( DimTicker[ticker] ),
    CALCULATE ( MAX ( FactEquityReturns[total_return] ),
        REMOVEFILTERS ( DimDate ), FactEquityReturns[observation_date] = d ) )

Realized Vol Pct :=
IF ( HASONEVALUE ( DimTicker[ticker] ) && HASONEVALUE ( FactEquityVol[window] ),
     MAX ( FactEquityVol[realized_vol_pct] ) )

Implied Vol Pct :=
IF ( HASONEVALUE ( FactVolGap[realized_window_sessions] ),
     MAX ( FactVolGap[vix_implied_vol_pct] ) )

SPY Realized Vol Pct :=
IF ( HASONEVALUE ( FactVolGap[realized_window_sessions] ),
     MAX ( FactVolGap[spy_realized_vol_pct] ) )

Implied Minus Realized Pp :=
IF ( HASONEVALUE ( FactVolGap[realized_window_sessions] ),
     MAX ( FactVolGap[gap_pp] ) )
```

Use standard percent formatting (`0.00%`) for `[Price Return]`, `[Total Return]`, and `[Latest Total Return]` because those source values are decimal fractions. Use a **numeric** custom format such as `0.0"%"` for realized and implied volatility, because those source values already contain percentage points. Format `[Implied Minus Realized Pp]` as `0.0` with `pp` in the title. The total return index is an index with base 100, not a percent return.

4. Page 1: top strip shows selected ticker, latest total return, latest observation date, and source coverage. The main chart uses `DimDate[date]` and `FactEquityReturns[total_return_index]` for one ticker; a second line uses `price_return_index` on the same base-100 axis. A lower table shows daily price and total returns. Require a single ticker selection for scalar cards. Do not sum daily return percentages; use Gold's cumulative index for history.
5. Page 2: place a ticker slicer and a **single-select** window slicer at top. The main line uses `DimDate[date]` and `[Realized Vol Pct]`, with the window in the title. Add a ticker/window coverage matrix showing min and max available observation date and row count. Blank early dates are expected until a full trailing window exists; leave them blank.
6. Page 3: use a separate single-select gap-window slicer. Plot `[Implied Vol Pct]` and `[SPY Realized Vol Pct]` against `DimDate[date]`, then `[Implied Minus Realized Pp]` on a lower chart with a zero reference. The Gold gap compares VIX's forward 30-calendar-day implied volatility with trailing SPY realized volatility over roughly a month of sessions. It is **not** an ex-post volatility risk premium. Missing dates on either leg produce no row; do not forward fill.
7. Compare one dividend date's `total_return` and `price_return` and a split date's total return index against PostgreSQL. Verify `gap_pp = vix_implied_vol_pct - spy_realized_vol_pct` on two dates. Test that changing ticker does not change the SPY/VIX panel. Review source rights and then publish after the [release checks](../validation-and-release.md).

## Publish and refresh

Save the PBIP under its deliverable name. In Power BI Service, configure the gateway identity to read the export directory, set `pExportRunDir` to one completed version directory, and run a test refresh. Confirm the displayed `ExportManifest[run_id]` and export time match that directory. For each later refresh, update the parameter only after the PostgreSQL export succeeds; keep the previous directory until the Service refresh passes. Apply the source licensing and workspace access rules in [validation and release](../validation-and-release.md). Test the gateway's handling of the parameterized file path before scheduling unattended refreshes.

## Acceptance
- Return index and volatility charts respond to ticker/date slicers; the SPY/VIX gap stays a broad market series.
- Every volatility scalar states its session window and observation date.
- Return and volatility units are formatted according to their source columns.
- Coverage and missing dates are visible; absent tickers are not shown as zero returns.
