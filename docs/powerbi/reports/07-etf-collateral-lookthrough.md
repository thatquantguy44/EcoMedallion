# Report 7 — ETF Collateral Basket Look-through

**Audience:** prime collateral analytics and financing risk. **Question:** How concentrated are the covered ETF holdings snapshots, and how has the ETF market proxy behaved? **Deliverable:** `Prime_ETFLookthrough.pbip`. This is **ETF source holdings**, not the firm's pledged or received collateral inventory.

## PostgreSQL export contract

The shared [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 files. This report imports the exact files and PostgreSQL projections below from one run. `ExportManifest` is read from that run's `manifest.json`.

| Parquet query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `FactETFConstituents` | `gold.index_constituents` | `index_etf`, `constituent`, `observation_date`, `weight_pct`, `weight_rank`, `is_latest_snapshot` |
| `FactEquityReturns` | `gold.equity_total_return_index` | `ticker`, `observation_date`, `close`, `price_return`, `total_return`, `price_return_index`, `total_return_index` |
| `FactEquityVol` | `gold.realized_volatility` | `ticker`, `observation_date`, `window`, `realized_vol_pct` |
| `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |

## Build sequence and semantic model

1. Export PostgreSQL, pin `pExportRunDir`, create the named PBIP, then load the four files with `fnParquet` and the JSON `ExportManifest` query from [the ingestion guide](../postgres-parquet-export.md). Cast holdings dates to Date, `is_latest_snapshot` to nullable True/False, and weights to Decimal Number. Require at least one `index_etf` and an observed latest snapshot.
2. Create `DimETF` by selecting distinct `index_etf` from `FactETFConstituents`; relate it one to many to holdings. Relate `DimDate[date]` one to many to each historical fact's `observation_date`. Do not join constituents directly to `FactEquityReturns[ticker]`: the ticker universe and security mapping may differ. The ETF return visuals use the selected ETF code through `TREATAS`.
3. Add a row-local weight band and report measures. `weight_pct` is already in percent units, so a value of 5 means 5%, not 500%.

```dax
-- Calculated column on FactETFConstituents
Weight Band =
SWITCH ( TRUE (), FactETFConstituents[weight_pct] >= 5, "5%+",
    FactETFConstituents[weight_pct] >= 1, "1–<5%", "<1%" )

-- Measures; require one ETF selection.
Latest Snapshot Date :=
CALCULATE ( MAX ( FactETFConstituents[observation_date] ),
    REMOVEFILTERS ( DimDate ), FactETFConstituents[is_latest_snapshot] = TRUE () )

Observed Weight Pct :=
IF ( HASONEVALUE ( DimETF[index_etf] ),
    CALCULATE ( SUM ( FactETFConstituents[weight_pct] ), REMOVEFILTERS ( DimDate ),
        FactETFConstituents[is_latest_snapshot] = TRUE () ) )

Top 10 Weight Pct :=
IF ( HASONEVALUE ( DimETF[index_etf] ),
    CALCULATE ( SUM ( FactETFConstituents[weight_pct] ), REMOVEFILTERS ( DimDate ),
        FactETFConstituents[is_latest_snapshot] = TRUE (),
        FactETFConstituents[weight_rank] <= 10 ) )

ETF Total Return Index :=
VAR etf = SELECTEDVALUE ( DimETF[index_etf] )
RETURN IF ( NOT ISBLANK ( etf ),
    CALCULATE ( MAX ( FactEquityReturns[total_return_index] ),
        TREATAS ( { etf }, FactEquityReturns[ticker] ) ) )

ETF Realized Vol Pct :=
VAR etf = SELECTEDVALUE ( DimETF[index_etf] )
RETURN IF ( NOT ISBLANK ( etf ) && HASONEVALUE ( FactEquityVol[window] ),
    CALCULATE ( MAX ( FactEquityVol[realized_vol_pct] ),
        TREATAS ( { etf }, FactEquityVol[ticker] ) ) )
```

Format observed and top-ten weights as numeric `0.0"%"`, not Power BI's fraction percent. `Observed Weight Pct` is a useful coverage check; if it is far from 100, do not interpret top-ten weight as a complete portfolio concentration. ETF total return index is base 100. `FactEquityVol[window]` is in sessions and must be selected explicitly for a volatility card; format its value as numeric `0.0"%"` because it already contains percentage units.

## Report structure

| Page | Visual binding | Decision |
|---|---|---|
| 1. Latest holdings | ETF slicer, latest date, observed and top-ten weight cards; ranked constituent bar from `weight_pct` filtered to `is_latest_snapshot = true`. Keep any history date slicer from filtering this page and disable bar-to-card cross-filtering. | Find large weights and assess source completeness. |
| 2. Snapshot change | Date/ETF snapshot table with count of constituents, largest weight, and historical weight of a chosen constituent; show gaps rather than carry-forward. | See whether published holdings composition changed. |
| 3. Market proxy | `[ETF Total Return Index]` history and a separate `[ETF Realized Vol Pct]` chart for one `window`. | Review market behavior alongside holdings, not as collateral eligibility. |

**Operational extension:** join a separately approved `collateral_position(as_of_date, security_id, counterparty_id, market_value, currency, haircut)` feed through an effective-dated security master before displaying actual prime collateral concentration. ETF holdings are not pledged positions. iShares holdings and Tiingo equity data are marked internal-only in the repository's reporting plan; review source licenses before any external share.

## Acceptance and release

For two ETFs, match latest date, number of holdings, sum of observed weights, and top-ten weights to PostgreSQL. Confirm selecting an ETF filters holdings and its ETF return visual without joining a constituent to an unrelated ticker. Pin one export run, verify the Service refresh, and apply the [release checks](../validation-and-release.md).
