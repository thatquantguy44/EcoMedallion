# Report 3 — Credit Conditions for Lending Risk

**Audience:** lending risk, counterparty oversight, financing management. **Question:** Is broad credit risk repricing, and which rating buckets are leading? **Deliverable:** `SecuritiesFinance_CreditConditions.pbip`, its own Import semantic model and three pages.

## Data and model

Load `DimDate`, `FactCredit`, `FactCurveSpread`, `FactRegime`, and `ExportManifest` from one pinned [Parquet run](../postgres-parquet-export.md). Build `DimCreditInstrument` from distinct `instrument, series_id, category` and `DimCurveSpread` from distinct spread names. Relate both dimensions one to many to their facts and `DimDate` one to many to each daily fact. Filter rating curve visuals to AAA through CCC; the IG and HY rows are headline index aggregates.

## PostgreSQL export contract

The [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 shared files per run. This report imports only the files below. Each row shows the exact PostgreSQL projection for that Parquet file, in export order; the script defines its Parquet types. Use the [connection and refresh guide](../postgres-parquet-export.md) to generate a pinned snapshot.

| Parquet file / Power BI query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `DimDate.parquet` / `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |
| `FactCredit.parquet` / `FactCredit` | `gold.credit_spread_daily` | `instrument`, `series_id`, `category`, `observation_date`, `oas_bps`, `change_bps`, `zscore`, `percentile`, `is_stress_episode` |
| `FactCurveSpread.parquet` / `FactCurveSpread` | `gold.curve_spread_daily` | `spread_name`, `observation_date`, `value_bps`, `zscore`, `percentile`, `is_inverted`, `inversion_run` |
| `FactRegime.parquet` / `FactRegime` | `gold.macro_regime_daily` | `observation_date`, `liquidity_score`, `credit_score`, `composite_score`, `regime_name`, `regime_confidence` |

`ExportManifest` is a one-row Power Query table from the same snapshot's `manifest.json` (`run_id`, `exported_at_utc`); it is not a PostgreSQL export. Report-only dimensions are built from the listed fact files in Power Query and need no extra PostgreSQL query.

## Report structure

| Page | Layout and visual binding | User action |
|---|---|---|
| 1. Credit pulse | IG/HY OAS cards in bps, daily `change_bps`, 12 month time series, and `FactRegime[credit_score]` with model label. | Select an instrument and read the observation date and stress percentile. |
| 2. Rating dispersion | AAA→CCC OAS curve at a selected date, separate IG/HY trend, and per rating `zscore`/`percentile` tooltip. | Compare rating buckets without summing index spreads. |
| 3. Macro crosscheck | T10Y2Y and T10Y3M slope lines with zero reference, credit OAS history, and any recession flag labeled unknown where null. | Explore co-movement; avoid implying causation or a counterparty score. |

## Calculations and display

Create the report-local measures in step 4 below. Set `DimCreditInstrument[instrument]` to sort by `[Rating Sort]`. `FactCredit[oas_bps]` and `change_bps` are already bps; display them directly. Keep `is_stress_episode` and `percentile` from Gold. For a selected rating/date, show a compact status measure:

```dax
Credit Stress Label :=
IF (
    HASONEVALUE ( DimCreditInstrument[instrument] ),
    SWITCH ( SELECTEDVALUE ( FactCredit[is_stress_episode] ), TRUE (), "Gold stress episode",
             FALSE (), "Below Gold stress threshold", "Unavailable" )
)
```

This is a **broad index** report. Do not use ICE OAS to score a specific securities borrower, issuer, counterparty, or loan. A counterparty credit dashboard would require approved internal exposure and credit rating data with its own access controls.

## Start-to-finish build

1. Run the [PostgreSQL export](../postgres-parquet-export.md), pin `pExportRunDir` to its versioned folder, and confirm `FactCredit`, `FactCurveSpread`, `FactRegime`, and `DimDate` have rows. Create the named PBIP. In Power Query, add `fnParquet` and `ExportManifest`; load only those four Parquet tables plus the manifest. Set dates to Date, `is_stress_episode` and `DimDate[is_recession]` to nullable True/False, and OAS/spread values to Decimal Number.
2. From a Power Query reference to `FactCredit`, select `instrument`, `series_id`, `category` and Remove Duplicates to create `DimCreditInstrument`. From `FactCurveSpread`, select distinct `spread_name` into `DimCurveSpread`. Verify one row per instrument and per spread. Mark `DimDate[date]` as the date table.
3. Make active, single direction relationships from `DimDate[date]` to the three historical facts on `observation_date`; `DimCreditInstrument[instrument]` to `FactCredit[instrument]`; and `DimCurveSpread[spread_name]` to `FactCurveSpread[spread_name]`. Leave `ExportManifest` disconnected. Hide source IDs after using them in tooltips.
4. Create the rating order and group columns on `DimCreditInstrument`; sort `instrument` by `Rating Sort`. The explicit group avoids using IG/HY aggregate index rows as rating points.

```dax
-- Calculated columns on DimCreditInstrument
Rating Sort =
SWITCH ( DimCreditInstrument[instrument],
    "AAA_OAS", 1, "AA_OAS", 2, "A_OAS", 3, "BBB_OAS", 4,
    "BB_OAS", 5, "B_OAS", 6, "CCC_OAS", 7, 99 )

Curve Group =
SWITCH ( TRUE (),
    DimCreditInstrument[instrument] IN { "IG_OAS", "HY_OAS" }, "Headline",
    DimCreditInstrument[instrument] IN { "AAA_OAS", "AA_OAS", "A_OAS",
        "BBB_OAS", "BB_OAS", "B_OAS", "CCC_OAS" }, "Rating",
    "Other" )

-- Create each measure separately.
OAS Bps :=
IF ( HASONEVALUE ( DimCreditInstrument[instrument] ), MAX ( FactCredit[oas_bps] ) )

OAS Change Bps :=
IF ( HASONEVALUE ( DimCreditInstrument[instrument] ), MAX ( FactCredit[change_bps] ) )

Credit Latest Date :=
CALCULATE ( MAX ( FactCredit[observation_date] ), REMOVEFILTERS ( DimDate ) )

Credit Latest OAS Bps :=
VAR d = [Credit Latest Date]
RETURN IF ( HASONEVALUE ( DimCreditInstrument[instrument] ),
    CALCULATE ( MAX ( FactCredit[oas_bps] ), REMOVEFILTERS ( DimDate ),
                FactCredit[observation_date] = d ) )

Selected Day OAS Bps :=
IF ( HASONEVALUE ( DimDate[date] ), [OAS Bps] )

Curve Spread Bps :=
IF ( HASONEVALUE ( DimCurveSpread[spread_name] ),
     MAX ( FactCurveSpread[value_bps] ) )

Credit Score := MAX ( FactRegime[credit_score] )
```

Use a **single date** slicer on the rating curve page; otherwise `[Selected Day OAS Bps]` intentionally returns blank. On time series use `[OAS Bps]`, because the date axis supplies one date per point. For current IG and HY cards use `[Credit Latest OAS Bps]` with a visual filter to one instrument; show `[Credit Latest Date]` below each. `OAS Bps`, `OAS Change Bps`, and `Curve Spread Bps` are already bps. Do not multiply them by 100. `is_stress_episode`, `zscore`, and `percentile` are computed in Gold; use source fields in tooltips.

5. Page 1: put IG and HY cards in the top row and their latest dates immediately below. Place a 12 month OAS line chart left (`DimDate[date]`, `[OAS Bps]`, instrument legend filtered to `Curve Group = Headline`) and the regime credit-score line right. Label the credit score as a weighted z-score pillar, not a credit rating or probability. Add a table under them with `instrument`, `observation_date`, `oas_bps`, `change_bps`, `percentile`, and `[Credit Stress Label]`; enable drillthrough by instrument.
6. Page 2: use a horizontal rating bar or line chart with `DimCreditInstrument[instrument]` on the category axis, `[Selected Day OAS Bps]` as value, and `Curve Group = Rating` as visual filter. Place the date slicer above the chart in single-select mode. Under it show separate IG and HY history lines, plus selected rating `zscore` and `percentile` in a tooltip. Show blank if a rating has no print on the selected date; do not carry its previous value forward.
7. Page 3: top chart overlays T10Y2Y and T10Y3M lines using `[Curve Spread Bps]`, a zero reference, and a spread legend; bottom chart shows IG/HY OAS on its **own** bps axis. `DimDate[is_recession]` may be null; legend text should say unknown rather than no recession when it is blank. Keep the date slicer synchronized across the two charts.
8. In PostgreSQL, sample one day and verify IG/HY `oas_bps`, the rating order, and each selected curve spread. Test a date on which one rating is missing. Compare a latest card while moving the history date range; the card should not change. Publish only after the [release checks](../validation-and-release.md).

## Publish and refresh

Save the PBIP under its deliverable name. In Power BI Service, configure the gateway identity to read the export directory, set `pExportRunDir` to one completed version directory, and run a test refresh. Confirm the displayed `ExportManifest[run_id]` and export time match that directory. For each later refresh, update the parameter only after the PostgreSQL export succeeds; keep the previous directory until the Service refresh passes. Apply the source licensing and workspace access rules in [validation and release](../validation-and-release.md). Test the gateway's handling of the parameterized file path before scheduling unattended refreshes.

## Acceptance
- The curve reads AAA, AA, A, BBB, BB, B, CCC in that order.
- IG/HY headline rows are excluded from the rating curve and shown separately.
- OAS values match PostgreSQL `oas_bps` without an extra ×100 conversion.
- The report labels broad credit conditions and does not imply counterparty exposure coverage.
