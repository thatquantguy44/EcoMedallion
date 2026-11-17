# Report 2 — Secured Funding and Liquidity Monitor

**Audience:** financing traders and securities lending desk. **Question:** Are secured funding references and system liquidity proxies moving in a way that merits a financing review? **Deliverable:** `SecuritiesFinance_FundingLiquidity.pbip`, its own Import semantic model and four pages.

## Data and model

Load `DimDate`, `FactFundingTape`, `FactFundingStress`, `FactBenchmark`, `DimFedwire`, and `ExportManifest` from one pinned [Parquet run](../postgres-parquet-export.md). Build `DimFundingMetric` from distinct tape metric names and types. Connect date to daily facts and the filtered Fedwire calendar; connect metric to tape. Keep the benchmark board as a latest snapshot outside the date relationship. Check `DimFedwire[calendar_date]` uniqueness after the FEDWIRE filter.

## PostgreSQL export contract

The [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 shared files per run. This report imports only the files below. Each row shows the exact PostgreSQL projection for that Parquet file, in export order; the script defines its Parquet types. Use the [connection and refresh guide](../postgres-parquet-export.md) to generate a pinned snapshot.

| Parquet file / Power BI query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `DimDate.parquet` / `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |
| `FactFundingTape.parquet` / `FactFundingTape` | `gold.funding_tape_daily` | `metric_name`, `metric_type`, `observation_date`, `value`, `zscore`, `percentile` |
| `FactFundingStress.parquet` / `FactFundingStress` | `gold.funding_stress_daily` | `observation_date`, `composite_z`, `stress_score`, `stress_bucket`, `n_components` |
| `FactBenchmark.parquet` / `FactBenchmark` | `gold.benchmark_rate_board` | `series_id`, `rate_label`, `rate_category`, `latest_date`, `latest_value`, `change_bps`, `spread_to_benchmark_bps`, `staleness_days` |
| `DimFedwire.parquet` / `DimFedwire` | `gold.market_calendar` with `calendar_name = 'FEDWIRE'` | `calendar_date`, `is_business_day`, `holiday_name`, `day_type` |

`ExportManifest` is a one-row Power Query table from the same snapshot's `manifest.json` (`run_id`, `exported_at_utc`); it is not a PostgreSQL export. Report-only dimensions are built from the listed fact files in Power Query and need no extra PostgreSQL query.

## Report structure

| Page | Layout and visual binding | User action |
|---|---|---|
| 1. Funding corridor | Rate board for SOFR, EFFR, IORB, OBFR, TGCR with `FactBenchmark[latest_value]`, `change_bps`, and `staleness_days`; rate history from `FactFundingTape` with `metric_type = rate`. | Select a benchmark to inspect its history and source date. |
| 2. Basis and stress | Four configured funding spread lines in bps with zero line; stress score line and component count from `FactFundingStress`. | Compare SOFR–EFFR, SOFR–IORB, EFFR–IORB, and SOFR–TGCR without treating them as borrow fees. |
| 3. Liquidity stocks | Separate small multiples for FED_ASSETS, RESERVES, TGA, and ON_RRP; label each source unit. Fedwire business day markers in a tooltip. | Inspect changes in each balance without summing the stocks. |
| 4. Coverage | Latest observation date per metric, available rows, stress `n_components`, and export timestamp. | Spot a missing leg before using the gauge. |

## Measures and interpretation

Create the report-local measures in step 4 below. The spread measure returns a value only for a single spread metric; the historical date axis provides the date context.

The tape's rate and spread `value` columns are in percent and percentage point units respectively. Multiply a spread by 100 to show bps; do not multiply `FactBenchmark[change_bps]`. Show no stress value for dates without a complete Gold row. `BGCRRATE` is inactive in the current manifest and does not belong on the default rate board. Funding reference rates are public market context, not security specific lending rates.

## Start-to-finish build

1. Export PostgreSQL with the [Parquet job](../postgres-parquet-export.md) and pin the resulting directory in `pExportRunDir`. Verify `FactFundingTape`, `FactFundingStress`, `FactBenchmark`, `DimDate`, and `DimFedwire` are present in `manifest.json`. Create the named PBIP. In Power Query, create `fnParquet` and `ExportManifest`, then load those five files; set dates to Date, `is_business_day` to True/False, and numeric fields to Decimal Number or Whole Number.
2. Create `DimFundingMetric` as a Power Query reference to `FactFundingTape`, retaining only `metric_name` and `metric_type`, then Remove Duplicates. Assert one row per `metric_name`. `DimFedwire` is already restricted to FEDWIRE by the export job; verify one row per `calendar_date`. Mark `DimDate[date]` as the date table.
3. Make single direction relationships `DimDate[date]` → `FactFundingTape[observation_date]`, `DimDate[date]` → `FactFundingStress[observation_date]`, `DimDate[date]` → `DimFedwire[calendar_date]`, and `DimFundingMetric[metric_name]` → `FactFundingTape[metric_name]`. Keep `FactBenchmark` and `ExportManifest` disconnected. No fact-to-fact or bidirectional links.
4. Add two row-local columns to `DimFundingMetric`. Sort `Metric Label` by `Metric Sort`. These control presentation; the Gold `metric_type` remains the analytical grouping.

```dax
-- Calculated columns on DimFundingMetric
Metric Label = DimFundingMetric[metric_name]

Metric Sort =
SWITCH ( DimFundingMetric[metric_name],
    "SOFR", 1, "EFFR", 2, "IORB", 3, "OBFR", 4, "TGCR", 5,
    "SOFR_EFFR", 11, "SOFR_IORB", 12, "EFFR_IORB", 13,
    "SOFR_TGCR", 14, "FED_ASSETS", 21, "RESERVES", 22,
    "TGA", 23, "ON_RRP", 24, 99 )

Unit Label =
SWITCH ( TRUE (),
    DimFundingMetric[metric_type] = "rate", "percent",
    DimFundingMetric[metric_type] = "spread", "percentage points; display bps",
    DimFundingMetric[metric_name] IN { "FED_ASSETS", "RESERVES", "TGA" },
        "USD millions",
    DimFundingMetric[metric_name] = "ON_RRP", "USD billions",
    "check source metadata" )

-- Create each measure separately.
Rate Pct :=
IF ( HASONEVALUE ( DimFundingMetric[metric_name] ) &&
     SELECTEDVALUE ( DimFundingMetric[metric_type] ) = "rate",
     MAX ( FactFundingTape[value] ) )

Spread Bps :=
IF ( HASONEVALUE ( DimFundingMetric[metric_name] ) &&
     SELECTEDVALUE ( DimFundingMetric[metric_type] ) = "spread",
     MAX ( FactFundingTape[value] ) * 100 )

Balance Level :=
IF ( HASONEVALUE ( DimFundingMetric[metric_name] ) &&
     SELECTEDVALUE ( DimFundingMetric[metric_type] ) = "balance",
     MAX ( FactFundingTape[value] ) )

Rate Board Pct :=
IF ( HASONEVALUE ( FactBenchmark[series_id] ), MAX ( FactBenchmark[latest_value] ) )

Stress Score At Date := MAX ( FactFundingStress[stress_score] )

Stress Latest Date :=
CALCULATE ( MAX ( FactFundingStress[observation_date] ), REMOVEFILTERS ( DimDate ) )

Stress Latest Score :=
VAR d = [Stress Latest Date]
RETURN CALCULATE ( MAX ( FactFundingStress[stress_score] ),
    REMOVEFILTERS ( DimDate ), FactFundingStress[observation_date] = d )

Stress Components :=
VAR d = [Stress Latest Date]
RETURN CALCULATE ( MAX ( FactFundingStress[n_components] ),
    REMOVEFILTERS ( DimDate ), FactFundingStress[observation_date] = d )

Stress Coverage :=
IF ( ISBLANK ( [Stress Components] ), "Unavailable",
     FORMAT ( [Stress Components], "0" ) & "/3 components" )
```

Format `[Rate Pct]` and `[Rate Board Pct]` as `0.00"%"` because source values are already in percent units. `[Spread Bps]` is a numeric bps value, while `[Balance Level]` retains the source unit. WALCL, WRESBAL, and WTREGEN are **USD millions** in their manifests; RRPONTSYD is **USD billions**. Use `Unit Label` on every balance visual and do not compare raw levels on one axis. Do not use the same measure in a visual containing several metrics unless `metric_name` is the legend or row field. Gold already provides `zscore` and `percentile`; bind those fields in tooltips rather than recomputing them in DAX.

5. Page 1: upper band has five rate cards filtered by `FactBenchmark[series_id]` (SOFR, EFFR, IORB, OBFR, TGCRRATE), each with `latest_date` and `staleness_days`. Below, a rate line chart uses `DimDate[date]`, `[Rate Pct]`, and `DimFundingMetric[Metric Label]` filtered to `metric_type = rate`. Put the snapshot board in a table at right with `change_bps` and `spread_to_benchmark_bps`. Disable the history slicer's interaction with the cards and board.
6. Page 2: left line chart uses `[Spread Bps]` for the four configured spreads, zero reference line, and metric legend; right line chart uses `[Stress Score At Date]` and date. Above them show `[Stress Latest Score]` and `[Stress Coverage]`. Keep the score axis 0–100, label the bands as descriptive, and retain gaps on incomplete dates. Show raw `n_components`, `composite_z`, and observation date in a drillthrough table.
7. Page 3: four small multiples filtered to balance metrics, each with `DimDate[date]` and `[Balance Level]`; set each y-axis independently. Add a tooltip from `DimFedwire` for business day or holiday status, driven by date. Page 4: table of `DimFundingMetric[metric_name]`, max tape date, count of rows, metric type, and source unit; show export time and a missing component warning. Avoid a single grand total of balances.
8. Reconcile SOFR and TGCR rates, each spread's long minus short formula, and one stress date with PostgreSQL. Verify the latest stress row has `n_components = 3`. Check a source holiday and a missing-rate date, then publish after the [release checks](../validation-and-release.md).

## Publish and refresh

Save the PBIP under its deliverable name. In Power BI Service, configure the gateway identity to read the export directory, set `pExportRunDir` to one completed version directory, and run a test refresh. Confirm the displayed `ExportManifest[run_id]` and export time match that directory. For each later refresh, update the parameter only after the PostgreSQL export succeeds; keep the previous directory until the Service refresh passes. Apply the source licensing and workspace access rules in [validation and release](../validation-and-release.md). Test the gateway's handling of the parameterized file path before scheduling unattended refreshes.

## Acceptance
- The four spread series match their configured long minus short legs on sampled dates.
- Rates, spreads, and balances never share a numeric axis.
- Missing component dates remain gaps; complete stress rows show 3 components.
- The latest rate board ignores the historical date slicer and shows individual `latest_date` values.
