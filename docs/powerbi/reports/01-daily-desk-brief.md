# Report 1 — Securities Finance Daily Desk Brief

**Audience:** lending desk lead, financing manager, morning risk meeting. **Question:** Which public market conditions changed before today's lending decisions? **Deliverable:** `SecuritiesFinance_DailyBrief.pbip`, its own Import semantic model and three report pages.

## Data and model

Load `DimDate`, `FactFundingTape`, `FactFundingStress`, `FactCredit`, `FactCurveSpread`, `FactRegime`, `FactBenchmark`, and `ExportManifest` from one pinned [Parquet run](../postgres-parquet-export.md). Create distinct `DimFundingMetric`, `DimCreditInstrument`, and `DimCurveSpread` queries from the loaded facts. Use the one direction date and metric relationships in [the model guide](../semantic-model-and-measures.md). Keep `FactBenchmark` disconnected from date because it is a latest snapshot. Do not connect facts to one another.

## PostgreSQL export contract

The [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 shared files per run. This report imports only the files below. Each row shows the exact PostgreSQL projection for that Parquet file, in export order; the script defines its Parquet types. Use the [connection and refresh guide](../postgres-parquet-export.md) to generate a pinned snapshot.

| Parquet file / Power BI query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `DimDate.parquet` / `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |
| `FactFundingTape.parquet` / `FactFundingTape` | `gold.funding_tape_daily` | `metric_name`, `metric_type`, `observation_date`, `value`, `zscore`, `percentile` |
| `FactFundingStress.parquet` / `FactFundingStress` | `gold.funding_stress_daily` | `observation_date`, `composite_z`, `stress_score`, `stress_bucket`, `n_components` |
| `FactCredit.parquet` / `FactCredit` | `gold.credit_spread_daily` | `instrument`, `series_id`, `category`, `observation_date`, `oas_bps`, `change_bps`, `zscore`, `percentile`, `is_stress_episode` |
| `FactCurveSpread.parquet` / `FactCurveSpread` | `gold.curve_spread_daily` | `spread_name`, `observation_date`, `value_bps`, `zscore`, `percentile`, `is_inverted`, `inversion_run` |
| `FactRegime.parquet` / `FactRegime` | `gold.macro_regime_daily` | `observation_date`, `liquidity_score`, `credit_score`, `composite_score`, `regime_name`, `regime_confidence` |
| `FactBenchmark.parquet` / `FactBenchmark` | `gold.benchmark_rate_board` | `series_id`, `rate_label`, `rate_category`, `latest_date`, `latest_value`, `change_bps`, `spread_to_benchmark_bps`, `staleness_days` |

`ExportManifest` is a one-row Power Query table from the same snapshot's `manifest.json` (`run_id`, `exported_at_utc`); it is not a PostgreSQL export. Report-only dimensions are built from the listed fact files in Power Query and need no extra PostgreSQL query.

## Report structure

| Page | Layout and visual binding | User action |
|---|---|---|
| 1. Morning overview | Top: SOFR, TGCR, stress score, IG/HY OAS, 10Y–2Y slope cards, each with its own observation date. Middle: aligned 90 day funding spread, IG/HY OAS, and curve charts. Bottom: `FactRegime[regime_name]` with confidence and a freshness strip. | Open an outlier card to its source trend. |
| 2. What moved | Three tables, funding (`FactFundingTape`), credit (`FactCredit`), curve (`FactCurveSpread`), sorted by absolute change where a source change is defined. Show units and prior available print. | Date range and metric slicers; no cross unit rank. |
| 3. Methodology | Source IDs, Gold calculation notes, export timestamp, absent desk data, and links to Reports 2–5. | Confirm interpretation before using the brief. |

## Measures and behavior

Create the report-local measures in the build steps below. For a latest credit card, filter to one `instrument` and use its own latest date, not the maximum date across all instruments:

```dax
Credit Latest Date :=
CALCULATE ( MAX ( FactCredit[observation_date] ), REMOVEFILTERS ( DimDate ) )

Credit Latest OAS Bps :=
VAR d = [Credit Latest Date]
RETURN IF (
    HASONEVALUE ( DimCreditInstrument[instrument] ),
    CALCULATE ( MAX ( FactCredit[oas_bps] ), REMOVEFILTERS ( DimDate ),
                FactCredit[observation_date] = d )
)
```

Build separate IG and HY cards with visual level instrument filters. Label the regime as a pipeline model output. Keep current snapshot cards independent of the historical date slicer. If dates differ across funding and credit, show the two dates explicitly. Missing data must display as unavailable, never as unchanged or calm.

## Start-to-finish build

1. Run `scripts/export_powerbi_parquet.py` after the PostgreSQL Gold job. Open its `manifest.json`; require nonzero rows for the five historical facts listed above. Pin `pExportRunDir` to the published directory, following [the ingestion guide](../postgres-parquet-export.md). Create the PBIP with the deliverable name above.
2. In Power Query, create `fnParquet` and `ExportManifest` exactly as in the ingestion guide. Create each query with `= fnParquet("DimDate")`, `= fnParquet("FactFundingTape")`, and so on. Set `date`, every `observation_date`, and `latest_date` to Date; set `value`, `stress_score`, `oas_bps`, `value_bps`, and regime scores to Decimal Number. Disable load for intermediate/reference queries.
3. Reference `FactFundingTape` to create `DimFundingMetric = Table.Distinct(Table.SelectColumns(FactFundingTape, {"metric_name", "metric_type"}))`. Create `DimCreditInstrument` from distinct `instrument` values in `FactCredit`, and `DimCurveSpread` from distinct `spread_name` values in `FactCurveSpread`. Check that each key is unique. Mark `DimDate[date]` as the date table and turn off Auto date/time.
4. Set active, single direction relationships: `DimDate[date]` to each historical fact's `observation_date`; `DimFundingMetric[metric_name]` to `FactFundingTape[metric_name]`; `DimCreditInstrument[instrument]` to `FactCredit[instrument]`; `DimCurveSpread[spread_name]` to `FactCurveSpread[spread_name]`. Keep `FactBenchmark` and `ExportManifest` disconnected. Verify no many-to-many relationship appears.
5. Add the following calculated column and measures. Put measures in a `Desk Brief Measures` table or display folder. Set rate and OAS formatting as described below. Hide raw IDs and numeric columns from the report field list after binding the visuals.

```dax
-- Calculated column on DimFundingMetric. Do not use this for arithmetic.
Unit Label =
SWITCH ( DimFundingMetric[metric_type],
    "rate", "%", "spread", "raw pp; display bps", "balance", "source units", "check source" )

-- Add as separate measures, one definition per measure.
Benchmark Rate Pct :=
IF ( HASONEVALUE ( FactBenchmark[series_id] ), MAX ( FactBenchmark[latest_value] ) )

Funding Spread Bps :=
IF ( HASONEVALUE ( DimFundingMetric[metric_name] ) &&
     SELECTEDVALUE ( DimFundingMetric[metric_type] ) = "spread",
     MAX ( FactFundingTape[value] ) * 100 )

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

Stress Coverage Label :=
IF ( ISBLANK ( [Stress Components] ), "Unavailable",
     FORMAT ( [Stress Components], "0" ) & "/3 components" )

Credit OAS Bps :=
IF ( HASONEVALUE ( DimCreditInstrument[instrument] ), MAX ( FactCredit[oas_bps] ) )

Curve Spread Bps :=
IF ( HASONEVALUE ( DimCurveSpread[spread_name] ), MAX ( FactCurveSpread[value_bps] ) )

Curve Latest Date :=
CALCULATE ( MAX ( FactCurveSpread[observation_date] ), REMOVEFILTERS ( DimDate ) )

Curve Latest Spread Bps :=
VAR d = [Curve Latest Date]
RETURN IF ( HASONEVALUE ( DimCurveSpread[spread_name] ),
    CALCULATE ( MAX ( FactCurveSpread[value_bps] ),
        REMOVEFILTERS ( DimDate ), FactCurveSpread[observation_date] = d ) )

Regime Latest Date :=
CALCULATE ( MAX ( FactRegime[observation_date] ), REMOVEFILTERS ( DimDate ) )

Regime Latest Name :=
VAR d = [Regime Latest Date]
RETURN CALCULATE ( SELECTEDVALUE ( FactRegime[regime_name] ),
    REMOVEFILTERS ( DimDate ), FactRegime[observation_date] = d )

Regime Latest Confidence :=
VAR d = [Regime Latest Date]
RETURN CALCULATE ( MAX ( FactRegime[regime_confidence] ),
    REMOVEFILTERS ( DimDate ), FactRegime[observation_date] = d )
```

`Benchmark Rate Pct` is a number already expressed in percent units: use a custom numeric format such as `0.00"%"`, not Power BI's fraction-to-percent format. OAS and curve measures are already bps. In card visual filters use `FactBenchmark[series_id] = SOFR` and `TGCRRATE`; use `DimCreditInstrument[instrument] = IG_OAS` or `HY_OAS`; use `DimCurveSpread[spread_name] = T10Y2Y`. Use `[Credit Latest OAS Bps]` and `[Curve Latest Spread Bps]` for current cards, and their date-axis measures on charts. If a latest date measure is blank, show an unavailable label.

6. Create page 1 with a 16:9 canvas. Top row: six cards ordered SOFR, TGCR, stress, IG OAS, HY OAS, T10Y2Y. Place observation-date cards or subtitles directly under each. Middle row: three separate line charts with `DimDate[date]` on x; funding chart uses `[Funding Spread Bps]` and `DimFundingMetric[metric_name]` as legend filtered to `metric_type = spread`; credit chart uses `[Credit OAS Bps]` and instrument legend filtered to IG/HY; curve chart uses `[Curve Spread Bps]` and spread legend filtered to T10Y2Y/T10Y3M. Bottom row: latest regime name, confidence, and export timestamp. Label confidence as **distance beyond the matched rule threshold in z units**, not as a probability; it is blank for the default regime. Default the history slicer to the last 90 days; use Edit interactions to keep it off current cards.
7. Page 2 has three separate tables, each restricted to one unit family. Funding table uses metric name, observation date, raw value and bps measure for spread rows. Credit table uses instrument, date, `oas_bps`, `change_bps`; curve table uses spread name, date, `value_bps`, `is_inverted`. Sort each within its own family. Page 3 lists source definitions, units, export run ID, and the missing desk KPIs. Add report navigation buttons to Reports 2–5 only after their URLs are known.
8. Compare every headline card with a PostgreSQL query for its displayed date. Check two ordinary dates and a weekend boundary. Confirm the historical slicer changes charts while current cards do not. Publish to the desk workspace only after the [release checks](../validation-and-release.md) pass.

## Publish and refresh

Save the PBIP under its deliverable name. In Power BI Service, configure the gateway identity to read the export directory, set `pExportRunDir` to one completed version directory, and run a test refresh. Confirm the displayed `ExportManifest[run_id]` and export time match that directory. For each later refresh, update the parameter only after the PostgreSQL export succeeds; keep the previous directory until the Service refresh passes. Apply the source licensing and workspace access rules in [validation and release](../validation-and-release.md). Test the gateway's handling of the parameterized file path before scheduling unattended refreshes.

## Acceptance
- Each header value matches PostgreSQL on its displayed observation date.
- The stress card shows 3/3 components on a complete date or an explicit unavailable state.
- A date slicer changes the historical charts while current snapshot cards remain current.
- The report contains no borrow fee, utilization, on loan, or short interest KPI.
