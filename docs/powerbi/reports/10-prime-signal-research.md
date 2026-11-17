# Report 10 — Prime Lending Signal Research Lab

**Audience:** quantitative research and prime analytics. **Question:** Which curated market relationships and macro features might deserve a controlled lending hypothesis test? **Deliverable:** `Prime_SignalResearch.pbip`. This is an exploratory evidence board; EcoMedallion has no observed borrow fee, utilization, locate, or recall target.

## PostgreSQL export contract

The shared [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 files. This report loads these exact PostgreSQL projections from one pinned run; `ExportManifest` comes from its `manifest.json`.

| Parquet query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `FactSeriesCorrelation` | `gold.series_correlation` | `series_a`, `series_b`, `transform_a`, `transform_b`, `window`, `observation_date`, `correlation`, `n_obs` |
| `FactCrossSeriesRevised` | `gold.fred_cross_series_feature` | `feature_name`, `op`, `observation_date`, `value` |
| `FactCrossSeriesPIT` | `gold.fred_cross_series_feature_pit` | `feature_name`, `op`, `observation_date`, `value`, `basis` |
| `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |

## Build sequence and semantic model

1. Run the PostgreSQL export after Gold and inspect the three fact row counts. Pin `pExportRunDir`, create the named PBIP, and load the four files with `fnParquet` plus `ExportManifest` from [the ingestion guide](../postgres-parquet-export.md). Set observation dates to Date, `window`/`n_obs` to Whole Number, and feature/correlation values to Decimal Number.
2. Mark `DimDate[date]` as the date table and relate it one to many to the three fact dates. Build `DimFeature` from distinct `feature_name` values in the PIT and revised facts, then relate it one to many to both facts. Keep all filters single direction. Do not relate the feature facts directly. A correlation row also varies by transform pair and `window`; filter to one pair/transform/window before displaying a scalar correlation.
3. Add presentation columns and measures. `window = 0` means expanding; other correlation windows (configured as 63 and 252) are **observations**, not calendar days. The PIT `basis` is a first-report or as-of alignment label; select one basis for a comparison.

```dax
-- Calculated columns on FactSeriesCorrelation
Pair Label = FactSeriesCorrelation[series_a] & " / " & FactSeriesCorrelation[series_b]
Transform Pair = FactSeriesCorrelation[transform_a] & " / " &
    FactSeriesCorrelation[transform_b]
Window Label =
IF ( FactSeriesCorrelation[window] = 0, "Expanding",
     FORMAT ( FactSeriesCorrelation[window], "0" ) & " observations" )

-- Create each measure separately.
PIT Feature Value :=
IF ( HASONEVALUE ( DimFeature[feature_name] ) &&
     HASONEVALUE ( FactCrossSeriesPIT[basis] ),
     MAX ( FactCrossSeriesPIT[value] ) )

Latest Revised Feature Value :=
IF ( HASONEVALUE ( DimFeature[feature_name] ),
     MAX ( FactCrossSeriesRevised[value] ) )

Revision Gap :=
IF ( NOT ISBLANK ( [PIT Feature Value] ) &&
     NOT ISBLANK ( [Latest Revised Feature Value] ),
     [Latest Revised Feature Value] - [PIT Feature Value] )

Selected Correlation :=
IF ( HASONEVALUE ( FactSeriesCorrelation[Pair Label] ) &&
     HASONEVALUE ( FactSeriesCorrelation[Transform Pair] ) &&
     HASONEVALUE ( FactSeriesCorrelation[window] ),
     MAX ( FactSeriesCorrelation[correlation] ) )
```

The `[Revision Gap]` is in the feature's native units; never aggregate gaps across unlike features. `FactSeriesCorrelation` includes only pairs in `config/stats_pairs.yml`, and its transforms must be displayed. A point-in-time feature row is indexed by an observation period; for a real trading or lending backtest, align it to its **release timestamp** before use. Correlation computed from the latest-revised research universe must not be treated as a fully point-in-time signal without a separate availability audit.

## Report structure

| Page | Visual binding | Decision |
|---|---|---|
| 1. Candidate relationships | Pair, transform, and window slicers; `[Selected Correlation]` time line, `n_obs` and date tooltips, zero line. | See whether a curated relation is stable or sample-sensitive. |
| 2. PIT versus revised | Feature and basis slicers; paired `[PIT Feature Value]` and `[Latest Revised Feature Value]` lines with `[Revision Gap]` below. | Identify revision exposure before testing a feature. |
| 3. Research checklist | Latest source dates, count of available feature/basis rows, missing periods, selected pair metadata, export run ID. | Record why a candidate is or is not ready for a formal backtest. |

**Operational extension:** add a governed lending outcome table at security × observation date with fee, utilization, locate/recall outcomes, currency, and **first-available timestamp**. Use effective-dated security IDs and explicit prediction horizons. This report cannot calculate lending signal efficacy, alpha, or backtest performance without that target and availability checks.

## Acceptance and release

Match two selected correlations, windows, transforms, and `n_obs` to PostgreSQL. Compare one PIT and revised feature on the same observation date and basis. Test a missing date remains blank and a multi-basis selection blanks the PIT scalar. Publish only for the approved research audience after [release checks](../validation-and-release.md).
