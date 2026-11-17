# Report 5 — Lending Data Reliability and Coverage

**Audience:** BI owner, data operations, lending desk control. **Question:** Is the exported market context current and complete enough for today's desk review? **Deliverable:** `SecuritiesFinance_DataReliability.pbip`, its own Import semantic model and three pages.

## Data and model

Load `AuditRun`, `SeriesRun`, `SeriesStaleness`, `FactFundingStress`, `FactFundingTape`, `FactCredit`, `FactBenchmark`, and `ExportManifest` from one pinned [Parquet run](../postgres-parquet-export.md). Relate `AuditRun[run_id]` one to many to `SeriesRun[run_id]` only after checking uniqueness. Keep `SeriesStaleness` as a latest check snapshot, separate from daily market facts. Keep `ExportManifest` disconnected. Convert audit `started_at`, `ended_at`, and staleness `checked_at` from text to DateTimeZone in Power Query; malformed timestamps should fail refresh visibly.

## PostgreSQL export contract

The [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 shared files per run. This report imports only the files below. Each row shows the exact PostgreSQL projection for that Parquet file, in export order; the script defines its Parquet types. Use the [connection and refresh guide](../postgres-parquet-export.md) to generate a pinned snapshot.

| Parquet file / Power BI query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `AuditRun.parquet` / `AuditRun` | `audit.etl_run` | `run_id`, `environment`, `status`, `started_at`, `ended_at`, `series_total`, `series_succeeded`, `series_failed`, `error_message` |
| `SeriesRun.parquet` / `SeriesRun` | `audit.etl_series_run` | `run_id`, `series_id`, `status`, `ended_at`, `error_message` |
| `SeriesStaleness.parquet` / `SeriesStaleness` | `meta.series_staleness` | `source`, `series_id`, `latest_observation_date`, `days_since_last_observation`, `is_stale`, `has_data`, `checked_at` |
| `FactFundingStress.parquet` / `FactFundingStress` | `gold.funding_stress_daily` | `observation_date`, `composite_z`, `stress_score`, `stress_bucket`, `n_components` |
| `FactFundingTape.parquet` / `FactFundingTape` | `gold.funding_tape_daily` | `metric_name`, `metric_type`, `observation_date`, `value`, `zscore`, `percentile` |
| `FactCredit.parquet` / `FactCredit` | `gold.credit_spread_daily` | `instrument`, `series_id`, `category`, `observation_date`, `oas_bps`, `change_bps`, `zscore`, `percentile`, `is_stress_episode` |
| `FactBenchmark.parquet` / `FactBenchmark` | `gold.benchmark_rate_board` | `series_id`, `rate_label`, `rate_category`, `latest_date`, `latest_value`, `change_bps`, `spread_to_benchmark_bps`, `staleness_days` |

`ExportManifest` is a one-row Power Query table from the same snapshot's `manifest.json` (`run_id`, `exported_at_utc`); it is not a PostgreSQL export. Report-only dimensions are built from the listed fact files in Power Query and need no extra PostgreSQL query.

## Report structure

| Page | Layout and visual binding | User action |
|---|---|---|
| 1. Readiness | Latest `AuditRun[status]`, total/succeeded/failed series, last Gold observation dates, export time, and required funding component count. | Answer “can the daily brief be used?” with explicit conditions. |
| 2. Failures and stale sources | `SeriesRun` error table filtered by run and status; `SeriesStaleness` table with source, series, latest observation date, stale flag, checked time. | Drill into a failed or stale series without confusing ingestion and observation time. |
| 3. Coverage and reconciliation | Row counts and max dates for funding, stress, credit, and benchmark files; the export manifest counts beside current model counts. | Detect empty files, missing funding legs, or an export/warehouse mismatch. |

## Readiness logic

Build a boolean status from explicit checks rather than an average health score. The latest run must have a successful status according to the pipeline's actual audit vocabulary, the export must be newer than that run, required report files must have rows, and the latest stress row must have `n_components = 3`. Show each check separately so one failure cannot be hidden by many passing series. The producer's `latest.json` changes only after all files write; the Power BI model must still pin one version directory for its full refresh.

Use `SeriesStaleness[is_stale]` only as the pipeline's own stale classification. Avoid a hardcoded “older than one day” test across daily, weekly, and monthly series. A pipeline run can succeed while a source observation remains old, and a Parquet export can succeed while a source series failed; show those as distinct statuses.

If needed, add a simple run failure measure on the audit grain:

```dax
Failed Series In Selected Run :=
IF ( HASONEVALUE ( AuditRun[run_id] ), MAX ( AuditRun[series_failed] ) )
```

## Start-to-finish build

1. Run the [PostgreSQL export](../postgres-parquet-export.md), pin `pExportRunDir` to its published directory, and check its `manifest.json` contains all seven Parquet files listed in Data and model. Create the named PBIP. In Power Query, create `fnParquet` and `ExportManifest`; load those seven files and the one-row manifest query so its run ID and timestamp can appear in the report.
2. Convert `AuditRun[started_at]`, `AuditRun[ended_at]`, `SeriesRun[ended_at]`, and `SeriesStaleness[checked_at]` to DateTimeZone using `DateTimeZone.FromText` in Power Query. Keep nulls as null. Set market observation dates to Date, counts to Whole Number, and `is_stale`/`has_data` to nullable True/False. A bad timestamp should fail refresh rather than quietly turn into blank.
3. Verify `AuditRun[run_id]` has one row per ID. Create one active, single direction relationship `AuditRun[run_id]` → `SeriesRun[run_id]`. Leave `SeriesStaleness`, market facts, `FactBenchmark`, and `ExportManifest` disconnected. This prevents audit rows from multiplying market values. Hide long `error_message` fields from overview cards but retain them in failure detail.
4. Add row-local calculated columns. The source status is authoritative; these are presentation helpers only.

```dax
-- Calculated column on AuditRun, after Power Query datetime conversion
Run Day =
IF ( ISBLANK ( AuditRun[ended_at] ), BLANK (), DATE ( YEAR ( AuditRun[ended_at] ),
    MONTH ( AuditRun[ended_at] ), DAY ( AuditRun[ended_at] ) ) )

-- Calculated column on SeriesStaleness
Freshness State =
IF ( ISBLANK ( SeriesStaleness[is_stale] ), "Unknown",
     IF ( SeriesStaleness[is_stale], "Stale", "Current" ) )

-- Create each measure separately.
Latest Run End :=
MAXX ( FILTER ( ALL ( AuditRun ), NOT ISBLANK ( AuditRun[ended_at] ) ),
       AuditRun[ended_at] )

Latest Run Status :=
VAR lastRun = TOPN ( 1,
    FILTER ( ALL ( AuditRun ), NOT ISBLANK ( AuditRun[ended_at] ) ),
    AuditRun[ended_at], DESC, AuditRun[run_id], DESC )
RETURN CONCATENATEX ( lastRun, AuditRun[status] )

Latest Run ID :=
VAR lastRun = TOPN ( 1,
    FILTER ( ALL ( AuditRun ), NOT ISBLANK ( AuditRun[ended_at] ) ),
    AuditRun[ended_at], DESC, AuditRun[run_id], DESC )
RETURN CONCATENATEX ( lastRun, AuditRun[run_id] )

Latest Run Failed :=
VAR lastRun = TOPN ( 1,
    FILTER ( ALL ( AuditRun ), NOT ISBLANK ( AuditRun[ended_at] ) ),
    AuditRun[ended_at], DESC, AuditRun[run_id], DESC )
RETURN MAXX ( lastRun, AuditRun[series_failed] )

Latest Stress Components :=
VAR d = MAX ( FactFundingStress[observation_date] )
RETURN CALCULATE ( MAX ( FactFundingStress[n_components] ),
                   FactFundingStress[observation_date] = d )

Export Time := MAX ( ExportManifest[exported_at_utc] )

Desk Market Data Ready :=
IF ( [Latest Run Status] = "succeeded" && [Latest Run Failed] = 0 &&
     COUNTROWS ( FactFundingTape ) > 0 && COUNTROWS ( FactFundingStress ) > 0 &&
     COUNTROWS ( FactCredit ) > 0 && [Latest Stress Components] = 3 &&
     NOT ISBLANK ( [Latest Run End] ) && [Export Time] > [Latest Run End],
     "Ready for review", "Investigate data" )
```

The pipeline's top-level `audit.etl_run` statuses are `running`, `succeeded`, `failed`, and `partial`; `skipped_not_due` is series-level only. This conservative ready measure treats partial as investigate. The nonzero row checks are basic presence gates, not full freshness validation; page 3 must show the individual row counts and latest dates. Because Power BI might import DateTimeZone as DateTime, verify the displayed UTC values and comparison on a known run. If no audit run is available, `[Desk Market Data Ready]` must read “Investigate data.”

5. Page 1: top cards show `[Desk Market Data Ready]`, `[Latest Run Status]`, `[Latest Run Failed]`, `[Latest Run End]`, `[Export Time]`, `[Latest Stress Components]`, and `ExportManifest[run_id]`. Underneath place three mini tables with row count and max observation date for funding, stress, and credit. Include a link to the full pipeline health report if available. Do not show “green” when a required fact is empty even if export itself succeeded.
6. Page 2: a run history table uses `AuditRun[run_id]`, `Run Day`, `status`, `series_total`, `series_succeeded`, `series_failed`, `ended_at`. Selecting a row filters a `SeriesRun` failure table via the run relationship. Put `SeriesStaleness` in a separate table by source and series, with `latest_observation_date`, `days_since_last_observation`, `Freshness State`, and `checked_at`. Do not relate it to the run table; its check time may differ.
7. Page 3: show `COUNTROWS` and max observation date for each required fact, then per `FactFundingTape[metric_name]` last date and row count. Display stress component count on the latest date and flag missing `SOFR_TGCR`. Add a `FactBenchmark` table with `series_id`, `latest_date`, and `staleness_days` for current rate freshness. Add a visual reading the export manifest's table counts only if you explicitly load its nested `tables` record into a separate Power Query table; otherwise show the published `manifest.json` path and compare counts during release review. Never present a sum of unlike table row counts as a coverage percentage.
8. Reconcile the latest `AuditRun` row and one failing `SeriesRun` row against PostgreSQL. Simulate or use a known partial run to verify the ready card changes to investigate. Compare all displayed row counts with `manifest.json`, check a source with monthly frequency, then publish after the [release checks](../validation-and-release.md).

## Publish and refresh

Save the PBIP under its deliverable name. In Power BI Service, configure the gateway identity to read the export directory, set `pExportRunDir` to one completed version directory, and run a test refresh. Confirm the displayed `ExportManifest[run_id]` and export time match that directory. For each later refresh, update the parameter only after the PostgreSQL export succeeds; keep the previous directory until the Service refresh passes. Apply the source licensing and workspace access rules in [validation and release](../validation-and-release.md). Test the gateway's handling of the parameterized file path before scheduling unattended refreshes.

## Acceptance
- The latest audit run, export time, and latest market observation time appear as separate timestamps.
- A source failure and a zero row required fact both block a “ready” label.
- Clicking a run filters its series failures through the `run_id` relationship.
- Missing data never appears as a zero market level or a calm stress value.
