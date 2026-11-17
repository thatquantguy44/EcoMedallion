# Report 6 — Prime Financing Basis and Rate Normalization

**Audience:** prime financing desk and treasury liaison. **Question:** Which market reference rates are usable for a financing discussion, and how much of an apparent rate difference is quoting basis? **Deliverable:** `Prime_FinancingBasis.pbip`, a separate Import model. This is market reference context; it does not calculate the firm's actual transfer price or loan margin.

## PostgreSQL export contract

The shared [export job](../../../scripts/export_powerbi_parquet.py) writes all 24 files; this report loads the subset below from one pinned run. The columns are the exact PostgreSQL projection, in export order. `ExportManifest` comes from that run's `manifest.json` (`run_id`, `exported_at_utc`).

| Parquet query | PostgreSQL source | Exact selected columns |
|---|---|---|
| `FactMoneyMarket` | `gold.mmkt_rate_snapshot` | `instrument_id`, `label`, `instrument_class`, `tenor_days`, `series_id`, `quoted_basis`, `quoted_rate_pct`, `normalized_basis`, `mm_yield_pct`, `conversion`, `observation_date`, `as_of_date`, `staleness_days`, `status`, `status_detail` |
| `FactBenchmark` | `gold.benchmark_rate_board` | `series_id`, `rate_label`, `rate_category`, `latest_date`, `latest_value`, `change_bps`, `spread_to_benchmark_bps`, `staleness_days` |
| `FactFundingTape` | `gold.funding_tape_daily` | `metric_name`, `metric_type`, `observation_date`, `value`, `zscore`, `percentile` |
| `DimDate` | `gold.dim_date` | `date`, `year`, `month`, `year_month`, `year_month_sort`, `is_recession` |

## Build sequence and semantic model

1. Run the export after Gold, pin `pExportRunDir`, and confirm these four files have rows. Create `fnParquet` and `ExportManifest` from [the ingestion guide](../postgres-parquet-export.md), then load the four Parquet files. Cast dates to Date and rate fields to Decimal Number. `FactMoneyMarket` and `FactBenchmark` are **latest snapshots**; do not connect them to `DimDate`.
2. Reference `FactFundingTape` to make `DimFundingMetric` from distinct `metric_name, metric_type`; relate it one to many to the tape. Relate `DimDate[date]` one to many to `FactFundingTape[observation_date]`. All relationships filter from dimensions to facts. Verify `FactMoneyMarket[instrument_id]` is unique in the current snapshot.
3. Add the calculated column and measures below. Use a visual or slicer filter to a single instrument for scalar measures. Do not compare `quoted_rate_pct` across different `quoted_basis` values; `mm_yield_pct` is normalized to simple ACT/360.

```dax
-- Calculated column on FactMoneyMarket
Tenor Bucket =
SWITCH ( TRUE (), ISBLANK ( FactMoneyMarket[tenor_days] ), "Unknown tenor",
    FactMoneyMarket[tenor_days] <= 1, "Overnight",
    FactMoneyMarket[tenor_days] <= 7, "Up to 1W",
    FactMoneyMarket[tenor_days] <= 31, "1W–1M",
    FactMoneyMarket[tenor_days] <= 92, "1M–3M", "Longer" )

-- Create these as separate measures.
Normalized Yield Pct :=
IF ( HASONEVALUE ( FactMoneyMarket[instrument_id] ) &&
     SELECTEDVALUE ( FactMoneyMarket[status] ) = "ok",
     MAX ( FactMoneyMarket[mm_yield_pct] ) )

Quoted Yield Pct :=
IF ( HASONEVALUE ( FactMoneyMarket[instrument_id] ) &&
     SELECTEDVALUE ( FactMoneyMarket[status] ) = "ok",
     MAX ( FactMoneyMarket[quoted_rate_pct] ) )

Quote Conversion Bps :=
IF ( NOT ISBLANK ( [Normalized Yield Pct] ) && NOT ISBLANK ( [Quoted Yield Pct] ),
     ( [Normalized Yield Pct] - [Quoted Yield Pct] ) * 100 )

Funding Spread Bps :=
IF ( SELECTEDVALUE ( DimFundingMetric[metric_type] ) = "spread" &&
     HASONEVALUE ( DimFundingMetric[metric_name] ), MAX ( FactFundingTape[value] ) * 100 )
```

Format rate measures as numeric `0.00"%"` because source rates are already percent units. Format the conversion and funding spread as bps. `FactMoneyMarket[status]` is `ok`, `stale`, or `missing`; show the status and `status_detail`, never silently fall back from a stale normalized yield to a quote.

## Report structure

| Page | Visual binding | Decision |
|---|---|---|
| 1. Normalized ladder | Table by `instrument_class`, `Tenor Bucket`, `label`: `[Normalized Yield Pct]`, `quoted_basis`, `[Quoted Yield Pct]`, `[Quote Conversion Bps]`, `status`, `observation_date`, `staleness_days`. | Compare references on one ACT/360 basis. |
| 2. Funding basis history | Date line chart of selected `FactFundingTape` spread metrics using `[Funding Spread Bps]`; separate current `FactBenchmark` rate board with its `latest_date`. | See how the corridor moves without treating snapshot rates as historical. |
| 3. Exceptions and method | Missing/stale money-market rows, conversion method, as-of date, export run ID. | Exclude unusable inputs from pricing discussions. |

**Operational extension:** request an internal `ftp_curve` at `as_of_date × currency × tenor_days × desk` with `ftp_rate_pct`, and a governed loan cash-flow feed before showing prime spread capture. These feeds are absent from EcoMedallion and the Parquet job. Do not label quote conversion bps as client profitability.

## Acceptance and release

Reconcile one discount-basis bill and one overnight money-market rate to PostgreSQL `mm_yield_pct`. Verify stale/missing rows yield blank measures, not zero. Test the date slicer only affects funding history. Save and publish the PBIP, pin one export run for refresh, and apply the [release checks](../validation-and-release.md).
