# Semantic model, calculated columns, and measures

## 1. Model shape

Use Import mode over the [PostgreSQL Parquet export](postgres-parquet-export.md). Build a small model per report, loading only its listed tables from the same pinned `pExportRunDir`. The diagram below is the superset of their relationships. Disable automatic date/time tables. Mark `DimDate[date]` as the Date table in historical models. Date columns must be actual Date values, not source text.

```mermaid
erDiagram
  DimDate ||--o{ FactFundingTape : observation_date
  DimDate ||--o| FactFundingStress : observation_date
  DimDate ||--o{ FactCredit : observation_date
  DimDate ||--o{ FactCurveSpread : observation_date
  DimDate ||--o{ FactEquityVol : observation_date
  DimDate ||--o{ FactEquityReturns : observation_date
  DimDate ||--o{ FactVolGap : observation_date
  DimDate ||--o| FactRegime : observation_date
  DimFundingMetric ||--o{ FactFundingTape : metric_name
  DimCreditInstrument ||--o{ FactCredit : instrument
  DimCurveSpread ||--o{ FactCurveSpread : spread_name
  DimSeries ||--o{ FactCredit : series_id
  DimSeries ||--o{ FactBenchmark : series_id
  DimSeries ||--o{ FactMacroSnapshot : series_id
```

All relationships are **one to many, single direction from dimension to fact**, except one to one daily facts if the imported rows pass a uniqueness check. Avoid fact to fact and bidirectional relationships. Create `DimFundingMetric` as a distinct `metric_name, metric_type` query from the tape, `DimCreditInstrument` as distinct `instrument, series_id, category` from credit, and `DimCurveSpread` as distinct `spread_name` from curve spreads. Verify these dimensions are unique before activating relationships. Do not relate `FactFundingTape` to `DimSeries` by metric name: labels such as `FED_ASSETS` and `SOFR_TGCR` are not series IDs.

`DimFedwire` is optional. Filter to `calendar_name = 'FEDWIRE'`, then relate `DimDate[date]` to `DimFedwire[calendar_date]`. Keep `FactBenchmark` and `FactMacroSnapshot` outside date relationships because they are latest snapshots. `DimSeries` can filter them through `series_id`. `FactEquityVol` requires a single `window` selection on each visual; `ticker` can be a slicer from a distinct `DimTicker` if more than one equity fact is loaded.

## 2. Source versus model calculations

The Gold layer already computes z scores, percentiles, credit change in bps, curve inversion runs, funding stress, and regime scores. Preserve them. Use calculated columns only for stable, row local display attributes; use measures for filter dependent values. Do not compute historical z scores or percentiles over the full Power BI dataset because that would introduce future observations into earlier dates.

Create these columns on the small dimensions, not the daily facts:

```dax
-- DimFundingMetric calculated column
Display Unit =
SWITCH (
    DimFundingMetric[metric_type],
    "rate", "%", "spread", "percentage points", "balance", "source units",
    "check source"
)
```

```dax
-- DimCreditInstrument calculated column; sort instrument by this column
Rating Sort =
SWITCH (
    DimCreditInstrument[instrument],
    "IG_OAS", 0, "HY_OAS", 1,
    "AAA_OAS", 2, "AA_OAS", 3, "A_OAS", 4,
    "BBB_OAS", 5, "BB_OAS", 6, "B_OAS", 7,
    "CCC_OAS", 8, 99
)
```

For a rating curve chart, filter out `IG_OAS` and `HY_OAS` headline rows, then sort the remaining instruments by `Rating Sort`. For a funding spread chart, convert percentage points to bps in a **measure**; keep the raw source value available for reconciliation.

## 3. Core DAX measures

Create a dedicated measure table if desired. The measures below deliberately return blank if a visual mixes incompatible metrics. `MAX` is used only after the metric or instrument is restricted to one value at one date; never sum rates, balances, or index spreads.

```dax
Funding Latest Date :=
CALCULATE (
    MAX ( FactFundingTape[observation_date] ),
    REMOVEFILTERS ( DimDate )
)

Funding Value At Latest Date :=
VAR d = [Funding Latest Date]
RETURN
IF (
    HASONEVALUE ( DimFundingMetric[metric_name] ) && NOT ISBLANK ( d ),
    CALCULATE (
        MAX ( FactFundingTape[value] ),
        REMOVEFILTERS ( DimDate ),
        FactFundingTape[observation_date] = d
    )
)

Funding Spread Bps :=
IF (
    SELECTEDVALUE ( DimFundingMetric[metric_type] ) = "spread",
    MAX ( FactFundingTape[value] ) * 100
)

Funding Rate Pct :=
IF (
    SELECTEDVALUE ( DimFundingMetric[metric_type] ) = "rate",
    MAX ( FactFundingTape[value] )
)

Funding Balance :=
IF (
    SELECTEDVALUE ( DimFundingMetric[metric_type] ) = "balance",
    MAX ( FactFundingTape[value] )
)
```

Use `DimFundingMetric[metric_name]` as the series or small multiple field on time charts. `Funding Value At Latest Date` intentionally ignores date slicers for a **current board**. For a user selected historical date, use `MAX(FactFundingTape[value])` on a single metric with `DimDate` applied and label the card “At selected date.”

```dax
Stress Latest Date :=
CALCULATE ( MAX ( FactFundingStress[observation_date] ), REMOVEFILTERS ( DimDate ) )

Stress Latest Score :=
VAR d = [Stress Latest Date]
RETURN
CALCULATE (
    MAX ( FactFundingStress[stress_score] ),
    REMOVEFILTERS ( DimDate ),
    FactFundingStress[observation_date] = d
)

Stress Components :=
VAR d = [Stress Latest Date]
RETURN
CALCULATE (
    MAX ( FactFundingStress[n_components] ),
    REMOVEFILTERS ( DimDate ),
    FactFundingStress[observation_date] = d
)

Stress Coverage Label :=
VAR n = [Stress Components]
RETURN IF ( ISBLANK ( n ), "No complete stress date", FORMAT ( n, "0" ) & "/3 components" )

Credit OAS Bps :=
IF ( HASONEVALUE ( DimCreditInstrument[instrument] ), MAX ( FactCredit[oas_bps] ) )

Credit Daily Change Bps :=
IF ( HASONEVALUE ( DimCreditInstrument[instrument] ), MAX ( FactCredit[change_bps] ) )

Curve Spread Bps :=
IF ( HASONEVALUE ( DimCurveSpread[spread_name] ), MAX ( FactCurveSpread[value_bps] ) )

Realized Vol Pct :=
IF (
    HASONEVALUE ( FactEquityVol[ticker] ) && HASONEVALUE ( FactEquityVol[window] ),
    MAX ( FactEquityVol[realized_vol_pct] )
)
```

Format `Funding Rate Pct` and `Realized Vol Pct` as numeric values with a `%` suffix **without multiplying by 100**: both source columns already represent percentage points. Format `Funding Spread Bps`, `Credit OAS Bps`, `Credit Daily Change Bps`, and `Curve Spread Bps` as bps numbers. The stress score is a plain 0–100 index.

## 4. Optional desk measures after an internal feed is approved

These are examples of definitions to agree with Finance and Operations, **not EcoMedallion fields**:

```dax
-- Requires FactLoanDaily with one row per date, security, desk, currency,
-- and counterparty after any source level deduplication.
On Loan Market Value := SUM ( FactLoanDaily[on_loan_market_value] )

Weighted Borrow Fee Pct :=
DIVIDE (
    SUMX ( FactLoanDaily, FactLoanDaily[fee_rate_pct] * FactLoanDaily[on_loan_market_value] ),
    [On Loan Market Value]
)
```

This fee measure is valid only if fees share a currency conversion basis and the contract specifies market value weighting. Utilization needs matched `on_loan_quantity` and `lendable_quantity` at the same security, desk, and as of date; aggregate the quantities before dividing. Do not average security utilization percentages or combine currencies without a conversion rule. Keep internal measures in their own display folder and apply row level security before publishing.
