# Ten Securities Finance and Prime Analytics Power BI reports

These specifications target **ten separate PBIP reports**, each with its own Import semantic model and refresh. They share one versioned [PostgreSQL Parquet export](postgres-parquet-export.md), then load only the tables that report needs. This keeps audience, access, model complexity, and release cadence independent. Each report's full build specification is linked below.

## Securities Finance market context: Reports 1–5

| # | Report | Primary audience | Question answered | Main data |
|---|---|---|---|---|
| 1 | [Daily Desk Brief](reports/01-daily-desk-brief.md) | Lending desk lead | What changed before today's review? | Funding, stress, credit, curve, regime |
| 2 | [Secured Funding and Liquidity](reports/02-funding-liquidity.md) | Financing traders | Are funding references or liquidity proxies tightening? | Funding tape, stress, benchmark board |
| 3 | [Credit Conditions](reports/03-credit-conditions.md) | Lending risk | Which broad credit buckets are repricing? | ICE OAS, curve spreads, credit regime |
| 4 | [Equity Collateral and Volatility](reports/04-equity-collateral-volatility.md) | Collateral and stock loan teams | How are covered equity proxies and volatility changing? | Equity returns, realized volatility, SPY/VIX gap |
| 5 | [Data Reliability and Coverage](reports/05-data-reliability.md) | BI and data operations | Can the desk trust the latest export? | Audit run, series failures, staleness, fact coverage |

## Prime lending and analytics extensions: Reports 6–10

| # | Report | Primary audience | Question answered | Main data |
|---|---|---|---|---|
| 6 | [Prime Financing Basis](reports/06-prime-financing-basis.md) | Prime financing and treasury | Which rate references are comparable after quote normalization? | Money-market snapshot, benchmark board, funding spreads |
| 7 | [ETF Collateral Basket Look-through](reports/07-etf-collateral-lookthrough.md) | Collateral analytics | How concentrated are covered ETF holdings snapshots? | ETF constituents, equity returns and volatility |
| 8 | [Equity Factor and Residual Analytics](reports/08-prime-factor-residual.md) | Prime quant and collateral risk | Which ticker sensitivities or residuals merit review? | PCA factor attribution and implied-return decomposition |
| 9 | [Prime Market Stress Context](reports/09-prime-market-stress.md) | Prime risk and financing | Are macro, funding, credit, and volatility conditions jointly adverse? | Recession model, regime, funding stress, HY OAS, VIX gap |
| 10 | [Prime Lending Signal Research Lab](reports/10-prime-signal-research.md) | Quant research | Which market features merit a leakage-aware lending hypothesis test? | Curated correlations, PIT and revised cross-series features |

## Common layout contract

Use a 16:9 canvas. The header shows report title, latest **source observation date**, Parquet export time from `manifest.json`, and selected date range. Show source and unit in every tooltip. Use blue for funding, amber for credit, purple for equity risk, and gray for unavailable data; write the status in text as well. Include a visible Methodology or Coverage page in each report. Use keyboard accessible slicers and readable contrast.

Historical pages have a date range slicer. Current snapshot cards, such as `FactBenchmark`, show their own `latest_date` and stay independent of that slicer. When sources have different dates, show each date separately. Never join unlike facts directly or place percent rates, bps spreads, balance stocks, and index scores on a shared axis. Leave missing historical values as gaps.

The files describe **market context and research inputs**. EcoMedallion does not carry security level inventory, loans, borrow fees, recalls, fails, client profitability, or utilization. Reports 6–10 each identify the internal feed needed to turn a market context report into a prime book report. The separately governed contract in [source and schema](source-and-schema.md) is a starting point; do not fill missing desk data with public rate or trading proxies.

## Build and release order

Build Report 5 first to establish export and source trust. Then build Reports 2, 3, 4, and 1. For the prime extension, build Report 6 first, then 7 and 8, then 9 and 10. Validate each model against [the release checks](validation-and-release.md) before publishing it. Refresh reports used in a common daily review against the **same pinned export run**, or display each report's run ID prominently when they intentionally differ. Check row coverage for the new Gold objects before starting a visual; a table can exist in schema and still have no rows.
