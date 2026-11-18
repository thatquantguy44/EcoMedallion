# Securities Finance and Lending Power BI guides

These guides specify a **market context suite** for stock loan, securities finance, prime brokerage, and lending desks. EcoMedallion supplies macro, funding, rate, credit, equity, ETF holdings, and data health series, with source-specific licensing conditions. It does **not** supply security level lendable inventory, loans, borrow fees, recalls, fails, counterparty exposure, utilization, or short interest. Those desk KPIs require separately governed internal or licensed data; do not infer them from SOFR, trading volume, or credit spreads.

See [per-report export jobs](report-exports.md) for ten scripts and matching
Dagster jobs, configurable fan-out to any number of destinations, and recovery.
The original full-model snapshot exporter remains available.

For a workflow that requires no Power BI access, use
[backend validation and automated exports](backend-validation.md).

## Build order

1. [Source and schema map](source-and-schema.md): select actual Gold objects and check their grain, units, and coverage.
2. [PostgreSQL to Parquet export](postgres-parquet-export.md): run the snapshot job and load its files through Power BI.
3. [Semantic model and DAX](semantic-model-and-measures.md): create relationships, calculated columns, and measures.
4. [Ten report specifications](report-layouts.md): build five Securities Finance and five prime analytics PBIP reports. Each guide lists its exact PostgreSQL source tables and exported columns.
5. [Validation and release](validation-and-release.md): reconcile the model with the warehouse and make data limitations visible.

This suite complements the broader [Power BI report suite](../reporting/powerbi_report_suite.md) and its [build plan](../reporting/powerbi_report_build_plan.md). These ten reports have independent models and audiences; the existing Funding & Liquidity and Credit Conditions reports provide useful source patterns.

## Scope and interpretation

| Desk question | EcoMedallion evidence | Appropriate interpretation |
|---|---|---|
| Is secured funding getting more expensive? | SOFR, TGCR, EFFR, IORB and funding spreads | Market funding backdrop; no direct stock loan fee quote |
| Is system liquidity tightening? | Reserve balances, Fed assets, TGA, ON RRP, funding stress | Context for financing capacity; no desk balance sheet measure |
| Is credit risk widening? | ICE BofA IG/HY/rating OAS | Broad credit conditions; no counterparty credit score |
| Is market risk rising? | Treasury curve, VIX, equity realized volatility, regime indicators | Context for collateral and borrower risk; no security specific margin requirement |
| Can the desk rely on today's screen? | Run audit, staleness, source coverage, component counts | Data quality and freshness, separate from market risk |

All historical market observations are labeled by **observation date**. A date filter does not automatically make the result an “as known then” backtest. Use the pipeline's point in time views and release timing for research that requires availability at decision time.

Reports 6–10 extend this market context for prime teams through normalized financing references, ETF holdings, equity factor analytics, stress overlays, and research features. Their operational upgrades require approved internal prime book data. The guides identify those inputs without presenting public series as loan-level results.

## Source precedence

For implementable columns, use `src/fred_pipeline/io/local_store.py` table definitions and the live `gold.powerbi_catalog`. For configured IDs and eligibility, use `config/funding.yml`, `config/credit.yml`, `config/benchmark_rates.yml`, and the active flags in `manifests/`. Existing reporting documentation contains historical readiness statements and should be rechecked against the running warehouse. In particular, `BGCRRATE` is currently inactive in `manifests/fed_funding.yml`; do not promise a BGCR visual.

The SQL examples use PostgreSQL `gold.<object>` notation. SQLite mirrors flatten names to `gold_<object>`; Databricks uses a catalog prefix. The operational ingestion path in this guide is the [PostgreSQL to Parquet export](postgres-parquet-export.md). Follow [database connections](../reporting/powerbi_database_connections.md) for direct connector alternatives. Use Import mode and a read only PostgreSQL identity.
