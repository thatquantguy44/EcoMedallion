# Spec 021: Capture-time market report snapshots

## Objective and ownership

EcoMedallion owns ingestion, immutable history, metric calculation and versioned
report packets. QuantSmith consumes the JSON contract; it does not acquire or
transform provider data. Reuse the existing Bronze/Silver pipeline and its
SQLite/PostgreSQL observation history rather than create a parallel warehouse.

## Contract

- Read explicit source/series selections from existing immutable Silver history
  inside one read-only transaction; never initialize or migrate a warehouse.
- An aware UTC cutoff selects only captures at or before that instant. Apply
  observation-date and provider-vintage bounds as well. Date-only provider
  vintages never establish exact publication time. Captured history, not current
  compact Silver, is authoritative. Missing/deleted states must not resurrect.
- Version 1 admits FRED only. Retain real-time window ends as evidence, without
  interpreting query-clipped FRED window ends as observation expiry. Other
  sources need a separately reviewed provider-validity adapter.
- Export latest observations, source URLs, calendar-day ages, status, captured
  input lineage and reproducible metrics. Yield changes use basis points;
  price returns use comparable observations. Spreads use the latest common date
  in both 22-observation calculation windows and percentage-rate units. Missing
  history and stale inputs remain explicit. Keep complete history upstream.
- Snapshot identity hashes the canonical complete packet. Identical inputs and
  cutoff yield identical bytes; publication is exclusive and retry-idempotent.
- The output is `ecomedallion.market-report.v1`, private/unverified. No provider
  request, model call, Slack send, scheduler activation or warehouse write occurs.
- Supply a separate checksum-verified consumer context with no calculation or
  ingestion dependency for downstream use. Production delivery remains an
  operator action; existing readiness thresholds and schedules stay intact.

## Plan and tasks

1. [x] Pure capture-time selection and 1/5/21-observation change metrics.
2. [x] SQLite/PostgreSQL read-only extraction, bounded configuration and CLI.
3. [x] Immutable publication, verified consumer context and operating guide.
4. [x] Offline revision/missingness/retry tests, regression suite and checkpoint.

## Structure, style and verification

Implementation: `src/fred_pipeline/report_snapshot.py`; configuration:
`config/report_snapshot.json`; tests: `tests/test_report_snapshot.py`.
Use the existing pure-Python style and standard library; optional psycopg is
loaded only for PostgreSQL execution. No runtime dependencies or schema changes.

Test: `python -m pytest tests/test_report_snapshot.py -q`
Regression: `python -m pytest`
CLI: `python -m fred_pipeline.report_snapshot --help`

Always preserve timing, units and lineage; never claim a backfill was captured
in the past. Explicitly defer live deployment, licensed intraday quotes, new
ETF-flow sources, alerts and new scheduling to their owning upstream pipelines.
