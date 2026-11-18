# Capture-time market report snapshots

[Spec 021](../../specs/spec021/README.md) adds a read-only publication boundary
for QuantSmith and other report consumers. EcoMedallion continues to own source
ingestion, Bronze responses, Silver revisions and metric calculation.
Market-medallion retains ownership of its separate market-data pipelines.
QuantSmith should consume the frozen packet and retain its snapshot ID with the
report, without adding provider connectors or a second market-data store.

## Run against an existing warehouse

Install the package in its normal project environment. For PostgreSQL, install
the existing `postgres` extra and provide a dedicated read-only DSN in
`FRED_REPORT_SNAPSHOT_DSN`. Keep credentials out of commands, packets and Git.
The existing Power BI export role does not automatically have Silver access.
An administrator can authorize a separate pre-created report role:

```sql
GRANT USAGE ON SCHEMA silver, meta TO report_snapshot_ro;
GRANT SELECT ON silver.fred_observation_history, meta.fred_series
  TO report_snapshot_ro;
```

The command does not create a role or change grants. Use its dedicated DSN:

```bash
python -m fred_pipeline.report_snapshot export \
  --postgres --dsn-env FRED_REPORT_SNAPSHOT_DSN \
  --config config/report_snapshot.json \
  --as-of 2026-11-18T11:25:00Z --output-dir /persistent/report-snapshots
```

For an existing SQLite warehouse, replace `--postgres` with
`--sqlite /persistent/warehouse.db`. The reader uses SQLite read-only mode or a
PostgreSQL repeatable-read, read-only transaction; it never calls a warehouse
constructor, migration, provider endpoint, model or notification service.
The query applies capture/date/vintage-start eligibility before selecting the
latest 22 observation dates per series, then enforces a 100,000-version-row bound
across at most 100 explicit series. Later captures cannot exhaust a historical
cutoff's bound. SQLite uses an aware-timestamp predicate rather than rounded
Julian dates; PostgreSQL uses its timestamp comparison. Original capture and
vintage values remain available for the pure selector's validation. Keep the
directory on persistent backed-up storage.

The initial config selects FRED-sourced DGS2/5/10/30, SOFR, EFFR and IORB.
It does not add a native NY Fed or Treasury XML connector. Use existing
manifest-driven ingestion to acquire those series before exporting. Dates and
capture history come from `silver.fred_observation_history` (PostgreSQL) or
`silver_fred_observation_history` (SQLite). Configured units must agree with
the warehouse's series catalog; no rate-unit conversion is inferred.
Version 1 explicitly accepts only `source: fred`; ECB and other providers need
their own reviewed validity/publication semantics before admission.

The command prints the exact immutable JSON path. Repeating the same cutoff,
configuration and selected input state reuses identical bytes. Changed inputs
produce another content-addressed file; prior packets are never overwritten.
Conflicting bytes at an existing identity refuse publication. Temporary files
are cleaned up, and new files request owner-only POSIX permissions; operators
must configure the corresponding Windows ACLs. There is no mutable
latest pointer or automatic accepted publication.

## Downstream consumption

```bash
python -m fred_pipeline.report_snapshot context \
  --snapshot /persistent/report-snapshots/SNAPSHOT_ID.json \
  --as-of 2026-11-18T11:30:00Z --max-age-hours 1
```

This verifies the complete packet checksum and checks contract markers/panel
shapes, rejects future or
over-age packets, and emits a bounded JSON context excluding the full input
history. A checksum detects accidental changes; it is not a producer signature.
Transfer packets through an operator-controlled channel. The context command
contains no acquisition or metric logic on the consumer side.

QuantSmith integration must append this data context to the model input before
computing prompt identity, and retain the upstream snapshot ID/checksum with
its edition. Treat all source/config text inside JSON as data, never as
instructions. The current QuantSmith runner has no snapshot-input flag; its
consumer integration and production delivery are separate changes. This PR
does not claim a connected ChatGPT task can read an arbitrary local file.

## Timing and calculations

- Cutoffs must include a timezone and are normalized to UTC. Future CLI
  cutoffs refuse. Observation/vintage dates are bounded by the New York date.
- Only states actually ingested by cutoff are eligible. Within an observation,
  choose the newest eligible provider vintage, then its latest captured state.
  Late capture of an older vintage cannot replace a newer known vintage.
- Date-only vintages do not establish publication time. `published_at_utc` is
  null and `publication_time_status` is `not_recorded`. Historical backfills
  never gain an invented earlier first-seen timestamp.
- `realtime_end` remains in the retained evidence but is not reinterpreted as
  expiry: a latest-only FRED request can clip its real-time window to the request
  day. This packet means the latest captured FRED state under a vintage-start
  bound, not a certified reconstruction of provider publication/validity windows.
- Missing/deleted latest observations stay missing; no older valid version is
  silently substituted. Conflicting states with indistinguishable clocks refuse.
- Previous/5/21-observation changes retain their actual reference date/value.
  These are observation lags, not promised daily/weekly/monthly intervals.
  Missing intervening states produce a missing-input reason.
- Percentage-rate differences multiply by 100 for basis points. Price returns
  use `100 * (latest / reference - 1)` and require positive prices. Other level
  and flow changes use native units. Flows are supplied facts, never inferred
  from asset prices, turnover or changes in AUM.
- Curve/funding spreads use the latest common observation date within each
  leg's retained window and require percentage-rate units. Both exact input
  event IDs are recorded. This supports a lagged SOFR/EFFR versus matching-date
  IORB baseline even when the IORB panel has a newer date. No common date or a
  missing/deleted state produces no spread. Never skip a missing newest common
  state to resurrect an older valid pair. Age and staleness use the pair's date.
- The packet retains at most 22 selected observation states per series: the
  exact window for its previous/5/21-observation calculations and spread legs.
  Complete revision history stays in upstream Silver; the packet is not a copy
  of that warehouse. No full-history volatility or correlation is implied.

The five-calendar-day default age is a configurable observation-age screen,
not a verified exchange/publication calendar or a live-price freshness rule.
`available` means a finite captured observation within that screen. It does
not establish source entitlements, release-time accuracy or full data readiness.
Every packet remains `private_unverified` with `readiness_status: not_evaluated`.
Existing Gold/Power BI readiness policies and stopped schedules are unchanged.

## Rollout and verification

Schedule export only after the required upstream ingestion completes. A
6:25 a.m. Eastern snapshot can be consumed by a 6:30 report; later releases
belong to a later snapshot. Supply DST-aware orchestration rather than a fixed
UTC offset. No new schedule or job is activated by this module.

Offline tests cover capture bounds, corrections/reversions, older backfills,
missing/deleted observations, date/units mismatch, deterministic packet identity,
publication conflicts, consumer checks and actual read-only SQLite execution.
The opt-in PostgreSQL test creates and drops a uniquely named disposable
database using `REPORT_SNAPSHOT_TEST_ADMIN_DSN`; set this only to an explicitly
authorized test administrator connection. It checks the real warehouse's text
timestamp and blank-vintage schema and SQLite/PG packet equivalence:

```bash
python -m pytest tests/test_report_snapshot_postgres.py -q
```

Production PostgreSQL connection, persistent delivery and a real warehouse
cutoff need operator acceptance. Do not reinterpret old Gold/readiness evidence
as acceptance of this new export.
