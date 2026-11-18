# Spec 020: Report readiness and automated backend delivery

## Objective and implementation order

Validate all ten report datasets and deliver them without Power BI. Preserve
Spec 019's explicit projections, read-only transactions and multi-destination
publication. The user authorized implementation of all four parts together.

| Module | Responsibility | Depends on |
| --- | --- | --- |
| readiness | Schema, count, key and freshness contracts for 22 shared inputs | Spec 019 |
| checked-export | Validate inside the extraction snapshot before publication | readiness |
| orchestration | Successful PostgreSQL Gold → readiness → ten export jobs | checked-export |
| summary | Human-readable HTML and inspectable JSON for every outcome | readiness, checked-export |

Build order: readiness → checked exports and summaries → Dagster automation →
real all-report run. See [the task checklist](../../tasks/powerbi_backend_readiness.md).

## Contracts

- Business keys match the [schema map](../../docs/powerbi/source-and-schema.md).
  Keys are checked after logical date/integer normalization; null/empty keys
  fail separately. FEDWIRE is filtered before all statistics.
- Validate explicit projected columns and compatible PostgreSQL types. Legacy
  text dates/integer booleans remain supported, with actual value conversion
  validated during Parquet extraction. Missing columns, unsupported types and
  failed queries fail closed; never report query failure as zero duplicates.
- Record exact rows, duplicate groups/excess rows, null-key rows, min/max dates,
  per-entity latest dates, stale/future group counts and bounded samples. Never
  include provider exception messages, DSNs or passwords in summaries.
- Policy lives in `config/powerbi_readiness.yml`, overrideable by the server-side
  `FRED_POWERBI_READINESS_CONFIG`. Configure row bounds and age limits by alias.
  Defaults: 7–14 days for daily/weekly inputs, 45 days for holdings, 75 days for
  monthly model/research outputs. Audit timestamps use 2 days. Calendar
  dimensions must contain the as-of date exactly once and span it. Historical
  equity entities may remain
  in valid history: stale entities warn unless `require_all_groups` is enabled;
  the latest dataset date must still pass. Daily configured reference groups
  use strict entity freshness. Warnings remain visible and do not equal failure.
- Reference date uses the configured timezone (America/New_York by default),
  with an explicit CLI as-of override for reproducible investigations. Future
  observation tolerance is one day; calendar coverage is checked separately.
- Readiness uses a read-only repeatable-read snapshot and bounded SQL timeouts.
  Shared aliases are scanned once per database credential group in suite audits.
  A checked export revalidates within its own extraction transaction, preventing
  a separate preflight from certifying subsequently changed data.
- Require a non-elevated read-only identity for validation/checked exports.
  Reject persistent write/schema-create grants. Capture an opaque configured
  endpoint/server/database fingerprint and match automated validation
  to the actual PostgreSQL Gold source. Ingestion credentials are unchanged.

## Publication and diagnosis

Normal checked exports block publication if readiness fails. The all-report
normal runner requires every report ready before exports start. Domain failures
are visible as failed Dagster runs and readable summaries, with previous pointers
preserved. Current manual low-level export APIs remain compatible.

An explicit diagnostic export mode attempts all ten even when data is unready,
writing labelled snapshots under `<root>/diagnostics/<report>/<run>/`. It never
advances accepted `latest.json`. Schema/conversion/source failures still fail;
never fabricate unavailable rows or relax policy to obtain a green run.

Write `summary.json` and a standalone, escaped `index.html` under a unique run
in `data/powerbi_validation/` (server override `FRED_POWERBI_VALIDATION_DIR`). Show
all reports, policy/as-of, database identity, each table's checks, export outcomes,
and source/readiness run IDs. Atomic result files support downstream job updates;
missing exports remain pending, never successful. A failed or diagnostic run
must be clearly distinguished from ready/published delivery. No Power BI license,
service or gateway is required.

## Dagster

Add `powerbi_readiness_job` and two stopped-by-default status sensors. Explicit
local rollout activates them after verification. Existing ECB schedules stay
stopped. Sensors use actual successful run output metadata, not job names alone:

1. Successful macro or Gold rebuild with durable successful PostgreSQL Gold
   evidence and a source fingerprint requests one readiness run per source run.
   Dry runs, missing/skipped/failed Gold and non-PostgreSQL sources do not trigger.
2. Successful all-report readiness requests the ten existing report export jobs.
   Carry source Gold/readiness IDs and fingerprint; use deterministic run keys.
   A failed readiness run emits no export requests. Each export rechecks data.

Prevent loops by monitoring only the intended upstream jobs. Definitions import
must remain inert. Paths and secrets remain server-side; launch schemas accept
only bounded options and safe IDs/fingerprints. Enable on the running local
Dagster instance after tests; no backfill of historical success events or
unsolicited macro ingestion is required.

## Commands, structure and tests

```bash
python scripts/powerbi_exports/validate_reports.py
python scripts/powerbi_exports/validate_reports.py --export-all
python scripts/powerbi_exports/validate_reports.py --export-all --diagnostic
python -m pytest tests/test_powerbi_readiness.py tests/test_powerbi_automation.py
python -m pytest
```

Use `src/fred_pipeline/powerbi_readiness.py` for contracts/policy/SQL and
`powerbi_delivery.py` for checked delivery and HTML/JSON. Sensor wiring lives in
`orchestration/powerbi_automation.py`. Thin CLI wrappers contain no SQL. Follow
existing type hints, pytest conventions and lazy optional dependency imports.

Test each failure independently, especially duplicate/null keys, stale/future
entities, calendar coverage, unsupported schemas, privilege/query failures,
snapshot consistency, unchanged previous pointers and diagnostic isolation.
Exercise sensors with real Dagster contexts and recorded run events, including
wrong-source/no-Gold/idempotent cases. Verify HTML escaping, pending/failed
outcomes, all ten bindings and source lineage. Then run all ten exports with
the dedicated read-only login and preserve honest findings in the summary.

Always preserve historical handoff entries, credentials, prior snapshots and
source data. No new dependencies, warehouse migrations, source-data repairs,
Power BI artifacts or arbitrary SQL/config paths in launch input. Source-data
issues discovered during validation are reported, not silently repaired.
