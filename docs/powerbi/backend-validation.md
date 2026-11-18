# Backend validation and automated report exports

Power BI is not required for this workflow. It validates the ten
[report input contracts](report-layouts.md), writes inspectable HTML/JSON, and
runs the existing Parquet exporters with the dedicated read-only identity.
Implementation contract: [Spec 020](../../specs/spec020/README.md).

## Run from the repository root

```bash
set -a
. ./worker.env
set +a

# Audit all ten reports. Exit 0 when ready, 1 when blocked.
python scripts/powerbi_exports/validate_reports.py

# Require every report ready, then publish checked exports.
python scripts/powerbi_exports/validate_reports.py --export-all

# Explicit investigation: attempt all exports, including unready datasets.
# Exit 2 denotes diagnostic mode, even when all ten snapshots were written.
python scripts/powerbi_exports/validate_reports.py --export-all --diagnostic
```

The CLI prints the validation run ID and HTML path. Open `index.html` in any
browser, or inspect `summary.json`, under
`data/powerbi_validation/<validation-run>/`. The page shows every report, table,
row count, key/freshness findings, bounded samples, export outcome and artifact
run ID. No external scripts, hosting or Power BI license are needed. This
summary is backend evidence; it does not certify report visuals or a gateway.

The existing per-report scripts now perform checked exports too. For example:

```bash
python scripts/powerbi_exports/export_credit_conditions.py
python scripts/powerbi_exports/export_prime_factor_residual.py --diagnostic
```

A manual per-report export gates only that report. Automatic fan-out and the
normal all-report command gate the full suite. The legacy full-model exporter
retains its original behavior; the new automation always uses checked delivery.

## What the checks mean

- **Schema:** explicit projected columns, order and compatible PostgreSQL types.
  Legacy text dates and integer booleans are accepted. Full streaming extraction
  still checks every value through the typed Parquet conversion.
- **Rows:** exact counts against configurable minimum/maximum bounds. Empty
  data remains a failure unless the policy explicitly allows the row count;
  missing dates can still independently fail freshness.
- **Keys:** the combinations in [the schema map](source-and-schema.md) must be
  unique within one table/snapshot. Dates and integer keys are normalized before
  grouping. Record duplicate groups, excess rows and null/blank key rows
  separately. Repeated dates across tickers/windows are valid. FEDWIRE is
  filtered before its counts and key checks.
- **Freshness:** report min/max dates plus entity/window/feature latest-date
  coverage. A dataset-wide old date fails. Stale groups fail when configured
  strict; historical equity entities warn by default because delisted history
  is valid data. Warnings remain visible and never imply every entity is current.
  Calendar dimensions must contain the as-of date exactly once, as well as span it.
- **Identity/source:** a read-only transaction and non-elevated login with no
  persistent write or schema-creation grants. Automated runs must match the
  actual Gold endpoint,
  server/database fingerprint and successful run evidence. Provider exceptions
  become safe error classes; a failed query is never reported as zero duplicates.

## Configure policy and output

[config/powerbi_readiness.yml](../../config/powerbi_readiness.yml) owns the policy.
For example, to make stale equity entities a hard failure:

```yaml
version: 1
timezone: America/New_York
statement_timeout_seconds: 120
defaults:
  min_rows: 1
  max_age_days: 7
  future_tolerance_days: 1
  require_all_groups: false
tables:
  FactEquityReturns:
    max_age_days: 7
    require_all_groups: true
```

The shipped policy uses daily/weekly limits of 7–14 days, holdings 45 days,
monthly factor/recession/research outputs 75 days, and audit/check timestamps
2 days. Group strictness is explicit per alias. These are configurable delivery
policies, not a claim that every provider follows the same release calendar.
`max_rows` is optional. Unknown aliases/keys and invalid bounds fail closed.
`--as-of YYYY-MM-DD` supports reproducible historical investigations; automated
jobs always use the current configured market date.

Protected worker variables can select a different policy and summary root:

```dotenv
FRED_POWERBI_READINESS_CONFIG='/absolute/project/path/config/powerbi_readiness.yml'
FRED_POWERBI_VALIDATION_DIR='/absolute/project/path/data/powerbi_validation'
```

DSNs and destinations still come from `worker.env` and the export profile;
see [worker setup](report-exports.md). No DSN, arbitrary path or SQL is accepted
in Dagster launch input. Keep the validation directory private: it contains
internal coverage details and bounded business-key samples.

## Publication versus diagnostic data

The suite audit scans each shared alias once per credential group in one
read-only repeatable-read snapshot. Every checked export validates again inside
its own extraction transaction, so an earlier green preflight cannot certify
subsequently changed data. Each published directory includes `readiness.json`
and a manifest containing its validation evidence and source trigger ID.

A failed check prevents normal publication and preserves accepted `latest.json`.
Explicit diagnostic snapshots are labelled and stored at:

```text
<destination>/diagnostics/<report-id>/<artifact-run-id>/
```

Diagnostics never advance accepted pointers. Schema, source, conversion and
identity errors can still prevent a diagnostic snapshot; the suite continues
attempting the other reports and records each failure. Different report jobs
use independent snapshots. `source_gold_run_id` identifies the triggering Gold
run; a later completed Gold build can be visible to a downstream snapshot.
Review the per-artifact run IDs, validation dates and timestamps for comparisons.

## Dagster chain

The catalog adds `powerbi_readiness_job` and two status sensors:

1. `gold_to_powerbi_readiness` watches successful `macro_pipeline_job` and
   `gold_rebuild_job` runs. It requires durable successful PostgreSQL Gold
   evidence and a source fingerprint. Dry runs, skipped/failed Gold, failed
   source jobs and other backends do not request readiness. A successful no-op
   Gold build can still trigger a fresh audit.
2. `readiness_to_powerbi_exports` watches successful all-report readiness. It
   verifies the source Gold run again, then requests the ten existing export
   jobs with source/readiness IDs and the same target fingerprint. A failed
   readiness job requests no exports. Each export rechecks its own data.

Run keys are deterministic per upstream run/report, preventing duplicate sensor
requests on repeated evaluation. The sensors monitor only these upstream jobs,
so export completions cannot create a loop. Manual provenance claims are also
checked against the Dagster instance before a workload executes.

Sensors ship stopped. Enable them explicitly in the intended local deployment
under **Automation → Sensors**, after reloading its code location. Activation
starts with future events; it does not backfill historical Gold runs. The
existing ECB schedules remain independently stopped. Readiness and export jobs
share `powerbi_export` (limit one with the example instance), while warehouse
writers retain their existing separate pool.

Manual audit through Dagster:

```bash
python -m dagster job execute -m fred_pipeline.orchestration.definitions -a defs \
  -j powerbi_readiness_job -c resources/dagster/jobs/powerbi_readiness_job.yaml
```

A failed readiness run still writes its readable summary; inspect
`summary_directory` in the run output/observation. Worker export outcomes update
that same validation summary through atomic result files. Pending jobs remain
pending, not successful. An orphan `.summary.lock` after a terminated process
requires verifying its PID is no longer active before removal and summary recovery.

## Initial development findings

The first all-input audit found no duplicate/null business keys, but six reports
failed readiness, two warned about historical entities and two passed cleanly.
The failures were stale benchmark/research groups, factor outputs ending in
December 2023 and empty staleness metadata. These findings were preserved;
thresholds were not relaxed to obtain a green result.

All ten diagnostic exports succeeded with `powerbi_export_ro`: 48 typed files,
47,906,137 rows, approximately 746.6 MiB. The artifact verification compared
Parquet footer schemas/counts against manifests and same-snapshot validation.
Accepted pointers were preserved. This evidence does not make the unready
inputs publishable; resolve their source/coverage issues before normal fan-out.

Local rollout verified both sensors running with healthy daemon heartbeats and
the three ECB schedules still stopped. An actual queued readiness worker failed
on the documented data findings, wrote its HTML/JSON summary, and produced zero
export runs or materializations. The successful Gold-to-readiness-to-ten-jobs
path is covered using real Dagster run-event contexts; it has not been forced
through production data that fails the readiness policy.
