# Spec 019: Per-report Power BI exports

## Objective and scope

Deliver each of the ten [report guides](../../docs/powerbi/reports/) from
PostgreSQL as typed, compressed Parquet. Provide a thin executable per report in
`scripts/powerbi_exports/` and a matching independent Dagster job. The registry
in `src/fred_pipeline/powerbi_reports.py` defines report IDs, script/job names
and exact table subsets; the shared projections remain the existing model
contracts. Preserve the legacy all-model exporter and its CLI.

## Configuration and publication contract

`config/powerbi_exports.yml` defines named destinations through environment
variable names, defaults, and optional per-report overrides. Invocations
require one or more distinct, non-overlapping absolute destination directories.
There is no fixed maximum. Each destination receives `<root>/<report-id>/`.
Per-report `destination_ids`, `batch_size` and `dsn_env` override defaults;
lists replace defaults. CLI `--output-dir` may repeat and replaces configured
destinations. CLI batch/DSN environment flags override configuration. Missing
environment variables, unknown report/destination IDs, unknown configuration
keys, empty lists and invalid batch sizes fail before extraction. Dagster only
accepts destination IDs and batch size; its server chooses the config file via
`FRED_POWERBI_EXPORT_CONFIG` (default `config/powerbi_exports.yml`). Secrets
are resolved at execution, never on definition import.

Read each report in one read-only repeatable-read transaction using bounded
server-side cursor batches. Preserve explicit types, nulls, typed empty files
and the FEDWIRE-only calendar filter. Export only the report's documented
inputs, with a manifest recording report ID, run ID, export UTC, source,
column names, row counts and SHA-256 checksums. Empty tables are delivery-valid;
they do not establish desk readiness or data freshness.

Extract once into temporary local storage, copy identical artifacts into
hidden destination-local staging directories, and verify checksums before
promoting any version. Publish immutable version directories and atomically
replace each report's `latest.json` on that filesystem. Hold exclusive report
locks in all destinations during extraction and publication, acquired in
sorted path order. Contending invocations fail without moving pointers. An
unclean process termination can leave locks; operators must verify no process
owns them before removing them.

All destinations are required. Extraction, copy or validation failure leaves
all previous pointers intact. Multiple filesystems cannot commit atomically:
a later pointer failure may leave some advanced pointers; fail the job, retain
complete published versions, report destination states, failure phase and exception class without provider
messages, and do not trigger a
Power BI refresh. A rerun exports a fresh snapshot; it is not a replay of the
failed snapshot. Existing complete snapshots are never deleted automatically.
No claim is made that independent report jobs share a database snapshot. Use
the legacy full-model exporter when a common snapshot across reports is needed.

## Dagster and operating order

Register one job per script using the existing JobSpec/runtime mechanism and
`powerbi_export` concurrency pool. Bind report ID in the job definition, not
launch input. Emit a report-specific materialization only after every required
destination succeeds; failures must not emit success materializations or expose
DSNs. Provide flat YAML launch examples for all ten jobs. Imports perform no
filesystem configuration reads, connections or writes.

Run macro ingestion/FOMC and Gold first, check Gold success and readiness, then
run selected exports, then pin Power BI `pExportRunDir` to the complete version
and refresh. Current reports use no ECB security-level tables and require no
ECB job dependency. The data reliability report remains independently runnable
for diagnosis after ingestion failures. Job registration does not schedule or
activate automatic refreshes. No Power BI API calls, schema changes, retention
service or new dependencies are included.

## Commands and structure

```bash
python -m pip install -e '.[powerbi-export,dagster,dev]'
python scripts/powerbi_exports/export_daily_desk_brief.py --help
python scripts/powerbi_exports/export_daily_desk_brief.py --output-dir /srv/powerbi/primary --output-dir /srv/powerbi/mirror
python -m pytest tests/test_powerbi_parquet_export.py tests/test_powerbi_report_exports.py tests/test_dagster_jobs.py
python -m pytest
```

Shared typed extraction lives in `src/fred_pipeline/powerbi_parquet.py`;
configuration, report registry, fan-out and CLI in `powerbi_reports.py`.
Use existing Python typing/style and lazy optional dependency imports. Thin
wrappers call `main("01-daily-desk-brief")`; they contain no SQL or export logic.
Tests use real Parquet files and filesystem publication with controlled source
connections, plus Dagster in-process execution. A live PostgreSQL proof is
separate evidence from isolated tests.

## Acceptance and boundaries

- All ten guides match exported aliases, column order and SQL source contracts.
- One, two and five destinations receive identical complete snapshots; invalid
  configuration and overlap fail before work; report output namespaces isolate.
- Typed batched and empty outputs, source failure, copy failure, pointer failure,
  contention and lock cleanup preserve the publication contract above.
- All ten jobs load inertly and execute their bound report; failed exports fail
  the Dagster run without a success materialization.
- Existing exporter and full repository tests continue to pass.
- Always validate inputs, protect credentials, retain prior versions and document
  limitations. Ask before expanding to new backends or publishing to Power BI
  Service. Never mutate warehouse data or edit vendored files.

No unresolved scope questions. Destination paths and deployment activation are
operator configuration, not repository defaults.

CI runs the export/Dagster tests with optional dependencies on Linux and in the
existing Windows native-import job. Local macOS evidence does not certify
Windows DLL loading; the remote Windows job supplies that verification.

## Verification evidence

Local macOS verification: 2,159 full-suite tests passed with 20 optional skips;
54 focused checks and all repository hooks passed. All 22 distinct PostgreSQL
projections resolved against the development warehouse. Funding/liquidity and
Dagster prime-financing live exports each published the same snapshot to two
temporary destinations. The live Dagster export emitted one report-specific
materialization. These checks establish development delivery behavior; worker
paths, production gateways, Windows native loading and rollout remain distinct
operator/CI checks. See the [implementation record](../../tasks/powerbi_report_exports.md).
