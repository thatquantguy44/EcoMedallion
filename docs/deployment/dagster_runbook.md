# Dagster Development Runtime

Last verified: 2026-11-13

Dagster is optional. Seven manual jobs now use existing library workloads with
independent validated configuration. Three ECB schedules are defined and ship
stopped. Production deployment, cutover, crash-alert deduplication, missed-tick
recovery and independent host monitoring remain outstanding. The complete
operating requirements are in [Spec 016](../../specs/spec016/SPEC-dagster-integration.md).

## Install the pinned Python 3.12 runtime

From the repository root, in a development virtual environment:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e '.[postgres,dagster,dev]' \
  -c requirements-dagster.lock.txt
.venv/bin/python -m pip check
.venv/bin/python -m fred_pipeline --help
.venv/bin/dagster --version
.venv/bin/dagster-webserver --version
```

Reuse an existing Python 3.12 environment rather than replacing it. The
constraints record the full resolved package set for this extra combination;
installing the core package alone does not install Dagster. Deployments must
use their own protected configuration and credentials. The CLI checks above do
not open a warehouse or contact a data provider.

## Configure a development instance

Run from the repository root. Keep the existing pipeline/warehouse configuration
and source credentials in the worker environment; launch YAML contains no DSNs,
API keys, arbitrary paths or shell commands.

```bash
export DAGSTER_HOME="$PWD/.dagster"
mkdir -p "$DAGSTER_HOME"
cp resources/dagster/dagster.yaml "$DAGSTER_HOME/dagster.yaml"
.venv/bin/dagster job list -m fred_pipeline.orchestration.definitions -a defs
.venv/bin/dagster dev -m fred_pipeline.orchestration.definitions -a defs --host 127.0.0.1
```

The example instance sets each concurrency pool to one. Main, Gold rebuild,
metadata reconciliation and FOMC refresh share `warehouse_writer`; ECB polling
uses `ecb_writer`. This conservatively serializes those jobs across destinations.
Health jobs can run independently. These pools require the configured instance
and queued launcher; direct CLI/in-process executions must be serialized by the
operator. Existing main CLI/systemd writers also require operational exclusion.

The opt-in `macro_daily` schedule defaults to 07:00 America/New_York every day,
uses the development PostgreSQL macro job with Gold and due gating, and is
stopped by default. Once enabled, four stopped-by-default sensors implement its follow-up: successful
macro triggers persisted funding-series reconciliation, then success or failure
of that reconciliation triggers health; macro failure triggers health directly.
Only runs bearing the scheduler's tag initiate this chain. Cancellation, daemon
outage, missed ticks, long-running queued jobs and independent outage alerting
are not resolved by these sensors. Existing writer pools apply only inside the
same configured Dagster instance; direct CLI or other instances need separate
operator exclusion. Starting a daemon can resume previously enabled sensors.

To customize cadence, timezone, environment, backend or funding series, copy
[the example](../../resources/dagster/examples/custom_macro_definitions.py)
outside the checkout, edit the non-secret settings, and load that file as the
code location instead of the default module. Keep credentials and protected
paths in the worker environment. All schedules and sensors still start stopped
in a new instance. Existing instigator states can persist across code reloads.

The ECB PostgreSQL session lock additionally protects shared polling, direct
release ingestion, live archive promotion and warehouse initialization across
entry points. A Dagster contender reports `busy` without source access. ECB
Dagster execution opens an already initialized PostgreSQL schema without DDL;
provision it using the existing warehouse setup before polling. Local SQLite
remains a development option and retains its existing locking semantics.

## Standalone macOS runtime location

Choose a runtime directory outside protected Documents, Desktop and Downloads.
The location is an operator argument, not a repository constant. Starting from a
clean reviewed checkout with the existing development virtual environment and
protected configuration, for example:

```sh
python3 resources/dagster/macos/provision_runtime.py --source "$PWD" \
  --target "$HOME/Services/EcoMedallion"
```

The command refuses an existing target or dirty checkout; it copies tracked
files, local configuration, and the Python environment into a private directory,
rebases source-root references in worker environment files and executable
entrypoints, and creates a **new** Dagster home with stopped schedules. It does
not copy ignored `data` or old run history, change the business database or
start services. It duplicates protected configuration, so keep the runtime
private and remove it securely when no longer needed. Review any local absolute
paths outside the original checkout, other venv links and deployment-specific
inputs before use; copies do not automatically update when the source changes.
Select exactly one active Dagster instance and drain or disable other writers.
Moving run history requires a separately tested migration.

## macOS development supervision preparation

The optional user launch-agent generator writes two plist files to a chosen
private directory; it does not install or start them. Run it with your own
paths (never use it as a production deployment procedure):

```sh
.venv/bin/python resources/dagster/macos/generate_launch_agents.py \
  --root "$PWD" --dagster-home "$PWD/.dagster" --out /private/tmp/eco-agents --port 3000
```

The generated daemon and loopback-only webserver use the existing `worker.env`
if present; the plist contains paths but no credential values. Customize the
code location by setting `DAGSTER_CODE_FILE` in the protected worker environment.
Before installing or starting, inspect existing instigator states and ensure no
second daemon, CLI writer or other scheduler targets the warehouse. Keep ECB
schedules stopped; paused/running state persists separately from code defaults.
User launch agents run only in the logged-in user session and do not guarantee
a run while the Mac sleeps or is powered off. Independent missed-run/outage
monitoring and recovery still need to be qualified. Generated logs under the
Dagster home are operationally sensitive; protect and rotate them.

### Optional local missed-run notice

Generate a separate user launch agent with an operator-selected runtime root,
time zone, deadline hour and polling interval:

```sh
python3 resources/dagster/macos/generate_monitor_agent.py --root "$PWD" \
  --output /private/tmp/org.ecomedallion.dagster.monitor.plist \
  --zone America/New_York --deadline-hour 10 --interval 1800
```

The checker reads the local Dagster run ledger and records a private status
file; it uses a local macOS notification for missing, failed or incomplete
scheduled macro/reconciliation/health evidence after the deadline. A still
running job is reported as in progress. The agent must be installed separately,
and notification visibility depends on macOS permissions. It cannot detect or
notify during sleep, logout, power loss or a stopped monitor, so it is not an
independent off-host alert. If changing the macro cadence, update the monitor's
time zone and deadline to match and verify its daily-calendar assumptions.
Set `--not-before YYYY-MM-DD` to the first expected scheduled day when enabling
midday, so the monitor does not report a run that predates activation as missed.

## Per-report Power BI jobs

Ten additional `powerbi_*_export_job` definitions export report-specific Parquet
to one or more configured destinations. Follow the [export runbook](../powerbi/report-exports.md)
for setup, the complete job catalog, configuration and failure recovery. Install
the `powerbi-export` extra in the worker and reload the code location. Jobs use
the separate `powerbi_export` pool with the instance default limit of one.
Run them after verified Gold completion, before pinning and refreshing Power BI;
the [backend readiness sensors](../powerbi/backend-validation.md#dagster-chain)
provide the explicit Gold-to-export dependency when activated. No export
cron schedule or Power BI Service refresh is added. Server-side
`FRED_POWERBI_EXPORT_CONFIG` chooses the export configuration.

## Jobs and launch files

Each YAML is the job's **flat launch configuration**: select the job in Launchpad
and paste its YAML, or pass it with `-c`. Defaults apply when fields are omitted.

| Job | Purpose | Example launch file |
| --- | --- | --- |
| `macro_pipeline_job` | Main Bronze/Silver/Gold run; FOMC refresh on, ECB separate | [dev](../../resources/dagster/jobs/macro_pipeline_job.dev.yaml), [PostgreSQL](../../resources/dagster/jobs/macro_pipeline_job.postgres.yaml), [local](../../resources/dagster/jobs/macro_pipeline_job.local.yaml) |
| `ecb_eligible_assets_job` | Automatic missed-release discovery and oldest-first signed ECB eligible-assets ingestion | [PostgreSQL](../../resources/dagster/jobs/ecb_eligible_assets_job.postgres.yaml) |
| `ecb_eligible_assets_health_job` | Accepted-release, signature evidence, counts, history, coverage and source-no-op checks | [PostgreSQL](../../resources/dagster/jobs/ecb_eligible_assets_health_job.postgres.yaml) |
| `warehouse_health_job` | All-source stored staleness/missingness, capture age, latest-run DQ and required Gold evidence | [PostgreSQL](../../resources/dagster/jobs/warehouse_health_job.postgres.yaml) |
| `gold_rebuild_job` | Rebuild persisted inputs, with offline FOMC validation | [PostgreSQL](../../resources/dagster/jobs/gold_rebuild_job.postgres.yaml) |
| `metadata_reconciliation_job` | FRED catalog metadata drift plus all-source stored staleness; persistence opt-in | [PostgreSQL](../../resources/dagster/jobs/metadata_reconciliation_job.postgres.yaml) |
| `fomc_refresh_job` | Independently refresh and assess the FOMC calendar | [dev](../../resources/dagster/jobs/fomc_refresh_job.dev.yaml) |

```bash
# Daily routine step 1: macro observations, FOMC refresh before Gold, no ECB poll.
# Same core workload as `python -m fred_pipeline run --env dev --no-ecb-assets`.
# The repository's dev warehouse configuration already selects PostgreSQL.
.venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs \
  -j macro_pipeline_job -c resources/dagster/jobs/macro_pipeline_job.dev.yaml

# Require PostgreSQL explicitly, with no fallback to another backend.
.venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs \
  -j macro_pipeline_job -c resources/dagster/jobs/macro_pipeline_job.postgres.yaml

# Daily routine step 2: independent ECB catch-up; keep allow_gap: false.
.venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs \
  -j ecb_eligible_assets_job -c resources/dagster/jobs/ecb_eligible_assets_job.postgres.yaml

.venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs \
  -j fomc_refresh_job -c resources/dagster/jobs/fomc_refresh_job.dev.yaml
```

The first two macro commands above are alternatives. Run one macro job and the
ECB job for the usual routine. These jobs have no cross-job dependency: ECB can
still run after a macro failure and an ECB retry does not rebuild macro Gold.
The separate FOMC-only job is optional maintenance; the default macro job
already refreshes FOMC before Gold. Each job reports its own domain failures.
ECB discovery recovers releases missing from the finite RSS feed, then ingests
every recovered release through signatures, XML/CSV parity and reconciliation
oldest-first. Invalid intermediate releases quarantine and stop advancement;
previously accepted releases remain committed. See the
[ECB runbook](ecb_eligible_assets_runbook.md#recover-releases-missing-from-rss).

Main configuration supports series/source/excluded-source lists, incremental or
`full` extraction, due-date skipping, optional Gold, FOMC refresh, explicit dry
runs and bounded extraction/rate tuning. Production dry runs are rejected.
`backend: configured` resolves the environment's primary backend; explicit
`postgres` or `local` chooses that configured profile. Jobs never use fallback
backends. Production main overrides must match the configured primary backend;
production ECB requires its configured authoritative PostgreSQL backend.

Server-side configuration remains separate:

| Environment variable | Setting |
| --- | --- |
| `FRED_CONFIG_FILE` | Protected pipeline/network/source configuration |
| `FRED_WAREHOUSE_CONFIG` | Warehouse profiles; defaults to `config/warehouse.yml` |
| `FRED_DAGSTER_MANIFESTS` | Manifest file/directory; defaults to `manifests` |
| `FRED_FOMC_CONFIG_FILE` | Calendar shared by refresh and Gold; defaults to `config/fomc.yml` |
| `FRED_ALERTING_FILE` | Existing main/ECB business alert policies and profiles |
| Existing provider/DSN variables | Credentials resolved by existing pipeline/warehouse code |

For a writable deployed calendar, set `FRED_FOMC_CONFIG_FILE` to a protected
runtime copy. Refresh adds dates atomically, preserves configured dates missing
upstream, and creates no commits or PRs. `refresh: false` on the standalone job
performs only the offline check. Gold-only execution always uses an offline
check. Failed/partial refreshes fail the job and retain the existing calendar.

Jobs emit coarse asset observations and materialize only actual successful Gold
refreshes, committed ECB releases, or changed FOMC calendars. Accepted ECB
commits remain visible if a later release or health assessment fails. Partial
pipeline outcomes fail Dagster while preserving domain status. Whole-job retries
are disabled. Existing main/ECB notifications remain in their library paths;
maintenance outcomes are available in Dagster metadata. A crash failure sensor,
maintenance email policy integration and native UI asset-check definitions remain
production follow-up work.

### Funding freshness and manual recovery

The development macro schedule `macro_daily` is defined for 07:00
America/New_York daily, and ships stopped. Its fixed target is the development
PostgreSQL macro job with incremental ingestion, due gating, FOMC refresh and
Gold enabled. It does not poll ECB. A stopped schedule is not unattended
operation: configure and verify the supervised runtime, independent monitoring,
follow-up reconciliation and health, and writer exclusion before activation.
An ingestion-only command can advance Silver while leaving the funding tape
and calendars unchanged. Check both layers and the successful Gold event;
series-level ingestion success does not establish Gold freshness.

For PostgreSQL maintenance in this checkout, use `gold_rebuild_job` and
`metadata_reconciliation_job`. The standalone `gold` and `reconcile` CLI
handlers still select Spark unless `--local` selects SQLite; `run` uses the
configured warehouse factory. Reconciliation defaults to `persist: false`:
set `persist: true` in its reviewed launch configuration when metadata rows
must be stored. Health checks compute freshness without writing those rows.

`gold.market_calendar`, including FEDWIRE, is generated inside the Gold
transaction through the usable Latest input frontier. It is separate from
FOMC YAML refresh and FRED's release-calendar lookup. Verify continuous dates,
holidays and the final covered date after Gold completes. The
[December 4 funding recovery](../handoffs/funding_freshness_2026-12-04.md)
records an actual targeted recovery, time/units distinctions and verification.

Read-only health and default reconciliation open SQLite with `mode=ro` and
PostgreSQL in a read-only repeatable-read transaction. They perform no schema
setup or query-log writes. Warehouse health distinguishes observation-period
staleness from capture age, requires latest-run DQ evidence and checks required
Gold rows; absent state fails rather than yielding an empty healthy report.
Missing/unreadable relations appear as missing evidence. ECB health inspects
stored signature evidence without re-fetching artifacts or loading security
payloads; full cryptographic re-verification remains `ecb-assets verify`.

## Extend the job catalog

Add a schema to `orchestration/config.py`, a library workload method on
`JobRuntime`, and an explicit `JobSpec` row in `orchestration/definitions.py`.
Add a launch file under `resources/dagster/jobs/` and an in-process test with
isolated sources/storage. The common builder supplies config mapping, sanitized
reports, event emission and failure handling. Workload implementations stay
Dagster-independent and reuse `FredPipeline.run_from_manifest`, `execute_ecb_poll`
and warehouse builders. Definitions imports resolve no secrets or external state.
See [Dagster run configuration](https://docs.dagster.io/guides/operate/configuration/run-configuration)
and [concurrency pools](https://docs.dagster.io/guides/operate/managing-concurrency).

## Verification evidence

On 2026-11-05, clean Python 3.12 environments were created from a source copy,
without system site packages. The Linux check used Python 3.12.13 in an
isolated container; the local check used Python 3.12.0. The following passed:

- Core-only install, `pip check`, pipeline CLI help and imports, and an explicit
  check that the Dagster module was absent.
- A clean `.[postgres,dagster,dev]` install and another clean install with the
  recorded constraints; `pip check`, pipeline CLI help, package imports, and
  Dagster and webserver version commands passed. The Linux locked reinstall
  resolved exactly the versions in the constraints file; the constrained local
  reinstall also matched that set.
- Resolved versions: `dagster==1.13.26`, `dagster-webserver==1.13.26`, and
  `dagster-postgres==0.29.26`.

The 2026-11-05 record above covers dependency installation only. On 2026-11-13,
the manual job slice was additionally exercised with definition/import and
launch-file validation, in-process SQLite/source fixtures, a real multiprocess
offline FOMC CLI run and an isolated PostgreSQL 16 container. PostgreSQL checks
cover main ingestion, actual Gold rebuild, signed ECB fixture ingestion and
no-op event behavior, read-only repeatable-read monitoring, all live writer
boundaries, nested ownership, commit survival and process-death release.
The complete regression run passed **1,892 tests with 1 optional skip**; lint,
documentation and whitespace checks passed.
This includes 52 Dagster/runtime/ECB health and writer-lock tests. Expanded
PostgreSQL health-job checks cover healthy and missing evidence without source
credentials or query-log writes, plus recovery after a missing Gold relation.
They also guard the savepoint naming fix required by the PostgreSQL SQL adapter.

```bash
.venv/bin/python -m pytest tests/test_dagster_jobs.py tests/test_job_runtime.py \
  tests/test_ecb_health.py tests/test_ecb_writer_boundaries.py
# Set TEST_ECB_POSTGRES_DSN to an isolated test database with CREATEDB privileges.
# The job tests create/drop uniquely named databases; never select a business DB.
.venv/bin/python -m pytest tests/test_dagster_postgres.py tests/test_ecb_writer_lock.py
```

The dedicated CI job installs the pinned optional dependencies on Python 3.12
and uses a disposable PostgreSQL service. Production deployment, scheduler
activation, missed-tick recovery, monitoring and real notification delivery
still require their own evidence before cutover.
