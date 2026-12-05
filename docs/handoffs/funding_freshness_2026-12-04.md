# Funding freshness investigation — December 4, 2026 ET

Last verified: 2026-12-04

This incident record supplements the [master handoff](../handoff.md).
Evidence was collected against the actual development warehouse. It does not
establish a hosted/production deployment or authorize scheduler cutover.

## Deployment and execution paths

| Component | Repository configuration | Observed runtime |
| --- | --- | --- |
| Warehouse | `config/warehouse.yml`: dev primary PostgreSQL, local profile, no fallback; prod has separate Databricks configuration | `localhost:55432/macro_medallion`, role `fred`, Docker container `fred-pipeline-postgres`, PostgreSQL 16.15; distinct from the native PostgreSQL 18 process |
| Macro ingestion | `macro_pipeline_job`; incremental, due gating and Gold enabled by default | No recurring macro schedule in the loaded definitions; no user crontab; no running Dagster service at investigation start |
| Gold | `gold_rebuild_job`, `backend: postgres`, `full: false`; same transactional warehouse builder used by macro runs | Before recovery, last successful normal Gold stage: November 17, 20:17:46–20:55:36 ET; persisted input watermark November 18, 01:16:50 UTC |
| Market calendars | `io/gold_calendars.py`, called inside Gold; generated from the minimum/maximum usable Latest dates | FEDWIRE, NYSE and SIFMA all stopped at November 18; no independent FEDWIRE fetch/scheduler |
| Staleness | `metadata_reconciliation_job`; persistence defaults **false**. `warehouse_health_job` computes freshness without persisting it | `meta.series_staleness` had zero rows in total; no local reconciliation-job execution in the inspected Dagster history |
| FOMC | Default macro run can refresh the configured YAML before Gold; Gold-only job checks it offline | Offline check passed, with 418 days of runway. This is a different calendar from FEDWIRE |
| Release calendar | Macro pipeline refreshes `gold.release_calendar` when Gold is enabled | Separate FRED release lookup; Gold-only maintenance does not refresh this relation |
| Other schedules | Three ECB Dagster schedules ship stopped; ECB systemd templates are separate; Databricks ingestion template is paused | No active local macro/Gold/reconciliation schedule found. No Databricks deployment was authenticated or verified |

The project-local Dagster instance recorded only export/readiness jobs before
this repair. Its last daemon heartbeats were November 19 at approximately
23:48 ET; its log records an orderly shutdown then. A stale PID file did not
prove a running service. Two Power BI sensors had stored RUNNING state, but
their daemon was absent. They are downstream consumers, not ingestion schedules.

A registered `com.marketatlas.dagster` launch agent had exit status 1. Its
configuration points to a **different repository and Dagster home**, not this
pipeline's instance. Its logs contain import/resource-deadlock and missing
temporary-workspace failures. It was not repointed, restarted or treated as
this warehouse's scheduler. Docker's Compose labels retain an older project
directory; database identity and queried contents, rather than that path, were
used to confirm the target. The database server had restarted December 4 at
10:54:40 ET, retaining the historical volume.

## Root cause and baseline

Before this repair, normal macro execution was manual and had not run since
`fb2de09fd0cc45b387f198be4ff88894` on November 17 ET (November 18 UTC).
That batch's four selected funding series succeeded. Its two failures were
**PCEPI and PCEPILFE**, each rejected because its latest observation was 77
days old against a 75-day monthly threshold. The Gold stage succeeded; a later
ECB-stage failure and FOMC warning are separate historical outcomes.

Two newer manual runs, `37a3a4fb6c8a4775b7121fd6990b4234` and
`17d5061994d242e39801c3171d791ed9`, were present when investigated. Their
`triggered_by` is `economic-feed-refresh`, and each succeeded for thirteen
series. Inspection of the separate `fix/ibal-economic-feed` worktree confirmed
its supported command calls the observation pipeline with
`build_gold_layer=False` and `skip_not_due=False`, then publishes only
`gold.economic_rate_snapshot`. That catalog includes SOFR, but excludes EFFR,
WRESBAL and RRPONTSYD. It explicitly excludes normal Gold builders, calendars,
exports and schedules. These runs explain SOFR's newer Silver capture without
a newer funding tape; they are not evidence of a recurring scheduler.

| Source / tape metric | Usable Silver before repair | Tape before repair |
| --- | --- | --- |
| SOFR / SOFR | December 3 | November 16 |
| EFFR / EFFR | November 16 | November 16 |
| WRESBAL / RESERVES | November 11 | November 11 |
| RRPONTSYD / ON_RRP | November 17 | November 17 |

The existing due planner marked EFFR, WRESBAL and RRPONTSYD due. Their last
captures were November 17 ET, far beyond the daily 20-hour / weekly five-day
minimum intervals; stale observation periods also override gating. SOFR was
not due after its recent capture. No evidence links the three missing series
to a quota, credential or due-date failure after November 18: they were absent
from the newer selection. A successful series audit means its requested
extraction/DQ completed, not that its newest observation equals wall-clock day.

Staleness reconciliation is separate from ingestion/Gold, with opt-in
persistence. Empty metadata plus absent recorded maintenance execution supports
an unexecuted/unpersisted reconciliation path; it does not prove a failed
four-series reconciliation. The standalone `reconcile` CLI in this checkout
still attempts Spark unless `--local` selects SQLite and can skip persistence
when Spark is unavailable. There is no evidence that command caused this gap.
The PostgreSQL-capable Dagster maintenance job was used instead. Likewise,
the standalone `gold` CLI still selects Spark here; it was not run.

## Supported repair and exact mutation commands

The protected configuration already supplied a usable FRED API key and the
confirmed development database connection. No credentials or grants changed.
Read-only PostgreSQL probes used explicit read-only transactions, bounded
statement timeouts and no warehouse initialization. Process/scheduler queries
required sandbox escalation. No automatic approval review rejected an action.
One planner diagnostic used the regular warehouse `query()` method, whose
query-log write was rejected by the read-only transaction; that transaction
rolled back. Subsequent probes used raw psycopg or the read-only job adapter.

The read-only Gold change planner reported `full: false`, reason `incremental`,
with a compatible existing core checkpoint. The supported Gold entry point has
no series filter: it consumes all pending Silver changes, including the thirteen
economic-feed series, while refreshing other outputs according to their existing
contracts. The warehouse was approximately 98 GB; host free space was 131 GiB.
No full extraction, forced Gold rebuild, replay, restore or backfill was selected.
There were no competing database sessions before ingestion or Gold launch;
subsequent QuantSmith sessions were observed as readers.

Temporary flat launch files were written under
`/private/tmp/macromedallion-funding-20261204` with these exact settings:

```yaml
# ingest.yaml
environment: dev
backend: postgres
series: [SOFR, EFFR, WRESBAL, RRPONTSYD]
full: false
skip_not_due: false
build_gold: false
refresh_fomc_calendar: false
dry_run: false
extract_workers: 4

# reconcile.yaml (separate file)
environment: dev
backend: postgres
series: [SOFR, EFFR, WRESBAL, RRPONTSYD]
persist: true
fail_on_warning: false

# health.yaml (separate file)
environment: dev
backend: postgres
series: [SOFR, EFFR, WRESBAL, RRPONTSYD]
max_missing_series: 0
max_stale_series: 0
max_capture_age_days: 7
required_gold_relations:
  - gold_fred_latest_observation
  - gold_funding_tape_daily
  - gold_market_calendar
min_gold_rows: 1
```

Commands run from the repository root, sequentially:

```sh
DAGSTER_HOME="$PWD/.dagster" FRED_NOTIFY_ON=never FRED_ALERTING_FILE=config/alerting.yml .venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs -j macro_pipeline_job -c /private/tmp/macromedallion-funding-20261204/ingest.yaml

DAGSTER_HOME="$PWD/.dagster" FRED_NOTIFY_ON=never FRED_ALERTING_FILE=config/alerting.yml .venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs -j gold_rebuild_job -c resources/dagster/jobs/gold_rebuild_job.postgres.yaml

DAGSTER_HOME="$PWD/.dagster" FRED_NOTIFY_ON=never FRED_ALERTING_FILE=config/alerting.yml .venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs -j metadata_reconciliation_job -c /private/tmp/macromedallion-funding-20261204/reconcile.yaml

DAGSTER_HOME="$PWD/.dagster" FRED_NOTIFY_ON=never FRED_ALERTING_FILE=config/alerting.yml .venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs -j warehouse_health_job -c /private/tmp/macromedallion-funding-20261204/health.yaml
```

Between reconciliation and health execution, the read-only snapshot verifier
was also run:

```sh
.venv/bin/python /private/tmp/macromedallion-funding-20261204/verify.py
```

The targeted macro job used normal `restate_last_90` extraction with complete
vintage handling retained. Bypassing cadence was limited to these four series;
it ensured SOFR was included without requesting a full history. Notifications
were disabled for this invocation; the selected tracked alert policy also has
email disabled. ECB polling and FOMC/source release-calendar refresh were not
part of this ingestion-only stage.

## Verified ingestion and time semantics

Dagster ingestion run `bed29838-0c11-4007-aa36-1d7649cde909` succeeded.
Its domain audit run is `fd64b83f30554906a00d5307630b2b99`, December 4
23:05:10–23:05:15 ET (December 5, 04:05:10–04:05:15 UTC): four succeeded,
zero failed, zero skipped. EFFR/RRPONTSYD each extracted 103 rows, WRESBAL
130 and SOFR 90; every selected series passed DQ. Merge counts include
restated existing rows and are not counts of newly inserted observations.

| Source | Latest observation / value | Actual units / cadence | FRED `last_updated` (ET) | Latest row's local ingestion (ET) |
| --- | --- | --- | --- | --- |
| SOFR | December 3 / 3.93 | Percent, daily | December 4, 08:02:23 | December 4, 22:24:15 |
| EFFR | December 3 / 3.89 | Percent, daily | December 4, 09:02:28 | December 4, 23:05:15 |
| WRESBAL | December 2 / 2,905,422 | USD **millions**, weekly ending Wednesday | December 3, 16:32:43 | December 4, 23:05:11 |
| RRPONTSYD | December 4 / 0.504 | USD **billions**, daily | December 4, 14:02:37 | December 4, 23:05:14 |

FRED metadata and recent usable observations were queried directly using the
existing client. These were the latest available source dates at that check.
FRED's `last_updated` is provider metadata, not a claimed exact original-source
publication time. Silver `realtime_start` is an availability/vintage **date**:
December 4 for SOFR/EFFR/RRPONTSYD and December 3 for WRESBAL's latest rows.
It is not local ingestion time. SOFR's unchanged restatement correctly retained
its earlier December 4 capture. The funding tape has no per-row build timestamp;
the successful transactional Gold job interval is the build-time evidence.

Gold run `624c4649-82b9-4626-a7e5-00685eddb8ad` successfully built its 56
reported outputs, zero failed, December 4 at 23:05:48–23:08:28 ET; the parent
run finished at 23:08:29. Its input watermark advanced to
`2026-12-05T04:05:15.774992+00:00`. Funding checkpoints advanced to their
respective source dates. This watermark is an input-capture boundary, not a
build timestamp.

Reconciliation run `c8c8a138-c532-41a3-85b2-070471375a3e` succeeded at
23:09:18 ET: four checked, zero drift/errors/warnings, persistence true,
four stored freshness rows, zero stale/missing. Health run
`40b8d401-5280-4772-b7a3-fb43d111d6b9` succeeded: four series checked,
30 DQ checks, zero error failures, zero missing/stale sources, and required
Gold row evidence present.

The repeatable-read verification at 23:09:42 ET established:

- Silver and the four tape metrics have the latest observation dates and values
  in the table above. All recent usable source dates from November 4 match:
  SOFR/EFFR 20 each, WRESBAL five, RRPONTSYD 21; zero missing/value mismatches.
- SOFR–EFFR matches exactly on **all 2,165 common historical dates**, April 3,
  2018 through December 3, 2026, including all 20 recent common dates. Maximum
  absolute error is zero; there are no duplicate selected tape keys. The latest
  spread is approximately **0.04 percentage points = four basis points**.
- All four persisted staleness rows have `has_data=1`, `is_stale=0`, checked
  December 4 at 23:09:18 ET. Observation ages are one day for SOFR/EFFR,
  two for weekly WRESBAL and zero for RRPONTSYD, under the existing host-local
  `date.today()` semantics. No freshness policy was changed.
- FEDWIRE, NYSE and SIFMA each cover November 1, 1694 through December 4,
  2026 with 121,294 rows and unique dates, matching the inclusive day count.
  FEDWIRE includes every one of the sixteen previously absent dates November
  19–December 4. Thanksgiving, November 26, is a nonbusiness holiday. The
  calendar follows the data frontier; it does not establish future coverage.

## Additional funding dependencies

The first final check exposed a remaining November 16 funding-stress frontier:
TGCR was still November 16, IORB November 18, and Fed assets/TGA November 11.
These are direct configured inputs to the same funding tape and composites.
An additional bounded incremental ingestion was therefore justified; leaving
them unchanged would repair the four requested series but leave the configured
funding complex stale.

`dependencies-ingest.yaml` is identical to `ingest.yaml` except
`series: [IORB, TGCRRATE, WALCL, WTREGEN]`. Dagster run
`d6e3e8cb-0d26-49f8-b905-3f7bc4c3ac9e` succeeded December 4 at 23:11:03 ET.
The additional commands executed were:

```sh
DAGSTER_HOME="$PWD/.dagster" FRED_NOTIFY_ON=never FRED_ALERTING_FILE=config/alerting.yml .venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs -j macro_pipeline_job -c /private/tmp/macromedallion-funding-20261204/dependencies-ingest.yaml

DAGSTER_HOME="$PWD/.dagster" FRED_NOTIFY_ON=never FRED_ALERTING_FILE=config/alerting.yml .venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs -j gold_rebuild_job -c resources/dagster/jobs/gold_rebuild_job.postgres.yaml
```

The second incremental Gold run is
`ece746d2-fcce-4afb-816f-e45cbb79a788`. It succeeded with 56 reported outputs
and zero failures, December 4 at 23:11:24–23:12:41 ET; its parent completed
at 23:12:42. Its input watermark is
`2026-12-05T04:11:02.991592+00:00`. Domain ingestion run
`7cca0f40f94344fbbb98a5ba516c05d0` succeeded for all four dependencies with
zero failed/skipped; all four passed DQ.

`dependencies-reconcile.yaml` uses the same reconciliation settings as above,
with `series: [IORB, TGCRRATE, WALCL, WTREGEN, OBFR]`. `funding-health.yaml`
uses the same health settings with all nine funding source IDs and adds
`gold_funding_stress_daily` to the required relations. The final commands were:

```sh
DAGSTER_HOME="$PWD/.dagster" FRED_NOTIFY_ON=never FRED_ALERTING_FILE=config/alerting.yml .venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs -j metadata_reconciliation_job -c /private/tmp/macromedallion-funding-20261204/dependencies-reconcile.yaml

.venv/bin/python /private/tmp/macromedallion-funding-20261204/verify.py > /private/tmp/macromedallion-funding-20261204/final-verification.stdout.json

DAGSTER_HOME="$PWD/.dagster" FRED_NOTIFY_ON=never FRED_ALERTING_FILE=config/alerting.yml .venv/bin/dagster job execute -m fred_pipeline.orchestration.definitions -a defs -j warehouse_health_job -c /private/tmp/macromedallion-funding-20261204/funding-health.yaml
```

The last two read-only checks ran concurrently after reconciliation completed.
Reconciliation run `d4252f18-5999-43bd-98f1-c4ce689b296e` persisted five
additional source records with zero drift/errors/warnings. Final health run
`e4689112-9b3c-4743-af4f-84c76f8bd680` succeeded at 23:13:53 ET: nine sources,
zero stale/missing, 30 latest-run DQ checks and zero DQ error failures.

The final repeatable-read snapshot at 23:13:49 ET preserved all four requested
dates/values and exact SOFR–EFFR reconciliation. Additional funding frontiers:

| Output | Latest source date | Latest value / actual unit |
| --- | --- | --- |
| TGCR | December 3 | 3.91 percent |
| OBFR | December 3 | 3.88 percent |
| FED_ASSETS / WALCL | December 2 | 6,737,773 USD millions |
| TGA / WTREGEN | December 2 | 962,700 USD millions |
| IORB | December 7, source-published future date | 3.90 percent |
| Funding stress | December 3 | All three configured spread components present |

IORB requires special time interpretation: a direct FRED recheck returned
December 5, 6 and 7 rows already present on December 4, with 3.90 percent,
frequency `Daily, 7-Day`, `realtime_start=2026-12-04`, and provider
`last_updated=2026-12-04 15:31:39-06` (16:31:39 ET). These are provider-supplied
future-dated policy-rate rows, not realised future market prints. They were
preserved without changing source dates or policy. Consequently all three
generated market calendars now extend through **December 7**, with 121,297
unique/inclusive dates each. The four requested source observation dates have
not advanced beyond the values reported above.

All nine persisted staleness records report nonstale under the existing rules;
IORB's existing calculation yields a negative three-day observation age because
of its future source date. That flag must not be interpreted as proof that a
future date has elapsed. The nine-source health result and calendar horizon
are not a new publication-calendar or point-in-time admission policy.

## Remaining operational scope

Unattended macro/Gold and persisted reconciliation still need an owning,
supervised recurring runtime and an agreed cadence. The unrelated MarketAtlas
launch agent is not a substitute. Do not infer production scheduler activation
from local job success, or unpause the separately gated ECB schedules.
For recurrence, configure the existing PostgreSQL macro job with Gold enabled,
then persisted metadata reconciliation and health verification, under one
serialized warehouse writer. The [Dagster runbook](../deployment/dagster_runbook.md)
describes the concurrency and deployment boundaries.

This task does not establish freshness for the full macro universe. Broader report
readiness thresholds and production pricing policy must remain unchanged.
Hosted CI, Power BI exports/refresh and cloud deployment were not run.
The full regression suite was not rerun for this operational/documentation
slice; runtime verification used the actual supported jobs and read-only SQL.
Historical suite results remain carried-forward evidence only.
Final documentation checks passed: `git diff --check`, repository-relative
links, master human-field/new-checkpoint validation and preservation against
HEAD, and a credential-literal scan of all three changed documents. The saved
final SQL results also passed explicit parity/freshness/composite assertions.

One early connection diagnostic incorrectly parsed keyword-form PostgreSQL
conninfo as a URL and exposed an export credential in tool output. The parser
was corrected to use `psycopg.conninfo_to_dict` and an explicit field allowlist.
No credential was changed. Access to that transcript and any rotation of the
exposed export credential remain operator concerns; no secret is copied here.

The intended tracked changes are this incident record, the Dagster runbook's
manual-recovery guidance and the master handoff. Runtime state, launch YAML
and verification artifacts are local. Sanitized local evidence is preserved in
`data/operations/funding_2026-12-04_624c4649/`; it is Git-ignored.
No commit is created by this operational repair. Before any later commit,
review/stage the intended snapshot, run the required handoff context refresh,
then explicitly restage the master as documented in the checkpoint guide.
