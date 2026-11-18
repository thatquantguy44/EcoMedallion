# Spec 019 implementation

Canonical ordering: [handoff](../docs/handoff.md). Contract:
[Spec 019](../specs/spec019/README.md).

Build order: report inventory and shared typed extraction → configuration and
multi-destination publication → thin scripts → bound Dagster jobs → runbook and
verification. One shared service avoids ten diverging implementations.

- [x] Characterize all ten guide contracts and legacy exporter behavior.
- [x] Test and implement configuration, single-snapshot fan-out and failure paths.
- [x] Create ten wrappers and ten Dagster jobs with launch examples.
- [x] Verify report contracts, real Parquet files, Dagster execution and full suite.
- [x] Document operating order, destinations and multi-filesystem recovery.

Verification so far: 54 focused checks passed; all ten script help commands
launch. All 22 source projections resolve against development PostgreSQL.
A live funding/liquidity export published identical snapshots to two temporary
destinations (121,278 date/Fedwire rows, 29,628 funding rows, 1,322 stress rows,
16 benchmarks). Live Dagster prime financing export succeeded with one
materialization (14 money-market rows, 16 benchmarks, 29,628 funding rows and
121,278 dates), also to two temporary destinations. These are development
smoke proofs; production gateways and Windows behavior remain deployment/CI
checks. Final full suite against merged main: 2,159 passed, 20 optional skips.
Repository hooks, lint, YAML, dependency consistency and documentation links
passed. CI now includes export tests in the Linux Dagster and Windows native
import jobs.

## Destination configuration slice

- [x] Create `feature/powerbi-destination-configuration` from latest remote main.
- [x] Configure the selected project-local primary at
  `data/powerbi_exports/primary` for all ten reports.
- [x] Persist absolute paths in the ignored `.env` and
  `data/powerbi_exports/worker.env` (initial location, since moved to repository-root
  `worker.env` as recorded below; mode 0600); keep portable examples in Git.
- [x] Verify all ten resolved configurations and create/rename/remove access.
- [x] Run a live Dagster funding/liquidity export into the persistent primary.
- [x] Supply a dedicated read-only DSN and restart Dagster workers with the
  configured environment before routine unattended use.

Fresh slice verification: 54 focused tests passed. Live Dagster run
`ca150a60-6ac1-4d70-a5be-38a175e82424` published export
`20261118T041427Z-39d2372638f84a62868f160d435ac8e0` and one materialization,
with 121,278 date/Fedwire rows, 29,628 funding rows, 1,322 stress rows and 16
benchmarks. The existing development identity was used only for this smoke
through a read-only transaction; its DSN was not saved as a service credential.
No database account was provisioned and no running Dagster service was restarted.
The prior full-suite result above is carried forward; this slice changes only
local settings, a portable environment example and documentation.

## Dedicated identity and worker activation slice

- Provisioned `powerbi_export_ro` with column-level SELECT for the 22 report
  projections and the FEDWIRE `calendar_name` predicate. No memberships,
  superuser, role-management, database-creation, replication or RLS-bypass powers.
- Selected `POWERBI_POSTGRES_DSN` in the ignored local export profile and saved
  the generated credential in mode-0600 local environment files. Ingestion DSN
  variables remain separate.
- Verified all projections and the filtered calendar query through the new
  login. Persistent DML, schema DDL and role escalation were denied even after
  disabling the session read-only default for the permission probes.
- No existing Dagster processes were running. Started persistent local services
  at `http://127.0.0.1:3000` using `.dagster/`; supervisor PID is recorded in
  `.dagster/dev.pid` and protected startup output in `.dagster/dev.log`.
- All 17 jobs loaded, six daemon heartbeats were healthy, pool default is one,
  queued-run coordination is active, and all three ECB schedules remain stopped.
- Actual queued worker run `d2a2db05-ecfc-4f77-b13b-4f874ec33d63` succeeded and
  emitted one materialization. PostgreSQL observation confirmed its connection
  user was `powerbi_export_ro`; export
  `20261118T043252Z-3fc5f10e17f84efda1d5feec0f8c07be` published to the primary
  with validated checksums and the same expected funding/liquidity row counts.

Fresh evidence: 54 focused checks passed, final bootstrap SQL passed a rolled-back
probe-role execution, credential permissions and actual worker publication passed.
The first worker attempt exposed the filter-column grant and failed safely before
publication; the template and live grant were corrected before the successful run.
Initial webserver startup was slow during package file imports; it subsequently
served its repository inventory and launched the queued worker successfully.
Full-suite evidence remains the earlier checkpoint's result. Power BI gateway
validation and a login/reboot supervisor remain separate follow-up work.

## Worker environment location

Moved the real environment from the data output directory to repository-root
`worker.env`, beside `.env`, with byte-identical contents and mode 0600. The
root file is explicitly Git-ignored. Replaced the resources template with
repository-root `worker.env.example` containing only placeholders, and updated
README/setup/source commands. The old data-directory file was removed by the
move; existing running services retain their already-loaded environment.

Verified shell syntax, example variable names, real-file exclusion/example
trackability, matching `.env` values, and resolution of all ten report settings
from the relocated file. Runtime implementation and database grants were not
changed; earlier test and worker evidence above is carried forward.
