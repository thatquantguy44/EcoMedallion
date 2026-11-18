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
  `data/powerbi_exports/worker.env` (mode 0600); keep portable examples in Git.
- [x] Verify all ten resolved configurations and create/rename/remove access.
- [x] Run a live Dagster funding/liquidity export into the persistent primary.
- [ ] Supply a dedicated read-only DSN and restart Dagster workers with the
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
