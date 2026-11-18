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
