# Spec 018 implementation checklist

Spec: [incremental core Gold](../specs/spec018/README.md).
Branch: `perf/spec018-incremental-gold`.

- [x] Record baseline, scope and correctness contract; create branch.
- [x] Share rolling z-score/heatmap statistics and optimize rank maintenance.
  - Verify independent reference parity and repeatable compute benchmark.
  - Files: z-score writer, tests, benchmark record.
- [x] Refresh core latest/revision/features only for genuinely changed series.
  - Verify no-op, append, old revision, missing transitions and new series
    against full builds on SQLite, including Python/Polars modes.
  - Files: core Gold helper, local adapter, integration tests.
- [x] Preserve daily-frontier extension, downstream transforms and checkpoints.
  - Verify advancing/retreating frontier, invalidation, rollback and retry.
  - Files: core Gold helper, local adapter, integration tests.
- [x] Add PostgreSQL affected-series SQL and indexes under the same contract.
  - Verify isolated PostgreSQL parity, bounded reads and atomic rollback.
  - Files: PostgreSQL adapter, local index definitions, adapter tests.
- [x] Record benchmarks and operator behavior; complete full verification.
  - Verify identical snapshots, sorted outputs, repeated unchanged/sparse/full
    workloads, focused/full pytest and lint.
  - Files: benchmark script, results/handoff, spec/checklist.

Build sequentially and commit verified slices. Preserve existing Dagster tasks
in shared plans. Extraction contract changes and model caching remain explicit
follow-ups in the spec.

Verification: 1,933 passed, one optional Spark skip, with PostgreSQL integration
enabled against disposable databases. Repository pre-commit checks pass.
Complete baseline/candidate output hashes match for all benchmark workloads.
See [results](../specs/spec018/benchmark_results.md) and
[operating notes](../docs/handoffs/incremental_core_gold.md).

## Approved continuation (2026-11-15)

Work in order; user authorization covers all four slices on this branch.

- [x] S1: Representative read-only PostgreSQL snapshot, identical disposable
  baseline/candidate clones, stage/initialization/peak-memory measurements,
  complete output comparison and an honest result record.
  - Verified: three paired repetitions; all 59 Gold data tables match in all
    five workloads. See [PostgreSQL results](../specs/spec018/postgres_results.md).
- [x] S2: Affected-date core updates with exact append state/lookback and safe
  revision fallback; SQLite/PostgreSQL/full equivalence and rollback tests.
- [x] S3: Dependency/configuration-aware recession and equity skip paths;
  unchanged inputs avoid compute/raw-history reads; invalidation tests.
- [ ] S4: Attribute and eliminate redundant FRED requests with official-source
  validation, unchanged vintage/freshness contracts and request-count tests.
- [ ] Final: repeat representative comparisons, full integration suite, lint,
  operator docs and separate verified commits.
