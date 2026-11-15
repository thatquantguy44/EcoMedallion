# Spec 018 implementation checklist

Spec: [incremental core Gold](../specs/spec018/README.md).
Branch: `perf/spec018-incremental-gold`.

- [x] Record baseline, scope and correctness contract; create branch.
- [x] Share rolling z-score/heatmap statistics and optimize rank maintenance.
  - Verify independent reference parity and repeatable compute benchmark.
  - Files: z-score writer, tests, benchmark record.
- [ ] Refresh core latest/revision/features only for genuinely changed series.
  - Verify no-op, append, old revision, missing transitions and new series
    against full builds on SQLite, including Python/Polars modes.
  - Files: core Gold helper, local adapter, integration tests.
- [ ] Preserve daily-frontier extension, downstream transforms and checkpoints.
  - Verify advancing/retreating frontier, invalidation, rollback and retry.
  - Files: core Gold helper, local adapter, integration tests.
- [ ] Add PostgreSQL affected-series SQL and indexes under the same contract.
  - Verify isolated PostgreSQL parity, bounded reads and atomic rollback.
  - Files: PostgreSQL adapter, local index definitions, adapter tests.
- [ ] Record benchmarks and operator behavior; complete full verification.
  - Verify identical snapshots, sorted outputs, repeated unchanged/sparse/full
    workloads, focused/full pytest and lint.
  - Files: benchmark script, results/handoff, spec/checklist.

Build sequentially and commit verified slices. Preserve existing Dagster tasks
in shared plans. Extraction contract changes and model caching remain explicit
follow-ups in the spec.
