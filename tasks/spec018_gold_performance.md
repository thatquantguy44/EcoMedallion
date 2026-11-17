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
in shared plans. The initial slice kept extraction changes and model caching
separate; the approved continuation below implements those follow-ups.

Initial verification: 1,933 passed, one optional Spark skip, with PostgreSQL integration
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
- [x] S4: Attribute and eliminate redundant FRED requests with official-source
  validation, unchanged vintage/freshness contracts and request-count tests.
- [x] Final: repeat representative comparisons, full integration suite, lint,
  operator docs and separate verified commits.

Continuation verified: **2,034 passed, one optional Spark skip**; repository
pre-commit checks pass. Two final-code PostgreSQL repetitions match all 59
data tables in all five workloads. See [continuation results](../specs/spec018/continuation_results.md)
for timings, memory costs, live FRED comparisons and cleanup.

## Approved scale/memory/terminal follow-up

See [follow-up contract](../specs/spec018/validation_followup.md).

- [ ] R1: Full-scale isolated PostgreSQL bootstrap/unchanged/sparse validation.
  - Capacity checked; additional real storage/server pending user input.
- [x] R2: Investigate peak memory and reduce verified allocation costs; compare outputs.
  - Checkpoint allocations and dense/core phase peaks fall; aggregate worker
    peak remains within the prior range, as recorded in the follow-up evidence.
- [x] R3: Remove measured redundant dashboard/benchmark-board computation.
  - Three full-catalog read-only pairs match every output field; 300 dashboard
    rows, 10,772 spark points, 11 category summaries and 16 board rows.
- [x] R4: Final suite/lint, measured evidence, push branch and create PR.
  - Draft PR created against main; full-scale validation remains explicitly
    pending storage. PR metadata/URL is in protected benchmark artifacts.
  - Expanded PostgreSQL CI selection passes locally: 88 tests.

Follow-up validation: **2,050 passed, one optional Spark skip**. See
[follow-up evidence](../specs/spec018/followup_results.md) for complete terminal
coverage, memory attribution and the outstanding full-scale storage requirement.

## Remaining peak attribution (2026-11-16)

- [x] R2a: Separate calendar, parallel terminal, write/validation and retained
  allocations with finer native probes and a separate Python trace.
  - All 59 tables match earlier controls in all five complete workloads;
    three alternating worker-cap pairs match all 15 terminal result groups.
  - [Investigation](../specs/spec018/memory_attribution.md) identifies calendar
    lists and rolling intermediate/results, with substantial host compression.
    The investigation left production algorithms/concurrency unchanged. Calendar
    writes are implemented below; rolling iterators remain subsequent work.

## Approved bounded calendar implementation (2026-11-16)

See [the calendar contract](../specs/spec018/calendar_streaming.md).

- [x] C1: Lazy date/market-calendar generation with existing public API parity.
- [x] C2: Bounded writes within the existing Gold transaction.
- [x] C3: All-output parity, batch failure/rollback/retry, repeated memory
  measurements and repository validation.

Calendar validation: **2,071 passed, one optional Spark skip**; pre-commit checks
pass. The final controlled comparison matches all 59 data tables in all five
workloads and all 15 terminal groups across three prefix pairs. Three allocation
pairs reduce date/calendar peaks from 174.6/126.6 MiB to 0.26/0.31 MiB. See the
[calendar results and limits](../specs/spec018/calendar_streaming.md).
Rolling iterators and terminal result lifetimes remain subsequent work.
