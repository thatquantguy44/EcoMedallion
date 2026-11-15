# Spec 018: Incremental core Gold and shared z-score computation

## Objective and scope

Reduce routine pipeline time while preserving every score, historical row,
vintage-selection rule and freshness guarantee. The user requested this spec
and implementation on a new branch after the timed PostgreSQL run and the
discussion of observation-driven z-score refreshes.

Measured baseline: run `553253466f154adebb3879c41e7c0c13`, revision `54371e5`:
2,795.4 seconds total, 2,033.5 seconds Gold, 708.5 seconds extraction. Latest
observations cost 190.5 seconds and revision statistics 194.6 seconds; the
bounded feature/z-score section occupied approximately 13 minutes. These are
measurements, not promised savings.

One capability, in dependency order: shared z-score computation → change-aware
core Gold → PostgreSQL parity → comparable benchmarks. Implementation tasks:
[Spec 018 checklist](../../tasks/spec018_gold_performance.md).

## Behavioral contract

1. Reuse rolling statistics for both long z-score history and wide heatmap.
   Preserve observation-count windows, ties, warm-up rows, nulls and numerical
   tolerances. Optimize rolling rank maintenance without changing definitions.
2. Extend existing watermark/checkpoint infrastructure to latest observations,
   revision statistics, daily features, transforms, rolling z-scores and heatmap
   on SQLite and PostgreSQL. No new dependencies or changes to Spark semantics.
3. Initially recompute complete histories of changed series. This safely handles
   old revisions, backfills, missing values and expanding statistics. Unchanged
   series must not be transformed or rewritten. Resumable expanding-state
   arithmetic is outside this slice; never silently truncate input history.
4. A calendar day alone does not invalidate observation-count z-scores. When
   the global input date frontier advances, extend forward-filled daily features
   for unchanged series without recalculating their scores. Preserve native
   `raw_value` versus carried `value`. A retreating frontier conservatively
   rebuilds the daily panel.
5. First build, missing/incompatible checkpoints, compute-mode/algorithm changes
   and `gold --full` use a full rebuild. Gold rows, checkpoint state and successful
   watermark commit together. Failures roll back data and progress together.
6. Models still receive their required transforms even when those series were
   skipped. Other Gold outputs and source-aware/raw-vintage consumers retain
   existing semantics. FOMC and ECB retain their current jobs and guarantees.
7. Preserve bounded PostgreSQL reads, set-based latest/revision computation and
   COPY writes. Add targeted indexes for affected-series replacement. Do not
   introduce unbounded Python Silver materialization or routine TRUNCATE locks.
8. Time change detection, feature computation, shared z-scores, replacement and
   daily extension separately. Use existing sanitized telemetry for changed/
   skipped series and row counts; never record payloads, credentials or SQL
   parameters.

Changes mean genuine Silver mutations, not series fetched: byte-identical
restatements remain no-ops. Out-of-band physical deletion or manually edited
ingestion timestamps require `gold --full`; this is not a new CDC service.

## Extraction and further work

Keep API limits, vintage capture, restatement windows and due-date rules intact.
The baseline made 1,407 FRED requests at a configured 120/minute: more workers
cannot remove that budget. Characterize request types before claiming redundant
calls. Release-aware skipping needs verified publication/revision contracts and
is follow-up work, rather than a freshness reduction hidden here. Recession
model caching and further equity incrementality follow re-profiling this slice.

## Structure, style and commands

Python >=3.10, pytest, optional Polars/psycopg. Shared computation lives in
`src/fred_pipeline/writer/zscore_views.py`; orchestration and adapters in
`src/fred_pipeline/io/`; tests in `tests/`. Preserve compatibility shims and
repository naming/batching/decorator conventions:

```python
with span("gold.core_features") as measurement:
    measurement.count("series_count", len(changed_series))
    # Replace affected series inside the existing build transaction.
```

```bash
.venv/bin/python -m pytest -o addopts='' -q tests/test_zscore_views.py tests/test_gold_core_incremental.py
.venv/bin/python -m pytest -o addopts='' -q tests/test_postgres_warehouse.py
.venv/bin/python -m pytest -o addopts='' -q
pre-commit run --files <changed-files>
# Existing reference/recovery path:
.venv/bin/python -m fred_pipeline gold --env dev --full
```

## Acceptance and measurement

- Shared z-score output equals independent reference calculations across ties,
  zeros, constants, irregular dates and window boundaries.
- All six core relations match a full build after append, historical revision,
  new series, missing-value transition and global daily-frontier advance/retreat.
  Cover Python and Polars implementations.
- An unchanged build performs no core feature/z-score computation or core row
  replacement; sparse changes preserve untouched rows.
- Verify checkpoint invalidation, forced full, rollback/retry and complete
  downstream model inputs on no-op runs.
- Exercise real isolated PostgreSQL parity/transactions; ordinary core tests
  require no external APIs or database service.
- Benchmark identical deterministic starting snapshots and compare sorted full
  outputs. Record repeated initial, unchanged, append and old-revision timings,
  read/write volumes, and full-build/memory regressions. Keep improvements only
  when measurements exceed noise. The live 46-minute run is context, not a
  controlled before/after comparison. Halving Gold implies roughly 29m39s total;
  an 80% cut implies 19m29s. Both are hypotheses pending measurement.
- Focused/full tests and repository lint pass; disclose optional skips.

## Boundaries

Always preserve semantics, atomic publication and bounded memory; keep full
rebuild as a recovery path. Additive test/local indexes and checkpoint reuse
are included. Never edit vendor files, send live notifications, raise API limits,
change production schedules or mutate the live warehouse for a benchmark.
Deployment and production maintenance are separate work.

## Approved continuation (2026-11-15)

The user requested these four slices on this branch, in order. This extends
the initial whole-series scope; retain its correctness/transaction boundaries.

1. **PostgreSQL measurement.** Capture complete selected histories and metadata
   from a fixed read-only snapshot into an owned disposable seed. Compare
   baseline `54371e5` and the initial Spec 018 implementation using identical
   clones. Separate initialization/bootstrap from unchanged, append and old-
   revision workloads. Compare outputs and record stages/peak RSS. Report sample
   and warm-cache limits, bound disk use, and clean only owned databases. Never
   change the live warehouse or terminate its sessions.
2. **Affected-date updates.** Preserve history on strict appends and compute new
   dates using rolling lookback and mode-compatible expanding state. Revisions,
   backfills and missing-value changes invalidate a suffix or conservatively
   rebuild that series. Keep a tested full fallback. Cover latest observations,
   revision statistics and core features.
3. **Unchanged downstream work.** Skip recession training and raw equity reads/
   rebuilds only when complete required inputs and configuration are unchanged.
   First/full/config changes rebuild; checkpoints share the Gold transaction.
   Preserve date/as-of dependencies for date-sensitive outputs.
4. **Extraction requests.** Attribute FRED requests before changing behavior.
   Eliminate provably redundant requests while retaining complete vintage
   coverage, pagination, cadence and restatement rules. Verify provider
   assumptions against official docs and fall back to existing extraction when
   freshness is uncertain. Never raise rate limits or weaken revision capture.

Each slice needs controlled measurements, output equivalence, focused tests and
a verified commit before advancing. Finish with the full suite, disposable
PostgreSQL integration and repository lint.

All four approved continuation slices are implemented and verified on this
branch. See [the continuation results](continuation_results.md) for full-suite
validation, final PostgreSQL timings/output equality, memory costs and live
FRED request comparisons.
