# Spec 021 implementation checklist

Contract: [Spec 021](../specs/spec021/README.md). Project ordering:
[master handoff](../docs/handoff.md).

- [x] Baseline/diagnostics: characterize incremental behavior, expose rebuild
  and resume reasons, and verify sanitized counters with pytest.
- [x] Columnar COPY: preserve scalar/CSV edge cases and row-adaptation fallbacks;
  verify bounded owner-thread writes, rollback/retry and paired timing.
- [x] Equity replacement: reproduce repeated scans, batch affected tickers,
  verify untouched entities, revisions, rollback and reference parity.
- [x] Rolling memory: lazy internal rows with legacy list compatibility;
  verify frozen/reference outputs and allocation costs.
- [x] Terminal lifetime: release results after last use without changing
  computation concurrency or warehouse-thread ownership.
- [x] Calendar reuse: first paired real-data trial found calendar writes consume
  about half of warm Gold time. Add guarded no-op/append paths, recovery and
  rollback tests, then repeat final candidate comparisons. Preliminary pairs
  do not meet the proposed timing target and are not final acceptance evidence.
- [x] Core memory follow-up: the 32-series candidate exceeds the RSS gate;
  retain the measured 16-series bound with exact wider-batch reference equality.
  Reject smaller CSV blocks, which did not improve the control. Repeat gates
  against the newly committed candidate.
- [x] Benchmark/gates: reproducible wider cohorts and isolated target,
  capacity checks, three tuned all-output pairs and before/after evidence.
  Unchanged/append exceed 50%; revisions improve 35.7% and miss that target.
  Worker peak RSS falls 19.0%; full time is approximately flat.
- [x] Full suite, lint, runbook/results, checkpoints, push and PR #117.
  Complete suite: 2,286 passed, one optional PySpark skip; 18 existing warnings.

Source: 98.48 GiB; local free capacity: approximately 33 GiB. Full-scale proof
needs a suitable target; implementation and bounded real-data checks are verified.
The 50% production-volume speed target remains unproven until measured.

Remaining performance acceptance:

- [x] Profile historical revision throughput with mutually exclusive Gold phases
  and sanitized operation spans. Three alternating candidate diagnostics match
  all 59 Gold tables in all five workloads; terminal writes are the largest
  direct revision phase (0.825-second median), not acceptance timing evidence.
- [x] Reject the entity-scoped DGS10 rolling-write candidate after a clean
  three-pair comparison. It preserved all output hashes but raised revision
  median 20.1%; its implementation is not retained.
- [ ] Improve historical revision throughput to the proposed 50% target by
  selecting a different measured bottleneck while preserving exact recovery
  behavior.
- [x] Separate serialization from transfer in four real-cohort component
  probes and add bounded scalar Gold CSV writes with exact-value, fallback,
  owner-thread and rollback coverage. Complete Gold acceptance is pending.
- [x] Measure statistical computation and exact validation/inventory scans,
  retaining exact outputs, missing/duplicate/null checks and full recovery.
- [x] Verify the combined candidate with the full suite and three clean
  all-output pairs. Reject the first RSS-regressing variant; retain the
  8,192-row shared-COPY stream with 13.1% lower revision time, exact outputs
  and full/RSS budgets satisfied. The 50% incremental routine gate is false;
  original-target and production-volume acceptance remain unverified.
- [ ] Verify representative production-volume latency and memory on a target
  with enough capacity; bounded evidence does not establish that result.
- [x] Re-rank retained revision costs from the six complete acceptance profiles;
  verify exclusive accounting and all prior output comparisons. Core refresh
  and the serial catch-all are largest; core rolling writes are the first
  concrete table-specific probe. See the
  [ranking](../specs/spec021/revision_profile_ranking.md).
- [x] Probe indexed core rolling z-score transport and investigate the missing
  wall time with sanitized SQL tracing. Eighteen cloned revision trials match
  all 59 outputs; mixed normal transport pairs retain CSV. SQL and located
  configuration/dimension/vintage-selection intervals explain most missing
  coverage; other intervals retain a 0.056-second median. See the
  [diagnostic](../specs/spec021/indexed_core_zscore_probe.md).
- [x] Inspect terminal rolling DELETE and benchmark-vintage SELECT plans and
  measure configuration/dimension construction. Nine Gold trials preserve
  all 59 outputs. Reject generic YAML reuse after mixed/worse revision pairs;
  a separate three-pair sort-memory probe removes spilling but gives mixed
  complete-read timings, so runtime settings remain unchanged. See the
  [follow-up](../specs/spec021/sql_config_probe.md).
- [x] Separate benchmark-vintage read phases and test an exact bounded candidate.
  The actual globally ordered per-series query with an 8,192-row cursor
  preserves all 32,341 ordered rows and lowers component median 31.4% in three
  pairs. Twenty-four focused checks and the 2,319-pass full suite pass; see the
  [read study](../specs/spec021/benchmark_read_probe.md).
- [x] Compare frozen `c381233`/`41a3fee` in three clean pairs: all 59 outputs
  match in five workloads, but revision/append medians worsen 16.7%/3.0%.
  Full/RSS budgets pass. Reject the candidate and restore source/config/tests
  exactly to `c381233`; 15 restored checks pass. Its component win and green
  candidate suite do not establish complete-workload acceptance.
- [ ] Measure CPU and input preparation for the larger lead-lag/Treasury
  rolling and serial-correlation budgets, retaining current concurrency,
  exact arithmetic and recovery. Do not sum parallel elapsed spans; require
  measured end-to-end gains and the existing all-output/full/RSS gates.
- [ ] Revisit the GitHub Actions account billing/spending-limit block and rerun
  hosted CI, including Windows native imports, when hosted verification resumes.
  No hosted job reached a test step.
