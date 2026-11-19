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
- [ ] Benchmark/gates: reproducible wider cohorts and isolated target,
  capacity checks, repeated all-output comparisons and before/after evidence.
- [ ] Full suite, lint, runbook/results, checkpoints, push and PR.

Source: 98.48 GiB; local free capacity: approximately 33 GiB. Full-scale proof
needs a suitable target; implementation and bounded real-data checks continue.
The 50% production-volume speed target remains unproven until measured.
