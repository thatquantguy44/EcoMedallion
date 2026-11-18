# Canonical Project Handoff

This is the authoritative project pickup. Local handoffs and task plans defer
to the ordering here; specifications retain authority for requirements and
contracts. Historical evidence below is carried forward, not newly verified.
Workflow: [checkpoint guide](development/handoff_checkpoints.md).

## Current state

Work performed: Implemented and tested canonical handoff enforcement in Git and filesystem modes, preserving existing author and formatting checks and the prior master.
Stopping point: Checkpoint enforcement is locally verified; live run fb2de09fd0cc45b387f198be4ff88894 completed extraction and FOMC refresh and is building Gold.
Highest priority: Review live pipeline and FOMC results
Next pickup: Monitor run fb2de09fd0cc45b387f198be4ff88894 through Gold and ECB completion, inspect stale PCEPI/PCEPILFE rejects and review the unmatched 2027-12-08 FOMC date before final delivery.
Verification: Full repository suite: 2,084 passed and 23 optional skips; 26 checkpoint tests passed. Native NumPy, Polars and psycopg imports and pip check passed on macOS. Extraction: 2,100 successful series and two stale-data rejects; Gold is pending. Windows DLL behavior is not verified locally.

## Next up

1. Review live pipeline and FOMC results
   Complete verification of the explicitly requested development run; distinguish
   provider/DQ failures from native-library errors and review the calendar warning.
2. Review checkpoint safeguards and require the CI check
   Review the implementation and, through repository administration, require
   `Handoff checkpoints` before remote merges. Branch protection is not changed
   automatically. Remaining workstream priorities require renewed review.

## Generated context

<!-- handoff-context:start -->
{
  "changed_paths": [
    ".githooks/README.md",
    ".githooks/pre-push",
    ".github/pull_request_template.md",
    ".github/workflows/ci.yml",
    ".gitignore",
    ".pre-commit-config.yaml",
    "AGENTS.md",
    "CONTRIBUTING.md",
    "README.md",
    "docs/development/handoff_checkpoints.md",
    "docs/handoff.md",
    "handoff-policy.json",
    "scripts/check_handoff.py",
    "scripts/install_handoff_hooks.py",
    "tasks/handoff_enforcement.md",
    "tasks/plan.md",
    "tasks/todo.md",
    "tests/test_handoff_checkpoints.py"
  ],
  "master_mode": "100644",
  "mode": "git",
  "prior_head": "3f04f3cc3966910d8276082a3a23dd44c80078bc",
  "project_digest": "651412b9311727caccb476451bd838c46404c2dad17c5229a2f6ed307c61fa73",
  "recent_commits": [
    "3f04f3cc3966910d8276082a3a23dd44c80078bc docs: record canonical handoff enforcement requirements",
    "52e6b1a6070492c4d3e200c75e88e78b7f6892a6 fix: keep local Gold usable when Polars cannot load (#109)",
    "91f244074b5825fc465b52bac8bc316593ea7586 Add Power BI Securities Finance and prime analytics guides (#108)",
    "e4abef0eaac850f20c269204231c2d4d1bd13007 perf: bound Gold calendar memory with streaming generation and writes (#107)",
    "6c469f732295816a1666085c384b2e12030118fa Make routine Gold incremental and streamline terminal calculations (#106)"
  ],
  "reviewed_digest": "158bad3555026bfd94ea62ef240b907f8f58a647f2d5c59243e8f70d49e13485",
  "version": 1
}
<!-- handoff-context:end -->

## Checkpoint history

### Checkpoint 2026-11-18T01:19:21Z | canonical-handoff-bootstrap

Work performed: Implemented and tested canonical handoff enforcement in Git and filesystem modes, preserving existing author and formatting checks and the prior master.
Stopping point: Checkpoint enforcement is locally verified; live run fb2de09fd0cc45b387f198be4ff88894 completed extraction and FOMC refresh and is building Gold.
Highest priority: Review live pipeline and FOMC results
Next pickup: Monitor run fb2de09fd0cc45b387f198be4ff88894 through Gold and ECB completion, inspect stale PCEPI/PCEPILFE rejects and review the unmatched 2027-12-08 FOMC date before final delivery.
Verification: Full repository suite: 2,084 passed and 23 optional skips; 26 checkpoint tests passed. Native NumPy, Polars and psycopg imports and pip check passed on macOS. Extraction: 2,100 successful series and two stale-data rejects; Gold is pending. Windows DLL behavior is not verified locally.

<!-- pre-policy history -->
# Active Work Pickup

Last verified: 2026-10-26.

**Continue on branch `spec014-run-batched-persistence`**, based on the current
`origin/main`. This is the active workstream for
[Spec 014: Run-Batched, Series-Clustered Persistence](../specs/spec014/README.md).

## Current state

- The standard, default-safe configuration remains
  `persistence_write_mode: per_series`; operators can opt into
  `run_batched` with configuration or `FRED_PERSISTENCE_WRITE_MODE`, and can
  immediately revert without a code change.
- In `run_batched` mode, results are collected before the three data phases:
  one raw/Bronze append, one cleaned/Silver merge containing only DQ-passing
  series, and one DQ-result append. Empty batches make no writes.
- Batch write failures complete every buffered series as failed, record the
  failed phase, preserve counts for earlier successful phases, then
  best-effort persist final audit state before re-raising.
- SQLite and PostgreSQL final audit persistence now replace one run's series
  rows with a bulk insert rather than a transaction per series.
- Spark write preparation now range-repartitions and sorts batched raw,
  cleaned, and DQ-result data by series-oriented keys. It never uses
  `partitionBy(series_id)`.
- PostgreSQL runtime proof (2026-10-26): run
  `4aac45fad0a34b8c8bfc987cd22a43b1` used `run_batched`, default due-date
  gating, `--no-gold`, and `--no-ecb-assets`. It completed its data flush in
  605.0 seconds: 250 succeeded, 35 failed, and 2,611 were skipped as not due;
  it persisted 259 Bronze rows and 1,933 DQ rows. The failures were isolated
  upstream responses/quotas and DQ rejects, not a batch or PostgreSQL writer
  failure. This is a scheduled-workload smoke test, not a `--full` backfill or
  a Gold benchmark.
- PostgreSQL Gold proof (2026-10-26): a direct
  `PostgresWarehouse.build_gold()` rebuild completed in approximately
  17 minutes against the existing development Silver history. Core output
  checks found 20,563,593 `gold.fred_latest_observation` rows, 75,447,083
  feature-daily rows, 20,501,275 revision-stat rows, 290 series-dimension
  rows, and 121,252 date-dimension rows. The CLI command `gold --env dev`
  is **not** currently equivalent: it unconditionally tries Spark and fails
  without Java instead of resolving the configured PostgreSQL warehouse.

## Next task

First repair and test the `gold --env dev` CLI path so it resolves the same
configured PostgreSQL warehouse as `run`, rather than unconditionally creating
Spark. Then run the Spark/Delta integration job in an environment where the
pinned dependencies are available, add an end-to-end dual-mode parity fixture,
and capture real file/commit metrics with a measured buffer limit. Do not
change the shared default from `per_series` until that proof is recorded.

The authoritative acceptance criteria, failure-recovery contract, and
configuration details are in [Spec 014](../specs/spec014/README.md). The
older [Dagster handoff](handoffs/dagster_orchestration.md) remains historical
context only; it is not the next task for this branch.
