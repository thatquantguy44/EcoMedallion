# Canonical Project Handoff

This is the authoritative project pickup. Local handoffs and task plans defer
to the ordering here; specifications retain authority for requirements and
contracts. Historical evidence below is carried forward, not newly verified.
Workflow: [checkpoint guide](development/handoff_checkpoints.md).

## Current state

Work performed: Implemented automatic chronological ECB release catch-up, separated CLI macro runs from opt-in combined ECB execution, clarified README and Dagster routines, and removed 26 untracked duplicate copies at the user's request.
Stopping point: Live Dagster ECB run 84e6b6a9-7c4f-4c81-a450-7b93d5fc618a recovered November 16 then November 17 with complete coverage and 31,368 current securities; a subsequent CLI poll returned no new releases.
Highest priority: Review independent macro and chronological ECB changes
Next pickup: Review the fix/ecb-chronological-catchup change, reload the Dagster code location after rollout, and launch the documented independent macro and ECB jobs with strict gap handling.
Verification: Fresh final full suite: 2,117 passed and 23 optional skips after updating combined-mode tests to request ECB explicitly. Also 61 focused tests passed, live Dagster catch-up succeeded, CLI repoll was idempotent, and no new documentation link issues were found. Earlier run fb2de09fd0cc45b387f198be4ff88894 completed Gold successfully but failed its ECB stage before this repair; its two stale PCE rejects and unmatched FOMC date remain separate follow-ups.

## Next up

1. Review independent macro and chronological ECB changes
   Review the default macro/ECB separation and automatic missed-release recovery,
   then reload deployed Dagster definitions and use the documented routine.
2. Review remaining freshness and FOMC calendar warnings
   Inspect stale PCEPI/PCEPILFE observations and the configured 2027-12-08 FOMC
   date absent from the fetched Fed page; the failed ECB frontier is repaired.
3. Require the checkpoint CI check through repository administration
   The `Handoff checkpoints` merge-policy requirement remains an administrator
   action. Existing specs retain their remaining requirements and evidence.

## Generated context

<!-- handoff-context:start -->
{
  "changed_paths": [
    "README.md",
    "docs/deployment/dagster_runbook.md",
    "docs/deployment/ecb_eligible_assets_runbook.md",
    "docs/handoff.md",
    "resources/dagster/jobs/ecb_eligible_assets_job.postgres.yaml",
    "resources/dagster/jobs/macro_pipeline_job.postgres.yaml",
    "src/fred_pipeline/cli.py",
    "src/fred_pipeline/ecb_eligible_assets.py",
    "src/fred_pipeline/orchestration/definitions.py",
    "tasks/ecb_chronological_catchup.md",
    "tasks/handoff_enforcement.md",
    "tests/test_cli_ecb_assets_default.py",
    "tests/test_ecb_catchup.py",
    "tests/test_ecb_eligible_assets.py",
    "tests/test_ecb_release_search.py",
    "tests/test_job_runtime.py",
    "tests/test_network_ecb_poll.py",
    "tests/test_performance_cli.py"
  ],
  "master_mode": "100644",
  "mode": "git",
  "prior_head": "1779c093e8396071eff2cd95fdbfb7f226fe0697",
  "project_digest": "def152cdb1be52f143bc5bfe785fd8ac0fd7938c73e9d442f368cb1d534579e1",
  "recent_commits": [
    "1779c093e8396071eff2cd95fdbfb7f226fe0697 feat: enforce canonical handoff checkpoints in Git and filesystem workflows (#110)",
    "52e6b1a6070492c4d3e200c75e88e78b7f6892a6 fix: keep local Gold usable when Polars cannot load (#109)",
    "91f244074b5825fc465b52bac8bc316593ea7586 Add Power BI Securities Finance and prime analytics guides (#108)",
    "e4abef0eaac850f20c269204231c2d4d1bd13007 perf: bound Gold calendar memory with streaming generation and writes (#107)",
    "6c469f732295816a1666085c384b2e12030118fa Make routine Gold incremental and streamline terminal calculations (#106)"
  ],
  "reviewed_digest": "a03179e74d18bfe15ccc517ed4e9a33d385f981a4d9cf73013127c1e00edca50",
  "version": 1
}
<!-- handoff-context:end -->

## Checkpoint history

### Checkpoint 2026-11-18T03:39:58Z | independent-macro-chronological-ecb

Work performed: Implemented automatic chronological ECB release catch-up, separated CLI macro runs from opt-in combined ECB execution, clarified README and Dagster routines, and removed 26 untracked duplicate copies at the user's request.
Stopping point: Live Dagster ECB run 84e6b6a9-7c4f-4c81-a450-7b93d5fc618a recovered November 16 then November 17 with complete coverage and 31,368 current securities; a subsequent CLI poll returned no new releases.
Highest priority: Review independent macro and chronological ECB changes
Next pickup: Review the fix/ecb-chronological-catchup change, reload the Dagster code location after rollout, and launch the documented independent macro and ECB jobs with strict gap handling.
Verification: Fresh final full suite: 2,117 passed and 23 optional skips after updating combined-mode tests to request ECB explicitly. Also 61 focused tests passed, live Dagster catch-up succeeded, CLI repoll was idempotent, and no new documentation link issues were found. Earlier run fb2de09fd0cc45b387f198be4ff88894 completed Gold successfully but failed its ECB stage before this repair; its two stale PCE rejects and unmatched FOMC date remain separate follow-ups.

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
