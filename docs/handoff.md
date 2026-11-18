# Canonical Project Handoff

This is the authoritative project pickup. Local handoffs and task plans defer
to the ordering here; specifications retain authority for requirements and
contracts. Historical evidence below is carried forward, not newly verified.
Workflow: [checkpoint guide](development/handoff_checkpoints.md).

## Current state

Work performed: Implemented Spec 019 with ten report-specific scripts and Dagster jobs, shared typed extraction, configurable multi-directory delivery, failure-safe publication and operating documentation, on top of merged chronological ECB recovery.
Stopping point: All report export functionality is implemented; production destination settings, Dagster reload and Power BI refresh remain operator rollout actions.
Highest priority: Review and configure per-report exports
Next pickup: Review Spec 019 and its export runbook, provision the read-only PostgreSQL DSN and selected destination variables, reload Dagster, then launch chosen exports after verified Gold completion and before pinning Power BI to a complete version.
Verification: 54 focused checks passed; all 22 PostgreSQL projections validated; live funding/liquidity and Dagster prime-financing exports each published to two temporary destinations, with one Dagster materialization. All ten help commands, lint, dependency consistency and new documentation links passed. Final full suite against merged main: 2,159 passed, 20 optional skips; repository hooks passed. Native PyArrow/PostgreSQL execution passed on macOS; Windows export checks are included in CI and remain unverified locally.

## Next up

1. Review and configure per-report exports
   Review Spec 019, configure worker destinations and a read-only PostgreSQL
   identity, reload the code location, then follow Gold → exports → Power BI.
2. Review remaining freshness and FOMC calendar warnings
   Inspect stale PCEPI/PCEPILFE observations and the configured 2027-12-08 FOMC
   date absent from the fetched Fed page. Chronological ECB recovery is merged.
3. Require the checkpoint CI check through repository administration
   The merge-policy requirement remains an administrator action; the existing
   stopped schedules and production rollout gates remain explicit.

## Generated context

<!-- handoff-context:start -->
{
  "changed_paths": [
    ".github/workflows/ci.yml",
    "README.md",
    "config/powerbi_exports.yml",
    "docs/deployment/dagster_runbook.md",
    "docs/handoff.md",
    "docs/powerbi/README.md",
    "docs/powerbi/postgres-parquet-export.md",
    "docs/powerbi/report-exports.md",
    "resources/dagster/jobs/powerbi_credit_conditions_export_job.yaml",
    "resources/dagster/jobs/powerbi_daily_desk_brief_export_job.yaml",
    "resources/dagster/jobs/powerbi_data_reliability_export_job.yaml",
    "resources/dagster/jobs/powerbi_equity_collateral_volatility_export_job.yaml",
    "resources/dagster/jobs/powerbi_etf_collateral_lookthrough_export_job.yaml",
    "resources/dagster/jobs/powerbi_funding_liquidity_export_job.yaml",
    "resources/dagster/jobs/powerbi_prime_factor_residual_export_job.yaml",
    "resources/dagster/jobs/powerbi_prime_financing_basis_export_job.yaml",
    "resources/dagster/jobs/powerbi_prime_market_stress_export_job.yaml",
    "resources/dagster/jobs/powerbi_prime_signal_research_export_job.yaml",
    "scripts/export_powerbi_parquet.py",
    "scripts/powerbi_exports/export_credit_conditions.py",
    "scripts/powerbi_exports/export_daily_desk_brief.py",
    "scripts/powerbi_exports/export_data_reliability.py",
    "scripts/powerbi_exports/export_equity_collateral_volatility.py",
    "scripts/powerbi_exports/export_etf_collateral_lookthrough.py",
    "scripts/powerbi_exports/export_funding_liquidity.py",
    "scripts/powerbi_exports/export_prime_factor_residual.py",
    "scripts/powerbi_exports/export_prime_financing_basis.py",
    "scripts/powerbi_exports/export_prime_market_stress.py",
    "scripts/powerbi_exports/export_prime_signal_research.py",
    "specs/spec019/README.md",
    "src/fred_pipeline/job_runtime.py",
    "src/fred_pipeline/orchestration/config.py",
    "src/fred_pipeline/orchestration/definitions.py",
    "src/fred_pipeline/powerbi_parquet.py",
    "src/fred_pipeline/powerbi_reports.py",
    "tasks/plan.md",
    "tasks/powerbi_report_exports.md",
    "tasks/todo.md",
    "tests/test_powerbi_report_exports.py"
  ],
  "master_mode": "100644",
  "mode": "git",
  "prior_head": "a748624ff21d02b8039c59f0ce35ae76c53a0021",
  "project_digest": "d789104352815f2c2c85bbb95dacf25dfd756e7dcd73f86db2757a82c18b760a",
  "recent_commits": [
    "a748624ff21d02b8039c59f0ce35ae76c53a0021 fix: recover ECB releases in order and separate routine macro jobs (#111)",
    "1779c093e8396071eff2cd95fdbfb7f226fe0697 feat: enforce canonical handoff checkpoints in Git and filesystem workflows (#110)",
    "52e6b1a6070492c4d3e200c75e88e78b7f6892a6 fix: keep local Gold usable when Polars cannot load (#109)",
    "91f244074b5825fc465b52bac8bc316593ea7586 Add Power BI Securities Finance and prime analytics guides (#108)",
    "e4abef0eaac850f20c269204231c2d4d1bd13007 perf: bound Gold calendar memory with streaming generation and writes (#107)"
  ],
  "reviewed_digest": "1aa27cff4db70e2ce99e4f5e2832727f2c50388b4a34a63de380e6b40e977054",
  "version": 1
}
<!-- handoff-context:end -->

## Checkpoint history

### Checkpoint 2026-11-18T04:05:09Z | spec019-powerbi-report-exports

Work performed: Implemented Spec 019 with ten report-specific scripts and Dagster jobs, shared typed extraction, configurable multi-directory delivery, failure-safe publication and operating documentation, on top of merged chronological ECB recovery.
Stopping point: All report export functionality is implemented; production destination settings, Dagster reload and Power BI refresh remain operator rollout actions.
Highest priority: Review and configure per-report exports
Next pickup: Review Spec 019 and its export runbook, provision the read-only PostgreSQL DSN and selected destination variables, reload Dagster, then launch chosen exports after verified Gold completion and before pinning Power BI to a complete version.
Verification: 54 focused checks passed; all 22 PostgreSQL projections validated; live funding/liquidity and Dagster prime-financing exports each published to two temporary destinations, with one Dagster materialization. All ten help commands, lint, dependency consistency and new documentation links passed. Final full suite against merged main: 2,159 passed, 20 optional skips; repository hooks passed. Native PyArrow/PostgreSQL execution passed on macOS; Windows export checks are included in CI and remain unverified locally.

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
