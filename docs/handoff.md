# Canonical Project Handoff

This is the authoritative project pickup. Local handoffs defer to its ordering;
specifications retain authority over contracts. Historical evidence is preserved
below. Workflow: [checkpoint guide](development/handoff_checkpoints.md).

## Current state

Work performed: Reviewed and qualified the FOMC correction, independently verified the matching deployed parser/calendar and expanded health definition, confirmed successful bounded macro/Gold and maintenance runs, and verified the enabled 07:00 New York schedule and first-eligible-date monitor; recurring macro freshness operations remain the highest priority.
Stopping point: Macro_daily is RUNNING in the standalone runtime, with its first eligible clock tick December 6, 2026 at 07:00 America/New_York. The nine-series manual qualification and persisted reconciliation/expanded health passed. The automatic clock-triggered full macro and follow-up chain remain unobserved; ECB/Power BI automation and pricing policies are unchanged.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the December 6 07:00 New York macro run and automatic reconciliation/health follow-ups, inspect the local monitor after its 10:00 deadline and verify source freshness and broader coverage before claiming full-universe or unattended-run acceptance. Preserve stopped ECB/Power BI automation and the current pricing guard.
Verification: The FOMC correction passed 2,341 full-suite tests with 21 optional skips; six focused monitor/follow-up tests passed after the first-eligible-date change. Live FOMC refresh, nine-series macro/Gold, persisted reconciliation and two expanded health runs succeeded; health found zero missing/stale sources and zero errors across 68 DQ checks. Independent SQL found nine valid Gold FOMC dates, unit probability sums and exact SOFR-EFFR parity on 2,165 dates. Runtime file hashes matched reviewed source, macro schedule/next tick and four sensors were verified, heartbeats were recent and HTTP returned 200. First automatic cycle and hosted CI remain unverified.

## Next up

1. Establish recurring macro freshness operations
   Observe the first scheduled 07:00 New York run, automatic follow-up chain,
   monitor, source freshness, and broader coverage. Preserve stopped ECB/Power BI
   automation and current pricing policy.
2. Review the New York business-day freshness contract
   Preserve the newly merged feed's actual source/capture/build dates and
   generation fences. Review consumer 0055's calendars, value dates,
   ingestion deadlines and absolute-age limits before policy implementation
   or activation; retain the current UTC guard meanwhile. See the
   [economic feed operating notes](development/economic_solve_feed.md).
3. Improve historical Gold revision throughput
   Resume the [completed read experiment](../specs/spec021/benchmark_read_probe.md)
   after the user-directed operational work, preserving exact arithmetic,
   concurrency, recovery and complete-workload/full/RSS gates.
4. Verify representative production-volume latency and memory
   Retain sufficient source, clone, index, WAL and temporary capacity;
   bounded cohort results do not establish production-scale acceptance.
5. Resolve backend readiness and deferred hosted verification
   Preserve readiness thresholds and stopped ECB schedules; rerun hosted CI,
   including Windows native imports, when account capacity is restored.

## Generated context

<!-- handoff-context:start -->
{
  "changed_paths": [
    "docs/deployment/dagster_runbook.md",
    "docs/handoff.md",
    "docs/handoffs/fomc_calendar_scraper.md",
    "resources/dagster/macos/check_macro_run.py",
    "resources/dagster/macos/generate_monitor_agent.py",
    "tests/test_macos_monitor_agent.py",
    "tests/test_macro_macos_monitor.py"
  ],
  "master_mode": "100644",
  "mode": "git",
  "prior_head": "928f2eb48dea62adcb4c89480fbe0dcf2d2c1e1e",
  "project_digest": "0ed13c3555760481edc3a9b29ee221bd52b7a14e49e06300b84e462aa4e7b4ca",
  "recent_commits": [
    "928f2eb48dea62adcb4c89480fbe0dcf2d2c1e1e fix: exclude strategy-only dates from the FOMC policy calendar",
    "526a32567c980b1988aab88ad335b79b91e3066b docs: record macro runtime qualification",
    "a938d1fbe993a52527fbac3d2c03845b57efb8f8 feat: add standalone macOS provisioning and monitoring",
    "d04ca822bc3dc4939d956b8953e8ad5542c8c1ab feat: add macro scheduling and macOS recovery tools",
    "b2209198f26893580d048466b6866665bd228675 feat(economics): publish reviewed thirteen-series solve feed (#120)"
  ],
  "reviewed_digest": "9f7de099acec0cfe15a43399b9586a6c0038929baec3a091d95f3e489f230fae",
  "version": 1
}
<!-- handoff-context:end -->

## Checkpoint history

### Checkpoint 2026-12-05T16:28:35Z | fomc-macro-scheduling-acceptance

Work performed: Reviewed and qualified the FOMC correction, independently verified the matching deployed parser/calendar and expanded health definition, confirmed successful bounded macro/Gold and maintenance runs, and verified the enabled 07:00 New York schedule and first-eligible-date monitor; recurring macro freshness operations remain the highest priority.
Stopping point: Macro_daily is RUNNING in the standalone runtime, with its first eligible clock tick December 6, 2026 at 07:00 America/New_York. The nine-series manual qualification and persisted reconciliation/expanded health passed. The automatic clock-triggered full macro and follow-up chain remain unobserved; ECB/Power BI automation and pricing policies are unchanged.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the December 6 07:00 New York macro run and automatic reconciliation/health follow-ups, inspect the local monitor after its 10:00 deadline and verify source freshness and broader coverage before claiming full-universe or unattended-run acceptance. Preserve stopped ECB/Power BI automation and the current pricing guard.
Verification: The FOMC correction passed 2,341 full-suite tests with 21 optional skips; six focused monitor/follow-up tests passed after the first-eligible-date change. Live FOMC refresh, nine-series macro/Gold, persisted reconciliation and two expanded health runs succeeded; health found zero missing/stale sources and zero errors across 68 DQ checks. Independent SQL found nine valid Gold FOMC dates, unit probability sums and exact SOFR-EFFR parity on 2,165 dates. Runtime file hashes matched reviewed source, macro schedule/next tick and four sensors were verified, heartbeats were recent and HTTP returned 200. First automatic cycle and hosted CI remain unverified.

### Checkpoint 2026-12-05T16:24:00Z | supervised-macro-enabled

Work performed: Deployed the reviewed FOMC correction and expanded funding health definition, completed a supervised bounded macro qualification, and enabled the requested daily macro schedule with a first-eligible-date monitor; recurring macro freshness operations remain the highest priority.
Stopping point: The standalone runtime is supervised and macro_daily is running at 07:00 America/New_York; its first eligible run is December 6, 2026. The bounded nine-series qualification passed, while the scheduled run and automatic follow-up chain remain to be observed. ECB schedules and Power BI sensors remain stopped.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the first scheduled macro run and its automatic reconciliation and health follow-ups, inspect the monitor and source freshness, and assess broader series coverage before claiming full-universe qualification.
Verification: FOMC refresh 502b161c-f015-48f0-9a70-20924011762e, bounded nine-series macro/Gold 83432efa-fd03-4d66-90fd-de23072f023e, persisted reconciliation 05ea6480-198b-4d88-b6d4-9bc93afe19dc, and health aef1dbcd-9536-4133-977c-48ea61ba16ec succeeded. Six focused monitor/automation tests and Ruff passed; the monitor reports waiting for its first eligible date, webserver returned HTTP 200, and launchd services and desired schedule/sensor states were checked.

### Checkpoint 2026-12-05T16:16:46Z | fomc-correction-qualified

Work performed: Reviewed the proposed FOMC correction against the Fed announcement and current calendar, corrected strategy-only parsing and the two obsolete configured policy dates, and qualified the source change; recurring macro freshness operations remain the highest priority.
Stopping point: The corrected source passes regression and live-calendar checks. The runtime is drained but still has the prior parser/calendar and narrower funding health definition; daily macro scheduling remains stopped until deployment and the live qualification chain pass. ECB/Power BI automation and pricing policies are unchanged.
Highest priority: Establish recurring macro freshness operations
Next pickup: Back up and deploy the three reviewed runtime files, restart the drained services, verify FOMC refresh and a bounded macro/Gold to persisted reconciliation to expanded health chain, then enable only the 07:00 America/New_York macro schedule if all acceptance checks pass.
Verification: Three regressions reproduced the old parser failure. The corrected full suite passed 2,341 tests with 21 optional skips and 18 existing warnings in 256.38 seconds. A fresh live Fed capture matched the seven 2027 policy-decision dates and corrected future config exactly, preserving the January 2028 notice. Read-only runtime inspection found zero active jobs and confirmed deployed file drift; deployment and scheduler activation have not yet occurred.

### Checkpoint 2026-12-05T15:38:08Z | macro-review-handoff-commit

Work performed: Prepared the operational handoff for commit, documenting the standalone Mac runtime, completed macro/Gold and funding checks, and the proposed FOMC correction awaiting owner review.
Stopping point: The macro job returned partial due to the FOMC warning; the daily schedule remains stopped pending review. Power BI sensors and ECB schedules remain stopped. Provider keys previously appeared in session tool output and were not changed.
Highest priority: Establish recurring macro freshness operations
Next pickup: Obtain the owner decision on the proposed FOMC correction; if approved, integrate and qualify it, load expanded health checks into the drained runtime, rerun necessary checks and enable the 07:00 New York macro schedule only after acceptance. Preserve ECB schedules and pricing policies.
Verification: For this checkpoint git diff --check passed. Earlier live source-run, funding reconciliation, health, service restart, notification and isolated parser evidence is carried forward from the preceding checkpoint; those checks were not repeated.


### Checkpoint 2026-12-05T07:40:35Z | macro-fomc-revision-review

Work performed: Provisioned the configurable standalone Mac runtime, verified supervised services and restart, installed the local missed-run monitor and completed a macro/Gold run plus funding reconciliation and health checks. Investigated the FOMC warning and prepared a parser/calendar correction for owner review.
Stopping point: Macro run b9c50113-116b-4501-8a60-c650b3899da1 was partial due to a FOMC refresh warning; Gold succeeded. The user decision on two FOMC date corrections is pending, so the macro schedule remains stopped. Power BI sensors and ECB schedules remain stopped. An inspection printed two existing provider keys in session tool output; credentials were not changed.
Highest priority: Establish recurring macro freshness operations
Next pickup: Obtain the owner decision on the proposed FOMC correction; if approved, integrate and qualify it, load the expanded health checks into the drained runtime, rerun the necessary checks and enable the 07:00 New York macro schedule only after acceptance. Preserve ECB schedules and pricing policies.
Verification: All 1,284 selected source series and Gold succeeded; overall macro verdict was partial. Persisted nine-series reconciliation and independent health succeeded, with no missing/stale series and zero DQ errors across 9,100 checks. Fed revised 2027 schedule confirms the mismatch; proposed parser returned seven decision dates and focused FOMC tests passed in an isolated copy. Both services restarted and local monitor test notification was confirmed; privacy setting restored.


### Checkpoint 2026-12-05T05:34:13Z | standalone-runtime-update-publication

Work performed: Packaged the configurable standalone macOS provisioner, local monitor-agent generator, overdue running-job notices and expanded funding Gold health evidence for the requested commit/push; verified the source update and checked actual runtime state while retaining recurring macro freshness operations as the highest priority.
Stopping point: The standalone runtime is operating, but macro run b9c50113-116b-4501-8a60-c650b3899da1 is still STARTED and no reconciliation or health run is recorded. Four macro follow-up sensors are running; the daily macro schedule remains inactive and ECB/Power BI automation remains stopped. This source commit is separate from the deployed runtime copy; complete operational qualification before activation.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the supervised Gold run to completion, verify persisted reconciliation and health, then update the separate runtime copy after draining work and load the expanded funding-tape/calendar checks. Qualify missed-run response and activate the agreed 07:00 New York daily schedule only after all checks pass; preserve ECB, Power BI and pricing policies.
Verification: All 48 focused Dagster, runtime, Power BI, provisioning and monitoring tests passed in 6.64 seconds; pinned Ruff and document-staleness/whitespace checks passed. Read-only standalone Dagster ledger inspection confirmed the macro run STARTED with no follow-up run yet and four enabled macro sensors. The earlier 2,333-pass full suite and December 4 funding recovery are carried-forward evidence, not rerun for this update; completed live Gold/follow-up and unattended scheduling acceptance remain unverified.

### Checkpoint 2026-12-05T05:27:17Z | macro-gold-in-progress

Work performed: Provisioned the configurable standalone Mac runtime, verified supervised service restarts and installed the local missed-run monitor. Launched the macro/Gold job; improved configurable provisioning and monitoring scripts and expanded funding health relations.
Stopping point: Macro job b9c50113-116b-4501-8a60-c650b3899da1 remains running in Gold; reconciliation and health have not run. The daily macro and ECB schedules and Power BI sensors remain stopped. The desktop notification test was seen after temporarily allowing sharing notifications; the original privacy preference was restored.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the Gold stage to completion, run persisted reconciliation and health, load the expanded health definition, and activate the daily 07:00 New York macro schedule only if all checks pass. Preserve ECB schedules and pricing policies.
Verification: Audit recorded all 1,284 selected ingestion series succeeded with zero failures; Gold remains running. Both services survived restart and webserver returned HTTP 200; the monitor ran and a test notification was confirmed by the user. Six isolated provisioning, monitoring and follow-up tests and Ruff checks passed. Earlier funding recovery evidence is carried forward.


### Checkpoint 2026-12-05T05:15:50Z | macro-health-scope

Work performed: Provisioned a configurable standalone Mac runtime, verified supervised restarts and installed a local missed-run monitor. The supervised incremental macro/Gold pass is in progress; expanded automated funding health evidence to include the funding tape and market calendar.
Stopping point: Macro job b9c50113-116b-4501-8a60-c650b3899da1 is running; reconciliation and health have not run. The daily macro and ECB schedules and Power BI sensors remain stopped. The monitor reported waiting; visual notification confirmation is pending.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the current macro pass, run persisted reconciliation and health, qualify follow-up chain and monitor, and activate the 07:00 New York schedule only after checks pass. Preserve ECB schedules and pricing policies.
Verification: At the latest audit check the macro pass reported 816 of 1,284 series succeeded and zero failed. Three isolated follow-up tests passed with expanded Gold relations. Both services survived restart and webserver returned HTTP 200; the local monitor reported waiting. Earlier funding-recovery evidence is carried forward.


### Checkpoint 2026-12-05T05:12:25Z | standalone-macro-running

Work performed: Provisioned the configurable standalone Mac runtime, verified launchd restarts and installed an opt-in local missed-run monitor. The supervised macro/Gold job is running with outbound alert delivery suppressed.
Stopping point: Macro job b9c50113-116b-4501-8a60-c650b3899da1 is running; reconciliation and health have not run. The daily macro and ECB schedules and Power BI sensors remain stopped. The local monitor has run and is waiting for its 10:00 New York deadline; desktop delivery is unverified.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the macro run to completion, run and verify persisted reconciliation and health, validate missed-run notification delivery, and enable the daily 07:00 New York macro schedule only if checks pass. Preserve ECB and pricing policies.
Verification: Daemon and loopback webserver survived restart, webserver returned HTTP 200, and the local monitor ran once and recorded waiting. Audit showed the macro run still running with 416 of 1,284 series succeeded and no failures at the check. Four isolated provisioner/monitor tests passed; previous funding recovery evidence is carried forward.


### Checkpoint 2026-12-05T05:10:21Z | local-macro-monitor-prepared

Work performed: Provisioned a configurable private Mac runtime, repointed launch agents and proved supervised restart; launched the incremental macro/Gold job. Added an opt-in configurable local missed-run agent generator.
Stopping point: The macro job is in progress; reconciliation and health have not yet run. The daily macro and ECB schedules remain stopped and Power BI sensors remain stopped. The local monitor agent is generated but not installed or verified; external alert delivery is suppressed in the runtime.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the macro run to completion, run and verify persisted reconciliation and health, deploy and verify the local missed-run notice, then enable the 07:00 New York macro schedule only if checks pass. Preserve ECB schedules and pricing policies.
Verification: Dagster services ran after restart and the webserver returned HTTP 200. The new instance showed ECB, macro and Power BI automation stopped before macro follow-up sensors were enabled. Dependency and provisioner checks passed; the monitor-generator isolated test passed. The macro job remains STARTED; no source-run completion is claimed.


### Checkpoint 2026-12-05T05:09:13Z | standalone-macro-runtime-in-progress

Work performed: Provisioned a configurable private standalone Mac runtime outside Documents, repointed the existing user launch agents, disabled external alert delivery for that runtime, verified both services restart, and launched one supervised macro/Gold job with the daily schedule stopped.
Stopping point: The supervised macro job is in progress; reconciliation and health have not yet run. The daily schedule and ECB schedules remain stopped, Power BI sensors are stopped, and the missed-run monitor is prepared but not activated. Runtime has new Dagster state; the prior checkout and its history remain intact.
Highest priority: Establish recurring macro freshness operations
Next pickup: Observe the current macro job to completion, run and verify persisted reconciliation and health, deploy and verify missed-run monitoring, and activate the 07:00 New York macro schedule only if all checks pass. Preserve ECB schedules and pricing policies.
Verification: Both launch agents reached running state and survived a supervised restart; the local webserver returned HTTP 200. The new instance showed ECB, macro and Power BI stopped before enabling only macro follow-up sensors. Dependency check passed; the configurable provisioner passed an isolated path/replacement test. Source job status STARTED; no completion claimed.


### Checkpoint 2026-12-05T05:01:50Z | funding-macro-operations-publication

Work performed: Reviewed and packaged all fourteen funding recovery, stopped macro scheduling, macOS service/monitoring, test and documentation changes for the requested commit and push; applied the pinned formatting/lint fixes and retained recurring macro freshness operations as the highest priority.
Stopping point: The branch contains verified recovery documentation, a stopped configurable 07:00 New York macro schedule with reconciliation/health follow-ups, and opt-in macOS supervision and run-ledger monitoring. The latest operator checkpoint records installed agents unloaded/disabled after Documents access was denied; unattended activation and restart qualification remain pending.
Highest priority: Establish recurring macro freshness operations
Next pickup: Resolve macOS background access for the installed disabled agents, prove supervised execution/restart, writer exclusion and missed-run checks, then activate the agreed macro cadence only after qualification. Preserve stopped ECB schedules, paused Power BI sensors and the current pricing policy.
Verification: The permitted full suite passed 2,333 tests with 21 optional skips and 18 existing backfill deprecation warnings in 275.65 seconds; the separate monitor test also passed. Pinned Ruff, shell syntax, credential-literal, document-link and staleness checks passed. The initial sandbox run had eleven localhost socket failures/errors, resolved by the permitted rerun. Earlier live funding recovery evidence is carried forward; hosted CI and supervised runtime activation remain unverified.

### Checkpoint 2026-12-05T04:54:07Z | macro-launch-agents-disabled

Work performed: Paused the two Power BI sensors and installed dedicated Mac user launch-agent files; after macOS denied Documents access, unloaded and disabled both agents. Added a local missed-run ledger checker with optional notification.
Stopping point: Both launch agents are installed, unloaded and disabled; macro and follow-up schedules are stopped. Background access resolution remains pending. The missed-run checker is not installed as an agent, and no supervised macro or follow-up run occurred. ECB schedules and credentials remain unchanged.
Highest priority: Establish recurring macro freshness operations
Next pickup: Resolve macOS Documents access, re-enable services, complete supervised run and restart proof, deploy and verify missed-run checks, and enable the 07:00 New York schedule only after checks pass. Preserve ECB and pricing policies.
Verification: Launchctl reported both user agents disabled after their initial exit 126 with macOS Operation not permitted. Five focused actual-checkout tests, including monitor, follow-ups and agent generation, passed; git diff --check passed. Earlier funding recovery evidence is carried forward.


### Checkpoint 2026-12-05T04:53:26Z | macro-missed-run-monitor

Work performed: Paused the two Power BI sensors and installed dedicated Mac user launch-agent files, then stopped the services after macOS denied background Documents access. Added an offline-tested scheduled-run ledger check with optional local notification for missing, failed or incomplete macro chains.
Stopping point: The Mac launch agents are installed but unloaded; macro and follow-up schedules remain stopped. The background access decision is pending. The missed-run checker is not installed as a launch agent, and no supervised macro or follow-up run occurred. ECB schedules and credentials remain unchanged.
Highest priority: Establish recurring macro freshness operations
Next pickup: Resolve macOS Documents access, complete a supervised run and restart proof, deploy and verify the missed-run checker, and enable the 07:00 New York schedule only when checks pass. Preserve existing ECB and pricing policies.
Verification: The isolated monitor test exercised missing, reconciliation, health and success paths against a disposable SQLite ledger. Earlier launch attempts exited 126 with macOS Operation not permitted; both services were booted out. Sensor metadata confirmed the two Power BI sensors stopped. Previous tests and funding recovery evidence are carried forward.


### Checkpoint 2026-12-05T04:51:49Z | macos-runtime-access-blocked

Work performed: Paused the two previously running Power BI sensors and installed dedicated user launch-agent files for the existing Mac Dagster instance. Attempted to start the services, then stopped them after macOS blocked background access to Documents.
Stopping point: Launch agents are installed but unloaded; macro and follow-up schedules remain stopped. No supervised macro job ran, no production data was written in this attempt, and ECB schedule state was not changed. The owner was asked to resolve macOS Documents access. Missed-run monitoring and runtime restart proof remain open.
Highest priority: Establish recurring macro freshness operations
Next pickup: Resolve macOS Documents access for the background services, verify exclusive runtime and restart behavior, run the supervised macro/reconciliation/health sequence, establish missed-run notice and only then enable the 07:00 New York macro schedule.
Verification: Power BI sensor stop commands succeeded and read-only instance metadata confirmed both stopped. Both installed services initially exited 126 with macOS Operation not permitted on the checkout; both were booted out. Existing ECB schedules were not activated. Earlier tests and funding recovery evidence are carried forward.


### Checkpoint 2026-12-05T04:40:20Z | macro-macos-supervision-preparation

Work performed: Added a stopped configurable daily macro schedule, persisted reconciliation and health follow-up sensors, and portable macOS user launch-agent generation; retained the funding recovery changes.
Stopping point: The launch agents are generated only on request and are not installed. Macro scheduling and follow-up sensors remain stopped; two existing Power BI sensors are marked running and the owner choice on their state is pending. Overlap, missed ticks and independent monitoring require qualification. Credentials, grants and ECB schedules were not changed.
Highest priority: Establish recurring macro freshness operations
Next pickup: Resolve the existing Power BI sensor state, finish the supervised Mac runtime and verify writer exclusion, health follow-ups and missed-tick response before activating macro scheduling; retain stopped ECB schedules and current pricing rules.
Verification: Thirty-two Dagster tests passed in the actual checkout; the isolated macOS plist generator test and shell syntax check passed. The custom code-location example loaded. The Mac daemon and scheduled source writes were not started.


### Checkpoint 2026-12-05T04:39:41Z | configurable-macro-followups

Work performed: Added a stopped macro schedule and prepared configurable daily macro, persisted funding reconciliation and health follow-up definitions, without changing existing ECB schedules or credentials.
Stopping point: The macro schedule and follow-up sensors remain stopped. The selected Mac supervisor is not running; two existing Power BI sensors are marked running, and the owner choice on their state is pending. Overlap, missed-tick recovery and independent monitoring still require operational qualification.
Highest priority: Establish recurring macro freshness operations
Next pickup: Resolve the existing Power BI sensor state, finish the supervised Mac runtime and verify writer exclusion, health follow-ups and missed-tick response before activating macro scheduling; retain stopped ECB schedules and current pricing rules.
Verification: Thirty-two isolated Dagster tests passed, including winter/summer schedule timing, configurable definitions, success and failure follow-up routing, and unaffected Power BI tests. The example custom code location loaded. The Mac daemon and scheduled production runs were not started.


### Checkpoint 2026-12-05T04:33:24Z | stopped-macro-schedule

Work performed: Prepared an opt-in stopped development PostgreSQL macro schedule for 07:00 daily America/New_York, retaining Gold, FOMC and due gating; preserved the separate ECB schedules and existing funding recovery work.
Stopping point: The macro schedule remains stopped. Mac supervision, follow-up reconciliation and health ordering, runtime overlap and missed-tick safeguards, and independent monitoring are not yet established. Prior funding recovery changes remain uncommitted; credentials, grants and ECB schedules were not changed.
Highest priority: Establish recurring macro freshness operations
Next pickup: Finish and verify the supervised Mac runtime and follow-up reconciliation and health policy, writer exclusion and missed-tick response before activating the new macro schedule; preserve stopped ECB schedules and existing pricing rules.
Verification: Twelve isolated Dagster job tests passed, including daily schedule evaluation and winter/summer New York timing. No live database read, runtime launch or scheduler activation was performed for this checkpoint; prior funding recovery evidence is carried forward.


### Checkpoint 2026-12-05T04:30:35Z | funding-branch-current-remote-main

Work performed: Created fix/funding-freshness-recovery from freshly fetched origin/main b220919, including the merged thirteen-series economic feed; reconciled the remote and local handoffs while preserving both histories and the verified funding-recovery documentation.
Stopping point: The new branch starts at the current remote main tip. The incident record, Dagster recovery guidance and reconciled master remain uncommitted working-tree changes. Funding recovery evidence is retained; recurring macro scheduling remains unconfigured and the New York business-day pricing proposal remains unapproved.
Highest priority: Establish recurring macro freshness operations
Next pickup: Choose the owning supervised runtime and agree the macro/Gold and persisted reconciliation cadence on the confirmed PostgreSQL target, preserving writer serialization, readiness policy and stopped ECB schedules. Keep the current pricing freshness guard until the separate New York business-day contract is reviewed; then resume the retained performance backlog.
Verification: HEAD equals fetched origin/main b220919 with zero commits ahead or behind. Both prior handoff histories and the two other recovery documents are preserved. Earlier live recovery evidence is carried forward, not rerun: both incremental Gold jobs reported 56 outputs with no failures, 66 recent source/tape dates and 2,165 common SOFR-EFFR dates matched, and nine funding freshness records were present. No commit, push, scheduler activation or new production verification occurred.

### Checkpoint 2026-12-05T04:15:54Z | funding-freshness-recovered

Work performed: Investigated the deployed local warehouse and manual scheduler paths, recovered the configured funding tape and stress dependencies with targeted incremental ingestion/Gold jobs, persisted funding freshness metadata, and documented exact recovery commands; recurring macro operations now take priority over the retained performance backlog.
Stopping point: The four requested Silver/Gold dates match FRED: SOFR/EFFR December 3, WRESBAL December 2 and RRPONTSYD December 4. All nine funding sources have nonstale metadata; stress reaches December 3 and calendars December 7 because FRED prepublished IORB dates. Recurring macro scheduling remains unconfigured.
Highest priority: Establish recurring macro freshness operations
Next pickup: Choose the owning supervised runtime and agree the macro/Gold and persisted reconciliation cadence on the confirmed PostgreSQL target; preserve writer serialization, readiness policy and stopped ECB schedules. Review the December 4 incident record before activation, then resume historical Gold revision throughput work.
Verification: All eight supported Dagster recovery/maintenance runs succeeded; each incremental Gold job reported 56 outputs and zero failures. Final SQL matches all 66 recent source/tape dates and all 2,165 SOFR-EFFR common historical dates exactly, with nine nonstale records and complete calendar bounds. The full suite, hosted CI, production scheduler cutover and broader macro readiness were not reverified; no forced rebuild, backfill, credentials/grants or runtime code changes were made.

### Checkpoint 2026-12-05T04:03:33Z | economic-feed-feature-delivery

Work performed: Prepared the user-authorized feature delivery of spec022: complete thirteen-series economic feed, missing average manifests, actual UTC build metadata, guarded source revisions, audited publication, safe errors and rollback evidence. Reviewed the staged tree and synchronized the checkpoint before commit and push.
Stopping point: This checkpoint delivers the verified source slice on fix/ibal-economic-feed. The thirteen-series refresh succeeded, but current pricing admission still follows the existing one-day UTC rule. The consumer's New York business-day proposal remains a draft for user/source-owner review; no policy or production pricing activation is included.
Highest priority: Review the New York business-day freshness contract
Next pickup: Review consumer 0055's calendars, value dates, proposed ingestion deadlines and absolute-age guard before authorizing implementation. Keep actual observation/availability/build dates and generation fences; manual refresh and rollback are documented in docs/development/economic_solve_feed.md.
Verification: Prior implementation evidence is unchanged: 2,321 full-suite tests passed with 21 optional skips and 18 existing warnings; 35 subsequent focused feed/client tests passed and the separately enabled live rollback test passed. Thirteen real quotes, source metadata and cohort hash reconciled in the consumer. Remote refs were fetched; staged whitespace and checkpoint validation passed before this delivery checkpoint update. Commit/push hooks and remote-head equality will verify publication. Hosted CI, production pricing and new-policy activation remain unverified or unapproved.

### Checkpoint 2026-12-05T03:49:50Z | economic-solve-feed-refresh

Work performed: Implemented spec022's separate thirteen-series economic solve feed, added missing 90/180-day SOFR average manifests, executed the audited real FRED refresh and atomically published typed quotes. Fixed reviewed revision, point-in-time, generation ordering, audit and credential-error boundaries; consumer reader fixes and source reconciliation are in InventoryBallast 0054.
Stopping point: Local changes remain uncommitted on fix/ibal-economic-feed in the isolated persistent worktree. All thirteen series are present with December 3 observations, December 4 selection cutoff and actual December 5 UTC build. The consumer's current one-day UTC rule correctly refuses the cohort after UTC midnight; the user requested a separate New York business-day design for review, not activation.
Highest priority: Review the New York business-day freshness contract
Next pickup: Review the consumer's 0055 proposal, source-specific calendars/value dates, ingestion deadlines and absolute-age guard before changing policy. Keep the source feed's actual dates, aware availability, audited complete publication and generation fences; use docs/development/economic_solve_feed.md for manual refresh.
Verification: Full upstream suite passed 2,321 tests with 21 optional skips and 18 existing warnings; subsequent narrow safety defenses passed 35 focused feed/client tests. A separately enabled live PostgreSQL failure-after-delete rollback test passed. All thirteen raw quotes, bases, availability and source hash reconciled in the consumer. Manifest validation, targeted Ruff and compilation passed. Review findings were corrected; the last small implicit-current consumer guard received focused regression rather than another exhaustive audit. Current UTC pricing admission, real-book margins, policy promotion and hosted/production deployment remain unverified or unapproved. Final staged checkpoint validation, targeted lint/compilation and whitespace checks passed.

### Checkpoint 2026-11-24T16:40:23Z | bounded-benchmark-read-rejected

Work performed: Completed benchmark-read attribution, a bounded query candidate, its full suite and three clean all-output pairs; rejected the candidate and restored the retained runtime, reaffirming historical Gold revision throughput as the highest priority.
Stopping point: Candidate 41a3fee improves isolated reads 31.4% but worsens revision/append medians 16.7%/3.0%; all outputs and full/RSS budgets pass. Source, configuration and tests are restored exactly to c381233, with no runtime change retained.
Highest priority: Improve historical Gold revision throughput
Next pickup: Measure actual CPU and input preparation for lead-lag/Treasury rolling and serial correlation; preserve current concurrency, exact arithmetic and recovery, do not sum overlapping elapsed spans, and require complete-workload gains plus all-output/full/RSS gates before retention.
Verification: All 885 Gold table comparisons match across five workloads in three clean pairs. The rejected candidate passed 24 focused checks and 2,319 full-suite tests with 40 optional skips; full time improves 4.5% and RSS rises 0.17%. Fifteen restored checks pass, with the retained 2,309-pass suite carried forward. All owned databases are removed; the 50% routine gate is false and production/hosted checks remain unverified.

### Checkpoint 2026-11-24T16:12:40Z | bounded-benchmark-read-candidate

Work performed: Separated benchmark-vintage read phases and implemented a measured exact per-series query with bounded cursor consumption; historical Gold revision throughput remains the highest priority.
Stopping point: The candidate preserves complete read hashes and reduces read-component median 31.4%; focused and full tests pass. It is not yet accepted, pending three clean all-output workload pairs and full/RSS budgets.
Highest priority: Improve historical Gold revision throughput
Next pickup: Compare frozen baseline c381233 and this bounded-read candidate in three clean alternating pairs across all five workloads; require all 59 outputs and existing full/RSS budgets, then retain or reject honestly without inferring the 50% objective from component gains.
Verification: Three actual-method read pairs match all 32,341 ordered rows, with medians 90.833 versus 62.342 ms. All 24 focused checks pass; full suite passes 2,319 tests with 40 optional skips and 263 deprecation warnings in 196.42 seconds. Owned databases are removed. Complete workload/full/RSS acceptance is pending; production/hosted verification remains unverified.

### Checkpoint 2026-11-23T16:04:29Z | terminal-plans-config-reuse-diagnosis

Work performed: Inspected actual terminal rolling DELETE and benchmark-vintage SELECT plans, measured configuration/dimension costs, and tested build-local YAML reuse and local sort memory; historical Gold revision throughput remains the highest priority.
Stopping point: Full rolling DELETE scans and the existing Silver index explain the plans. Reject generic YAML reuse after a 5.7% worse revision median; eliminating the SELECT sort spill gives mixed complete-read pairs. Runtime code and settings remain unchanged.
Highest priority: Improve historical Gold revision throughput
Next pickup: Separate benchmark-vintage server, driver materialization and exact as-of-selection costs before a streaming or bounded-read candidate; keep the larger core/serial and parallel budgets visible, preserve validation and atomic recovery, and require three clean all-output pairs plus full/RSS budgets for any retained runtime change.
Verification: Nine Gold trials match all 59 retained-reference table counts/hashes; six read trials preserve all 32,341 ordered rows. Complete 135-span profiles, 15 focused tests and prototype freshness/isolation checks pass. All benchmark/test databases are removed and source/configuration trees are unchanged. Earlier 2,309-pass suite and clean acceptance are carried forward; the 50% routine gate is false and production/hosted checks remain unverified.

### Checkpoint 2026-11-23T13:50:37Z | indexed-core-copy-sql-diagnosis

Work performed: Completed indexed core z-score row/CSV comparisons and sanitized SQL diagnosis across 18 cloned revision trials; retained historical Gold revision throughput as the highest priority.
Stopping point: Normal row/CSV write medians are 0.219/0.242 seconds with mixed pairs and overlapping ranges, so runtime routing is unchanged. SQL tracing exposes terminal rolling deletes and benchmark-vintage reads; remaining gaps cluster around configuration and dimension construction.
Highest priority: Improve historical Gold revision throughput
Next pickup: Inspect terminal rolling DELETE and benchmark-vintage SELECT plans on owned clones, then measure configuration/dimension construction within the located intervals; preserve exact outputs, atomic recovery and the retained stream's full/RSS budgets, requiring three clean pairs for any runtime candidate.
Verification: All 18 trials match 59 Gold table counts/hashes, with complete exclusive profiles and a 0.056-second median left in other source intervals. Ten attribution/gate tests pass; all benchmark databases are removed and source/configuration trees are unchanged. Earlier 2,309-pass suite and acceptance are carried forward, not rerun; the 50% routine gate remains false and production/hosted checks remain unverified.

### Checkpoint 2026-11-23T13:24:18Z | retained-revision-cost-ranking

Work performed: Re-ranked the retained candidate's six revision profiles with exclusive accounting, baseline comparisons and an actionable table-specific investigation order.
Stopping point: Core refresh and other timed serial stages now lead the ranking; core rolling z-score writes regress in all three pairs, and 0.514 seconds remains unattributed without SQL tracing. No runtime code was changed.
Highest priority: Improve historical Gold revision throughput
Next pickup: Compare row versus CSV transport for indexed core rolling z-scores with matching revision/delete state, and use sanitized SQL attribution to close the wall-time gap before further optimization; preserve the retained stream and all existing budgets.
Verification: Six complete 112-span profiles reproduce stored exclusive totals; all 885 prior table comparisons and the three-pair gate revalidate. Core/serial medians are 0.751/0.694 seconds; core rolling writes are 0.216 versus 0.172 seconds with equal rows. Ten attribution/gate tests pass. Earlier 2,309-pass suite is carried forward, not rerun; no database or provider work occurred, and production/50% acceptance remains unverified.

### Checkpoint 2026-11-23T13:05:19Z | bounded-gold-stream-verified

Work performed: Completed serialization/transfer attribution, bounded shared-COPY writes, exact symmetric OLS reuse and inventory/calendar scan improvements; rejected the first memory-regressing variant and retained the measured 8,192-row stream.
Stopping point: The bounded slice is verified and retained, with faster routine medians and full/RSS budgets satisfied; the original 50% objective and production-volume acceptance remain unverified.
Highest priority: Improve historical Gold revision throughput
Next pickup: Profile remaining historical-revision costs before further changes and obtain a representative-capacity target to establish the original timing/memory objective; preserve readiness policy and stopped ECB schedules.
Verification: Three clean 16f2f27/a3008e3 pairs match all 59 Gold tables in five workloads on 452,573 Silver rows. Median reductions are 7.7% unchanged, 8.9% append, 13.1% revision and 2.7% full; worker RSS rises 7.94%, within 10%. Complete suite: 2,309 passed, 40 optional skips, 261 deprecation warnings. Benchmark/test databases are removed; the 50% incremental routine gate is false and production-scale performance is unverified.

### Checkpoint 2026-11-23T12:37:48Z | bounded-copy-stream-retune

Work performed: Rejected the first combined bulk/statistics/scan trial for a 10.39% RSS regression and negligible revision gain, then reduced dictionary frames to 8,192 rows within a shared COPY stream.
Stopping point: The revised stream passes exact-value, resource-bound, fallback and rollback checks; its complete suite and three fresh all-output Gold pairs remain before acceptance.
Highest priority: Improve historical Gold revision throughput
Next pickup: Finish the revised full suite and compare the frozen stream against 16f2f27 in three fresh clean pairs, retaining exact outputs and the existing 10% full/RSS budgets.
Verification: Eleven focused PostgreSQL cases pass for the revised stream. The rejected b082800 trial matches all 59 Gold tables in all five workloads across three pairs, but revision improves only 0.9% and RSS rises 10.39%; its suite passed 2,308 tests with 40 optional skips. All trial databases are removed; revised complete-suite and timing acceptance remain pending.

### Checkpoint 2026-11-23T10:15:31Z | measured-gold-validation-scans

Work performed: Completed measured bulk-write and symmetric OLS changes with exact single-pass Latest inventory and grouped market-calendar validation.
Stopping point: Focused checks and three alternating scan comparisons pass; the complete regression suite and three clean all-output Gold pairs remain before accepting the candidate.
Highest priority: Improve historical Gold revision throughput
Next pickup: Finish the full suite, compare the frozen candidate against 16f2f27 in three alternating uninstrumented all-output pairs, then keep or revert based on complete evidence.
Verification: All 69 focused scan/calendar/core cases pass on SQLite and PostgreSQL, retaining duplicate/null/name checks and rollback. Three exact scan pairs have inventory medians 0.0497 versus 0.0344 seconds and calendar medians 0.1247 versus 0.0972 seconds; earlier write/statistics evidence is carried forward. Probe databases are removed; complete Gold timing and full-suite acceptance remain pending.

### Checkpoint 2026-11-23T04:25:26Z | symmetric-ols-products

Work performed: Added measured symmetric OLS product reuse after bounded scalar Gold CSV writes, preserving each sum's original floating-point order.
Stopping point: Lead-lag component medians improve from 0.1157 to 0.0942 seconds with exact outputs; validation/inventory scan follow-ups and complete Gold acceptance remain pending.
Highest priority: Improve historical Gold revision throughput
Next pickup: Implement and verify only measured exact validation/inventory scan changes, then freeze the candidate and run the full suite and three clean all-output pairs.
Verification: All 27 statistical tests pass, including exact RSS and a symmetric-product operation budget; three alternating real-history CPU pairs preserve every output bit. Earlier ten PostgreSQL checks and four COPY probes are carried forward; complete Gold timing and full-suite acceptance remain pending.

### Checkpoint 2026-11-23T04:22:24Z | bounded-scalar-gold-copy

Work performed: Separated serialization from PostgreSQL transfer in four bounded real-cohort probes and implemented bounded native CSV for seven scalar Gold outputs.
Stopping point: The bulk-write candidate passes focused parity, fallback and rollback checks; statistical and scan follow-ups and clean three-pair all-output timings remain before acceptance.
Highest priority: Improve historical Gold revision throughput
Next pickup: Measure arithmetic-preserving statistical changes and exact validation/inventory scans, then freeze the candidate and run three clean all-output pairs.
Verification: Four component probes preserve complete COPY hashes on the 49-ID/452,573-Silver-row cohort; ten focused PostgreSQL cases pass, including float bits, bounded owner-thread writes, fallback and rollback. Probe databases are removed; complete Gold timing and full-suite acceptance remain pending.

### Checkpoint 2026-11-23T00:41:25Z | entity-scoped-rolling-rejected

Work performed: Ran and rejected an exact entity-scoped DGS10 rolling-write candidate after clean all-output pairs; its implementation is reverted because historical revision regressed 20.1%.
Stopping point: The branch retains benchmark evidence only; the candidate preserved all 59 Gold outputs but missed the routine gate, so historical revision throughput remains unresolved.
Highest priority: Improve historical Gold revision throughput
Next pickup: Select a different measured historical-revision bottleneck; do not revive entity-scoped rolling writes without a new hypothesis that can improve complete paired timings.
Verification: Clean three-pair baseline `72eeb18` versus rejected `ffafd13` matches all 59 Gold data tables in five workloads on 452,573 Silver rows; revision medians are 4.146 versus 4.978 seconds. Candidate rollback/parity tests and the elevated full suite pass; owned databases are removed.

### Checkpoint 2026-11-23T00:06:23Z | entity-scoped-rolling-replacement

Work performed: Implemented exact entity-scoped rolling replacement for current-Latest revisions, so DGS10 rewrites its Treasury suffix and five dependent curve-spread suffixes rather than both complete rolling tables.
Stopping point: Python/Polars rollback and 60-Gold-table forced-full parity pass; a clean uninstrumented real-cohort three-pair comparison remains before making a historical-revision timing claim.
Highest priority: Improve historical Gold revision throughput
Next pickup: Run clean uninstrumented all-output pairs against the entity-scoped rolling candidate, record parity/timing honestly, and only then assess the historical-revision target.
Verification: New DGS10 revision regression covers scoped writes, injected-write rollback and all 60 Gold data-table forced-full parity in Python and Polars; the elevated full suite passes with 18 existing backfill warnings, while optional local PostgreSQL checks skip without a service.

### Checkpoint 2026-11-22T01:25:36Z | revision-attribution-results

Work performed: Completed three bounded historical-revision attribution pairs with exclusive Gold phase totals and sanitized SQL operation spans, identifying terminal writes as the largest direct phase.
Stopping point: Terminal writes take a 0.825-second median of the 3.283-second candidate revision root; no optimization beyond the diagnostic instrumentation has been made. Revision still misses its 50% target and production-volume performance remains unverified.
Highest priority: Improve historical Gold revision throughput
Next pickup: Establish whether DGS10 historical revisions require every terminal rolling-table row, then remove only proven avoidable work and repeat clean uninstrumented all-output pairs.
Verification: Three alternating diagnostic pairs match all 59 Gold tables in all five workloads on 452,573 Silver rows; candidate attribution is complete and run-owned databases are removed. Full suite: 2,268 passed, 59 skipped and 260 warnings in 186.73 seconds; lint, format and handoff structure pass.

### Checkpoint 2026-11-22T00:48:49Z | revision-attribution-instrumentation

Work performed: Added a bounded historical-revision attribution mode to the PostgreSQL Gold benchmark, with exclusive phase totals and opt-in sanitized SQL operation spans.
Stopping point: PR #117 is merged as 5990ec5; hosted CI remains unavailable by decision. The profiler is ready for a fresh three-repeat bounded diagnostic, while revision still misses its 50% target and production-volume performance remains unverified.
Highest priority: Profile historical Gold revision throughput
Next pickup: Run the three-pair `--revision-attribution` diagnostic against the captured cohort, inspect direct phase and SQL-operation costs, then optimize only a measured bottleneck.
Verification: Focused benchmark and throughput checks: 20 passed, 7 optional PostgreSQL checks skipped because the local service is unavailable; lint, format and handoff structure pass. Earlier three-pair output parity and timing evidence is carried forward; this new diagnostic has not yet run.

### Checkpoint 2026-11-19T20:11:25Z | spec021-hosted-ci-block

Work performed: Published the complete bounded Gold implementation and evidence in PR #117, verified clean synchronization and all disposable database cleanup, then diagnosed the immediate hosted CI failures through the job annotation.
Stopping point: PR #117 is open and unmerged; all local verification is complete. Hosted CI did not start because GitHub reports failed account payments or an insufficient spending limit. No runner steps executed, so Windows/hosted checks remain unverified. Bounded revision timing still misses 50%; production-volume performance remains unverified.
Highest priority: Review bounded Gold throughput changes and remaining performance targets
Next pickup: Resolve the GitHub Actions account billing/spending-limit block and rerun PR #117 CI, then review the implementation and remaining historical revision/full-scale performance targets. Preserve dataset readiness thresholds and continue the separately tracked source-quality repairs.
Verification: Local suite: 2,286 passed, one optional PySpark skip and 18 existing warnings. Three tuned pairs match all 59 Gold tables across all five workloads, with 52.5% unchanged, 51.0% append, 35.7% revision and 19.0% worker RSS reductions; full time approximately flat. All lint/format/dependency/link/credential/handoff checks pass and owned benchmark/test databases are removed. GitHub job metadata has empty runner/steps; its failure annotation explicitly names account payments/spending limit. No code change or billing modification was made to address this external block.

### Checkpoint 2026-11-19T20:09:41Z | spec021-bounded-delivery

Work performed: Completed the approved PostgreSQL Gold throughput slices: sanitized rebuild diagnostics, native bounded COPY, batched equity replacement/append reads, lazy rolling rows, earlier result release, guarded calendar reuse and a measured 16-series core memory bound. Added reproducible bounded comparison gates, operator guidance and PR #117.
Stopping point: Implementation and user-approved bounded verification are complete on perf/postgres-gold-throughput; PR #117 is open and unmerged. Three tuned pairs match all 59 Gold tables in every workload. Median reductions are 52.5% unchanged, 51.0% append, 35.7% revision and 19.0% worker peak RSS; full time is approximately flat. The combined 50% routine gate remains false because revision misses target; production-volume performance remains unverified.
Highest priority: Review bounded Gold throughput changes and remaining performance targets
Next pickup: Review PR #117 and its CI, preserve the documented unmet revision target, and profile historical revision work before claiming 50% improvement in every routine workload. Obtain enough scratch/target capacity for representative production-scale acceptance; continue backend dataset readiness repairs without weakening policy.
Verification: Complete local suite: 2,286 passed, one optional PySpark skip and 18 pre-existing backfill warnings. Optional PostgreSQL/Dagster checks used owned disposable databases. All 59 Gold counts/hashes match across five workloads in three alternating pairs on 49 IDs and 452,573 Silver rows. Lint/format, dependency consistency, 12 new relative links, credential canaries, handoff history and benchmark cleanup pass. Root worker.env remains ignored with mode 0600; no new numbered duplicates. Source capture was read-only; no provider request, live schema migration, schedule edit or worker restart. Windows CI is separate from local verification.

### Checkpoint 2026-11-19T19:35:52Z | spec021-core-batch-memory

Work performed: Recorded the complete three-pair calendar-aware comparison and its rejected RSS/timing gate. Rejected smaller CSV blocks after a controlled probe, traced memory growth to live core batches, and reduced the default from 32 to 16 series while preserving the existing override and concurrency.
Stopping point: All 59 Gold tables matched across all five workloads in all three 32-series pairs. That candidate missed append/revision timing targets and regressed peak RSS by 21.38%. A separate five-workload diagnostic pair with 16-series candidate batches matches all outputs and reduces peak from 481.06 to 418.28 MiB. The tuned candidate now passes 37 core checks and the PostgreSQL no-op/revision/extension/rollback check.
Highest priority: Complete measured PostgreSQL Gold throughput work
Next pickup: Freeze the tuned 16-series candidate, rerun three alternating bounded real-data pairs against merged main without instrumentation, inspect unchanged 50% timing and 10% full/RSS budgets, then run the complete suite, record actual evidence, push and open the PR.
Verification: New Python/Polars regressions failed with the old default, pass with the 16-series bound, and preserve exact 32-series full-reference output. All controlled memory variants and diagnostic workloads match all Gold hashes; owned databases removed. Smaller CSV blocks did not improve the control and were not kept. Source warehouse and readiness policy remain unchanged; production-scale acceptance is still unverified.

### Checkpoint 2026-11-19T18:49:11Z | spec021-calendar-reuse

Work performed: Followed the measured warm calendar bottleneck with guarded calendar reuse and append-only generation, complete recovery/rollback coverage and immutable benchmark source resolution. Updated operating guidance and CI coverage.
Stopping point: The preliminary 49-series pair matched all Gold outputs but missed the routine timing target; remaining trials were stopped and all owned databases removed. Calendar no-op/append code and 26 dedicated adapter cases now pass, alongside existing calendar/core and 12 harness checks. Final paired timing and full-suite validation remain.
Highest priority: Complete measured PostgreSQL Gold throughput work
Next pickup: Freeze this calendar-aware candidate, rerun three paired bounded real-data comparisons on the 49-series cohort, inspect the 50% timing and 10% full/RSS gates, then run the complete suite, record honest final results, push and open the PR.
Verification: Dedicated tests cover month/year/leap appends, full-reference equality, code/rule/recession invalidation, damaged calendar recovery, unknown revision fallback and complete append rollback/retry on SQLite/PostgreSQL. Older multi-batch failure checks explicitly use full rebuilds. The benchmark resolves ref names to full commits; protected preliminary controls remain distinct from final evidence. Source warehouse unchanged and all interrupted-controller databases cleaned up. Bounded benchmarks remain the user-approved scope.

### Checkpoint 2026-11-19T18:15:53Z | spec021-benchmark-gates

Work performed: Extended the Gold comparison harness with reproducible bounded cohorts, captured row inventories, protected separate target/source settings, true checkpoint bootstrap and fail-closed output/timing/RSS gates; added PostgreSQL CI selections and operator guidance.
Stopping point: Eleven harness/gate/PostgreSQL checks pass. All optimization slices are implemented; the next step is three paired bounded real-data comparisons of all Gold outputs, followed by the complete suite and final evidence.
Highest priority: Complete measured PostgreSQL Gold throughput work
Next pickup: Capture the approved bounded real-data cohort, compare merged baseline against this branch for all five workloads in three alternating pairs, inspect timing/RSS targets honestly, then run the full regression suite and ship the reviewed branch.
Verification: Eleven comparison tests pass, including malformed/incomplete evidence, required repeats, protected target settings, read-only selected complete histories, row-limit rejection before copying, related ticker metadata and progress-only bootstrap reset. Source-copy safeguards cap declared cohorts at 256 IDs and one million Silver rows; the existing eight-GiB physical scratch minimum remains a floor, not full-scale capacity proof. The user selected bounded benchmarks; no production-volume claim is made.

### Checkpoint 2026-11-19T18:03:15Z | spec021-rolling-memory

Work performed: Implemented lazy rolling helper rows and early release of persisted terminal results, preserving legacy list APIs, exact prefix arithmetic, transaction order and existing concurrency.
Stopping point: Rolling, terminal and core checks pass, including a frozen legacy hash, an allocation budget and weak-reference lifetime verification during real Gold execution. Three separate allocation pairs match every one of 139,522 helper rows and reduce traced temporary peaks from 54.73 MiB to 1.39 MiB.
Highest priority: Complete measured PostgreSQL Gold throughput work
Next pickup: Extend the PostgreSQL comparison harness for reproducible wider cohorts, optional isolated target credentials and inspectable performance gates; run bounded real-data paired comparisons, then the complete regression suite and final operating documentation.
Verification: All rolling/terminal/core checks passed. Three tracemalloc pairs have identical complete helper hashes; the 97.5% temporary-allocation reduction is not a whole-worker RSS claim. Owner-thread writes, worker count and model input lifetimes remain intact. The user explicitly selected bounded benchmarks for now; full-scale speed and capacity proof remain outside the current measured acceptance.

### Checkpoint 2026-11-19T17:57:11Z | spec021-equity-refresh

Work performed: Batched historical equity replacements and bounded strict-append raw reads to the checkpoint frontier minus 365 days while preserving full-history revision recovery and dividend calculations.
Stopping point: Sixty-six equity/dependency checks pass on SQLite and PostgreSQL. A 601-ticker regression uses two replacement statements and preserves untouched output. Three isolated 400-ticker timing pairs match all Gold hashes and entity state; median component latency is 3.4255 versus 1.4642 seconds.
Highest priority: Complete measured PostgreSQL Gold throughput work
Next pickup: Implement lazy rolling rows and earlier terminal-result release, then extend the PostgreSQL benchmark for wider cohorts/separate targets and run complete paired output comparisons plus the final regression suite.
Verification: Both adapter cases preserve reference output, unaffected tickers, trailing dividends, historical recovery and existing dependency/rollback semantics. Three synthetic historical-rebuild pairs show a 57.3% component reduction; no whole-Gold or production-volume claim. Probe database removed; live warehouse unchanged. Full-scale capacity remains unavailable locally.

### Checkpoint 2026-11-19T17:51:47Z | spec021-columnar-copy

Work performed: Implemented bounded native Polars CSV COPY for supported PostgreSQL frames, preserving exact scalar encodings, legacy fallback/upsert adaptation and owner-thread transaction behavior.
Stopping point: Five new PostgreSQL COPY regressions and existing core Gold rollback/parity checks pass. Three paired one-million-row writes match every output hash; median write time is 1.3065 seconds for Python rows versus 0.6733 seconds for native CSV, retaining the slower first native trial.
Highest priority: Complete measured PostgreSQL Gold throughput work
Next pickup: Batch repeated equity replacement scans, remove duplicate rolling materialization and release consumed terminal results; then extend benchmark cohorts/targets and run all-output comparisons and the final full suite.
Verification: New COPY edge cases, float-bit parity, nulls, bounded batches, owner-thread writes, midstream failure/retry, fallback/upserts and existing PostgreSQL core Gold no-op/revision/extension/rollback pass. Component medians show 48.5% less write time, not a whole-Gold claim. Probe database was removed. Source is 98.48 GiB and local free space about 33 GiB; full-scale target remains unverified.

### Checkpoint 2026-11-19T17:46:07Z | spec021-diagnostics

Work performed: Created perf/postgres-gold-throughput from latest remote main, specified the approved four performance slices and added explicit core checkpoint/rebuild/resume diagnostics without changing data computation.
Stopping point: Diagnostic and existing core cases pass in Python and Polars modes. Columnar COPY, batched equity replacement, bounded rolling/results lifetimes and paired benchmark gates are the next implementation slices.
Highest priority: Complete measured PostgreSQL Gold throughput work
Next pickup: Implement and verify columnar PostgreSQL frame COPY and batched equity replacement, then bounded rolling/results memory and reproducible cohort benchmarks. Source warehouse is 98.48 GiB against approximately 33 GiB free; full-scale proof needs another capacity target.
Verification: Six new rebuild-reason cases and two append/revision diagnostic cases passed; the existing core incremental suite passed. New frame COPY regression reproduces Python row materialization and remains outside this commit. Live size inspection was read-only; no shared warehouse writes, API calls or schedule changes occurred. Earlier complete-suite evidence is carried forward; rerun after implementation.

### Checkpoint 2026-11-18T06:23:41Z | spec020-automated-backend-complete

Work performed: Completed Spec 020 backend readiness, same-snapshot checked exports, standalone HTML/JSON summaries and verified Gold-to-readiness-to-ten-export Dagster automation; enabled both sensors in the local deployment.
Stopping point: All four backend requirements are implemented on feature/powerbi-backend-readiness. All ten diagnostic exports completed as powerbi_export_ro; six data-readiness failures intentionally block normal publication. The README and runbooks explain configuration, execution and recovery without Power BI.
Highest priority: Resolve backend dataset readiness failures
Next pickup: Review and merge the backend readiness branch, then repair stale benchmark/research coverage, factors ending in December 2023 and empty SeriesStaleness metadata; rerun readiness before accepted exports. Preserve policy thresholds and existing stopped ECB schedules.
Verification: Final full suite: 2,207 passed, 20 optional skips and 18 existing backfill deprecation warnings; 87 focused backend checks passed. All ten real read-only diagnostic exports produced 48 typed files and 47,906,137 rows, with matching footer/manifest/validation counts and preserved accepted pointers. Live queued readiness run 28fe833e-ea86-4703-8b54-45d8816e5ed9 failed honestly with zero export runs/materializations. Both sensors are running with error-free ticks and healthy daemons; all three ECB schedules remain stopped. The successful chain and replay behavior are covered using actual Dagster run-event contexts. Lint, formatting, dependency consistency, new documentation links and credential canary checks passed. Two pre-existing README links remain broken; browser rendering and Windows CI were not verified locally.

### Checkpoint 2026-11-18T05:55:59Z | spec020-checked-delivery

Work performed: Implemented same-snapshot checked exports, diagnostic isolation, atomic escaped HTML/JSON summaries and an all-report CLI; ran every report export using the dedicated read-only identity.
Stopping point: All ten diagnostic exports completed: 48 typed Parquet files and 47,906,137 rows, with matching manifest, footer and validation counts. Six reports remain unready; diagnostic artifacts did not advance accepted pointers. Dagster automation is the remaining implementation/rollout slice.
Highest priority: Complete backend readiness and automated exports
Next pickup: Finish and activate the verified source-fingerprint-aware Gold-to-readiness-to-export sensors, run an actual readiness worker to prove the failure gate, document the backend workflow and run the full regression suite.
Verification: 29 focused delivery/core tests passed; the broader worktree backend suite reached 111 passing checks including disposable PostgreSQL SQL edge cases and Dagster run-context tests. Real diagnostic suite 20261118T051216Z-9a9f770a86d146aebaea04adb5fac1a8 contains 48 typed files, 47,906,137 rows and 746.6 MiB, with powerbi_export_ro identity on all ten exports. Artifact schemas, counts and diagnostic isolation passed. Browser rendering could not be inspected because no browser is available; HTML content and escaping are tested.

### Checkpoint 2026-11-18T05:07:54Z | spec020-readiness-foundation

Work performed: Created feature/powerbi-backend-readiness from latest main; specified Spec 020, implemented configurable read-only report contracts and SQL audits for schema, counts, normalized keys and freshness, and recorded the first live findings.
Stopping point: Readiness foundation is tested against all 22 shared inputs. Checked exports, readable summaries and Gold-to-export Dagster automation are the remaining authorized slices.
Highest priority: Complete backend readiness and automated exports
Next pickup: Implement validation inside extraction transactions, labelled diagnostic exports without accepted-pointer updates, HTML/JSON summaries, and deterministic Gold-to-readiness-to-export sensors; then run all ten exports using the dedicated identity.
Verification: 11 focused readiness tests passed. The live read-only audit completed for all 22 inputs with no duplicate or null business keys: six reports failed readiness, two warned and two passed. Failures identify stale benchmark/research groups, factors ending in 2023 and empty staleness metadata. Power BI access is unavailable and is not a prerequisite for the backend work.

### Checkpoint 2026-11-18T04:45:59Z | repository-root-worker-environment

Work performed: Relocated the protected worker environment to repository-root worker.env beside .env, added root worker.env.example with portable placeholders, explicitly ignored the real file, and updated setup/source instructions.
Stopping point: The real file moved with byte-identical contents and mode 0600; the prior data-directory worker file is absent. All ten report settings resolve from the root worker environment.
Highest priority: Validate Power BI gateway refresh
Next pickup: Use the repository-root worker.env for future launches, keep duplicated development .env settings synchronized, and validate gateway access, Gold readiness and a pinned complete snapshot before Power BI refresh.
Verification: Fresh relocation checks passed for content preservation, permissions, shell syntax, required example keys, Git exclusion/example trackability, .env alignment and all ten report configurations. Runtime code and database grants are unchanged; earlier focused tests and successful queued-worker evidence are carried forward. The gateway-refresh priority is reaffirmed after this configuration-location cleanup.

### Checkpoint 2026-11-18T04:35:39Z | powerbi-readonly-worker-activation

Work performed: Provisioned and verified a dedicated least-privilege Power BI PostgreSQL identity, isolated its DSN in protected local export settings, started persistent Dagster development services with the new environment, and documented credential bootstrap and worker activation.
Stopping point: Dagster is serving on localhost:3000 with 17 jobs and healthy daemons. A queued funding/liquidity worker published successfully as powerbi_export_ro to the selected persistent primary; all ECB schedules remain stopped.
Highest priority: Validate Power BI gateway refresh
Next pickup: Validate gateway access to the primary and pin the report to a complete published version after Gold readiness checks, then refresh Power BI. Install a login/reboot supervisor only when unattended local hosting is desired.
Verification: 54 focused checks passed. The role reads all 22 report projections plus the FEDWIRE filter and has zero persistent write/create grants; DML, DDL and role escalation were rejected with the session read-only default disabled. Final bootstrap SQL passed a rolled-back probe transaction. Actual queued worker d2a2db05-ecfc-4f77-b13b-4f874ec33d63 succeeded with one materialization and PostgreSQL-observed powerbi_export_ro identity; manifest checksums, six daemon heartbeats and stopped schedule states passed. Earlier full-suite evidence is carried forward, not rerun for this operational/configuration slice.

### Checkpoint 2026-11-18T04:15:34Z | powerbi-persistent-local-primary

Work performed: Created the next-slice branch from merged main, configured the selected project-local Power BI primary for all ten report exports in ignored environment files, and documented persistent worker setup with a portable template.
Stopping point: Destination paths and a persistent funding/liquidity snapshot are verified. A dedicated read-only service DSN is still unconfigured, and running Dagster workers have not been restarted.
Highest priority: Provision a dedicated read-only export identity
Next pickup: Supply a dedicated read-only PostgreSQL DSN through protected worker settings, restart Dagster workers with the configured paths, then run selected exports after verified Gold readiness and pin Power BI to a complete published version.
Verification: Fresh 54 focused tests passed; all ten report configurations resolve to the primary and file create/rename/remove checks passed. Live Dagster run ca150a60-6ac1-4d70-a5be-38a175e82424 published one funding/liquidity snapshot and materialization using the existing development connection in a read-only transaction. Local paths and environment files are Git-ignored; the earlier 2,159-pass full suite is carried forward, not rerun for this configuration/documentation slice.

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
