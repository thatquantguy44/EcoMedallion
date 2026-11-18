# Spec 020 backend readiness

Canonical ordering: [handoff](../docs/handoff.md). Contract:
[Spec 020](../specs/spec020/README.md).

- [x] Contracts/policy and failing tests for schema, rows, duplicates, nulls,
  freshness and identity. Verify focused pytest and read-only SQL fixtures.
- [x] Readiness service, shared-table audit cache and safe outcomes. Verify
  real PostgreSQL plus logical schema/type handling and query failures.
- [x] Checked exports inside the extraction snapshot, diagnostic isolation and
  atomic HTML/JSON summaries. Verify old pointer preservation and all outcomes.
- [x] Readiness job, Gold outcome/fingerprint evidence, two deterministic
  sensors and checked report jobs. Verify actual Dagster run-event contexts.
- [x] Run all ten exports with the dedicated identity, retain real quality
  findings and readable summary, and enable/reload verified local automation.
- [x] Document commands/configuration and run focused/full checks and hooks.

Initial live profile: factors/implied factors end in 2023-12-01 and
SeriesStaleness is empty. These must be reported rather than hidden by policy
relaxation. Equity volatility has approximately 17.8 million rows, so batching
and server-side checks are required. The user has no Power BI access; gateway
and visual authoring are deferred, not a blocker for this workstream.

Readiness foundation: 11 focused tests passed and a real read-only audit of all
22 aliases completed. No duplicate/null keys were found; six reports failed,
two warned for historical entities and two passed. Findings are retained under
ignored data/powerbi_validation/initial-audit.json.

Checked-delivery slice: all ten real diagnostic exports completed as
powerbi_export_ro. Suite `20261118T051216Z-9a9f770a86d146aebaea04adb5fac1a8`
contains 48 typed Parquet files, 47,906,137 exported rows and approximately
746.6 MiB. Parquet footer schemas/counts match manifests and the same-snapshot
validation counts. All accepted latest pointers were preserved. HTML/JSON and
artifact verification are under data/powerbi_validation/<suite-id>/.
Delivery/core checks: 29 passed; the broader in-progress backend suite reached
111 passes including disposable PostgreSQL edge cases and sensor-context tests.

Automation rollout: both Gold/readiness sensors are enabled in the persistent
local instance, with 18 registered jobs and healthy daemon heartbeats. All three
ECB schedules remain stopped. Queued readiness worker
`28fe833e-ea86-4703-8b54-45d8816e5ed9` failed on the real data findings, wrote its
HTML/JSON summary, and produced zero export runs or materializations. The positive
chain and stable requests are verified using real Dagster run-event contexts.
The final read-only identity check also rejects schema-creation rights; numeric
key grouping matches the exporter's integer truncation.

Final regression: 2,207 passed, 20 optional skips and 18 existing backfill
deprecation warnings; 87 focused backend checks passed. Lint, formatting,
dependency consistency, new documentation links and credential canary checks
passed. Two pre-existing README links remain broken. Browser rendering and
Windows CI were not verified locally. All backend checklist items are complete;
source-data remediation is the next canonical priority.
