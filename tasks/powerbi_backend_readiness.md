# Spec 020 backend readiness

Canonical ordering: [handoff](../docs/handoff.md). Contract:
[Spec 020](../specs/spec020/README.md).

- [x] Contracts/policy and failing tests for schema, rows, duplicates, nulls,
  freshness and identity. Verify focused pytest and read-only SQL fixtures.
- [x] Readiness service, shared-table audit cache and safe outcomes. Verify
  real PostgreSQL plus logical schema/type handling and query failures.
- [ ] Checked exports inside the extraction snapshot, diagnostic isolation and
  atomic HTML/JSON summaries. Verify old pointer preservation and all outcomes.
- [ ] Readiness job, Gold outcome/fingerprint evidence, two deterministic
  sensors and checked report jobs. Verify actual Dagster run-event contexts.
- [ ] Run all ten exports with the dedicated identity, retain real quality
  findings and readable summary, and enable/reload verified local automation.
- [ ] Document commands/configuration and run focused/full checks and hooks.

Initial live profile: factors/implied factors end in 2023-12-01 and
SeriesStaleness is empty. These must be reported rather than hidden by policy
relaxation. Equity volatility has approximately 17.8 million rows, so batching
and server-side checks are required. The user has no Power BI access; gateway
and visual authoring are deferred, not a blocker for this workstream.

Readiness foundation: 11 focused tests passed and a real read-only audit of all
22 aliases completed. No duplicate/null keys were found; six reports failed,
two warned for historical entities and two passed. Findings are retained under
ignored data/powerbi_validation/initial-audit.json.
