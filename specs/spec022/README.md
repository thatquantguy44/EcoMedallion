# Spec 022: Reviewed economic solve feed

Status: approved for local implementation and live refresh by the user's
2026-12-04 request to fix the consumer, refresh the feed and add missing series.

## Contract

- REQ-001: Configure the thirteen InventoryBallast component series. Reuse existing
  manifests and add the missing SOFR90DAYAVG and SOFR180DAYAVG definitions.
- REQ-002: Publish a separate `gold.economic_rate_snapshot` without changing the
  instrument/yield meaning of `gold.mmkt_rate_snapshot`. Pair percent values with
  explicit `act_360`, `spread_pct` or `discount_pct` bases; never convert the raw
  CP/bill factor legs into money-market yields.
- REQ-003: Select the newest common observation date within the existing one-day
  consumer policy, using only nonmissing finite FRED observations whose actual
  aware ingestion timestamp is no later than publication. Never relabel build
  time as observation time or infer an earlier availability timestamp.
- REQ-004: Refresh the selected cohort through existing Bronze/Silver/audit
  machinery, disable external notifications for this command, and atomically
  publish only after all required series succeed and the snapshot validates.
- NFR-001: No credentials, connection URLs or raw credential-bearing exceptions
  in output or tracked evidence. Publication rollback retains prior accepted data.

## Acceptance and plan

- AC-001: All thirteen identifiers resolve uniquely to active manifests and their
  bases preserve the underlying quote meanings. (REQ-001, REQ-002)
- AC-002: Mixed latest dates select an actual recent common observation;
  stale/missing/future/invalid/ambiguous inputs refuse publication. (REQ-003)
- AC-003: Refresh reports its actual cohort outcome and validated publication;
  failed publication retains the previous table. (REQ-004, NFR-001)
- AC-099: Focused tests, source refresh, consumer reconciliation and repository
  checkpoints record actual verified results and unfinished limits. (NFR-001)

Implement the pure builder and its tests, then a narrow PostgreSQL refresh
command. This adds no scheduler, notifications, pricing margins or inventory
book. Databricks integration and hosted verification are outside this slice.

## Tasks and traceability

| Task | Work | Covers |
| --- | --- | --- |
| T-001 | Add catalog/average manifests and pure snapshot validation. | REQ-001, REQ-002, REQ-003 |
| T-002 | Add bounded cohort refresh and atomic PostgreSQL publication. | REQ-004, NFR-001 |
| T-003 | Verify boundary regressions, source data and consumer; document operation and rollback. | REQ-001, REQ-002, REQ-003, REQ-004, NFR-001 |

## Reviewed delivery

All thirteen real FRED series refreshed successfully and were published with an
actual December 5 UTC build, December 4 selection cutoff and December 3 common
observation. The consumer correctly returns no historical December 4 build and
refuses the two-day-old observation under its current one-day UTC rule. A separate
New York business-day policy was requested for design review; it is not enabled.

Review corrections include winning withdrawn revisions, canonical revision/ingestion
ordering, actual UTC build metadata, a session writer lock plus accepted-generation
fences, final-audit gating, scoped credential-safe errors, and notification preflight
suppression. The supported entry is `refresh`; the writer is private.
