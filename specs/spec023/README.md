# Spec 023: Complete economic history capture

Authorized by the user's 2026-12-05 request to implement InventoryBallast's next
New York freshness integration slices. The current v1 economic feed is preserved.

## Contract and tasks

- REQ-001 / T-001: Export a bounded reviewed series subset from immutable
  `silver.fred_observation_history`, including missing and deleted events.
  Preserve actual event identity, provider vintage, ingestion and quote basis;
  never reconstruct past knowledge from compact Silver or invent availability.
- REQ-002 / T-002: Refresh only the explicit subset through the existing audited
  provider pipeline with notifications disabled. Require complete successful
  run audit persistence. Capture the eight-date observation window under a source
  share lock and publish a separate Gold JSON envelope atomically. Its hash,
  exact selection instant, scope and full event payload identify completeness.
  The consumer requires that exact cutoff in its v2 optimization request.
- REQ-003 / T-003: Reject invalid/future/duplicate/ambiguous/oversized events,
  preserve winning withdrawals, fence older generations and retain the previous
  accepted capture on publication failure. Do not change the v1 table or scheduler.
- NFR-001 / T-003: Fixed safe diagnostics; no credentials/URLs/raw provider errors,
  inferred production margins or automatic freshness activation.

## Acceptance

- AC-001: Pure capture tests preserve heterogeneous observation dates and all
  retained revisions, including unavailable/withdrawn events. (REQ-001)
- AC-002: Invalid scope, future knowledge, ambiguous revision order, duplicate
  identity and oversized captures refuse. (REQ-001, REQ-003)
- AC-003: Successful audited refresh atomically publishes the separate complete
  capture; failure rolls back and leaves v1 untouched. (REQ-002, REQ-003)
- AC-099: Consumer independently verifies the wire hash, exact cutoff and actual
  source values; report unit/live evidence separately. (NFR-001)

## File boundary and rollback

| Action | Exact path | Purpose |
| --- | --- | --- |
| Create | `src/fred_pipeline/economic_history.py` | Audited refresh and atomic complete-history publication. |
| Create | `tests/test_economic_history.py` | Capture, refusal, audit, wire and rollback checks. |
| Create | `specs/spec023/README.md` | This contract and verification record. |
| Create | `specs/spec023/history_index.sql` | Reviewable concurrent partial index; manual approval required before execution. |
| Modify | `tests/test_economic_feed.py` | Isolate the related audit test's SQLite database. |
| Modify | `docs/development/economic_solve_feed.md` | Manual history command, index requirement and exact-cutoff semantics. |
| Create | `specs/spec023/evidence/live_qualification.json` | Actual index, capture, audit, complete-event and rollback qualification evidence. |
| Modify | `docs/handoff.md` | Current state and new checkpoint, preserving prior history. |

Reuse the existing manifests, catalog, audited pipeline and PostgreSQL connection. Rollback
stops the manual new command; existing economic_rate_snapshot is unaffected.
No schedules, notifications, commits, pushes or PRs are implied.

## Integration verification notes

Manifests with vintage tracking disabled export explicit capture-based event
identity and actual ingestion order; provider dates are never fabricated.
Mixed provider/capture ordering for the same series/date refuses at producer and
consumer after an independent review found a withdrawal-resurrection path.

The separate bounded query needs the partial index in `history_index.sql`. The
live table has approximately 35.5 million events / 12.5 GB and otherwise scans
the full retained history. The index is concurrent and limited to the reviewed
thirteen identifiers; its table scan/I/O requires the owner's explicit response
before execution. The user authorized the described qualification slice on
2026-12-06; the concurrent index was then built and qualified as recorded below.

The related legacy audit safety test now passes a real PipelineConfig and an
explicit tmp_path database to LocalWarehouse, preventing accidental use of the
workspace default SQLite file. This test-only isolation correction is within the
verification scope; no legacy runtime behavior is changed.

Timestamp precision is preserved, but revision ordinals sort actual UTC instants,
not ISO strings. A one-microsecond withdrawal regression failed before the
correction and passes afterward. The consumer independently validates ordinals.

Completeness means committed retained-table state held stable by the SHARE lock.
An event still pending in another pipeline process may commit later, even with an
earlier ingestion timestamp; it appears only in a later capture. A consumer cannot
backdate that later capture or use this envelope at a later request cutoff.

The consumer's 1,052 unit tests and 50 source history/legacy feed tests pass
(two optional live tests skipped in the ordinary source invocation). The separately
enabled PostgreSQL rollback test subsequently passed. Independent integration
review findings are resolved in the consumer review report; source full-suite
results and remaining promotion decisions are recorded in the canonical handoff.

## Live qualification, 2026-12-06

[Recorded operational evidence](evidence/live_qualification.json) covers AC-003
and AC-099. Docker Desktop was stopped at pickup; restarting it restored the
existing healthy local warehouse without recreating volumes. The reviewed DDL
ran outside a transaction in 24.095 seconds, producing a valid/ready 2,539,520-byte
partial index. EXPLAIN changed from parallel sequential scan to the reviewed
index scan for the exact bounded SOFR/OBFR query.

The audited manual `refresh_history` entrypoint published eight retained events
at `2026-12-06T17:07:44.132279Z`, under audit run
`63f1b3d0fd864f378de8d48092dff592` (two succeeded, zero failed). All eight event
identities/hashes reconcile independently with retained source at that cutoff.
Capture hash: `22209a75110696a36934a7c989b5d0a279a0b935432678d93dc6b10608d6282d`.
Consumer read-only reconciliation admits SOFR/OBFR with their actual December 3
observation dates; legacy UTC correctly refuses them as stale at the same cutoff.
The failure-after-delete test passes and retains the exact prior envelope. The
thirteen-row legacy snapshot fingerprint remains unchanged before/after all steps.

This qualifies only the recorded overnight capture and rollback. Future cutoffs
require fresh captures. Factor-calendar approval, an agreed qualification book,
contract margins and policy/production activation remain separate decisions.
