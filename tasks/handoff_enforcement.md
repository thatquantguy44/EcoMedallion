# Canonical handoff implementation

Requirements: [supplied tracker](../prompts/handoff_tracker.md). Project ordering
belongs to [the master handoff](../docs/handoff.md); existing task plans retain
their requirements and historical evidence.

Implementation status: steps 1–4 are implemented. The full repository suite
passed with 2,084 tests and 23 optional skips; targeted checkpoint tests passed.
The development pipeline completed extraction (2,100 successful series, two
stale-data rejects), FOMC refresh and Gold. Its ECB stage failed on a missed
release. The [chronological catch-up work](ecb_chronological_catchup.md) repaired
that frontier through November 17; current results and pickup are recorded in
the canonical master.

1. Implement dependency-free parsing, staged Git context and commit validation.
   Verify with temporary real repositories, partial staging and actual hooks.
2. Add explicit filesystem initialization, refresh, read-only checks and atomic
   checkpoint acceptance. Verify without Git, including damaged state recovery.
3. Add outgoing-history validation, existing-hook integration and full-history
   CI. Verify bypassed commits, multiple refs, roots, merges, squash and rewinds.
4. Document activation/recovery and bootstrap the canonical handoff while
   preserving its original text. Run repository tests and documentation checks.
5. Run the requested development pipeline with FOMC refresh; record actual
   outcomes and native-library checks independently of historical evidence.

Dependencies follow the order above; the pipeline run can proceed independently.
Use JSON state and configuration, SHA-256 content digests and atomic replacement;
do not add runtime dependencies or change ingestion behavior. Failed or unknown
history must fail closed. Test each slice before integration and delivery.
