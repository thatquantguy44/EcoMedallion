# Scale, memory and terminal follow-up evidence

## Full-scale capacity check

The source is 86.24 GiB. The host has 16.98 GiB free and only its system volume
mounted. PostgreSQL's container reports 727 GiB free inside its sparse virtual
disk, which does not provide physical host capacity. A full isolated comparison
cannot fit. Additional storage/server details are pending user input. No shared
warehouse writes, Docker pruning or unrelated file removal were attempted.

## Memory investigation: checkpoint construction

On 120,000 deterministic observations, with input construction and optional
library import outside tracemalloc, the pre-change state seeder allocated
24,360,780 bytes (Python) / 21,372,252 bytes (Polars), retaining about 158 KB.
It built full prefix/squared-prefix lists and concatenated them for validation;
Python additionally built unused historical means/stds just to save final state.

Use bounded rolling-prefix deques, direct finite checks and bounded chunks of
the existing Welford primitive. Keep Polars cumulative arithmetic unchanged and
bisect date keys without a full temporary date list. Peak traced Python
allocations fall to **8,813,924 / 8,798,636 bytes** (about 64% / 59% lower).
The serialized checkpoint SHA-256 is identical before/after for both modes.
This fixes a measured temporary-allocation cost; whole-worker RSS attribution
and repeat comparisons are still being collected separately.

Verification: 23 append-state tests (including the new allocation budget), plus
115 core/z-score/resumable tests pass. Profiling artifacts are protected under
`data/benchmarks/spec018_followup/`. Absolute workstation paths in raw profiles
are intentionally not committed.

## Terminal characterization

On 62,777 actual Latest rows from eight sampled FRED series, cProfile attributes
13.16 of 13.38 seconds of dashboard time to `_expanding_percentile`, including
193,391,010 generator comparison calls. The board's same helper takes 4.09 of
4.20 seconds, with 55,509,725 comparison calls. Profiling overhead means these
are diagnostic timings, not a before/after benchmark. Both callers only use the
last percentile but compute every historical percentile with repeated slices.
A linear final rank can preserve the existing strict-rank/first-null contract
without cache invalidation, as-of or provenance changes.
