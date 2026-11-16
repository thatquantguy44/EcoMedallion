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

## Complete configured terminal comparison

Read-only repeatable-read capture: **862,501 Latest dashboard rows** covering all
300 configured series, and **108,546 as-of-selected Silver benchmark rows**.
The board capture uses the production capture/vintage selector; its input is
kept separate from the dashboard's latest-revised input. A PostgreSQL regression
test verifies that a late revision changes Latest but not an earlier board.

Three alternating source pairs compare `69348e5` against `e391b59`, with identical
frozen inputs/configuration and `--as-of 2026-11-15`. Every output field hashes
identically: 300 dashboard rows, 10,772 sparkline points, 11 category summaries
and 16 benchmark-board rows. These are complete terminal-component inputs, not
a full Gold/bootstrap/ingestion benchmark.

| Pure computation | Baseline median (range), seconds | Candidate median (range), seconds |
| --- | ---: | ---: |
| Dashboard | 45.874 (44.828–46.422) | 0.377 (0.362–0.385) |
| Benchmark board | 5.988 (5.810–6.232) | 0.089 (0.080–0.096) |

Only the final percentile is calculated, in linear time. Historical statistics,
strict ties, first-observation nulls, configuration, as-of/capture handling and
provenance remain unchanged. No cache was needed. Timings exclude capture, input
loading, configuration loading and hashing; they are not end-to-end run times.
Artifacts: `data/benchmarks/spec018_terminal_full_catalog/`.

```bash
python scripts/benchmark_terminal_snapshots.py --baseline-ref 69348e5 --candidate-ref e391b59 --as-of 2026-11-15 --repeats 3 --output-dir data/benchmarks/spec018_terminal_full_catalog
```

## Memory attribution and object lifetimes

Matched whole-worker diagnostic profiles (same frozen actual-history seed) show
the increase during Gold computation, before output hashing: legacy peak
410.1 MiB, pre-follow-up peak 498.5 MiB. GC after hashing does not reset an RSS
high-water mark. These profiles have per-stage measurement overhead and are
kept separate from the earlier timing trials.

The core refresh retained a full batch of Python transform dictionaries while
building the dense native daily panel. Keep grouped native frames instead,
convert only the current series after the daily write, and release consumed
groups/the redundant full transform container. A regression test prevents
materializing transform dictionaries before the daily build finishes.

Three fresh-process profiles per variant, over identical owned clones:

| Measurement | Before median (range), MiB | Final median (range), MiB |
| --- | ---: | ---: |
| RSS entering dense daily build | 309.1 (306.1–309.4) | 249.5 (248.8–250.1) |
| Peak through dense daily build | 382.9 (380.8–384.0) | 329.5 (322.2–330.8) |
| Peak through complete core refresh | 384.0 (380.8–432.3) | 363.0 (352.5–372.5) |

Profiles stop immediately after core and deliberately roll back; worker clones
are dropped. Only full, successful builds are used for end-to-end output and
transaction verification. Native allocation/arena behavior remains variable, so
these component measurements do not promise a full-warehouse memory ceiling.

## Final successful sample Gold builds

Implementation `9750761`, fixed as-of 2026-11-15, same bounded actual-history
cohort. Its freshly prepared Gold tables first matched the earlier frozen
cohort's reference hashes. The final bootstrap, unchanged, append, revision and
forced-full results match **all 59 Gold data tables** against both saved legacy
and pre-follow-up controls in every workload.

One diagnostic run with stage/RSS probes: bootstrap 67.656 s, unchanged 4.953 s,
append 5.218 s, revision 5.660 s, forced full 68.575 s. Probes and different
workload sequences limit timing/memory comparisons with earlier measurements.
These are sample Gold builds, not a full-warehouse or provider-extraction run.

The matched bootstrap high-water mark fell from 498.5 MiB to 441.8 MiB. Across
all five final workloads the process ultimately reached **474.5 MiB** during
forced full. The preliminary 460 MiB figure was only through revision and is
superseded. Overall peak remains within the earlier 473.3–479.7 MiB range;
**an aggregate worker-peak reduction is not established**. The demonstrated
memory wins are lower checkpoint allocations and repeatably lower dense/core
phase peaks. Remaining high-water marks are first observed at terminal/curve
stage completions; these coarse probes do not isolate concurrent allocations
or intervening uninstrumented work. That attribution and a full-scale memory
ceiling remain open.

## Verification and delivery

Final local suite: **2,050 passed**, one optional PySpark skip, 18 existing
`utcnow()` deprecation warnings. PostgreSQL integration used disposable databases.
Repository pre-commit checks pass. All sample workers and the retained seed have
been removed; no `fred_bench018_` databases remain.

Full-warehouse bootstrap/unchanged/sparse validation remains blocked by physical
capacity and needs a separate storage/server target. Keep the PR in draft
with this explicit outstanding item. The full configured terminal run is
component evidence and must not be presented as completion of that warehouse
validation. Draft PR created against main; its metadata/URL is recorded in
`data/benchmarks/spec018_followup/pr.json` (protected, ignored). The existing
PostgreSQL CI job now exercises the comparison and dependency cases; its exact
88-test selection also passes locally.

## Remaining peak investigation (2026-11-16)

The performance change was subsequently merged. The
[new allocation investigation](memory_attribution.md) separates calendar
materialization from concurrent rolling terminal work and validation. It
records exact-output complete builds, separate tracing, three worker-cap pairs,
host compression limits and the next bounded implementation candidates. It
does not establish an aggregate-worker memory reduction or complete R1.
