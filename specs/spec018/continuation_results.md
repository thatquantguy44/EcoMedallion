# Spec 018 continuation results

## Slice 2: affected dates and saved append state

Candidate: S2 commit `f6ede22`, following `62908f7`. The controller exported the working
source before execution. It reused the exact frozen 172,589-row legacy seed
from [S1](postgres_results.md), then ran the same upgrade/unchanged/append/
revision/full sequence at the same fixed as-of date. Historical S1 controls
remain unchanged; this is a single follow-up run, not a new paired timing trial.
Focused/full tests overlapped parts of the run, so elapsed-time comparisons are
indicative only. Final timing validation will run without concurrent tests.

Affected-date replacement preserves existing physical prefix rows. A strict
DGS10 append resumed state in 0.012 seconds; its core feature stage took 0.023
seconds versus the initial candidate's 0.588-second median. Latest replacement
took 0.013 seconds and revision statistics 0.003 seconds. An old revision still
uses reference history and reseeds state; its core stage took 1.304 seconds
versus 0.520 seconds previously. No old-revision speedup is claimed.

Whole builds remain dominated by recession training (62–73 seconds for the
first four workloads). Their elapsed times were 85.056, 83.384, 88.462 and
86.858 seconds respectively. S2 alone does not demonstrate an improvement in
whole-Gold elapsed time. Slice 3 targets the measured repeated training cost.
Forced full took 87.464 seconds. Whole-worker peak RSS was 429.3 MiB, including validation.
All 59 Gold data-table hashes matched all three saved controls in all five
workloads. Protected artifacts: `data/benchmarks/spec018_s2/worker.json`.

Verification covers exact Python/Polars append arithmetic, random splits,
zeros/ties, fractional values, cancellation, repeated JSON state round trips,
missing-only appends and later corrections, fallback, daily gaps, old revisions,
physical prefix preservation and checkpoint/row rollback on both adapters.
The complete suite had 1,960 passes and one optional Spark skip; its sole failure
was the Git-export test running without `.git` in the temporary suite export.
That test passed separately in the repository. Two subsequently added correction
cases also pass. The final suite will include Git metadata in its export.

## Slice 3: recession and equity dependencies

Recession cache keys share the reference model's input assembly and include all
options, labels and effective as-of features, preserving missing versus zero.
Equity prices, holdings and total return track separate source dependencies;
factors track price generation, complete PCA scores and factor configuration.
Price reconciliation configuration is included too. Missing outputs invalidate
inner total-return progress as well as the outer record. All progress shares
Gold's transaction; forced full remains the reference/recovery path.

Focused verification: 62 dependency/equity cases on SQLite/PostgreSQL plus 99
broader equity/model/core cases. Checks cover every model option and feature,
relevant history, future unused data, each factor option/PCA changes, selective
raw reads, missing outputs, source collisions, large changed-ID inventories and
rollback/retry. An additional Stooq-volume case verifies irrelevant raw fields
leave price consumers untouched. Partial raw reads also batch bound parameters.

The frozen-seed comparison exports code/configuration before execution. Tests
were idle throughout timing. Final follow-up repeats cover the additional raw-
field predicate/parameter batching; neither changes this seed's selected inputs.

All 59 Gold data-table hashes match all three saved baseline controls in all
five workloads. Single-run times: bootstrap **80.477 s**, unchanged **13.364 s**,
append **14.290 s**, old revision **16.612 s**, forced full **78.595 s**. All three
routine cases skipped recession training and bulk equity work. Bootstrap and
forced full still execute the reference model. Relative to S1's historical
baseline medians, routine elapsed time is 82–84% lower on this cohort. This is
not an end-to-end production measurement or a new paired baseline trial.

Whole-worker peak RSS: **446.9 MiB**, including validation. Protected artifacts:
`data/benchmarks/spec018_s3/worker.json` and adjacent profiles.

## Slice 4: complete FRED history with fewer requests

Official contracts checked on 2026-11-15: [observations and real-time/output/
pagination parameters](https://fred.stlouisfed.org/docs/api/fred/series_observations.html)
and [vintage-date discovery](https://fred.stlouisfed.org/docs/api/fred/series_vintagedates.html).
At the default size, try the complete real-time window first. Under-cap series
avoid discovery; a recognized maximum-vintage error falls back to complete
batched history with seam coalescing. Smaller explicit batch sizes retain the
forced batching path. Never use the legacy latest-only recovery here.

Focused request/pagination/incremental/repair tests: **49 passed**.

Only strategy is remembered for capped series during a client lifetime; data
is fetched afresh. Other errors, malformed/truncated pages, filters, retries,
source rate limits, cadence and restatement rules retain their contracts.
New sanitized spans distinguish direct requests, discovery, cap recovery and
explicit batching. No auth parameters are recorded.

Read-only live comparisons against `ff016ac`, with fixed audit stamps before
normalization/hash comparison:

| Series / observation range | Rows | Old requests | New requests | Exact normalized equality |
| --- | ---: | ---: | ---: | --- |
| UNRATE / October 2026 | 1 | 2 | 1 | Yes |
| ANFCI / October 2026 | 20 | 2 | 1 | Yes |
| DGS10 / October 2026 | 22 | 4 | 5 | Yes |
| UNRATE / complete available history | 2,200 | 2 | 1 | Yes |

The DGS10 cold probe costs one extra request. Later calls on that client skip
the rejected probe and still fetch every batch. These small provider checks
establish behavior, not a catalog-wide reduction percentage. Protected artifacts:
`data/benchmarks/spec018_fred_live.json`, `spec018_fred_full_live.json` and
`spec018_fred_cap_live.json`.

The earlier main run used 1,407 FRED calls at 120/minute (~11m44s minimum budget)
and 97 Tiingo calls at 10/minute (~9m42s). Reducing FRED calls can expose Tiingo's
budget; it cannot justify halving total extraction time. No release/calendar-
based skipping or higher API limits were added.

## Final verification

Committed implementation: `2412e6a` (S2 `f6ede22`, S3 `ff016ac`). The complete
suite passes **2,034 tests**, with one optional PySpark skip and 18 existing
`utcnow()` deprecation warnings. PostgreSQL integration ran in owned disposable
databases. Materialized Git files avoid the workstation's iCloud placeholder
manifests; the test export also supplies read-only Git metadata for archive
checks. Repository pre-commit checks pass.

Two final-code workers reused identical copies of the frozen S1 seed, at
`--as-of 2026-11-15`, without concurrent repository tests. Every table matched
all three saved controls in every workload (59 data tables × five workloads ×
two final repetitions). Controls were not retimed: these are follow-up candidate
measurements with historical control medians, not newly paired host timings.

Seconds; final median followed by minimum–maximum across two repetitions:

| Workload | Historical baseline median | Final code |
| --- | ---: | ---: |
| Bootstrap | 82.905 | 80.330 (79.240–81.419) |
| Unchanged | 82.810 | 14.025 (13.868–14.183) |
| One-series append | 90.533 | 13.705 (13.553–13.857) |
| Old-date revision | 92.872 | 14.173 (14.116–14.231) |
| Forced full | 88.257 | 80.248 (79.121–81.374) |

Routine elapsed time is approximately **83–85% lower** on this fixed sample.
Bootstrap/full still run the reference model, and their small differences from
the controls do not establish a full-build speedup. Initialization was
0.773–0.812 seconds, outside build times.

Whole-worker peak RSS was **473.3–479.7 MiB**, versus the original
398.5–421.4 MiB baseline range. This includes validation and all five builds,
excludes PostgreSQL server memory, and shows a higher peak-memory cost; no
peak-memory reduction is claimed. The 86 GB live warehouse and full main
pipeline were not rerun. Shared-host variability and this selected cohort
prevent a production-runtime guarantee.

Protected artifacts: `data/benchmarks/spec018_final_0/` and
`data/benchmarks/spec018_final_1/`, including source-revision manifests, worker
reports and profiles. All owned worker databases and the retained frozen seed
have been removed after verification. No live warehouse writes were performed.
