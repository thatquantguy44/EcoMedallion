# Spec 018: representative PostgreSQL measurement

Measured for the approved 2026-11-15 continuation. Baseline `54371e5`; initial
Spec 018 candidate `a7deae3`. Three paired repetitions, with alternating order,
from identical copies of one read-only repeatable-read source snapshot.

## Dataset and verification

The live warehouse was 86 GB with approximately 21 GiB scratch space available.
The fixed sample contains **172,589 Silver rows**, every captured vintage of
17 selected series/fields: nine monthly/daily FRED indicators and SPY/RSP's four
Tiingo fields each, plus 13 matching metadata rows. Histories include USREC
from 1854, industrial production from 1919 and daily rates/equity histories.
The prepared legacy seed is about 381.5 MiB. This is a real-history sample,
not the full 2,905-series workload or a statistical population sample.

All **59 Gold data tables** matched sorted streaming counts/hashes for all five
workloads in all three pairs. Internal watermarks and checkpoints are excluded.
No provider requests or live-warehouse writes were performed. Only owned
disposable databases were initialized, updated and dropped. A size-bounded
extra frozen seed was retained for follow-up validation and removed after the
[completed continuation](continuation_results.md#final-verification).

Raw protected artifacts: `data/benchmarks/spec018_pg_20261115_s1b/results.json`
and adjacent worker/profile files (ignored by Git). Reproduction uses
`scripts/benchmark_postgres_gold.py`; see the [operating notes](../../docs/handoffs/incremental_core_gold.md).

## Timings

Seconds, median followed by min–max across three repetitions:

| Workload | Baseline | Initial candidate |
| --- | ---: | ---: |
| First build / checkpoint bootstrap | 82.91 (76.50–89.11) | 80.80 (78.56–83.92) |
| Unchanged | 82.81 (77.36–239.65) | 73.46 (72.58–73.70) |
| One-series append | 90.53 (78.92–98.36) | 74.72 (71.81–77.26) |
| Old-date revision | 92.87 (80.77–95.18) | 73.39 (70.84–92.00) |
| Forced full | 88.26 (84.11–91.81) | 81.64 (78.14–188.87) |

Constructor/schema initialization, measured separately: baseline 0.073–0.103
seconds, candidate 0.800–0.995 seconds. Candidate initialization builds the five
new indexes over populated sample Gold. Imports, source capture, seed preparation
and validation hashing are outside these build timings. Initial seed preparation
took 78.29 seconds, including 57.91 seconds in recession training.

Whole Python-worker peak RSS: baseline **398.5–421.4 MiB**, candidate
**411.7–462.4 MiB**. This includes validation and all five builds in a worker;
PostgreSQL server memory is excluded. These are sample-memory measurements,
not a production peak-memory guarantee.

## Interpretation and next slices

The large unchanged/full outliers are retained. One unchanged baseline spent
206 seconds in recession training. Shared-host variability prevents a precise
speed guarantee or extrapolation to the original 46m35s pipeline. Medians show
about 11–21% improvement in the three routine cases on this sample; the earlier
72–75% SQLite fixture reduction is not a PostgreSQL pipeline result.

The profile identifies unchanged recession training as the largest remaining
cost. Proceed in the user's requested order: affected-date updates (S2), complete
dependency-aware model/equity skip paths (S3), then FRED request reduction (S4).
Keep exact output comparisons and recheck against the frozen source cohort.

The first attempt (`spec018_pg_20261115_s1`) failed due to an incomplete model-
configuration export. It was fixed with a regression test, cleaned up and
excluded from these results.
