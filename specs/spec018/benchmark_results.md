# Spec 018 performance evidence

## Shared rolling statistics

Baseline: `54371e5`, calling the rolling-history and heatmap functions separately.
Candidate: `compute_zscore_tables` with a shared rolling-statistics pass and
sorted sliding-window ranks. Four deterministic series, 8,000 observations each,
values repeated from a 101-value domain; default windows 12/36/60/120. Both full
outputs compared exactly before timing. Five runs per implementation:

| Implementation | Median seconds | Min–max seconds |
| --- | ---: | ---: |
| Baseline | 0.3992 | 0.3834–0.4875 |
| Candidate | 0.1222 | 0.1205–0.1227 |

Measured speedup: **3.27×**, approximately **69% less compute time** on this
fixture. This is isolated z-score computation, not the entire pipeline.

## End-to-end Gold workloads

Use `scripts/benchmark_gold_core.py` against separate baseline and candidate
source exports, with the same installed dependencies, configuration and machine.
Each repetition creates a new disposable SQLite database; fixtures, hashes and
schema initialization are outside measured build time. The script measures
initial, unchanged, one-series append, old-date revision and forced-full builds.
Every workload records a complete sorted hash and count of all six core outputs.

```bash
PYTHONPATH=<baseline-src> .venv/bin/python scripts/benchmark_gold_core.py --output baseline.json
PYTHONPATH=src .venv/bin/python scripts/benchmark_gold_core.py --output candidate.json
```

Results are recorded after equivalent-output validation. These small offline
fixtures do not establish the runtime of the large PostgreSQL warehouse. Its
46m35s baseline remains a separate live workload, including extraction.

For the default fixture (16 series × 1,000 observations, three repetitions),
all complete core-output hashes match `54371e5` for every workload/repetition.

| Gold workload | Baseline median seconds | Candidate median seconds | Reduction |
| --- | ---: | ---: | ---: |
| Initial | 1.1001 | 0.7262 | 34.0% |
| Unchanged | 0.7789 | 0.2953 | 62.1% |
| One-series append | 0.8127 | 0.3439 | 57.7% |
| Old-date revision | 0.7543 | 0.3386 | 55.1% |
| Forced full | 0.7885 | 0.7112 | 9.8% |

Initial runs include lazy imports; full-build samples are noisier than the
incremental workloads. The sparse/no-op gains clearly exceed the observed
sample ranges. The initial/full percentages are descriptive, not a steady-state
speed guarantee. Index creation on an existing warehouse is not included.

The larger check uses 24 series × 3,000 observations, three repetitions. All
six complete core-output hashes again match for all workloads/repetitions.

| Gold workload | Baseline median seconds | Candidate median seconds | Reduction |
| --- | ---: | ---: | ---: |
| Initial | 2.8354 | 2.5707 | 9.3% |
| Unchanged | 2.8301 | 0.7185 | 74.6% |
| One-series append | 3.1103 | 0.8002 | 74.3% |
| Old-date revision | 2.8798 | 0.7927 | 72.5% |
| Forced full | 2.8866 | 2.4215 | 16.1% |

No forced-full regression was observed on either fixture. These are SQLite Gold
builds without source HTTP requests. PostgreSQL correctness/rollback is tested
in disposable databases; full-scale PostgreSQL throughput remains unmeasured.

## Verification and remaining limits

Final full suite: **1,933 passed, one skipped** (PySpark is not installed), with
optional ECB/Dagster PostgreSQL integration enabled against disposable databases.
The tests cover unchanged physical rows, old revisions, frontier advance/retreat,
missing values, new series, incompatible/absent/corrupt checkpoints, downstream
transforms and late-failure rollback/retry. All repository pre-commit checks pass.

An additional `/usr/bin/time -l` memory run could not obtain peak RSS because
the host denied its `kern.clockrate` query. Its timings also included a system
suspend gap, so that attempt is excluded from the controlled timing tables.
Bounded PostgreSQL reads and per-series/batch computation are preserved; a
representative production peak-memory measurement remains unclaimed.
