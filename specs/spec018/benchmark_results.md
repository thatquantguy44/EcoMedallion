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
