# Pipeline Benchmarking Guide

`scripts/benchmark_pipeline.py` reports repeatable pipeline timings and workload
counters. Use fixture mode for code comparisons; use live mode only when the
source API quota and target warehouse are available.

## Fixture Workloads

The checked-in fixture seeds a fresh SQLite database for each iteration. Seeding
is excluded from measured wall time. No API key or network access is used.

```bash
PYTHONPATH=src python scripts/benchmark_pipeline.py \
  --fixture tests/fixtures/benchmark_pipeline.json \
  --workload unchanged --iterations 3 --output /tmp/benchmark-unchanged.json
```

Run the other comparable workloads by changing `--workload`:

```bash
PYTHONPATH=src python scripts/benchmark_pipeline.py \
  --fixture tests/fixtures/benchmark_pipeline.json \
  --workload restatement --iterations 3 --output /tmp/benchmark-restatement.json

PYTHONPATH=src python scripts/benchmark_pipeline.py \
  --fixture tests/fixtures/benchmark_pipeline.json \
  --workload full --iterations 3 --output /tmp/benchmark-full.json
```

`unchanged` replays the same observations as the seed, `restatement` changes one
existing observation, and `full` forces full-history extraction. Each iteration
starts from the same seeded SQLite state. Fixture mode currently supports the
local backend only.

## Live Workloads

Live mode defaults to the configured local backend and a six-series sample. It
uses real source clients and the selected warehouse. Source calls are logical
client method calls, not low-level HTTP retries.

```bash
PYTHONPATH=src python scripts/benchmark_pipeline.py \
  --series GDPC1,UNRATE,CPIAUCSL,DGS10,SOFR,BAMLH0A0HYM2 \
  --backend local --iterations 3 --no-skip-not-due \
  --db-path /tmp/benchmark-live.db --output /tmp/benchmark-live.json
```

Use `--backend postgres` to use the PostgreSQL settings in `config/warehouse.yml`.
Use `--full-catalog` only for a deliberate large run; it can make many API calls.
`--workload full` passes the pipeline's full-history extraction flag. `--dry-run`
is available only in live mode and excludes warehouse writes and Gold work, so it
is not comparable with fixture or persisted runs.

For before/after comparisons, keep the same hardware, fixture or source snapshot,
backend, series, cadence-gate setting, and workload. Use at least three repeats;
compare medians and ranges, not one run's wall time. Compare `--no-skip-not-due`
with the default gate as separate workloads.

## Report Fields

The JSON report has `schema_version`, a `summary`, and one object per run.

| Field | Meaning |
|---|---|
| `summary.median_total_wall_seconds`, `min_...`, `max_...` | Timing range across repeats |
| `run_id`, `workload`, `backend`, `status` | Run identity and outcome |
| `total_wall_seconds`, `process_peak_rss_bytes` | End-to-end duration and process high-water RSS |
| `selected_series`, `due_series`, `succeeded_series`, `failed_series`, `skipped_not_due` | Actual selection and pipeline outcomes |
| `rows.observations_extracted`, `bronze_rows_written` | Observations and Bronze writes |
| `rows.silver_rows_merge_reported` | Rows submitted to the Silver merge, as reported by the pipeline |
| `rows.silver_rows_changed` | Actual SQLite inserts/updates; `null` where the backend does not expose an exact count |
| `rows.silver_rows_read`, `latest_rows_read` | Gold builder input row counts when available |
| `warehouse_write_seconds` | Measured Bronze write and Silver merge durations |
| `stages` | Tracker durations/status/details for plan, extract, Gold, release calendar, and persistence |
| `gold_table_seconds` | Opt-in per-stage timings from the local Gold builder |
| `source_calls` | Logical client calls by source and method |
| `database_size_bytes` | SQLite file size after the run; `null` for other backends |

`process_peak_rss_bytes` is the process high-water mark (on fixture runs this
includes setup/seeding); it is not an isolated per-stage memory profile. Use a
fresh process for independent memory comparisons. Gold per-stage timings require
`FRED_GOLD_STAGE_TIMING=1`, which the benchmark enables.

## Historical Results

Older timings in `docs/handoffs/pipeline_performance.md` and previous versions
of this guide are historical measurements, not current baselines. In particular,
the old 45-second six-series example was illustrative and came from a harness
that read timings from a nonexistent audit table. Re-measure with this script
before asserting speedups or setting performance gates.

## PostgreSQL Gold throughput comparisons (Spec 021)

The [Spec 021 contract](../specs/spec021/README.md) and
[results](../specs/spec021/results.md) separate component evidence from complete
Gold comparisons. Use an idle benchmark host and sufficient physical database
scratch storage; do not run the test suite concurrently with timing trials.

The established cohort is the default. A JSON list can select a wider bounded
cohort, up to 256 unique IDs and 1,000,000 source Silver rows. Include `DGS10`,
the deterministic append/revision anchor. These are safety limits, not a
full-warehouse mode. The eight-GiB local free-space minimum is an artifact/scratch
floor, not a guarantee that every allowed cohort fits the database volume.
Plan source, seed, one worker clone, indexes, WAL and temporary space separately.

```bash
PYTHONPATH=src python scripts/benchmark_postgres_gold.py \
  --baseline-ref <baseline-commit> --candidate-ref <candidate-commit> \
  --as-of YYYY-MM-DD --repeats 3 \
  --output-dir data/benchmarks/gold-throughput

# Optional: a JSON list of complete series histories and a separately configured
# disposable PostgreSQL target. Both connections remain in protected settings.
PYTHONPATH=src python scripts/benchmark_postgres_gold.py \
  --baseline-ref <baseline-commit> --candidate-ref <candidate-commit> \
  --series-file data/benchmarks/cohort.json \
  --target-dsn-env FRED_BENCHMARK_TARGET_DSN \
  --as-of YYYY-MM-DD --repeats 3 \
  --output-dir data/benchmarks/gold-throughput-wider
```

To diagnose a historical-revision bottleneck before choosing another
optimization, add `--revision-attribution`. It records mutually exclusive,
direct-child Gold phases and optional PostgreSQL operation spans for the
revision workload only. SQL spans contain the operation name and returned-row
count where applicable; they never contain SQL text, parameters or credentials.
This is diagnostic instrumentation, not timing-acceptance evidence: do not
compare its wall times with uninstrumented trials or use it with
`--require-performance-targets`. When comparing an older baseline that predates
the instrumentation, use only the candidate's attribution to locate work.

Create the cohort file locally and keep private selections untracked. Source
defaults to the development warehouse; `FRED_BENCHMARK_SOURCE_DSN` can select a
dedicated source identity with SELECT on Silver and metadata. Capture is always
read-only/repeatable-read. Target defaults to development PostgreSQL or the
named environment variable. Its role needs CREATE DATABASE and DDL/write access
inside the tool's UUID-owned databases. The live source is never initialized or
written. Only databases created by this invocation can be cloned/dropped.

Each revision uses the same frozen seed. The legacy `upgrade` workload name now
means a genuine checkpoint bootstrap: worker progress/watermarks are cleared
before its first build, with Gold data preserved. Subsequent workloads are
unchanged, append, historical revision and forced full. This protocol differs
from old populated-seed runs; do not compare historical timings as new controls.
The manifest records requested IDs, captured per-series row counts and source
snapshot. Every paired workload must have equal complete Gold counts/hashes.

`results.json` includes medians/ranges, worker peak RSS, sampled core rebuild/
resume reasons and a `performance_gate`. By default it reports whether at least
three pairs achieve 50% less time in each routine workload, with at most 10%
full-build and worker-RSS regression. These are cohort gates; production-volume
acceptance is separate. `--target-reduction-percent` and
`--max-regression-percent` select reviewed budgets. Add
`--require-performance-targets` to fail when targets are unmet; the results are
saved and owned databases cleaned up before that failure. Output mismatches
always fail. One-repeat smoke checks never certify performance targets.

Current physical capacity does not support a full isolated warehouse comparison;
the user selected bounded benchmarks. No full-scale speed guarantee is claimed.

Core Gold holds at most 16 series histories per computation batch by default.
`FRED_GOLD_SERIES_BATCH_SIZE` can override this through the process environment
or the ignored root `worker.env` loaded by supervised Dagster workers. Smaller
values trade additional batches for less live core data; increase only after
profiling worker RSS. This setting does not change output values, checkpoint
compatibility or executor concurrency. It is a series bound, not a byte quota.

Calendar reuse keys include an immutable deployment revision, active calendar
names, closure rules and effective recession flags. The harness resolves labels
and short refs to full commit IDs before exporting code. For packaged production
workers without Git metadata, set `FRED_CODE_REVISION` to the deployed full Git
commit ID and restart workers with the release. Unverifiable revisions disable
reuse. Use `gold --full` after out-of-band data edits or local uncommitted rule
changes. Calendar guards validate bounds, day uniqueness and cardinality; they
do not certify arbitrary manual edits to calendar attributes.

If a deployed release regresses, restore the prior reviewed code and its
immutable revision, restart workers, then
run `gold --full` through the normal supervised Gold entry point. This rebuilds
progress and calendars from Silver; it requires no schema rollback. Failed Gold
writes retain the existing atomic rollback behavior. Keep readiness and export
publication gates enabled during recovery.

## Benchmark smoke tests

The fixture smoke tests are in `tests/test_benchmark_pipeline.py`. Run them with:

```bash
PYTHONPATH=src python -m pytest tests/test_benchmark_pipeline.py -q
```
