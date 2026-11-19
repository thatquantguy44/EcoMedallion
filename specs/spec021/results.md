# Spec 021 performance evidence

## Columnar PostgreSQL frame COPY

Compare the existing `_copy_rows(..., frame.iter_rows())` path with bounded
native Polars CSV serialization, on one deterministic 1,000,000-row scalar frame.
Four columns: series ID, date text, raw value and value. Setup, truncation and
streaming hashes are outside the timed writes. Each pair uses the same frame
and owned disposable PostgreSQL database, alternating execution order.
All three pairs have identical complete output counts and sorted COPY hashes.

| Pair | Python-row COPY, seconds | Native CSV COPY, seconds |
| --- | ---: | ---: |
| 1 | 1.9609 | 2.1204 |
| 2 (reverse order) | 1.3065 | 0.6733 |
| 3 | 1.2078 | 0.5523 |
| Median | 1.3065 | 0.6733 |

The native median is about 48.5% lower (1.94× throughput). The first native
trial is slower and is retained. This synthetic component test does not
establish a whole-Gold or production-volume speedup. PostgreSQL server memory
and a fresh-process initialization comparison are not measured here.

The implementation widens Float32 before CSV, preserving the exact values
formerly converted into Python floats, and casts booleans to integers. CSV
quotes empty strings while leaving nulls unquoted. Unsupported nested/temporal
types and upserts retain legacy adaptation. CSV strings contain at most 32,768
rows; database writes stay on the owning thread. No full-frame CSV string is
created. Exceptions preserve the existing deferred Gold transaction contract.

Five PostgreSQL regression tests cover quoting, Unicode, nulls, Float32,
Float64 bit patterns including non-finite/subnormal values, bounded owner-thread
batches, midstream failure/retry, nested/datetime fallbacks and upserts. Existing
PostgreSQL core no-op/revision/extension/rollback checks also pass.

Protected reproducible probe and results:
`data/benchmarks/spec021_frame/{probe.py,results.json}`. From the repository root:

```bash
PYTHONPATH=. python data/benchmarks/spec021_frame/probe.py
```

No source warehouse mutation or provider request occurred. The registry removed
its owned database after verification. Full-scale comparisons remain pending
suitable capacity; the 50% routine-Gold target is not established by this probe.

## Historical equity replacement and append reads

The prior implementation issued one DELETE per rebuilt ticker against the
unindexed total-return output. The candidate uses parameter-bound groups of at
most 400 tickers, retaining the transaction, checkpoint and compute behavior.
The regression changes a 601-ticker refresh from 601 scans/statements to two;
untouched SPY/RSP rows and every rebuilt field match the reference engine on
SQLite and PostgreSQL.

Three alternating pairs use 400 synthetic tickers × 500 daily prices (200,000
output rows) in an owned disposable PostgreSQL database. The baseline method
is extracted from merged commit `78e1ef4`; inputs and existing output are the
same for each historical-rebuild call. Setup and full sorted output hashing
are outside the timed method/commit. All Gold data-table hashes and entity
checkpoint states match after both methods in every pair.

| Pair | Per-ticker DELETE, seconds | Batched DELETE, seconds |
| --- | ---: | ---: |
| 1 | 3.2945 | 1.5378 |
| 2 (reverse order) | 3.4255 | 1.3239 |
| 3 | 4.3494 | 1.4642 |
| Median | 3.4255 | 1.4642 |

This is a 57.3% component latency reduction (2.34× throughput), not a production
Gold result. No index/schema migration was required. Protected probe/results:
`data/benchmarks/spec021_equity/{probe.py,results.json}`. Run from the repository
root with `PYTHONPATH=. python data/benchmarks/spec021_equity/probe.py`.

Strict appends now select only each affected ticker's last trailing year of raw
inputs, plus future new observations. Return-index state supplies the previous
close; the retained dividend history preserves ACT/365 sums. Historical revisions
and missing/incompatible progress still read complete histories. Tests on both
adapters verify bounded append reads, dividend values, full-build equality and
full-history recovery after an old dividend revision. Existing dependency and
rollback tests also pass; 66 focused equity/dependency checks completed.

## Rolling helper allocation and terminal lifetimes

The rolling helper now has an internal iterator. Its public list API remains
compatible, and all three rolling consumers use the iterator directly. Prefix
sums, operation order, observation windows, ties and date order are unchanged.
A frozen 1,338-row legacy hash covers fractional/negative/zero/tied values;
existing terminal math and core-output regressions pass too.

Three alternating tracemalloc pairs consume the same 20,000-point input with
seven windows, producing 139,522 rows. Every field hashes identically for both
paths in all pairs. Input construction is outside tracing; no output rows are
retained by the sink.

| Temporary helper Python allocation peak | Every pair, bytes | MiB |
| --- | ---: | ---: |
| List API | 57,384,786 | 54.73 |
| Iterator | 1,456,058 | 1.39 |

This removes about 97.5% of this helper's temporary allocation. Final consumer
outputs still exist, so these numbers are not whole-worker RSS savings.
Protected probe/results: `data/benchmarks/spec021_rolling/{probe.py,results.json}`;
run with `python data/benchmarks/spec021_rolling/probe.py`.

The Gold owner consumes terminal results with `pop` and releases local aliases
after their last write. Only model inputs with later consumers remain live.
A weak-reference regression observes real Gold execution and checks that
consumed terminal result lists are gone before raw equity reads. The parallel
executor, worker cap, write order and transaction boundaries are unchanged.

## Preliminary complete-Gold trial and measured follow-up

The first real-data comparison captured 452,573 Silver rows and 27 metadata rows,
covering all 49 requested IDs. Baseline `78e1ef4` and candidate `2e7f605` matched
every Gold data-table hash in bootstrap, unchanged, append, revision and full
workloads. This is one complete pair, not a repeated timing acceptance result.

| Workload | Baseline seconds | Preliminary candidate seconds |
| --- | ---: | ---: |
| Checkpoint bootstrap | 95.883 | 96.820 |
| Unchanged | 5.134 | 5.353 |
| Append | 6.845 | 4.789 |
| Revision | 9.627 | 7.793 |
| Forced full | 100.308 | 94.658 |

This trial did not meet the proposed routine target. The baseline unchanged
profile spent 1.253 seconds generating/writing dates and 1.228 seconds on market
calendars; append spent 1.523/1.618 seconds. The controller was deliberately
stopped after preserving the complete pair, and its owned-database cleanup was
verified. Protected preliminary artifacts: `data/benchmarks/spec021_gold_pairs/`.
They remain separate from final candidate acceptance evidence.

The measured follow-up introduces guarded calendar no-op/append progress.
Full immutable code revisions, active calendars, closure data and effective
recession flags govern reuse. Bounds, row counts, distinct dates and calendar
names are checked before reuse. Missing/damaged/incompatible state, source/rule
changes, backward range changes and full builds use the reference rebuild.
Unverifiable revisions disable reuse. Progress is written only after both
calendar writes, in the Gold transaction. Packaged deployments must provide
their immutable full revision; local uncommitted rule/data edits require full
recovery, as described in the benchmark guide.

Twenty-six dedicated SQLite/PostgreSQL cases cover no-op generation avoidance,
month/year/leap append equality, recession/rule changes, backfills/retreats,
missing/duplicate/renamed rows, corrupt progress, unknown revisions and complete
append rollback/retry. Existing full calendar streaming/rollback and core tests
also pass. Full-batch injection tests now explicitly request full rebuilds;
new append failure tests cover the incremental path. Benchmark ref labels resolve
to immutable commits so worker calendar keys identify the exported source.
The final code must still complete three paired real-data comparisons and the
full regression suite before final timing claims.
