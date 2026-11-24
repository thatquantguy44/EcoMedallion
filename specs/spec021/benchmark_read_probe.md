# Benchmark-vintage read phases and rejected bounded candidate

**Decision: reject candidate `41a3fee` and restore the `c381233` runtime.**
The isolated read improves 31.4%, but the complete three-pair comparison has
a 16.7% worse historical-revision median and a 3.0% worse append median.
All Gold outputs match and full/RSS budgets pass; those checks do not override
the observed routine regression. Current source, configuration and tests match
the retained baseline exactly.

This follows the [SQL/configuration diagnosis](sql_config_probe.md). Baseline
`c381233` retains the previously accepted runtime. All captures are bounded to
the established 49 IDs, with 452,573 Silver rows, synthetic append/revision
mutations and benchmark date 2026-11-19. Source capture is repeatable-read and
read-only; mutations and tests use only owned disposable databases.

## Read-phase measurement

The reference materializes the complete query result, copies each dictionary,
normalizes missing flags and runs the unchanged vintage selector. Three warm
component samples measure those steps without per-row timers.

| Reference component | Median, ms |
| --- | ---: |
| Execute: server, network and buffered raw result | 57.245 |
| Fetch/adapt complete result into driver dictionaries | 9.456 |
| Copy dictionaries into the query result | 2.467 |
| Normalize missing flags | 1.268 |
| Validate/select as-of vintages and sort selected keys | 15.509 |
| Complete instrumented read | 85.283 |

The complete timer also includes cursor cleanup and bookkeeping. Component
medians are independent and must not be added. Separate warm EXPLAIN server
execution times are 52.115, 47.044 and 46.095 ms. Those are different query
executions; subtracting their median from the client timer would not isolate
network time. The execution/transfer portion is the largest measured budget;
removing the dictionary copy alone cannot explain a large workload gain.

Three balanced comparisons preserve the complete ordered 32,341-row hash.
Simply iterating the original buffered query has a 86.263-ms median against
89.228 ms for the original method, with overlapping ranges. A server cursor
over that same query has a 96.317-ms median and mixed pairs. Neither transport
change alone establishes an improvement.

## Measured candidate

An exploratory single SELECT combines disjoint, parameterized per-series
histories with `UNION ALL` and retains the original global order by series,
observation date and revision date. It reads every requested vintage; no date,
capture-time or malformed-data predicate is pushed into SQL. Duplicate requested
IDs are removed before constructing branches. The query remains one PostgreSQL
statement/snapshot, with the existing settings and indexes.

The candidate PostgreSQL implementation consumed that result through a named
cursor with an 8,192-row batch size, normalized rows as they arrived, and called
the unchanged `select_benchmark_vintages`. It avoided the complete Python input
list and dictionary copy. The selected-output dictionary/list still grows with
the required distinct series/date results; this is a raw-fetch bound, not a
constant-memory claim. SQLite keeps its shared reference implementation.

| Actual method pair | Reference, ms | Candidate, ms | Reduction |
| --- | ---: | ---: | ---: |
| 1 | 77.573 | 62.522 | 19.40% |
| 2 | 93.124 | 62.342 | 33.05% |
| 3 | 90.833 | 62.155 | 31.57% |
| Median | 90.833 | 62.342 | 31.37% |

All three comparisons preserve the complete ordered hash and 32,341 rows.
Reference/candidate ranges do not overlap in this component sample. These are
read microbenchmarks, not complete Gold or production-volume acceptance.
The exploratory unnamed UNION plan differs from a server-cursor plan; its
execution shape is not used to attribute the actual method's entire gain.

## Contracts and verification

The candidate preserves missing-flag normalization, blank revision dates,
capture cutoffs, future observation/revision handling, malformed-date/timestamp
errors and ambiguous-vintage failures. A malformed revision date still fails
before a future observation can be skipped. Bound parameters carry series IDs;
the global order retains the reference's validation order. Cursor cleanup runs
on both success and selector failure. Gold owns its enclosing transaction;
standalone calls still write their query audit.

The candidate's opt-in sanitized SQL tracing recorded one SELECT and its
incoming row count. Its elapsed span covered the complete cursor stream,
including vintage validation while rows were consumed; it is not server-only
execution time.

Twenty-four focused checks pass, including the PostgreSQL reference comparison,
injected midstream failure, complete Gold rollback, retry and forced-full parity.
The cursor/resource tests fail against the original fetch-all implementation
and pass with the candidate. The complete suite passes **2,319 tests**, with
**40 optional Java/MSAL skips** and **263 deprecation warnings** in 196.42
seconds. Those are candidate checks; its runtime and resource-specific tests
are reverted after the complete-workload comparison below. Candidate code and
tests remain inspectable at Git commit `41a3fee`.

## Three clean five-workload pairs

Frozen baseline `c3812331bf3bf53bc8995ab551e6843913ffa2e0` and candidate
`41a3fee` run in three fresh alternating pairs on a common captured seed.
SQL tracing is disabled. All **59 Gold data tables match complete counts and
sorted SHA-256 hashes in all five workloads**: 15 workload comparisons and
885 table comparisons. All six revision profiles have complete exclusive
partitions, with no unfinished or truncated samples.

| Workload | Baseline median, s | Candidate median, s | Candidate reduction |
| --- | ---: | ---: | ---: |
| Bootstrap/upgrade | 78.194 | 77.782 | 0.5% |
| Unchanged | 1.940 | 1.799 | 7.3% |
| Append | 1.786 | 1.840 | -3.0% |
| Historical revision | 2.526 | 2.948 | -16.7% |
| Forced full | 80.815 | 77.169 | 4.5% |

Revision paired reductions are **-12.11%, +2.65%, -16.71%**. Baseline revision
range is 2.503–2.957 seconds; candidate range is 2.437–3.315 seconds. Timing
variation exists beyond the touched reader: core/calendar phase medians also
move even though their implementations are unchanged. These profiles do not
identify a causal source for the overall regression. They do fail to establish
the required complete-workload win, so the candidate is rejected.

Worker peak-RSS medians are **434.188/434.906 MiB**, a **0.17% increase**,
within the existing 10% budget. Peak ranges are 411.125–449.234 and
432.312–447.844 MiB. The full-build budget also passes. The harness's 50%
routine gate is false; neither the component gain nor this bounded comparison
establishes the original or production-volume objective.

## Restored state and remaining budgets

The runtime, configuration and test trees are byte-identical to `c381233`.
Fifteen restored gate/vintage/PostgreSQL checks pass. The retained runtime's
earlier 2,309-pass full suite is carried forward; the 2,319-pass run above
belongs to the rejected candidate. No full-suite rerun is claimed for an
unchanged restored tree. All owned benchmark and test databases are removed,
independently verified through read-only metadata queries.

The fresh retained-baseline revision profiles leave these larger median
budgets: other serial stages **0.591 s**, core refresh **0.572 s**, parallel
computation **0.459 s**, unattributed **0.435 s**, and direct-root writes
**0.382 s**. Medians are independent and must not be added. SQL tracing is off,
so zero read/delete buckets still mean absent SQL coverage.

Leading serial spans are correlation refresh (0.104 s), curated Latest loading
(0.085 s) and inflation forecast (0.083 s). Parallel elapsed spans include
lead-lag (0.316 s) and Treasury rolling (0.309 s) inside the 0.459-second group;
they overlap and include waiting, so they are not additive CPU budgets. Next
measure actual CPU and input preparation on those engines, preserving current
concurrency, exact arithmetic and recovery. A roughly 28-ms isolated read
saving is only about 1.1% of baseline revision wall time and is smaller than
the observed complete-run variation.

Protected component evidence is in `data/benchmarks/spec021_benchmark_read/`:
`probe.py`, `probe.json`, `query_probe.py`, `query_probe.json`,
`candidate_probe.py`, `candidate_probe.json`, focused/full-suite logs, frozen
`comparison/` outputs and profiles, and `analyze.py`/`summary.json`. The analysis
revalidates all output comparisons, gates, exclusive partitions, full-suite
counts and restoration checks. The summary records input digests; its SHA-256
is `9c03c8e98258ba1af69f0185564b0f2ca3e236b5337fdfea46ebecc1c59b4ce5`.
Plans contain sanitized metrics and static identifiers, without SQL text or
observation values. No provider request, live schema/settings change, schedule
edit or worker restart occurred. Production-volume and hosted/Windows checks
remain unverified. The [master handoff](../../docs/handoff.md) owns project
ordering. Generic YAML reuse and sort-memory changes remain rejected/deferred
as recorded in the earlier diagnosis.
