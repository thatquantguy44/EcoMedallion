# Benchmark-vintage read phases and bounded candidate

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

The actual PostgreSQL implementation consumes that result through a named
cursor with an 8,192-row batch size, normalizes rows as they arrive, and calls
the unchanged `select_benchmark_vintages`. It avoids the complete Python input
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

Opt-in sanitized SQL tracing records one SELECT and its incoming row count.
Its elapsed span covers the complete cursor stream, including vintage
validation while rows are consumed; it is not server-only execution time.

Twenty-four focused checks pass, including the PostgreSQL reference comparison,
injected midstream failure, complete Gold rollback, retry and forced-full parity.
The cursor/resource tests fail against the original fetch-all implementation
and pass with the candidate. The complete suite passes **2,319 tests**, with
**40 optional Java/MSAL skips** and **263 deprecation warnings** in 196.42
seconds. Clean three-pair acceptance remains required before retention. No
full/RSS or routine timing gate is inferred from the component results.

Protected component evidence is in `data/benchmarks/spec021_benchmark_read/`:
`probe.py`, `probe.json`, `query_probe.py`, `query_probe.json`,
`candidate_probe.py`, `candidate_probe.json` and the focused-test logs. Plans
contain sanitized metrics and static identifiers, without SQL text or values.
The [master handoff](../../docs/handoff.md) owns project ordering and acceptance
status. Generic YAML reuse and sort-memory changes remain rejected/deferred as
recorded in the earlier diagnosis.
