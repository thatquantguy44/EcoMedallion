# Bounded calendar generation and persistence

Approved 2026-11-16 on `perf/spec018-memory-attribution`: generate date and
market-calendar rows in bounded batches, write them inside the existing Gold
transaction, then verify complete output equality/rollback and repeat memory
profiling. The [allocation investigation](memory_attribution.md) is the baseline.

## Contract and implementation plan

- Preserve the complete date range, row order and every calendar attribute,
  including fiscal/leap boundaries, historical closures, settlement walks,
  full-month business-day counts and carried recession flags.
- Keep `build_dim_date` and `compute_market_calendar` returning lists for
  compatibility, including Spark callers. Add lazy iterator equivalents using
  the same arithmetic. Keep only the current month's business-day cache.
- SQLite materializes at most 1,024 rows per executemany write. PostgreSQL peeks
  one row for the columns and consumes the iterator through one COPY per
  calendar, using the existing encoding. Retain the enclosing Gold transaction;
  neither adapter may publish partial calendars independently.
- Characterize legacy values before edits, cover lazy/bounded generation and
  batched rollback/retry on SQLite/PostgreSQL, and compare all 59 Gold data
  tables on the frozen actual-history cohort for all five workloads.
- Repeat allocation and native-RSS measurements separately on fixed inputs.
  Disclose host pressure and distinguish calendar gains from worker-wide peaks.
  Keep the full-scale storage gate separate. Rolling-row iterators and terminal
  result lifetimes remain later implementation slices.

## Progress

- [x] Lazy calendar generators with legacy output compatibility.
- [x] Bounded calendar writes in the Gold transaction.
- [x] Output parity, failure recovery, memory measurements and repository checks.

Focused verification: 125 calendar/terminal tests pass; 21 new iterator/batch
tests pass with both SQLite and real disposable PostgreSQL coverage. Frozen
legacy hashes cover all fields, leap/fiscal boundaries, historical and manual
closures, custom calendar order/duplicates and recession carry. Failure tests
observe committed calendars from a second connection during batch writes, then
verify every Gold table and checkpoint/watermark after rollback and retry.

The initial batched-write revision `b40de8e` passed **2,071 tests**, with one
optional PySpark skip and 18 existing `utcnow()` deprecation warnings. Its
controlled comparisons matched all 59 Gold tables for all five workloads.
Three allocation runs reduced date/market-calendar peaks from 174.6/126.6 MiB
to 3.2/1.0 MiB, but calendar generation/persistence increased from a 2.34 s to
2.82 s median. This exposed the cost of opening a COPY for each PostgreSQL batch.

The PostgreSQL refinement streams rows through one COPY per calendar; SQLite
keeps bounded executemany batches. The 21 focused tests pass, including one-row
peek/bounded consumption, one COPY per calendar, committed visibility during
COPY, failure after 1,024/2,048 rows, rollback and retry. The refined implementation
also passes **2,071 tests**, with the same optional PySpark skip and existing
deprecation warnings; pre-commit checks pass. The first attempt's evidence remains
protected under `data/benchmarks/spec018_calendar_streaming/`.

## Final controlled comparison (2026-11-16)

The final runtime revision `1244051` was compared with the list-based baseline
`ee6443f`, using the same exported source/configuration and dependencies. One
read-only repeatable-read snapshot (`105337:105337:`) supplied 172,589 Silver
observations and 13 metadata rows from the established representative cohort.
Both revisions used identical disposable copies and a fixed 2026-11-15 as-of.
The source warehouse was not initialized or written.

All **59 Gold data tables match exactly** for bootstrap, unchanged, append,
old-revision and forced-full workloads. Internal watermarks/checkpoints are
excluded from data-table hashes. All **15 terminal result groups match** across
six additional bootstrap-prefix workers, alternating revision order over three
pairs. These diagnostic prefixes intentionally roll back before publication.
The failure tests separately verify atomic committed visibility, complete Gold
and progress-state rollback, and successful retry on SQLite and PostgreSQL.

Three further pairs traced calendar generation/persistence separately with
`tracemalloc` depth 1, stopping and rolling back before terminal computation.
Every pair wrote 62,805 date rows and 188,415 market-calendar rows.

| Python allocation peak, MiB | Baseline median (range) | Candidate median (range) |
| --- | ---: | ---: |
| Date generation + persistence | 174.643 (174.553–174.657) | 0.259 (0.258–0.259) |
| Market calendar generation + persistence | 126.632 (126.629–126.698) | 0.307 (0.307–0.307) |

These are separate phase peaks, not additive worker-RAM savings. They measure
Python allocations during each calendar operation, including COPY handling.
Iterator state still includes holiday metadata and recession inputs; the public
list APIs intentionally retain their materialization behavior for other callers.

Native RSS was measured without Python allocation tracing:

| Native worker peak, MiB | Baseline | Candidate |
| --- | ---: | ---: |
| Bootstrap prefix through terminal computation, three-run median (range) | 488.016 (455.125–491.109) | 434.391 (427.438–437.500) |
| One complete five-workload worker, including output validation | 519.047 | 436.047 |

The prefix peaks are captured before diagnostic hashing and exclude subsequent
publication/model work. The complete workers finish all five workloads and
validation; their 83 MiB difference is one paired observation, not a stable
production ceiling. The shared 24 GiB host still had approximately 41.8 GiB of
swap in use and 10.6 GiB occupied by the compressor after the run. Host pressure,
allocator reuse and native libraries limit RSS attribution. PostgreSQL server
memory is excluded.

Calendar generation plus persistence took a median **2.281 s → 2.325 s** across
the three untraced prefix pairs (ranges 2.260–2.292 s and 2.300–2.488 s).
The single-COPY refinement removes the clear per-batch overhead seen in the
first attempt; these samples do not establish an end-to-end speedup.

| Complete Gold build, seconds (one pair) | Baseline | Candidate |
| --- | ---: | ---: |
| Bootstrap | 68.359 | 68.138 |
| Unchanged | 4.496 | 4.680 |
| Append | 4.600 | 4.903 |
| Old revision | 5.634 | 5.460 |
| Forced full | 70.065 | 70.144 |

The full configured 86 GiB warehouse comparison remains gated on additional
physical storage. Rolling-row iterators and earlier release of terminal results
remain future work; neither algorithm nor the default concurrency changed here.

## Evidence and reproduction

Protected, ignored artifacts are in
`data/benchmarks/spec018_calendar_copy_streaming/`: `results.json`,
`summary.json`, all 14 worker JSON/log pairs, source/config exports,
`host_after.json`, independent read-only `cleanup_check.json`, full-suite XML,
and the saved controller/worker/summary scripts. The controller reports removal
of every database it owned; a subsequent metadata query found no remaining
benchmark databases. Artifact hashes are recorded in `manifest.json`.

To repeat, copy the archived `controller.py`, `worker.py` and `summarize.py` to a
fresh ignored output directory, then run from the repository root with the same
tested environment and authorized local PostgreSQL credentials:

```bash
FRED_MEMORY_REPO="$PWD" python data/benchmarks/calendar_repeat/controller.py \
  --warehouse-config config/warehouse.yml \
  --baseline-ref ee6443f --candidate-ref 1244051 --repeats 3
python data/benchmarks/calendar_repeat/summarize.py
```

The controller requires committed runtime sources, database creation privileges,
at least 12 GiB free on the output filesystem and enough database storage for its
bounded seed/worker copies. It preserves completed evidence, exports the requested
Git revisions, checks import identity, alternates paired runs, and cleans only
its own database names. Raw exports/logs may contain local paths; keep them
private rather than adding them to Git.
