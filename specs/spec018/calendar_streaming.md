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
- [ ] Output parity, failure recovery, memory measurements and repository checks.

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
deprecation warnings; pre-commit checks pass. Controlled measurements are being
repeated for that refinement. The first attempt's evidence remains protected under
`data/benchmarks/spec018_calendar_streaming/`.
