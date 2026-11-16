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
- Stream iterators through at most 1,024 rows per existing adapter write. SQLite
  executemany and PostgreSQL COPY keep their current encoding and error paths.
  Retain the enclosing Gold transaction; batches must never publish independently.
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

The full suite passes **2,071 tests**, with one optional PySpark skip and 18
existing `utcnow()` deprecation warnings. PostgreSQL tests use disposable
databases; the full-suite database is removed after validation. Repository
pre-commit checks pass. Controlled output/memory comparisons remain in progress.
