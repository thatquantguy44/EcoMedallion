# Spec 021: PostgreSQL Gold throughput

## Objective and authorized slices

Branch: `perf/postgres-gold-throughput`, based on merged Spec 020. Improve
measured Gold latency and memory while preserving complete output equality,
source selection, historical revisions and atomic publication. The user approved
baseline → core/equity optimization → bounded memory → performance gates.

| Slice | Contract | Verification |
| --- | --- | --- |
| baseline | Separate bootstrap, unchanged, append, revision and full work; explain fallbacks | Frozen real input, isolated databases, recorded stage/count/RSS evidence |
| refresh | Eliminate repeated scans without weakening invalidation | SQLite/PostgreSQL reference parity, untouched-prefix and rollback tests |
| memory | Avoid duplicate rolling materialization; release consumed results | Exact arithmetic/output equality, allocations, owner-thread writes |
| gates | Repeated paired comparisons and inspectable results | All Gold counts/hashes, runtime/RSS ranges, explicit limits |

The historical full-catalog profile recorded 37.8 minutes of Gold, including
19.9 minutes of core features and 8.0 minutes of equity total returns, with
17.7 minutes of extraction. It is investigation evidence, not a current warm-run
baseline. Characterize existing Spec 018 incremental paths and COPY writes first.

## Success criteria

- Record explicit forced/configuration/missing-state core rebuild reasons and
  append/revision/fallback counts using bounded, sanitized performance metadata.
- Optimize repeated equity replacement scans without changing rebuilt tickers,
  untouched entities, output values or checkpoint behavior.
- Strict equity appends may bound raw reads to the checkpoint frontier minus
  365 days, retaining ACT/365 dividend coverage. Missing/incompatible checkpoints
  and historical revisions retain the complete-history recovery path.
- Serialize supported Polars scalar frames as bounded native CSV COPY blocks;
  preserve exact float values, null/empty-string distinctions, boolean encoding,
  fallback types, upserts and enclosing transaction behavior.
- Extend bounded native CSV to large dictionary outputs of the four core
  feature tables and three terminal rolling tables. Include frame construction
  in measurements; retain row adaptation for unsupported values, missing
  Polars, small writes and upserts. Commit only after every batch succeeds.
  Dictionary frames are limited to 8,192 rows and share COPY while supported;
  existing native DataFrame CSV chunks remain bounded at 32,768 rows.
- Reuse symmetric OLS normal-equation products without changing each sum's
  input order, solver or residual arithmetic. Gather Latest inventory in one
  grouped scan and group market-calendar dates while retaining complete
  cardinality, uniqueness, null, name and date-bound validation.
- Remove intermediate rolling output lists while retaining the public list API
  and exact prefix-sum arithmetic, windows, ties and date order.
- Bound core computation to 16 live series histories by default, retaining the
  existing environment override and identical 32-series reference output. This
  follows a measured 32-series candidate RSS regression; it is not a byte quota.
- Drop terminal results after their last use; retain main-thread warehouse
  access, dependency order, transaction boundaries and conservative concurrency.
- Follow the measured warm-run bottleneck: reuse valid calendars and append
  new dates when input bounds, recession flags and immutable code/rule signatures
  permit it. Guard cardinality, uniqueness, bounds and calendar names; otherwise
  rebuild. Recession/rule changes, backfills, retreats, missing progress and
  `--full` retain full recovery. Rows and progress share the Gold transaction.
  An unverifiable revision disables reuse.
- Extend the existing PostgreSQL benchmark for a reproducible wider cohort and
  separate disposable target, with capacity checks and safe cleanup.
- Compare every Gold data table across bootstrap, unchanged, append, revision
  and full workloads. A mismatch fails; full builds remain the reference.
- Proposed production target: at least 50% less routine Gold wall time at
  representative production volume, bounded memory and no significant full-build
  regression. Component/cohort wins do not establish a full-scale speedup.
  Report unmet targets honestly; never loosen readiness checks.

## Implementation, commands and style

Reuse `io/gold_core.py`, `io/local_store.py`, `writer/terminal_views.py`, the
performance collector and `scripts/benchmark_postgres_gold.py`. Tests use pytest
and existing disposable PostgreSQL fixtures. Follow current small-helper and
bounded-batch conventions. No new dependencies or live schema changes.

```bash
python -m pytest tests/test_gold_core_incremental.py tests/test_gold_dependencies.py
python -m pytest tests/test_terminal_views.py
PYTHONPATH=src python scripts/benchmark_postgres_gold.py --baseline-ref <base> \
  --candidate-ref <candidate> --repeats 3 --as-of YYYY-MM-DD \
  --output-dir data/benchmarks/spec021
python -m pytest
```

Before benchmarks, verify physical artifact/database capacity. Capture inputs in
a read-only repeatable-read transaction. Initialize, mutate and drop only
UUID-owned disposable databases. Keep DSNs in protected environment variables,
never arguments, profiles or committed evidence. No shared-warehouse writes or
new provider requests are required.

## Capacity and production boundaries

Initial inspection: source database 98.48 GiB; local free space about 33 GiB.
A full isolated comparison cannot fit. Continue bounded real-data comparisons
and support a separately configured target; full-scale proof requires sufficient
scratch storage. Do not remove unrelated files or prune Docker for capacity.

This work does not migrate the checkout, change iCloud, deploy production
services, activate schedules, raise API limits or repair the six report-readiness
failures. Those remain separate requirements. Canonical ordering and fresh
checkpoints belong to [the master](../../docs/handoff.md);
[the checklist](../../tasks/postgres_gold_throughput.md) records slice evidence.
