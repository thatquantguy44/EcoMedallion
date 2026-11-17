# Incremental core Gold (Spec 018)

Last verified: 2026-11-16

[Spec](../../specs/spec018/README.md) ·
[Measured fixtures](../../specs/spec018/benchmark_results.md) ·
[Continuation results](../../specs/spec018/continuation_results.md)

SQLite and PostgreSQL now refresh six core relations by affected date and series:
latest observations, revision statistics, daily features, transforms, rolling
z-scores and the heatmap. Recession and equity consumers also skip expensive
work when their complete dependencies and configuration are unchanged. Other
Gold tables retain their existing refresh behavior. Source rate limits, vintage
capture, due-date checks, FOMC and ECB security eligibility are unchanged.

## Normal operation

Use the existing commands and Dagster jobs. No new launch flags are required.
An unchanged Silver restatement skips core recomputation and row replacement.
Strict appends resume bounded saved statistics and write only new observations.
Old revisions/backfills recompute the affected series from its complete history,
but replace only rows on or after the earliest changed date. Both z-score tables
share rolling stats. Unsupported numeric/bulk appends use the reference path.

The daily panel extends when the latest usable input date advances. It carries
the prior value with a NULL `raw_value` on non-observation days. A wall-clock day
passing alone does not add z-score observations. A retreating input frontier
rebuilds the daily panel conservatively.

The first build after this upgrade bootstraps a core checkpoint with a full core
refresh, even if Gold tables already exist. Warehouse initialization creates five
supporting indexes if absent; on a large existing database this is a one-time
cost outside the steady-state benchmark. Plan that initialization as database
maintenance before judging the first run's performance. The test/benchmark work
does not apply indexes to the live warehouse.

## Recovery and compatibility

```bash
python -m fred_pipeline gold --env dev --full
```

This forces recomputation, ignoring the core checkpoint. Use it after restoring
tables, manual/out-of-band physical deletions, editing ingestion timestamps or
suspected checkpoint damage. Missing/incompatible checkpoints also bootstrap
automatically. Changes to core computation semantics must bump the version in
`io/gold_core.py`; the hash includes compute mode and z-score windows.

Checkpoint rows live in the existing `gold_incremental_checkpoint` relation.
The global core state stores the input date frontier, inventory and daily tails.
Versioned per-series records store bounded rolling/year lookback, cumulative
sums and expanding state; percentile ranks query the persisted prefix instead
of storing an unbounded value list. Missing observations advance the raw frontier
so later missing-to-valid corrections trigger revision recovery. Gold output,
checkpoint and watermark updates share one transaction. The SQLite query access log honors that deferred
commit boundary as PostgreSQL already did; late failures can be retried safely.

Rollback requires reverting application code, not deleting tables or indexes.
Earlier code ignores the additional checkpoint entry and can still rebuild Gold.

## Verification and limits

```bash
python -m pytest -o addopts='' -q tests/test_gold_core_incremental.py tests/test_zscore_views.py tests/test_postgres_warehouse.py
python scripts/benchmark_gold_core.py --series 24 --observations 3000 --repeats 3 --output candidate.json
```

The benchmark creates disposable SQLite files and performs no API calls or
notifications. Compare it against the same script/dependencies/configuration
with baseline sources, and require complete output hashes to match.

Telemetry now separates `gold.core_change_detection`, `gold.core_features`,
`gold.core_replace`, `gold.daily_extension`, `gold.daily_frontier_rebuild`,
`gold.feature_transforms` and `gold.zscore_tables`. An unchanged core feature
span reports `unchanged`; changed series counts and extension row counts are
recorded using existing allowlisted fields. Existing latest/revision spans
cover only affected batches during an incremental build.

Core algorithm version 2 bootstraps the additional per-series append records.
Python and Polars preserve their respective reference arithmetic, including
floating-point cancellation behavior. Recession/equity caching uses separate
versioned dependency records. Complete-history FRED request reduction retains
vintage and freshness guarantees. Sample speedups do not establish the total
runtime of the large PostgreSQL pipeline.

## Representative PostgreSQL comparison

```bash
python scripts/benchmark_postgres_gold.py --as-of 2026-11-15 --output-dir data/benchmarks/spec018_postgres_final --baseline-ref 54371e5 --candidate-ref 2412e6a --repeats 3
```

The controller reads the configured dev PostgreSQL connection and needs database
creation privileges. It reads selected complete Silver histories and matching
metadata in one read-only repeatable-read transaction. It creates its own seed,
prepares legacy Gold, and alternates baseline/candidate order on identical owned
clones. It never clones the active live database or disconnects its sessions.
Only names created by this invocation can be cloned or dropped.

Each worker imports its requested Git source/config export and verifies import
identity. Initialization includes candidate indexes over populated sample Gold;
the first timed build includes checkpoint bootstrap. Subsequent unchanged,
append, old-revision and forced-full workloads are timed separately. All Gold
data-table outputs are compared using sorted streaming hashes; internal build
watermarks/checkpoints are excluded. Python-worker peak RSS includes output
validation and excludes PostgreSQL server memory. Caches are warm and source
requests are excluded, so this is not an end-to-end main-pipeline duration.

Use a new output directory per invocation. Artifacts are private and contain
counts, timings, hashes and protected logs, not DSNs or source payloads. Failed
runs clean their owned databases and retain diagnostic artifacts; do not treat
their partial timings as a completed comparison. The failed first attempt was
an incomplete source/config export and is excluded from reported results.

## Downstream dependency records (slice 3)

The existing checkpoint relation also holds `gold_dependencies` records.
Recession keys cover all model options, USREC labels and enabled feature values
as of each USREC date. Data strictly after the final estimation date cannot
change historical predictions. A changed effective input retrains the reference
model; an unchanged key skips IRLS and preserves output rows.

Equity prices (Stooq/Tiingo adjusted close), holdings (iShares) and total return
(Tiingo raw close/dividend/split) have separate dependencies. Source membership
uses bounded indexed existence checks on changed IDs. Shared IDs can
conservatively invalidate both vendors; raw reads remain source-filtered.
Partial total-return runs
read all three fields only for affected tickers. Price reconciliation settings
are part of the price key. Equity factors include the price generation, complete
PCA scores and every factor option, so a factor-cache hit also avoids rereading
the large Gold returns table. VIX gaps and equal-weight participation continue
their cheap refreshes.

A full run bypasses these records. First use, missing/incompatible records,
changed configuration or wholly missing previously nonempty outputs rebuild the
affected consumer. Total-return recovery invalidates inner progress as well.
Partial manual edits/restores still require `gold --full`. Output rows, dependency
records and the build watermark share one transaction. Computation changes must
bump the corresponding version/key; total-return changes must update its shared
`TRI_CONFIG_HASH`. Cache hits emit `unchanged` performance spans.

## Complete-history FRED requests (slice 4)

Default complete-history extraction first requests the full real-time period.
Series under the provider cap avoid a redundant vintage-discovery call. A
recognized maximum-vintage error uses the existing complete, paginated and
seam-coalesced batches. The first capped probe costs one request; subsequent
calls on that client remember the strategy while fetching fresh data. Explicit
smaller batch sizes force discovery/batching. Other errors propagate.

Telemetry distinguishes `fred.complete_history.direct`,
`fred.complete_history.batched` and `fred.vintage_discovery`; batching reasons
include cap recovery, known cap and explicit size. Retry/rate-limit telemetry
is unchanged. Full vintage coverage, cadence and restatement windows remain
unchanged. See the [live checks and limits](../../specs/spec018/continuation_results.md).

## Scale, memory and terminal follow-up

Terminal snapshots now calculate only the final strict percentile in linear
time. They still recompute configuration and as-of/capture-dependent fields on
each call; no additional cache or freshness rule was introduced. Historical
percentile series keep their existing algorithm.

Core checkpoint seeding keeps rolling prefixes bounded and uses bounded chunks
of the reference Welford primitive. Polars retains its cumulative arithmetic.
Dense daily construction precedes per-series conversion of native transforms
to Python dictionaries, and consumed groups are released. Serialized checkpoint
state remains compatible.

The full configured terminal comparison can run against a read-only source
without warehouse clones:

```bash
python scripts/benchmark_terminal_snapshots.py --baseline-ref 69348e5 --candidate-ref e391b59 --as-of 2026-11-15 --repeats 3 --output-dir data/benchmarks/spec018_terminal_full_catalog
```

This captures separate Latest dashboard and as-of-selected Silver board inputs
in one repeatable-read snapshot, exports source/config revisions, alternates
workers and compares complete output hashes. It times pure computation only.
The full 86 GiB warehouse clone/bootstrap comparison still requires additional
physical storage. See [follow-up evidence](../../specs/spec018/followup_results.md).

The [remaining-peak investigation](../../specs/spec018/memory_attribution.md)
attributes large transient calendar lists and retained rolling terminal results
with finer probes and separate allocation tracing. Three worker-cap pairs
preserve every terminal field, but heavy host compression limits native-RSS
comparisons. No concurrency default changed. Bounded calendar generation and
persistence are complete; compatible rolling-row iterators and earlier release
of terminal results remain next, preserving complete history, output equality
and Gold transaction boundaries.

The [bounded calendar implementation](../../specs/spec018/calendar_streaming.md)
preserves the public list APIs and adds iterators for the local/PostgreSQL Gold
path. SQLite calendar writes materialize at most 1,024 rows per adapter call;
PostgreSQL streams through one COPY per calendar inside the enclosing
transaction. Named `gold.calendar_dim_date` and
`gold.market_calendar` spans cover generation and persistence. Focused iterator
parity and SQLite/PostgreSQL visibility/rollback/retry tests pass. The full suite
passes 2,071 tests with one optional Spark skip. All 59 Gold data tables match
for all five representative workloads, and three separate allocation pairs
reduce date/calendar peaks from 174.6/126.6 MiB to 0.26/0.31 MiB. One complete
worker pair measured 519.0 → 436.0 MiB peak RSS; heavy host compression and the
bounded cohort limit that observation. Runtime was broadly unchanged. Full-scale
validation still requires storage; see the linked calendar results for exact
measurements, reproduction and limits.
