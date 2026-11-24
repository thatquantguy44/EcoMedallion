# Remaining revision costs after the shared-COPY slice

The latest [benchmark-read experiment](benchmark_read_probe.md) is complete:
reject `41a3fee` after a 16.7% worse revision median in three clean pairs, even
though its isolated read improves 31.4% and all 885 table comparisons match.
The runtime is restored to `c381233`. Fresh retained-baseline serial/core/
parallel medians are 0.591/0.572/0.459 seconds; next measure CPU and input
preparation for lead-lag/Treasury rolling and serial correlation. Parallel
elapsed spans overlap. The older ranking below retains its original study
basis and must not be combined with the new medians.

The earlier [SQL-plan and configuration-reuse follow-up](sql_config_probe.md)
keeps the runtime unchanged. Full rolling DELETE scans are expected for the
current replacement scope; the benchmark SELECT already uses its primary-key
index. Generic YAML reuse and larger local sort memory do not establish a
complete-workload win. Next separate benchmark-read materialization and exact
as-of selection before another candidate; the historical ranking below retains
its original acceptance-profile basis.

The subsequent [indexed-table and sanitized SQL probe](indexed_core_zscore_probe.md)
has completed. Keep the retained transport: the isolated comparison has
overlapping ranges and a mixed pair result. Direct SQL explains much of the
new profiles' missing category, with terminal rolling deletes and the
benchmark-vintage Silver read now concrete follow-ups. The ranking below
remains the historical acceptance-profile analysis; it is not recalculated
from the later diagnostic timings.

This is a read-only re-analysis of the retained three-pair acceptance evidence
in [results](results.md), not another benchmark or an optimization. Baseline
`16f2f2781630e616ff5f87151f3a622caf20898e` and retained candidate
`a3008e36a931ab3eb765a87ac3afdd79fbfb5fce` use the established 49 IDs and
452,573 Silver rows. Current branch source/configuration matches that candidate.
All timing observations below come from those six saved revision profiles.

## Exclusive cost ranking

Each sample is partitioned using the benchmark's existing
`revision_attribution` function: direct children of the Gold root plus its
unattributed remainder. Nested spans are not added to their parents. The
candidate Gold-root median is 2.953 seconds; the acceptance workload timer
includes the surrounding measurement wrapper and has a 2.954-second median.

| Rank | Group | Candidate median, s | Candidate range, s | Share of three roots | Baseline median, s |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Core refresh | 0.751 | 0.651–0.788 | 24.0% | 0.730 |
| 2 | Other timed serial stages | 0.694 | 0.656–0.748 | 23.0% | 0.636 |
| 3 | Unattributed wall time | 0.514 | 0.506–0.589 | 17.6% | 0.503 |
| 4 | Terminal parallel computation | 0.512 | 0.460–0.622 | 17.5% | 0.503 |
| 5 | Direct-root Gold writes | 0.380 | 0.364–0.408 | 12.6% | 0.742 |
| 6 | Calendar validation/reuse | 0.151 | 0.146–0.165 | 5.1% | 0.218 |
| — | Commit | 0.005 | 0.001–0.010 | 0.2% | 0.002 |

Shares divide summed group seconds by summed root seconds across all three
runs, so the partition sums to 100%. Separate group medians must not be added.
The 0.514/0.512-second groups are effectively tied at this sample size.

The historical `downstream_refresh` bucket is a catch-all for other timed
direct children, including reads, revision statistics and serial consumers;
it is not one algorithm. Likewise, `terminal_writes` includes every direct-root
Gold write, while writes inside core or other timed functions belong to their
enclosing group. SQL tracing was disabled in all six profiles: zero SQL-read
and SQL-delete buckets indicate absent instrumentation, not free operations.

## First concrete target: core rolling z-score writes

The core-feature span contributes a 0.636-second median within core refresh.
Its largest timed child is the write of 64,588 core rolling z-score rows:

| Write | Baseline median, s | Candidate median, s |
| --- | ---: | ---: |
| Core rolling z-scores | 0.172 | 0.216 |
| Treasury rolling | 0.444 | 0.175 |
| Curve-spread rolling | 0.179 | 0.073 |
| Core heatmap | 0.066 | 0.069 |

Core rolling writes are slower in each pair: 9.49%, 28.87% and 18.66%, with
identical emitted row counts. This is an observed regression of that span,
not proof that serialization alone, index maintenance or a particular batch
size caused it. Core heatmap and transform writes have candidate medians of
0.069 and 0.050 seconds. Core z-score computation itself takes 0.082 seconds;
the daily-feature stage takes 0.070 seconds including its write.

The next experiment should compare the retained CSV route with the legacy
row-COPY route for this one table, using the actual indexed table and the
same revision/delete state. Separate dictionary-to-frame construction, CSV
encoding, COPY transfer/finalization and index/transaction work where possible.
The earlier transfer probe used an unindexed column-layout copy and cannot
explain this indexed write regression. Retain the 8,192-row memory control and
owner-thread/transaction contracts during the experiment. The relevant paths
are [core refresh](../../src/fred_pipeline/io/gold_core.py) and the
[PostgreSQL adapter](../../src/fred_pipeline/io/postgres_store.py).

This is a discriminating probe, not a recommendation to revert all bulk
writes: the two terminal rolling writes improved substantially. Direct-root
Gold-write median time fell 48.7%, from 0.742 to 0.380 seconds. No single
0.216-second write can by itself establish the broader performance objective.

## Other investigation priorities

1. **Close the 0.514-second measurement gap.** Use the existing opt-in sanitized
   SQL-attribution mode on a bounded diagnostic before assigning that time to
   CPU or SQL. In [Gold orchestration](../../src/fred_pipeline/io/local_store.py),
   the NS-factor calculation, several direct SELECT/DELETE calls and dependency
   bookkeeping sit outside named stages. These are coverage candidates, not
   measured causes. Diagnostic timings must remain separate from acceptance.
2. **Break down the 0.694-second serial catch-all.** Largest direct children are
   series correlation (0.114 s), curated Latest loading (0.086 s), inflation
   forecasting (0.084 s), daily curve-spread refresh (0.083 s), revision
   statistics (0.078 s), PIT Silver loading (0.070 s), and other direct Latest
   slices aggregated under their shared span name (0.070 s). Inspect dependency
   invalidation and repeated reads one consumer at a time; these medians are
   not an additive decomposition of the catch-all median.
3. **Treat parallel child timings as diagnostics.** Treasury rolling spans
   0.374 s, lead-lag 0.346 s, curve-spread rolling 0.272 s and structural breaks
   0.162 s inside the 0.512-second group. Their elapsed spans overlap and can
   include waiting; they are neither CPU totals nor independent speedup budgets.
   The earlier isolated OLS win does not imply a lower concurrent wall span.
4. **Deprioritize another general terminal-write or calendar rewrite.** Their
   remaining shares are 12.6% and 5.1%; earlier rejected variants remain
   rejected. Prefer the measured core-write probe and missing attribution.

## Verification and limits

Recomputed all six exclusive partitions and checked them against the stored
attribution. Each profile has 112 complete finished spans, unique IDs, no
unfinished spans and no truncation. Revalidated the stored three-pair gate and
all 885 table comparisons: all 59 Gold tables match in all five workloads.
Ten existing benchmark/attribution tests pass. The earlier 2,309-pass full
suite is carried forward; it was not rerun for this documentation analysis.

The protected analysis script and summary are
`data/benchmarks/spec021_bulk_writes/{rerank_revision.py,revision_cost_ranking.json}`.
The summary records input SHA-256 digests, per-run values and non-additivity
limits without source observations, SQL parameters, credentials or workstation
paths. No new provider request, database work or runtime code change occurred.
The existing 50% incremental routine gate is still false, and production-volume
performance and hosted/Windows verification remain unverified. Project ordering
continues to come from the [master handoff](../../docs/handoff.md).
