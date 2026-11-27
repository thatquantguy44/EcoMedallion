# Terminal SQL plans and configuration reuse

This follows the [indexed COPY/SQL diagnosis](indexed_core_zscore_probe.md).
The existing runtime is retained: neither configuration reuse nor a larger
sort-memory limit establishes a complete-workload improvement in these probes.

## Scope and controls

Source commit `08bc082` has the retained candidate's unchanged `src` and
`config` trees. A new repeatable-read, read-only capture contains the established
49 IDs and 452,573 Silver rows. PostgreSQL is 16.15, psycopg 3.3.5 and Polars
1.42.1; the benchmark date remains 2026-11-19. Scratch capacity was 160.31 GiB.

The seed follows full, checkpoint bootstrap, unchanged and append builds, then
receives the pending historical revision. Three fresh clones collect plans;
six further clones compare control and configuration reuse in three alternating
pairs, all in one warm Python process. Both comparison arms use the same
content inspection and instrumentation. These are bounded diagnostics, not
clean acceptance measurements or worker-peak-RSS verification.

## Actual DELETE and SELECT plans

`EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)` executes each target DELETE once
inside the normal Gold transaction. The SELECT plan executes before the normal
materialized query, so the latter benefits from that read. Plan timings exclude
client row materialization and must not be subtracted from a different query
execution to claim a precise client-only cost.

Saved plans retain numeric metrics, node types and static relation/index names;
SQL text, parameters, conditions, expressions and observation values are omitted.

| Operation | Rows scanned/returned | Execution median, ms | Range, ms | Plan |
| --- | ---: | ---: | ---: | --- |
| Treasury rolling DELETE | 200,749 | 79.084 | 67.932–98.167 | ModifyTable → Seq Scan |
| Curve-spread rolling DELETE | 87,799 | 46.052 | 32.778–51.989 | ModifyTable → Seq Scan |
| Benchmark-vintage Silver SELECT | 32,341 | 76.424 | 54.881–109.814 | Sort → Bitmap Heap Scan → Bitmap Index Scan |

Both rolling tables have no indexes and the DELETEs replace every row. These
plans do not establish a missing-index problem: there is no selective predicate
for an index to narrow. DELETE WAL-byte medians are 10,840,446 and 4,741,146;
first trials emit substantially more full-page-image WAL. Preserve the current
replacement/recovery behavior rather than inferring a faster strategy from
scan type alone.

The SELECT uses the existing `fred_observation_pkey`, then an external merge
sort. All three plan samples record 361 temporary blocks read and 362 written.
The normal materialized query following EXPLAIN takes 0.069 seconds median
(0.068–0.080), including server, driver and dictionary construction. The plan
estimates 8,192 result rows against 32,341 actual; clone estimates are diagnostic
context, not a finding about production statistics. No index or live statistics
change was made.

## Build-local configuration reuse: rejected

The temporary prototype reads current file content on every call, caches only
identical repository YAML content within one build, and returns independent
deep copies. It does not cache loader validation or dataclass construction.
Each build starts empty. Checks verify caller-mutation isolation, changed-file
reload, build reset and repeated failure for changed malformed YAML.

Each trial makes **22 named YAML loads across 21 files**. Only
`config/series_catalog.yml` repeats: dimension construction loads it first,
then terminal setup loads it again. Reuse has exactly one hit per build.
Control dimension construction takes a 0.044-second median, including its
first catalog parse. That first load is a miss in both arms, so variation in
dimension timings is not evidence that reuse accelerated dimension construction.

| Measurement | Control median, s | Reuse median, s |
| --- | ---: | ---: |
| Named YAML load time | 0.120 | 0.083 |
| Direct-root YAML spans | 0.078 | 0.045 |
| Two catalog loads | 0.080 | 0.037 |
| Complete revision root | 3.537 | 3.739 |

Nested measurements overlap and independent medians must not be added.
Paired root reductions are **-5.70%, -1.05%, +1.19%**: reuse loses two pairs,
and its median is 5.7% worse. Control/reuse ranges overlap at 3.467–4.044 and
3.503–3.996 seconds. The isolated parsing saving does not establish a workload
win. Reject the generic cache; keep the existing configuration-loading route.

## Sort-memory discrimination: retain current setting

A separate Silver-only capture of the same bounded cohort receives the same
synthetic mutations. One warm-up precedes three alternating read pairs in
read-only transactions. The variant uses `SET LOCAL work_mem='16MB'`; the
connection's unchanged default is 4 MB. Each pair times the existing complete
`_read_benchmark_as_of` method, including materialization and Python vintage
selection, then collects its warm SELECT plan. This is not another Gold build.

| Measurement | Default 4 MB | Local 16 MB |
| --- | ---: | ---: |
| Complete read median, s | 0.0844 | 0.0784 |
| Complete read range, s | 0.0807–0.0963 | 0.0769–0.1001 |
| Warm SELECT execution median, ms | 42.676 | 40.151 |
| Sort method | external merge | quicksort |
| Sort space, KiB | 2,880 disk | 4,302 memory |
| Temporary blocks read | 360 | 0 |

Server execution is faster in all three pairs, but complete-read reductions
are **-3.91%, +8.83%, +2.79%**, with overlapping ranges. Eliminating the spill
saves only a small server budget and does not prove an end-to-end Gold gain.
Retain the default; no global or runtime query-memory setting is changed.
No full/RSS gate is inferred from this read-only microprobe.

## Decision, verification and next pickup

Keep DELETE, COPY and configuration routing unchanged. Deprioritize generic
YAML caching and a sort-memory knob as standalone revisions. The benchmark
read still has a measured materialization/as-of-processing cost worth separating
before an exact streaming or bounded-read candidate is considered. Keep the
larger core/serial and parallel budgets in the
[retained ranking](revision_profile_ranking.md) visible; a few milliseconds of
server sort time cannot establish the original throughput objective.

All **nine Gold trials match all 59 table counts and sorted SHA-256 hashes**
against the retained revision reference: 531 table checks. All 135-span profiles
are complete, untruncated and reconcile to exclusive root partitions. The six
Silver-only reads preserve the complete ordered hash and 32,341 selected rows.
Fifteen focused benchmark/gate/vintage tests pass, including PostgreSQL coverage;
the prototype freshness/isolation checks also pass.

Protected evidence is in `data/benchmarks/spec021_sql_config_probe/`:
`probe.py`, `results.json`, nine profiles, `check_prototype.py`,
`prototype_checks.json`, `read_sort.py`, `read_sort.json`, `analyze.py` and
`summary.json`. The summary records input digests and per-run values; its
SHA-256 is `79ab54ee1ee92515db8aa2dbcbb9472d64b001b14f80f85519dc6fb9904516e0`.
No credentials, observation values or workstation paths appear in this report.

Independent read-only metadata queries verify zero remaining benchmark and
test databases. Source/configuration trees remain unchanged. No provider call,
live schema/settings change, schedule edit or worker restart occurred. The
earlier 2,309-pass suite and clean acceptance are carried forward, not rerun for
this diagnostic documentation change. The 50% routine gate remains false;
production-volume performance and hosted/Windows verification remain unverified.
The [master handoff](../../docs/handoff.md) retains project priority authority.
