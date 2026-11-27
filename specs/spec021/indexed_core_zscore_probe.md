# Indexed core rolling z-score transport probe

This diagnostic follows the [retained revision ranking](revision_profile_ranking.md).
It compares transports for one table while leaving the retained runtime unchanged;
it does not replace the [three-pair acceptance evidence](results.md).

## Controlled state and scope

Source commit `d5c80a8` has the same `src` and `config` trees as retained
candidate `a3008e3`. A repeatable-read, read-only capture contains the established
49 IDs and 452,573 Silver rows. The benchmark date remains 2026-11-19. Preparation
runs full, checkpoint bootstrap, unchanged and append builds, then applies the
historical DGS10 revision without building Gold. Each trial gets a fresh clone
of that closed seed and executes the normal revision/deletion sequence.

The target is the actual `gold.fred_series_zscore_rolling` table, containing
1,593,520 rows before revision, with its existing B-tree index
`ix_gold_zscore_sid_date (series_id, observation_date)`. Heap/index sizes are
314,515,456/52,641,792 bytes and match in every clone. Each revision writes
64,588 target rows. No unindexed `LIKE` table substitutes for this relation.
All other writes use the retained transport. One warm Python process preserves
loaded modules across trials; row/CSV order alternates across three pairs.
Installed versions are psycopg 3.3.5 and Polars 1.42.1.

## Normal write path

SQL tracing is disabled here. The existing target `warehouse.write` span covers
serialization and streaming COPY, excluding the preceding deletion and final
Gold commit. The only routing change is an instance-local diagnostic override
that selects the original row adapter for this table.

| Pair | Row COPY, s | CSV COPY, s | CSV change |
| --- | ---: | ---: | ---: |
| 1 | 0.189 | 0.242 | +28.4% |
| 2 | 0.219 | 0.261 | +18.9% |
| 3 | 0.280 | 0.208 | -25.8% |
| Median | 0.219 | 0.242 | +10.3% |

Ranges overlap: row 0.189–0.280 seconds; CSV 0.208–0.261 seconds. The
controlled comparison does **not** reproduce an all-three-pair CSV regression.
The earlier 0.172/0.216-second baseline/candidate observation remains valid for
those saved profiles, but this probe does not establish transport as its sole
cause. It is insufficient evidence for a production route change.

## Separated serialization and indexed transfer

Three additional alternating pairs spool the complete COPY payload to a
temporary file before starting COPY. Row mode uses the installed driver's text
formatter and the adapter's original value encoding. CSV mode uses the retained
8,192-row dictionary frames, scalar checks and casts, then native CSV encoding.
Both payloads contain 6,347,320 bytes. Replay uses 256-KiB blocks, one COPY and
the existing revision transaction on the indexed table.

Serialization timings include spool writes. Transfer includes spool reads,
client/server I/O, server parsing, heap insertion, index maintenance and COPY
finalization; it excludes the enclosing Gold commit. This does not isolate
index maintenance alone. Staging removes the normal path's opportunity to
overlap serialization and server work, so the component sums do not predict
normal-path performance.

| Component | Row median, s | Row range, s | CSV median, s | CSV range, s |
| --- | ---: | ---: | ---: | ---: |
| Serialization and spool | 0.178 | 0.129–0.181 | 0.031 | 0.029–0.035 |
| Indexed transfer | 0.201 | 0.180–0.294 | 0.221 | 0.193–0.231 |

CSV frame construction/casts take a 0.023-second median; CSV encoding takes
0.007 seconds. These independently computed medians are not additive. CSV
serialization is faster in all three staged pairs, while indexed-transfer
ranges overlap and CSV transfer is slower in two pairs. Retain the bounded
CSV route pending a candidate that improves complete paired workload timings.
Neither serialization alone nor index maintenance alone explains the observed
normal-path variation.

## Sanitized SQL attribution

Three fresh CSV clones enable the existing `FRED_GOLD_SQL_PROFILE=1` tracing.
Three further clones add temporary, fixed-name spans around NS factors,
dependency fingerprints and recession input-key construction. No runtime
instrumentation is retained. SQL spans contain only operation names and
optional row counts; they contain no SQL text, parameters or connection details.

Only direct children of the Gold root are counted below, so SQL nested inside
an already measured stage is not added again. Each profile's exclusive
partition reconciles to its root. Group medians are independent and must not
be added or subtracted to estimate an improvement.

| Direct-root measurement | SQL-only median, s | SQL + targeted coverage median, s |
| --- | ---: | ---: |
| SELECT operations | 0.253 | 0.165 |
| DELETE operations | 0.294 | 0.281 |
| Unattributed remainder | 0.211 | 0.183 |
| Gold root | 3.368 | 3.200 |

These sequential diagnostic groups are **not** a before/after speedup test.
SQL-only root times range from 3.220 to 5.080 seconds. The new untraced CSV
gap is 0.655 seconds, rather than the earlier acceptance profiles' 0.514
seconds; the old gap cannot be retroactively partitioned using these timings.
The new traces demonstrate that direct SQL is a substantial previously missing
category, rather than treating that time as unmeasured CPU.

Source-order correlation identifies concrete SQL follow-ups without logging
queries. A direct DELETE immediately followed by its named table write maps
to the corresponding deletion in
[Gold orchestration](../../src/fred_pipeline/io/local_store.py). The single
SELECT between the dimension write and curated Latest stage maps to the
benchmark-vintage Silver query in `_read_benchmark_as_of`. These associations
come from the saved span order and source inspection, not SQL text in traces.

| SQL-only source-correlated operation | Median, s | Range, s |
| --- | ---: | ---: |
| Treasury rolling DELETE | 0.149 | 0.140–0.228 |
| Curve-spread rolling DELETE | 0.064 | 0.062–0.082 |
| Benchmark-vintage Silver SELECT, including materialization | 0.126 | 0.095–0.152 |

In the coverage group, direct NS-factor calculation is only 0.0079 seconds,
recession input-key construction 0.0043 seconds, and direct fingerprints
0.00007 seconds. Nested fingerprint work stays inside its enclosing span.
Those suspected computations are not major causes on this cohort.

The saved offsets also locate the remaining gaps between serial direct spans:

| Uninstrumented source interval | Coverage median, s | Range, s |
| --- | ---: | ---: |
| Terminal imports/configuration loading, after dimension write and before benchmark query | 0.063 | 0.063–0.067 |
| Dimension construction, after DELETE and before dimension write | 0.040 | 0.036–0.056 |
| Benchmark vintage selection/bookkeeping, after query and before curated Latest stage | 0.018 | 0.016–0.025 |
| All other remaining intervals | 0.056 | 0.055–0.059 |

These are elapsed **interval budgets**, including Python bookkeeping and span
boundary overhead, not isolated function CPU measurements. Within every
coverage sample, the three located intervals plus all other intervals exactly
partition the unattributed remainder. They identify where to measure next
without assigning the entire remainder to a guessed algorithm.

## Decision and next probes

Keep the retained runtime and its 8,192-row bound. A blanket core row-COPY
fallback is not supported by the overlapping three-pair results, and the
earlier entity-scoped rolling candidate remains rejected.

1. Inspect execution plans and buffers for the terminal rolling deletions and
   benchmark-vintage Silver read on owned clones. Measure one exact replacement
   or read strategy at a time, preserving historical-vintage selection and
   atomic recovery; table-size timings alone do not prove an index change helps.
2. Measure configuration parsing and dimension construction within the located
   intervals. Consider reuse within one build only after characterizing config
   reload semantics and exact outputs. This is a smaller, explicit budget.
3. Accept any runtime candidate only after the complete required checks and
   three fresh clean all-output pairs, retaining the existing full/RSS budgets.
   Do not infer an end-to-end gain from these staged or traced timings.

## Verification and evidence

All 18 revision trials match complete counts and sorted SHA-256 hashes for all
59 Gold data tables: 1,062 table checks, with 1,003 comparisons against the
first trial's reference. As in the acceptance harness, build-watermark and
incremental-checkpoint bookkeeping tables are excluded. Normal/staged profiles
have 112 spans, SQL-only profiles 195, and coverage profiles 201, with no
truncation or unfinished spans. Reanalysis validates every exclusive partition,
source-order association and interval partition; target rows and clone index
state are asserted during each trial. Ten benchmark attribution/gate tests pass.
The reference also matches the saved retained-candidate revision outputs in
all three acceptance samples, so every new trial preserves that output set.

Protected evidence lives in `data/benchmarks/spec021_core_zscore_probe/`:
`probe.py`, `results.json`, the 18 profiles, `analyze.py` and `summary.json`.
The summary records per-run values and SHA-256 digests of its inputs. Its
SHA-256 is `00f1f2fd73d39f8e833f19fb1d8618dcb7d4dd808ac73e6e377819bd5ac93517`.
The report contains no credentials, observations or workstation paths.

All owned benchmark databases are removed, independently verified by a
read-only metadata query. Source/configuration trees remain unchanged; no
provider request, live schema change, schedule edit or worker restart occurred.
The earlier 2,309-pass suite is carried forward, not rerun for this diagnostic
documentation change. No new full/RSS acceptance measurement was made. The
50% routine gate remains false; production-volume performance and hosted/Windows
checks remain unverified. The [master handoff](../../docs/handoff.md) retains
project priority authority.
