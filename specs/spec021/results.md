# Spec 021 performance evidence

## Columnar PostgreSQL frame COPY

Compare the existing `_copy_rows(..., frame.iter_rows())` path with bounded
native Polars CSV serialization, on one deterministic 1,000,000-row scalar frame.
Four columns: series ID, date text, raw value and value. Setup, truncation and
streaming hashes are outside the timed writes. Each pair uses the same frame
and owned disposable PostgreSQL database, alternating execution order.
All three pairs have identical complete output counts and sorted COPY hashes.

| Pair | Python-row COPY, seconds | Native CSV COPY, seconds |
| --- | ---: | ---: |
| 1 | 1.9609 | 2.1204 |
| 2 (reverse order) | 1.3065 | 0.6733 |
| 3 | 1.2078 | 0.5523 |
| Median | 1.3065 | 0.6733 |

The native median is about 48.5% lower (1.94× throughput). The first native
trial is slower and is retained. This synthetic component test does not
establish a whole-Gold or production-volume speedup. PostgreSQL server memory
and a fresh-process initialization comparison are not measured here.

The implementation widens Float32 before CSV, preserving the exact values
formerly converted into Python floats, and casts booleans to integers. CSV
quotes empty strings while leaving nulls unquoted. Unsupported nested/temporal
types and upserts retain legacy adaptation. CSV strings contain at most 32,768
rows; database writes stay on the owning thread. No full-frame CSV string is
created. Exceptions preserve the existing deferred Gold transaction contract.

Five PostgreSQL regression tests cover quoting, Unicode, nulls, Float32,
Float64 bit patterns including non-finite/subnormal values, bounded owner-thread
batches, midstream failure/retry, nested/datetime fallbacks and upserts. Existing
PostgreSQL core no-op/revision/extension/rollback checks also pass.

Protected reproducible probe and results:
`data/benchmarks/spec021_frame/{probe.py,results.json}`. From the repository root:

```bash
PYTHONPATH=. python data/benchmarks/spec021_frame/probe.py
```

No source warehouse mutation or provider request occurred. The registry removed
its owned database after verification. Full-scale comparisons remain pending
suitable capacity; the 50% routine-Gold target is not established by this probe.

## Historical equity replacement and append reads

The prior implementation issued one DELETE per rebuilt ticker against the
unindexed total-return output. The candidate uses parameter-bound groups of at
most 400 tickers, retaining the transaction, checkpoint and compute behavior.
The regression changes a 601-ticker refresh from 601 scans/statements to two;
untouched SPY/RSP rows and every rebuilt field match the reference engine on
SQLite and PostgreSQL.

Three alternating pairs use 400 synthetic tickers × 500 daily prices (200,000
output rows) in an owned disposable PostgreSQL database. The baseline method
is extracted from merged commit `78e1ef4`; inputs and existing output are the
same for each historical-rebuild call. Setup and full sorted output hashing
are outside the timed method/commit. All Gold data-table hashes and entity
checkpoint states match after both methods in every pair.

| Pair | Per-ticker DELETE, seconds | Batched DELETE, seconds |
| --- | ---: | ---: |
| 1 | 3.2945 | 1.5378 |
| 2 (reverse order) | 3.4255 | 1.3239 |
| 3 | 4.3494 | 1.4642 |
| Median | 3.4255 | 1.4642 |

This is a 57.3% component latency reduction (2.34× throughput), not a production
Gold result. No index/schema migration was required. Protected probe/results:
`data/benchmarks/spec021_equity/{probe.py,results.json}`. Run from the repository
root with `PYTHONPATH=. python data/benchmarks/spec021_equity/probe.py`.

Strict appends now select only each affected ticker's last trailing year of raw
inputs, plus future new observations. Return-index state supplies the previous
close; the retained dividend history preserves ACT/365 sums. Historical revisions
and missing/incompatible progress still read complete histories. Tests on both
adapters verify bounded append reads, dividend values, full-build equality and
full-history recovery after an old dividend revision. Existing dependency and
rollback tests also pass; 66 focused equity/dependency checks completed.

## Rolling helper allocation and terminal lifetimes

The rolling helper now has an internal iterator. Its public list API remains
compatible, and all three rolling consumers use the iterator directly. Prefix
sums, operation order, observation windows, ties and date order are unchanged.
A frozen 1,338-row legacy hash covers fractional/negative/zero/tied values;
existing terminal math and core-output regressions pass too.

Three alternating tracemalloc pairs consume the same 20,000-point input with
seven windows, producing 139,522 rows. Every field hashes identically for both
paths in all pairs. Input construction is outside tracing; no output rows are
retained by the sink.

| Temporary helper Python allocation peak | Every pair, bytes | MiB |
| --- | ---: | ---: |
| List API | 57,384,786 | 54.73 |
| Iterator | 1,456,058 | 1.39 |

This removes about 97.5% of this helper's temporary allocation. Final consumer
outputs still exist, so these numbers are not whole-worker RSS savings.
Protected probe/results: `data/benchmarks/spec021_rolling/{probe.py,results.json}`;
run with `python data/benchmarks/spec021_rolling/probe.py`.

The Gold owner consumes terminal results with `pop` and releases local aliases
after their last write. Only model inputs with later consumers remain live.
A weak-reference regression observes real Gold execution and checks that
consumed terminal result lists are gone before raw equity reads. The parallel
executor, worker cap, write order and transaction boundaries are unchanged.

## Preliminary complete-Gold trial and measured follow-up

The first real-data comparison captured 452,573 Silver rows and 27 metadata rows,
covering all 49 requested IDs. Baseline `78e1ef4` and candidate `2e7f605` matched
every Gold data-table hash in bootstrap, unchanged, append, revision and full
workloads. This is one complete pair, not a repeated timing acceptance result.

| Workload | Baseline seconds | Preliminary candidate seconds |
| --- | ---: | ---: |
| Checkpoint bootstrap | 95.883 | 96.820 |
| Unchanged | 5.134 | 5.353 |
| Append | 6.845 | 4.789 |
| Revision | 9.627 | 7.793 |
| Forced full | 100.308 | 94.658 |

This trial did not meet the proposed routine target. The baseline unchanged
profile spent 1.253 seconds generating/writing dates and 1.228 seconds on market
calendars; append spent 1.523/1.618 seconds. The controller was deliberately
stopped after preserving the complete pair, and its owned-database cleanup was
verified. Protected preliminary artifacts: `data/benchmarks/spec021_gold_pairs/`.
They remain separate from final candidate acceptance evidence.

The measured follow-up introduces guarded calendar no-op/append progress.
Full immutable code revisions, active calendars, closure data and effective
recession flags govern reuse. Bounds, row counts, distinct dates and calendar
names are checked before reuse. Missing/damaged/incompatible state, source/rule
changes, backward range changes and full builds use the reference rebuild.
Unverifiable revisions disable reuse. Progress is written only after both
calendar writes, in the Gold transaction. Packaged deployments must provide
their immutable full revision; local uncommitted rule/data edits require full
recovery, as described in the benchmark guide.

Twenty-six dedicated SQLite/PostgreSQL cases cover no-op generation avoidance,
month/year/leap append equality, recession/rule changes, backfills/retreats,
missing/duplicate/renamed rows, corrupt progress, unknown revisions and complete
append rollback/retry. Existing full calendar streaming/rollback and core tests
also pass. Full-batch injection tests now explicitly request full rebuilds;
new append failure tests cover the incremental path. Benchmark ref labels resolve
to immutable commits so worker calendar keys identify the exported source.
The following repeated comparison records this candidate; final acceptance also
requires the memory follow-up and complete regression suite.


## Three-pair calendar-aware candidate: memory gate rejected

Frozen baseline `78e1ef4` versus candidate `5ed1a6e`, as of 2026-11-19.
Three alternating pairs share one read-only repeatable-read snapshot: all 49
requested IDs, 452,573 Silver rows and 27 metadata rows. The full cohort produces
5,130,897 Gold rows across 59 data tables. All table counts and sorted SHA-256
hashes match in all five workloads of all three pairs. Bootstrap clears progress
while retaining seed Gold data; it is not an unchanged populated-seed run.

| Workload | Baseline median (range), seconds | Candidate median (range), seconds | Median reduction |
| --- | ---: | ---: | ---: |
| Checkpoint bootstrap | 91.590 (91.047–93.047) | 88.887 (84.230–89.259) | 3.0% |
| Unchanged | 5.212 (5.193–5.388) | 2.481 (2.421–3.217) | 52.4% |
| Append | 5.991 (4.983–6.103) | 3.229 (3.100–3.478) | 46.1% |
| Historical revision | 7.584 (6.482–8.849) | 4.935 (4.616–4.966) | 34.9% |
| Forced full | 91.781 (91.481–93.325) | 92.379 (91.693–92.665) | −0.7% |

The 50% target passes only for unchanged work. Full-build regression is 0.65%,
within the 10% budget. Median worker peak RSS increases 21.38%, exceeding its
10% budget. **The combined performance gate fails.** Worker RSS includes output
validation and excludes the PostgreSQL server; rolling-helper tracemalloc savings
are not substituted for this measurement. This candidate is held for a memory
attribution follow-up rather than accepted as a production performance result.

Protected full evidence: `data/benchmarks/spec021_gold_final/results.json`,
per-worker reports and exported source trees in that directory. All owned
comparison databases were removed. These are bounded-cohort results; the
production-volume 50% target remains unverified. No readiness threshold changed.


### Memory attribution attempt: smaller CSV batches rejected

One controlled full build per variant holds candidate computation and one
captured source snapshot fixed, varying only frame serialization. All 59 output
counts/hashes match. Stage-end process high-water measurements and complete
probe code/results are protected under `data/benchmarks/spec021_memory/`.

| Variant | Full build seconds | Worker peak MiB |
| --- | ---: | ---: |
| Legacy row serialization | 83.135 | 514.61 |
| Native CSV, 32,768-row blocks | 83.161 | 511.08 |
| Native CSV, 4,096-row blocks | 88.408 | 548.34 |

Reducing the CSV block did not improve this control; no batch-size change is
kept. These single-build attribution trials do not supersede the three-pair
acceptance result and do not explain its repeated-workload RSS regression.
The follow-up traces the complete five-workload sequence before choosing a fix.


### Core series-batch follow-up

A separate diagnostic pair traces process high-water growth through all five
workloads. Baseline `78e1ef4` retains its 32-series default; candidate `5ed1a6e`
uses the existing `FRED_GOLD_SERIES_BATCH_SIZE=16` override. The exported candidate
code is unchanged; the protected wrapper records the candidate-only override.
All 59 table counts/hashes match for every workload. Baseline peak is 481.06 MiB;
candidate peak is 418.28 MiB, about 13.1% lower. Both peaks stay flat after their
bootstrap core writes through the final full build. Full-build timing is 95.386
versus 97.311 seconds in this instrumented pair; it is attribution evidence,
not a replacement for three alternating acceptance pairs.

The measured follow-up changes the default series bound from 32 to 16 while
preserving the existing override and executor concurrency. Regression cases in
Python and Polars first reproduce the larger live builder input, then require
the smaller bound and exact equality against a 32-series full reference. Smaller
CSV blocks were rejected; the native COPY implementation remains unchanged.
Protected traces and code: `data/benchmarks/spec021_memory_trace/` and
`data/benchmarks/spec021_memory/trace{,_worker}.py`. All owned databases were
removed. A fresh committed-candidate three-pair comparison and full suite follow.


## Final tuned candidate: three alternating pairs

Frozen baseline `78e1ef4` versus candidate `f99ade9`, as of 2026-11-19.
The capture again contains all 49 requested IDs, 452,573 Silver rows and 27
metadata rows. Each pair uses one identical frozen seed. Every count and sorted
SHA-256 hash matches across all 59 Gold data tables in all five workloads of
all three pairs (15 workload comparisons). Forced full produces 5,130,897 rows.
No test suite or attribution probe ran concurrently with these timed trials.

| Workload | Baseline median (range), seconds | Tuned median (range), seconds | Median reduction |
| --- | ---: | ---: | ---: |
| Checkpoint bootstrap | 90.085 (89.333–94.590) | 91.220 (90.371–91.856) | -1.3% |
| Unchanged | 6.610 (5.373–9.696) | 3.139 (2.988–3.690) | 52.5% |
| Append | 6.791 (5.489–7.084) | 3.326 (3.145–3.855) | 51.0% |
| Historical revision | 7.387 (6.211–9.387) | 4.747 (4.535–5.385) | 35.7% |
| Forced full | 95.107 (93.109–96.860) | 94.339 (93.222–95.821) | 0.8% |

| Worker peak RSS | Median MiB | Range MiB |
| --- | ---: | ---: |
| Baseline | 484.28 | 468.19–487.70 |
| Candidate | 392.41 | 392.11–409.62 |

The tuned candidate reduces median worker peak RSS by 19.0% and full-build
time by 0.8%; both pass their 10% regression budgets. Unchanged and append pass
the proposed 50% routine timing target. **Historical revision improves 35.7%,
so the combined performance gate remains false.** No threshold was relaxed.
The first baseline unchanged sample (9.696 seconds) is retained in the reported
range; comparisons use medians of every trial, not selected best samples.

These bounded results justify the implemented throughput and memory changes;
they do not certify the production-volume target. Historical revision throughput
and a full-capacity comparison remain follow-ups. The warehouse is approximately
98.48 GiB and does not fit a safe local full clone within available scratch space.

Protected manifest, per-worker reports, profiles and exact exported sources:
`data/benchmarks/spec021_gold_tuned/`. The command is reproducible from the
repository root after selecting the same protected source/target settings and
recreating the local cohort list:

```bash
PYTHONPATH=src python scripts/benchmark_postgres_gold.py \
  --baseline-ref 78e1ef4d5188d4ddc87a305a28d39b556fb02e4e \
  --candidate-ref f99ade98daf9a101718fe2d1662cc2b05f477c51 \
  --series-file data/benchmarks/spec021-cohort.json \
  --as-of 2026-11-19 --repeats 3 \
  --output-dir data/benchmarks/spec021-gold-reproduction
```

The local cohort extends the established 17 IDs with AAPL, MSFT, NVDA, AMZN,
META, GOOGL, JPM and XOM, each with `adjClose`, `close`, `divCash`, `splitFactor`.
Real source histories can evolve. The protected manifest records the capture
inventory and snapshot ID; the temporary seed is removed during cleanup. Exact
input replay later requires a retained source backup/snapshot. Credentials and
source snapshots are not committed.
All comparison databases were removed. The source capture was read-only and
no provider request, live schema change, worker restart or schedule edit occurred.

## Historical revision attribution: terminal writes are the largest direct phase

Baseline `5990ec5` and diagnostic candidate `d3b32a1` used three alternating
pairs on 2026-11-19. The read-only capture contains the same 49 IDs, 452,573
Silver rows and 27 metadata rows as the final tuned cohort. All 59 Gold data
tables have equal counts and sorted SHA-256 hashes for every workload in every
pair (15 complete workload comparisons). The run-owned seed and worker
databases were removed.

The candidate enables `--revision-attribution` only for its historical-revision
workload. It records direct-child spans so nested work is not double-counted;
SQL operation spans contain no statement text, parameters or credentials. The
older baseline does not contain those spans. Consequently, its 3.305-second
median and the candidate's 3.288-second instrumented median are **not** a
before/after performance result, and this trial is excluded from timing gates.

Candidate historical-revision attribution medians (root wall time 3.283 seconds):

| Direct phase | Median seconds | Share of root wall time |
| --- | ---: | ---: |
| Core refresh | 0.708 | 21.6% |
| Calendar | 0.189 | 5.8% |
| Terminal compute | 0.497 | 15.1% |
| Terminal writes | 0.825 | 25.1% |
| Terminal DELETE operations | 0.134 | 4.1% |
| Terminal SELECT operations | 0.134 | 4.1% |
| Downstream refresh | 0.621 | 18.9% |
| Commit | 0.002 | 0.1% |
| Unattributed direct work | 0.227 | 6.9% |

Terminal writes are the largest single direct phase. Their two largest tables
are `gold_treasury_curve_rolling` (0.491 seconds for 200,749 rows) and
`gold_curve_spread_rolling` (0.174 seconds for 87,799 rows). The next change
must first establish whether a historical DGS10 revision requires all of those
rows; it may remove only computation or writes proved unnecessary while
preserving exact output and revision recovery. Rerun a clean, uninstrumented
three-pair comparison after any such change.

Protected diagnostic reports, profiles and source exports remain ignored under
`data/benchmarks/spec021_revision_attribution/`; the checked-in results retain
the reproducible cohort, commits and measured summary without source data or
credentials.

## Rejected entity-scoped DGS10 rolling replacement

Candidate `ffafd13` replaced only DGS10's Treasury rolling suffix and dependent
curve-spread suffixes after current-Latest selected the revised vintage. Its
Python/Polars tests established injected-write rollback and forced-full parity.
An initial 252-observation bound was rejected before benchmarking: the
established full-history floating-point prefix sums can retain tiny observable
z-score differences after a revised value has left the mathematical window, so
exact parity requires the affected entity's suffix.

The clean uninstrumented comparison used baseline `72eeb18` and candidate
`ffafd13`, the same 49-ID/452,573-Silver-row snapshot, and three alternating
pairs on 2026-11-23. All 59 Gold data-table counts and hashes match across all
five workloads in all three pairs; all UUID-owned benchmark databases were
removed. Despite reducing Treasury rolling writes from 200,749 to 112,950 rows,
the populated dependent curve-spread rolling output remained 87,799 rows and
the end-to-end historical-revision median regressed from 4.146 to 4.978 seconds
(20.1%). Terminal-write median improved only from 0.813 to 0.745 seconds, which
did not overcome run-to-run variation and other direct work. Unchanged also
regressed 18.4%; append improved 31.0%; forced full regressed 6.9% and worker
RSS 4.6%, both within their 10% budgets, but the combined 50% routine gate is
false.

The scoped implementation was reverted rather than retained as a net-negative
change. The protected reports remain ignored under
`data/benchmarks/spec021_entity_rolling/`; this checked-in account contains no
source data or credentials. The next slice must target a different measured
revision bottleneck.


## Bounded scalar Gold COPY: serialization attribution

A fresh read-only capture retains the established 49 IDs and 452,573 Silver
rows. Four output slices from an owned full Gold build were serialized with
the installed psycopg text formatter or native Polars CSV, including dictionary
to frame construction in batches of at most 32,768 rows. Serialization writes
to a temporary spool; transfer replays its bytes through COPY and commits.
Transfer targets retain the column layout without the production indexes.
These staged component measurements separate the two costs but do not model
their streaming overlap or indexed Gold write cost. Three trials
alternate row and CSV order and preserve every sorted COPY hash.

| Output | Rows | Row serialization, s | CSV serialization, s | Row transfer + commit, s | CSV transfer + commit, s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Core rolling z-scores | 64,584 | 0.1267 | 0.0250 | 0.0790 | 0.0757 |
| Core heatmap | 16,203 | 0.0566 | 0.0095 | 0.0358 | 0.0331 |
| Treasury rolling | 200,742 | 0.4421 | 0.0841 | 0.1690 | 0.1581 |
| Curve-spread rolling | 87,799 | 0.1476 | 0.0308 | 0.0655 | 0.0649 |

The candidate routes sufficiently large writes to the four core feature and
three terminal rolling tables through bounded scalar frames. It leaves small
writes, upserts, unavailable Polars and unsupported payloads on the existing
row adapter. COPY remains on the owning thread; all batches share the original
transaction, so a later failure rolls back earlier batches. No output row is
omitted or recomputed differently.

Ten focused PostgreSQL cases pass, covering exact float bits, CSV quoting and
nulls, bounded batches, owner-thread execution, unsupported/native-runtime
fallbacks, injected failures/retry and core Gold revision rollback/parity.
Protected probe and evidence: `data/benchmarks/spec021_bulk_writes/`.
Probe-owned databases are removed. Statistical/scan follow-ups, the complete
suite and three clean uninstrumented all-output pairs remain pending.

### Statistical computation follow-up

Three alternating CPU pairs read DGS2/DGS10 histories in a read-only repeatable
snapshot and compare the complete lead-lag and structural-break outputs. The
retained change computes only the upper triangle of the OLS normal-equation
matrix and mirrors it. Products and row order within each sum remain unchanged;
the solver, ridge fallback, residuals and full-history selection are untouched.
The complete output hashes match in all pairs. Lead-lag medians are 0.1157
versus 0.0942 seconds (18.6% lower); this is an isolated component result, not
Gold wall time. Structural-break computation is unchanged. An exploratory
symmetric-product variant in its two-column fit did not establish a win and
was excluded from the final isolated comparison.

All 27 statistical tests pass, including exact residual-sum-of-squares comparison
for ordinary and singular matrices and an operation budget rejecting repeated
symmetric products.
Protected CPU evidence: `data/benchmarks/spec021_bulk_writes/stats_probe.json`.

### Exact inventory and validation scan follow-up

The initial bounded `EXPLAIN (ANALYZE, BUFFERS)` comparison favors grouped
Latest inventory (44.7 ms versus 57.0 ms for the two original statements) and
grouped market-calendar date counts (92.8 versus 118.4 ms). A grouped date-
dimension alternative is slower (27.9 versus 23.3 ms) and is not retained.
No index, server setting, schema or integrity threshold is changed.

The inventory now returns one grouped summary per series and combines those
small summaries into the original IDs, global usable bounds and complete row
count. Empty/all-missing series, duplicate rows and null missing flags retain
their previous semantics. Market-calendar validation groups date multiplicity
before counting distinct non-null dates; missing/duplicate/null dates and
unexpected/null calendar names still invalidate reuse.

Three alternating complete-call comparisons in an owned bounded database have
exact results. Inventory medians are 0.0497 versus 0.0344 seconds; calendar
validation medians are 0.1247 versus 0.0972 seconds. The hash plan still spills
to temporary storage (7,272 KiB in the recorded plan) and increases temporary
block writes, so this is not a server-memory or temporary-I/O reduction claim.
All 69 focused inventory/calendar/core tests pass on SQLite and PostgreSQL,
including damage recovery, rule changes and transaction failure/retry.
Protected plans and complete-call pairs are under
`data/benchmarks/spec021_bulk_writes/{probe,scan_probe}.json`; owned probe
databases are removed. Complete-suite and three-pair Gold acceptance remain
pending for the combined frozen candidate.

### First combined bulk/statistics/scan candidate rejected

The clean comparison uses baseline `16f2f27` and candidate `b082800` with three
alternating pairs, the established 49-ID/452,573-Silver-row capture and fixed
benchmark date 2026-11-19. All 59 Gold data-table counts/hashes match in all
five workloads in every pair. No SQL-attribution diagnostic flag is enabled.

| Workload | Baseline median, s | Candidate median, s | Reduction |
| --- | ---: | ---: | ---: |
| Unchanged | 2.642 | 2.372 | 10.2% |
| Append | 2.359 | 2.283 | 3.2% |
| Historical revision | 3.239 | 3.210 | 0.9% |
| Forced full | 84.084 | 88.390 | -5.1% |

Revision ranges overlap widely (baseline 3.012–3.525, candidate 3.031–4.283
seconds), so the 0.9% median is not an established improvement. Worker peak
RSS medians regress 10.39%, exceeding the unchanged 10% budget. Bootstrap also
regresses from 74.679 to 86.934 seconds. The combined candidate is rejected.
Its complete elevated suite passed 2,308 tests, with 40 optional Java/MSAL
skips and 261 existing deprecation warnings. All owned databases are removed.
Protected full evidence: `data/benchmarks/spec021_bulk_writes/comparison/`.

The revised candidate keeps the measured arithmetic and scan changes fixed
while limiting dictionary frames to 8,192 rows and streaming consecutive native
frames through a shared COPY session. Unsupported batches close that session
before using the original adapter; all segments share the enclosing transaction.
Existing native DataFrame CSV chunks remain bounded at 32,768 rows. Eleven
focused PostgreSQL checks pass, including the smaller resource bound, one COPY
for supported frames, midstream fallback, exact values and complete rollback.
A revised full suite and three fresh clean comparisons remain pending. The
initial serialization probe used psycopg 3.3.5 and Polars 1.42.1; its staged
32,768-row timings are diagnostic evidence, not the revised stream's acceptance.

### Retained shared-COPY stream: three fresh clean pairs

Baseline `16f2f2781630e616ff5f87151f3a622caf20898e` and candidate
`a3008e36a931ab3eb765a87ac3afdd79fbfb5fce` use three fresh alternating
pairs, 49 IDs, 452,573 Silver rows and benchmark date 2026-11-19. All 59 Gold
data tables match complete row counts and sorted SHA-256 hashes in every
workload: 15 workload comparisons and 885 table comparisons. Profile samples
are complete and no additional diagnostic flag is enabled. This compares the
incremental slice against an already optimized baseline.

| Workload | Baseline median, s | Stream median, s | Reduction |
| --- | ---: | ---: | ---: |
| Bootstrap/upgrade | 80.887 | 81.067 | -0.2% |
| Unchanged | 2.332 | 2.153 | 7.7% |
| Append | 2.304 | 2.098 | 8.9% |
| Historical revision | 3.400 | 2.954 | 13.1% |
| Forced full | 85.124 | 82.827 | 2.7% |

Each paired historical-revision run is faster. Revision ranges are
3.122–3.434 seconds for baseline and 2.857–3.313 seconds for candidate; these
three-trial cohort results are not a production-volume latency guarantee.
Median worker peak RSS is 410.953 versus 443.578 MiB, a **7.94% increase**
within the existing 10% budget. This gate compares medians of worker peaks;
observed peak ranges are 385.297–455.453 versus 432.141–479.625 MiB. The
full-build budget also passes. Dictionary
construction is bounded to 8,192 rows and normal scalar writes use a shared
COPY session; native DataFrame chunks retain their 32,768-row bound.

Retain this stream with the measured OLS and scan changes. The harness's 50%
incremental routine gate remains **false**; neither this comparison nor a
cross-study calculation establishes the original pre-Spec021 or production-
volume target. The earlier 32,768-row/per-frame-COPY candidate remains rejected.

The final elevated suite passes **2,309 tests**, with **40 optional skips**
(Java-dependent Spark and unavailable MSAL) and 261 deprecation warnings in
209.90 seconds. Changed Python files pass Ruff lint/formatting. Owned benchmark
and integration-test database counts are both verified zero. Source capture is
read-only; no provider request, live schema migration, schedule edit or Dagster
worker restart was performed. Hosted/Windows verification remains deferred.
Protected complete evidence:
`data/benchmarks/spec021_bulk_writes/comparison_stream/`; the complete-suite
log and the earlier rejected comparison remain alongside it. This acceptance
does not weaken dataset readiness thresholds or establish production capacity.

### Remaining revision cost ranking

A read-only re-analysis of the retained acceptance profiles moves core refresh
(0.751-second median) and other timed serial stages (0.694 seconds) ahead of
direct-root Gold writes (0.380 seconds). Core rolling z-score writes are now
the largest concrete write at 0.216 seconds versus 0.172 seconds in baseline;
they are slower in all three pairs with the same emitted rows. The next
discriminating probe is indexed, table-specific row-versus-CSV transport.
An additional 0.514 seconds remains unattributed with SQL tracing disabled.
See the [complete ranking and measurement limits](revision_profile_ranking.md).
No new benchmark or runtime change was made for this re-analysis.

### Indexed core z-score and sanitized SQL probe

The [indexed-table diagnostic](indexed_core_zscore_probe.md) uses 18 fresh
clones of one matching pending-revision seed: three normal row/CSV pairs,
three staged serialization/transfer pairs, three SQL-only traces and three
traces with targeted computation coverage. All 59 Gold table counts/hashes
match in every trial; owned databases are removed and runtime code is unchanged.

Normal target-write medians are 0.219 seconds for row COPY and 0.242 seconds
for CSV, but CSV is slower in only two pairs and the ranges overlap. Staged
serialization medians are 0.178/0.031 seconds, while indexed transfer takes
0.201/0.221 seconds. These component probes do not establish an end-to-end
winner, so the retained CSV route remains in place.

SQL-only direct-root read/delete medians are 0.253/0.294 seconds, with a
0.211-second residual. Additional coverage finds NS factors and dependency
keys small; saved offsets locate most remaining time around configuration,
dimension construction and benchmark-vintage selection, leaving a 0.056-second
median in other intervals. Prioritize query plans for terminal rolling deletes
and the benchmark-vintage read, then measure configuration/dimension reuse.
Ten gate/attribution tests pass. Earlier full-suite and acceptance results are
carried forward; traced/staged timings do not replace them or establish the
50% routine target, full/RSS budgets or production-scale acceptance.

### Terminal plans and configuration reuse

The [follow-up SQL/configuration probe](sql_config_probe.md) confirms complete
sequential DELETE scans of 200,749 Treasury and 87,799 curve-spread rolling
rows, with server medians of 79.084 and 46.052 ms. The benchmark read uses the
existing primary-key index, then spills its sort; it is not evidence for a
new index. Three plan trials and three alternating configuration pairs preserve
all 59 Gold outputs against the retained reference, with complete profiles.

Build-local content reuse hits only the second catalog load among 22 named
YAML calls. YAML medians fall from 0.120 to 0.083 seconds, but revision-root
medians worsen from 3.537 to 3.739 seconds and reuse loses two pairs. Reject
the cache. A separate three-pair read probe eliminates the sort spill with
16-MB local memory, but complete-read ranges overlap and one pair regresses;
retain the existing setting. No runtime change is retained from either probe.

Fifteen focused tests and prototype freshness/isolation checks pass; all owned
databases are removed. Next separate benchmark-read server, materialization
and exact as-of-selection costs before another candidate. Existing full-suite,
full/RSS acceptance and production-verification limits remain unchanged.

### Bounded benchmark-vintage read candidate: rejected

The [read-phase study](benchmark_read_probe.md) measures a 57.245-ms median
for query execution/transfer, 9.456 ms for driver adaptation, 2.467 ms for
dictionary copying and 15.509 ms for as-of selection. Transport iteration alone
does not establish a win. A single, globally ordered per-series UNION query
with an 8,192-row cursor preserves every vintage and delegates validation to
the existing selector. Three actual-method component pairs preserve all
32,341 ordered rows and reduce median read time from 90.833 to 62.342 ms.

The candidate passed 24 focused checks, including cursor cleanup, auditing,
malformed/cutoff/ambiguity behavior, rollback, retry and full-reference parity.
The candidate suite passed 2,319 tests with 40 optional skips and 263 deprecation
warnings in 196.42 seconds. Three clean frozen `c381233`/`41a3fee` pairs then
matched all 59 Gold tables in all five workloads (885 table comparisons), but
historical revision median worsened **16.7%**, from 2.526 to 2.948 seconds,
and append worsened 3.0%. Revision lost two pairs. Full median improved 4.5%
and peak-RSS medians rose only 0.17%, within the 10% budgets; the 50% routine
gate is false. Reject the candidate despite its component win.

Runtime, configuration and tests are restored exactly to `c381233`; 15 restored
focused checks pass and all owned databases are removed. The retained runtime's
earlier 2,309-pass suite is carried forward. Fresh retained-baseline profiles
put serial/core/parallel medians at 0.591/0.572/0.459 seconds. Next measure CPU
and input preparation for lead-lag/Treasury rolling and serial correlation;
parallel elapsed spans overlap and cannot be summed. Production-scale and
hosted/Windows acceptance remain unverified.

## Earlier PR #117 regression and delivery verification

The local suite at that delivery passed: **2,286 passed, 1 skipped** in 209.16 seconds.
The sole skip is optional PySpark, which is unavailable locally. Eighteen
pre-existing `datetime.utcnow` deprecation warnings remain in backfill tests.
The suite explicitly supplies a UUID-owned disposable PostgreSQL target for
optional Dagster/ECB integration checks; ordinary PostgreSQL fixtures create
and remove their own databases. No live warehouse test target is used.

All 14 changed Python files pass Ruff lint and formatting; dependency consistency,
12 new relative documentation links, credential canaries and benchmark cleanup
checks pass. The real root `worker.env` remains ignored with mode 0600. Remote
main still matches the measured baseline. Windows CI and representative full-scale
performance remain outside local verification. The revision timing gate remains
unmet, as recorded above; passing correctness checks do not override it.


### Hosted CI execution block

GitHub Actions did not execute: all hosted jobs have no runner steps. The PostgreSQL job annotation reports failed account payments or an insufficient spending limit. Resolve repository/account Billing and plans, then rerun CI; this is an external execution block, not a test result. Windows and hosted CI remain unverified.
