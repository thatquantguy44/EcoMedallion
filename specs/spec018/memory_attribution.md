# Remaining Gold memory peak: investigation

Recorded 2026-11-16. Source: merged main `6c469f7`; fixed benchmark as-of
`2026-11-15`. This investigation attributes allocations and tests an existing
worker setting. It changes no production algorithms or configuration.

## Findings and next implementation

The earlier dashboard/curve boundary probes did not isolate the cause of the
worker high-water mark. Finer probes identify large **calendar materialization**
before parallel work and **rolling terminal outputs/intermediates** during it.
The full successful diagnostic first reached its final 528.7 MiB RSS high-water
mark during overlapping terminal tasks. Output hashing did not increase it.
This is a bounded sample measurement, not a full-warehouse memory guarantee.

Implement the next changes in this order, retaining complete output equality:

1. **Bound calendar generation and persistence.** `build_dim_date` constructs
   every wide date row in one list; `compute_market_calendar` constructs every
   calendar/day row in another. Generate and COPY bounded batches while keeping
   the complete date range, holiday rules, fiscal/recession attributes, row
   values and enclosing Gold transaction. Keep the existing public list-returning
   functions as reference/compatibility paths. Do not shorten the date range.
2. **Avoid the intermediate rolling-row list.** `_rolling_window_rows` returns
   a complete list, then each rolling consumer copies its dictionaries into
   another output list. A compatible internal iterator can remove this temporary
   materialization without changing the prefix-sum arithmetic, windows or ties.
3. **Reduce result lifetimes and overlap.** `_compute_parallel` retains every
   completed result, and `_build_gold_inner` retains that result dictionary and
   several local aliases through later stages. Release results after their last
   write/use. That alone cannot remove the initial all-results peak; bounded
   production/persistence or scheduling the largest engines separately also
   needs measurement. All warehouse writes must remain on the owning thread.

Do not change default concurrency based on the measurements below. Compare any
implementation on a quieter host with independent native-RSS and allocation
runs, all 59 Gold outputs, transaction/rollback checks and the reference full
path. The full-warehouse storage gate remains open.

## Protocol and correctness

- A fresh checkout of remote main avoids unreadable cloud-placeholder Git pack
  files in the existing checkout; no existing Git objects were removed.
- Reuse `scripts/benchmark_postgres_gold.py`'s owned-database registry,
  repeatable-read/read-only source copy, workload mutations and streaming output
  hashes. The fixed selected histories contain **172,589 Silver rows and 13
  metadata rows**, matching the previous cohort.
- One successful default-worker process runs bootstrap, unchanged, append,
  historical revision and forced full. **All 59 Gold data-table hashes match
  the previous saved controls for every workload.** Output validation is
  labeled separately. Explicit GC follows completed validation, matching the
  earlier memory diagnostic; these are not ordinary CLI latency measurements.
- Sample this process's native RSS approximately every 10 ms and at read/write,
  core, calendar, individual terminal, parallel-result and NS-factor boundaries.
  macOS RSS comes from `proc_pidinfo(PROC_PIDTASKINFO)`; cumulative peak comes
  from `getrusage`. Concurrent tasks retain separate active stacks. Sampling
  can miss short-lived peaks; the OS high-water mark remains the peak reference.
- Use a **separate serial tracemalloc run**, tracing calendar generation and
  terminal computation only. Reset the traced peak before parallel computation.
  Retained snapshots identify allocation lines. Tracing overhead makes its RSS
  and elapsed time unsuitable for comparisons with untraced workers.
- Compare default concurrency and `FRED_GOLD_MAX_WORKERS=1` in three alternating
  pairs on clones of one frozen input seed. These fresh processes **stop after
  terminal computation and roll back**. Canonical streaming hashes match every
  field of all 15 terminal result groups across all six workers. They do not
  complete publication, later models, repeated updates or forced-full builds.
- Every controller removes only its own UUID-named databases, including the
  seed. No provider request, source write, notification or schedule change occurs.

## Allocation evidence

These are Python traced allocations, not RSS or PostgreSQL server memory.
Source locations are in
[`writer/terminal_views.py`](../../src/fred_pipeline/writer/terminal_views.py).

| Live result or phase | Rows | Observed Python allocation |
| --- | ---: | ---: |
| `build_dim_date` result | 62,805 | 174.4 MiB current; 174.6 MiB phase peak |
| `compute_market_calendar` result | 188,415 | 121.6 MiB current while the result is live |
| All terminal results after serial computation | Multiple groups | 126.4 MiB current; 159.0 MiB computation peak |
| Largest observed temporary `_rolling_window_rows` list | 112,929 | 30.3 MiB in list/dictionary containers alone |

The calendar measurement starts at date-dimension generation. Before parallel
computation, only about 86 KiB of traced allocations remain: the large calendar
Python objects have been released after their writes. This demonstrates a
temporary allocation cost; it does not identify all native buffers/allocator
arenas or establish a leak.

The final rolling Treasury output has **200,714 rows**, occupying 53.6 MiB in
list/dictionary containers alone. Spread rolling has **87,785 rows**, occupying
23.5 MiB in those containers. These lower bounds exclude referenced scalar
objects. The retained trace points to the final Treasury/spread dictionary
construction; the temporary helper lists coexist with growing final outputs.

## Native RSS and existing worker-cap experiment

The full five-workload diagnostic reached 472.5 MiB through bootstrap and
528.7 MiB during forced full's terminal overlap. Date-dimension construction
raised current bootstrap RSS from 271.7 to 428.9 MiB; market-calendar
construction raised it from 321.5 to 436.3 MiB. These are observed boundary
changes, not isolated allocations or causal contributions that can be summed.
NS-factor computation did not establish a new high-water mark in that run.

The table below measures cumulative RSS **only through terminal-result creation
in a fresh bootstrap process**, before diagnostic result hashing. It is not the
whole five-workload high-water mark above.

| Setting | Three prefix peaks, MiB | Median, MiB | Pure parallel compute median (range), seconds |
| --- | --- | ---: | --- |
| Default concurrency | 437.6, 526.5, 550.4 | 526.5 | 0.714 (0.558–0.838) |
| One worker | 420.2, 342.8, 502.5 | 420.2 | 0.971 (0.622–6.908) |

One worker has a lower prefix peak in all three pairs and exact terminal output
equality. Ranges overlap substantially; the serial outlier also takes 128.2 s
for the diagnostic versus 14.7–28.4 s for default workers. This is useful
diagnostic evidence for overlap, not a production speedup, leak diagnosis or
established aggregate-worker memory improvement. No worker default was changed.

## Host pressure and limitations

The machine reports **24 GiB physical RAM**, **38.6 GiB swap in use**, and
approximately **10 GiB occupied by the memory compressor** during the
investigation. About 74.8 GiB of logical pages were represented in that
compressor snapshot. Over a separately sampled 40-second interval, the global
counters recorded approximately 10.2 GiB of compressions and 9.2 GiB of
decompressions. These global counters cannot attribute pressure to this
pipeline; the investigation did not stop other services.

Active compression and shared-host variability limit RSS/timing comparisons
with the earlier 474.5 MiB result. The 703.4 MiB peak in the traced diagnostic
includes instrumentation and must not be reported as a production regression.
Python snapshots also cannot account for every native/library allocation.
All results remain bounded-cohort evidence, and PostgreSQL server memory is
excluded. Full-scale validation remains separate work.

## Protected evidence and reproduction

The subsequent [bounded calendar implementation](calendar_streaming.md) is now
verified on this branch, with complete output/rollback coverage and repeated
allocation comparisons. The measurements below remain the original
investigation record. Rolling-row iterators and earlier terminal-result release
are still future work.

Private artifacts are under `data/benchmarks/spec018_memory_attribution/`:
`default_0.json` (complete five-workload run), `trace_serial_0.json`,
`paired_{default,serial}_{0,1,2}.json`, the input snapshots, host counters,
`summary.json`, and saved `controller.py`/`worker.py`. Raw artifacts can contain
workstation paths and actual selected histories; keep them ignored and protected.

The archived controller accepts an explicit repository root, warehouse config
and fresh output directory. Use this checkout's tested environment and its own
authorized local PostgreSQL credentials. The output filesystem needs at least
12 GiB free; database storage also needs capacity for the bounded seed/worker.

```bash
export FRED_MEMORY_REPO="$PWD"
python data/benchmarks/spec018_memory_attribution/controller.py \
  --warehouse-config config/warehouse.yml \
  --output-dir data/benchmarks/spec018_memory_repeat \
  --label repeat
python data/benchmarks/spec018_memory_attribution/controller.py \
  --warehouse-config config/warehouse.yml \
  --output-dir data/benchmarks/spec018_memory_pairs_repeat \
  --label prefix --paired --repeats 3 \
  --stop-after-terminal --workloads bootstrap
python data/benchmarks/spec018_memory_attribution/controller.py \
  --warehouse-config config/warehouse.yml \
  --output-dir data/benchmarks/spec018_memory_trace_repeat \
  --label trace_serial --workers 1 --trace \
  --stop-after-terminal --workloads bootstrap
```
