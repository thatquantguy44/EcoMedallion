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
