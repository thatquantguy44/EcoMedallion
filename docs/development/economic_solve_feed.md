# Economic solve feed

`gold.economic_rate_snapshot` is the narrow thirteen-series contract for reviewed
economic pricing consumers. It is separate from `gold.mmkt_rate_snapshot`, whose
instrument rates are normalized into money-market yields. The catalog lives in
[`config/economic_solve_series.yml`](../../config/economic_solve_series.yml).

Run from the repository root with the existing FRED configuration and an injected
`FRED_POSTGRES_LOCAL_DSN` secret:

```sh
PYTHONPATH=src python -m fred_pipeline.economic_feed --config config/config.yaml
```

The command defaults to today's UTC cutoff; `--as-of YYYY-MM-DD` supplies an
explicit ISO date and `--dsn-env NAME` selects another injected DSN variable.
It refreshes just the thirteen selected observation series through the existing
Bronze/Silver/audit pipeline, with external notifications deferred and disabled,
and then publishes only this economic snapshot after final run audit persistence
succeeds. Scoped provider, normalization and persistence errors retain safe categories
in the audit, and alert route preflights are disabled for this command. It does not run other Gold
builders, calendars, exports, ECB security polling or schedules.

Publication requires every series to succeed and an actual common observation
date no more than one day before the requested cutoff. Later observations in
some series are deliberately omitted from the coherent cohort. Missing/invalid
data refuses publication; no forward-fill, synthetic value or inferred vintage
is introduced. Percent spreads and raw discount quotes retain their own bases.

`observation_date` is the actual source date, `selection_cutoff_date` the requested
market cutoff, `as_of_date` the actual UTC build date, `captured_at` the source-read
generation boundary, and `available_at` the actual aware Silver ingestion timestamp. Ingestion proves
local availability only from that time, not an earlier hypothetical publication.
The shared source hash and audited run ID identify the full cohort.

A session advisory lock covers extraction, source selection and publication.
Creation/replacement of the small table runs in one transaction; accepted observation,
build and capture watermarks reject an older or conflicting generation. Migrating
a previous table seeds a conservative capture fence before the next source read. A failure after deletion rolls back and preserves the complete
prior accepted snapshot. A failed source refresh may retain newly ingested
Bronze/Silver/audit evidence, but never replaces the accepted economic snapshot.

Consumers independently check freshness at solve time. A December 3 cohort may
be current for a December 4 cutoff yet stale under a one-day UTC policy after
UTC midnight, while New York is still December 4. An explicit older cutoff
neither changes the consumer policy nor backdates the recorded availability.

Verify the pure and optional live rollback paths:

```sh
PYTHONPATH=src python -m pytest tests/test_economic_feed.py
```

The live rollback test requires an explicitly injected `ECONOMIC_FEED_TEST_DSN`
and an existing accepted thirteen-row feed. It injects a failure inside the
publication transaction and verifies every accepted row remains unchanged.

To roll back the integration, point consumers at a separately reviewed prior
source contract and stop this manual refresh command. Retain the accepted table
and audit records for diagnosis; no destructive rollback is required.
