# Spec 018 continuation design

Scope/order: [approved continuation](README.md#approved-continuation-2026-11-15).
Implementation starts after the preceding slice is verified. Measurement uses
pinned exports, so planning and documentation cannot change the running sample.

## S1: interpretation

The live database is larger than available scratch disk. Use the fixed 17-field
sample of actual complete histories, not a whole live-database clone. Capture
one consistent read-only snapshot, prepare legacy sample Gold, clone only that
owned database, alternate order and compare every Gold data table. Exclude
checkpoint/watermark relations. Record populated-index initialization, bootstrap,
routine workloads and whole-worker peak RSS (including validation; excluding
server memory). Do not extrapolate this small sample into total pipeline time.

## S2: affected dates and strict appends

- Use `touched[series_id]` as the earliest changed date. Apply a bound to Latest
  and revision-stat replacement; query every vintage of each affected date.
  For core features, preserve rows before the bound.
- Bump the core algorithm hash and bootstrap versioned per-series checkpoints
  in the existing checkpoint relation. Read states only for changed series.
  Keep the global daily tail/frontier; optionally reuse its inventory on a
  genuine no-op instead of scanning all materialized Latest rows again.
- A strict append has its earliest changed date after the checkpoint's raw
  observation frontier. Include missing observations in this frontier so a
  later missing-to-valid correction cannot be mistaken for an append.
- Store bounded valid `(date, value)` lookback: the union of the last configured
  maximum window and approximately one year plus the existing YoY tolerance.
  Store count, expanding state and the rolling prefix-sum/squared-sum tail.
  Never store an unbounded sorted value list just to obtain percentiles.
- Python transforms resume the existing Welford primitive. Polars transforms
  retain their own cumulative-sum arithmetic; do not substitute Welford and
  silently change cancellation behavior. Initial cumulative totals can be taken
  from Polars itself, continued in order, and evaluated with identical Polars
  expressions. Preserve zero-denominator/NaN behavior for each compute mode.
- Rolling statistics continue the original global prefix totals, including
  warm-up indexing. Recomputing sums from only the tail would change floating
  subtraction and could drift. Expanding heatmap rank can count persisted
  transform values at/before the new date, including ties and the new point.
- Append new daily rows for all prior tails before replacing a changed suffix;
  excluding changed series would leave gaps when the global frontier jumps.
  Rebuild a retreating daily panel as before.
- Revisions/backfills or unsupported numeric state may recompute full-series
  history, but write only the affected suffix. First/full/incompatible states
  rebuild fully. Save rows, per-series state, global state and watermark in one
  transaction. Out-of-band mutations retain the documented full-recovery rule.
- Verify arbitrary append splits, irregular dates, zeros/ties, missing-only
  appends, old revisions, multi-day jumps, untouched physical prefixes, config
  invalidation and rollback on Python, Polars and real PostgreSQL.

## S3: complete dependencies for skip paths

- Recession training consumes USREC labels and as-of feature values at USREC
  dates. Hash those effective inputs (including missing versus zero), every
  model option and a computation version. Reuse the existing feature-assembly
  helpers so the cache and model cannot disagree. Features strictly after the
  final inference date cannot affect these historical outputs.
- Separate equity price, holdings and total-return dependencies: unchanged
  holdings must not invalidate prices, and changed prices must not require a
  full holdings read. Determine source membership of changed IDs with bounded
  indexed existence checks, rather than materializing raw histories.
- Price consumers use Stooq and Tiingo adjusted-close data; total return uses
  Tiingo close/dividend/split fields. On a partial total-return refresh, read
  complete input histories only for affected tickers and retain the inner
  checkpoint algorithm's untouched entities. Full/config changes read all.
- Factor attribution/implied-return caching must include the price generation,
  PCA scores and factor configuration. This prevents an unchanged-price run
  from reading the entire Gold returns table merely to produce identical
  factor outputs. Keep cheap/date-sensitive outputs outside these bulk caches.
- Use small versioned records in the existing checkpoint table. Save progress
  transactionally, reject missing/incompatible state, force on `--full`, and
  invalidate on the complete input/configuration contract. Preserve the full
  recovery rule for manual table edits/restores.

## S4: fewer requests with identical vintage coverage

The current complete-history client discovers vintage dates before fetching
observations even when one full real-time request would suffice. The provider
supports real-time start/end bounds, observations by real-time period, paged
responses and a JSON vintage cap. A default-size optimistic full-window request
can avoid discovery for under-cap series. Only a recognized cap response should
fall back to the existing complete, seam-coalesced batches. Preserve explicit
smaller batch sizes, all observation pages, filters, retry behavior and errors.
Never fall back to latest-only data in the complete-history path. Remembering a
known capped series within a client lifetime may avoid repeated failed probes;
it must not cache data or weaken freshness.

Verify request attribution/counts, paginated direct success, capped recovery,
non-cap errors, empty histories, batch seams and normalized output parity. Use
small read-only live comparisons if credentials are available; record hashes
and counts, never API keys or full request URLs. Cadence rules and rate limits
stay unchanged. Faster FRED fetching can expose Tiingo's existing rate budget,
so fewer FRED requests do not imply the same percentage cut in total extraction.

Primary contracts: [FRED observations](https://fred.stlouisfed.org/docs/api/fred/series_observations.html)
and [vintage dates](https://fred.stlouisfed.org/docs/api/fred/series_vintagedates.html).
