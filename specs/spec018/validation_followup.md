# Spec 018: scale, memory and terminal follow-up

Approved scope: full-scale PostgreSQL validation → investigate peak memory →
optimize dashboard/benchmark board → create a PR, on the existing branch.

## Acceptance and order

1. Full-scale validation uses isolated PostgreSQL copies of complete warehouse
   inputs, fixed as-of/configuration and baseline/candidate exports. Time
   bootstrap, unchanged and sparse changes; compare all Gold data outputs,
   record Python RSS and storage. Do not claim sample results are full-scale
   evidence. Capacity gate currently fails: source 86.24 GiB, host 16.98 GiB
   free, no second mounted volume. Docker's 727 GiB virtual free space is not
   host capacity. An additional server/disk is pending user input. Do not prune
   unrelated data or rewrite the shared warehouse to bypass this gate.
2. While capacity is pending, investigate memory independently on identical
   bounded actual-history inputs. Separate build from validation/allocator
   high-water marks; trace Python allocations only where useful, retain native
   RSS measurements, and keep a fix only after exact-output and repeated-memory
   validation. Preserve compute-mode arithmetic and bounded per-series state.
3. Characterize the two terminal consumers before changing them. They currently
   calculate every historical percentile then use only the last value. Test a
   direct final percentile against the reference (strict less-than rank divided
   by n-1, first observation null), including ties, missing/zero/nonfinite
   values and revisions. Preserve model statistics, as-of/capture selection,
   settings and provenance. Prefer eliminating redundant computation to adding
   persistent cache state if measurement supports it. Require full SQLite and
   PostgreSQL output equality and a repeated timing improvement.
4. Commit verified slices, run the full suite/pre-commit checks, push this branch
   and create a reviewable PR against main. Disclose any outstanding full-scale
   resource blocker in the PR; use draft status if validation remains pending.

## Files, commands and evidence

Keep shared math in `writer/`, orchestration in `io/`, benchmark tools in
`scripts/`, tests in `tests/`. Reuse the existing read-only snapshot controller
and owned-database guards; keep credentials out of commands/artifacts.

```bash
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -o addopts='' -q tests/test_core_resume.py tests/test_terminal_views.py tests/test_benchmark_as_of.py
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -o addopts='' -q
pre-commit run --files <changed-files>
```

Record capacity evidence, memory attribution, attempts kept/reverted, measured
ranges, exact output equality, tests and the PR URL. Keep previous completed
Spec 018 and Dagster tasks intact. Do not change rate limits, source freshness,
FOMC calendar edits or warehouse schemas as part of terminal optimization.
