# Spec 018 continuation results

## Slice 2: affected dates and saved append state

Candidate: the S2 commit following `62908f7`. The controller exported the working
source before execution. It reused the exact frozen 172,589-row legacy seed
from [S1](postgres_results.md), then ran the same upgrade/unchanged/append/
revision/full sequence at the same fixed as-of date. Historical S1 controls
remain unchanged; this is a single follow-up run, not a new paired timing trial.
Focused/full tests overlapped parts of the run, so elapsed-time comparisons are
indicative only. Final timing validation will run without concurrent tests.

Affected-date replacement preserves existing physical prefix rows. A strict
DGS10 append resumed state in 0.012 seconds; its core feature stage took 0.023
seconds versus the initial candidate's 0.588-second median. Latest replacement
took 0.013 seconds and revision statistics 0.003 seconds. An old revision still
uses reference history and reseeds state; its core stage took 1.304 seconds
versus 0.520 seconds previously. No old-revision speedup is claimed.

Whole builds remain dominated by recession training (62–73 seconds for the
first four workloads). Their elapsed times were 85.056, 83.384, 88.462 and
86.858 seconds respectively. S2 alone does not demonstrate an improvement in
whole-Gold elapsed time. Slice 3 targets the measured repeated training cost. Forced full took 87.464
seconds. Whole-worker peak RSS was 429.3 MiB, including validation.
All 59 Gold data-table hashes matched all three saved controls in all five
workloads. Protected artifacts: `data/benchmarks/spec018_s2/worker.json`.

Verification covers exact Python/Polars append arithmetic, random splits,
zeros/ties, fractional values, cancellation, repeated JSON state round trips,
missing-only appends and later corrections, fallback, daily gaps, old revisions,
physical prefix preservation and checkpoint/row rollback on both adapters.
The complete suite had 1,960 passes and one optional Spark skip; its sole failure
was the Git-export test running without `.git` in the temporary suite export.
That test passed separately in the repository. Two subsequently added correction
cases also pass. The final suite will include Git metadata in its export.
