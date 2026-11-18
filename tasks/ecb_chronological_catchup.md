# Independent macro and chronological ECB routine

Project status and ordering belong to [the master handoff](../docs/handoff.md).
This implements the requested CLI/Dagster routine and README clarification.

1. Discover missed ECB releases using official MID SOAP search, merge with RSS,
   deduplicate and ingest oldest first. Use the selected HTTP route and existing
   retries, bound search windows and retain all signature/parity/reconciliation
   checks. Accepted history advances only after each valid release.
2. Default CLI macro runs to observation/FOMC/Gold only; retain explicit
   `--ecb-assets` combined operation. Dagster macro and ECB jobs remain separate;
   the ECB job uses the same chronological catch-up service and strict failure
   contract. Missing TARGET dates must never silently claim complete coverage.
3. Make the README's daily CLI commands, corresponding Dagster jobs, recovery,
   failure behavior and deployment activation clear. Record the completed prior
   run and fresh verification separately from carried-forward evidence.

Acceptance: the missed November 16 pattern is reproduced by a fixture and
recovers without an override; invalid intermediate releases stop later ones;
retries preserve earlier accepted releases and are idempotent; source discovery
errors fail visibly. Verify CLI defaults/explicit combined mode, actual Dagster
entry points, managed HTTP routing and the full project suite. Validate live
public search read-only and then the dedicated development ECB workload.

The macro and ECB jobs are operationally independent. Their routine launch
order is macro followed by ECB; release chronology is enforced inside ECB.

Fresh verification: 61 focused cases passed. After updating legacy combined-mode
expectations to opt in explicitly, the final full regression suite passed
2,117 cases with 23 optional skips. The real development Dagster ECB job recovered November 16 and 17
with complete coverage and 31,368 current securities; a CLI repoll returned
an empty result. No gap override or weakening of verification was used.
The README and runbook links introduce no new broken targets. No production
scheduler was activated; reload the deployed Dagster code location on rollout.
