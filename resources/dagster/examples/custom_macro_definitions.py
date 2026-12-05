"""Example: copy outside the repository and load as a Dagster code location.

Keep credentials and protected paths in the worker environment, not here.
Choose the environment, backend, cadence and series to match your own setup.
"""

from fred_pipeline.orchestration.definitions import build_definitions

defs = build_definitions(
    cron="0 7 * * *",
    timezone="America/New_York",
    environment="dev",
    backend="postgres",
    series=[
        "SOFR",
        "EFFR",
        "WRESBAL",
        "RRPONTSYD",
        "IORB",
        "TGCRRATE",
        "WALCL",
        "WTREGEN",
        "OBFR",
    ],
)
