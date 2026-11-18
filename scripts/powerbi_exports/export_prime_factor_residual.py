#!/usr/bin/env python3
"""Export the 08-prime-factor-residual Power BI report."""

from fred_pipeline.powerbi_reports import main


if __name__ == "__main__":
    raise SystemExit(main("08-prime-factor-residual"))
