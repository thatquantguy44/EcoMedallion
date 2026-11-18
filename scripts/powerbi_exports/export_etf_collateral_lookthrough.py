#!/usr/bin/env python3
"""Export the 07-etf-collateral-lookthrough Power BI report."""

from fred_pipeline.powerbi_reports import main


if __name__ == "__main__":
    raise SystemExit(main("07-etf-collateral-lookthrough"))
