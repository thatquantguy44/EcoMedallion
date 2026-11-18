#!/usr/bin/env python3
"""Export the 09-prime-market-stress Power BI report."""

from fred_pipeline.powerbi_reports import main


if __name__ == "__main__":
    raise SystemExit(main("09-prime-market-stress"))
