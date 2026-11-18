#!/usr/bin/env python3
"""Export the 06-prime-financing-basis Power BI report."""

from fred_pipeline.powerbi_reports import main


if __name__ == "__main__":
    raise SystemExit(main("06-prime-financing-basis"))
