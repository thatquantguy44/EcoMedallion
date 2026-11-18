#!/usr/bin/env python3
"""Audit and deliver all ten report datasets without Power BI."""

from fred_pipeline.powerbi_delivery import main

if __name__ == "__main__":
    raise SystemExit(main())
