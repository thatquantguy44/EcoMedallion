#!/usr/bin/env python3
"""Export the Securities Finance Power BI model from PostgreSQL to Parquet.

Each invocation reads one repeatable-read, read-only snapshot. It publishes a
versioned directory and atomically updates latest.json only after all files
have been written. Credentials are read from FRED_POSTGRES_SERVICE_DSN.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import sys
import uuid


from fred_pipeline.powerbi_parquet import (  # noqa: F401
    EXPORTS,
    arrow_schema,
    columns,
    export_table,
    normalize,
)


def run(output_root: Path, batch_size: int, dsn_env: str) -> Path:
    import psycopg
    import pyarrow as pa
    import pyarrow.parquet as parquet

    dsn = os.environ.get(dsn_env)
    if not dsn:
        raise ValueError(f"Set {dsn_env} to a read-only PostgreSQL DSN")
    if batch_size < 1:
        raise ValueError("batch-size must be positive")
    output_root.mkdir(parents=True, exist_ok=True)
    run_id = (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        + "-"
        + uuid.uuid4().hex[:8]
    )
    staging = output_root / f".{run_id}.partial"
    published = output_root / run_id
    staging.mkdir()
    try:
        with psycopg.connect(dsn) as connection:
            connection.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )
            tables = {
                name: export_table(connection, pa, parquet, staging, name, batch_size)
                for name in EXPORTS
            }
        manifest = {
            "run_id": run_id,
            "exported_at_utc": datetime.now(timezone.utc).isoformat(),
            "source": "PostgreSQL read-only repeatable-read snapshot",
            "tables": tables,
        }
        (staging / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        staging.rename(published)
        pointer_tmp = output_root / f".latest-{run_id}.json"
        pointer_tmp.write_text(
            json.dumps({"run_id": run_id, "directory": run_id}) + "\n"
        )
        os.replace(pointer_tmp, output_root / "latest.json")
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return published


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--batch-size", type=int, default=50_000)
    parser.add_argument("--dsn-env", default="FRED_POSTGRES_SERVICE_DSN")
    args = parser.parse_args()
    try:
        published = run(args.output_dir, args.batch_size, args.dsn_env)
    except Exception as exc:
        print(f"Power BI export failed: {exc}", file=sys.stderr)
        return 1
    print(f"Published {published}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
