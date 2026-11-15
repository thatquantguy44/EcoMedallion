"""Offline, repeatable Gold workloads; run against baseline/candidate sources.

Each repetition gets a new temporary SQLite warehouse. Timings exclude fixture
loading and output hashing. No APIs, email or existing warehouse are touched.
"""

import argparse
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import statistics
from tempfile import TemporaryDirectory
import time

from fred_pipeline.config import Environment, PipelineConfig
from fred_pipeline.io.local_store import LocalWarehouse

TABLES = (
    "gold_fred_latest_observation",
    "gold_fred_revision_stats",
    "gold_fred_macro_feature_daily",
    "gold_fred_feature_transforms",
    "gold_fred_series_zscore_rolling",
    "gold_zscore_heatmap",
)


def row(sid, day, value, stamp):
    return {
        "source": "fred",
        "series_id": sid,
        "observation_date": day,
        "realtime_start": "",
        "realtime_end": "",
        "value": value,
        "raw_value": str(value),
        "is_missing": False,
        "row_hash": f"{sid}:{day}:{value}",
        "revision_number": 1,
        "ingested_at": stamp,
        "run_id": "benchmark",
    }


def output_hash(warehouse):
    digest = hashlib.sha256()
    counts = {}
    for table in TABLES:
        rows = warehouse.query(f"SELECT * FROM {table}")
        counts[table] = len(rows)
        for encoded in sorted(json.dumps(r, sort_keys=True) for r in rows):
            digest.update(encoded.encode())
            digest.update(b"\n")
    return digest.hexdigest(), counts


def benchmark(series, observations, repeats):
    start_date = date(2000, 1, 1)
    rows = [
        row(
            f"BENCH_{s:04d}",
            (start_date + timedelta(days=i)).isoformat(),
            float((i * 17 + s) % 101),
            "2024-01-01",
        )
        for s in range(series)
        for i in range(observations)
    ]
    samples = []
    for _ in range(repeats):
        with TemporaryDirectory(prefix="fred-gold-benchmark-") as tmp:
            warehouse = LocalWarehouse(
                PipelineConfig(environment=Environment.TEST, fred_api_key="benchmark"),
                db_path=str(Path(tmp) / "benchmark.db"),
            )
            try:
                warehouse.merge_silver(rows)
                sample = {}
                for workload in ("initial", "unchanged", "append", "revision", "full"):
                    if workload == "append":
                        warehouse.merge_silver(
                            [
                                row(
                                    "BENCH_0000",
                                    (
                                        start_date + timedelta(days=observations)
                                    ).isoformat(),
                                    42.0,
                                    "2024-02-01",
                                )
                            ]
                        )
                    elif workload == "revision":
                        warehouse.merge_silver(
                            [row("BENCH_0000", "2000-01-04", 99.0, "2024-03-01")]
                        )
                    started = time.perf_counter()
                    warehouse.build_gold(full=workload == "full")
                    elapsed = time.perf_counter() - started
                    fingerprint, counts = output_hash(warehouse)
                    sample[workload] = {
                        "seconds": elapsed,
                        "sha256": fingerprint,
                        "rows": counts,
                    }
                assert sample["unchanged"]["sha256"] == sample["initial"]["sha256"]
                assert sample["full"]["sha256"] == sample["revision"]["sha256"]
                samples.append(sample)
            finally:
                warehouse.close()
    return {
        "series": series,
        "observations": observations,
        "repeats": repeats,
        "median_seconds": {
            k: statistics.median(s[k]["seconds"] for s in samples) for k in samples[0]
        },
        "samples": samples,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--series", type=int, default=16)
    parser.add_argument("--observations", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if min(args.series, args.observations, args.repeats) < 1:
        parser.error("series, observations and repeats must be positive")
    result = benchmark(args.series, args.observations, args.repeats)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result["median_seconds"]))
