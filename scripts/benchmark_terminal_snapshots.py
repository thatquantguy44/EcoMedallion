"""Compare complete terminal inputs read-only, without cloning the warehouse.

Capture the union of the configured catalog/board IDs in one read-only snapshot.
Run pinned source/config exports against the same protected compressed input.
Only pure dashboard/board computation is timed; this is not a full Gold build.
"""

import argparse
from datetime import date
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import psycopg


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")
    path.chmod(0o600)


def worker(args):
    import fred_pipeline
    from fred_pipeline.catalog_config import load_series_catalog
    from fred_pipeline.rates_complex_config import load_benchmark_board
    from fred_pipeline.terminal_views import (
        compute_macro_dashboard,
        compute_benchmark_rate_board,
    )

    source = Path(os.environ["FRED_BENCHMARK_SOURCE"]).resolve()
    if not Path(fred_pipeline.__file__).resolve().is_relative_to(source / "src"):
        raise RuntimeError("Worker imported the wrong source export")
    with gzip.open(args.input, "rt") as handle:
        rows = [json.loads(line) for line in handle]
    catalog = load_series_catalog(str(source / "config/series_catalog.yml"))
    board = load_benchmark_board(str(source / "config/benchmark_rates.yml"))
    report = {}
    for name, call in (
        ("dashboard", lambda: compute_macro_dashboard(rows, catalog)),
        (
            "benchmark_board",
            lambda: compute_benchmark_rate_board(
                rows, board, as_of=date.fromisoformat(args.as_of)
            ),
        ),
    ):
        started = time.perf_counter()
        result = call()
        seconds = time.perf_counter() - started
        encoded = json.dumps(result, sort_keys=True, separators=(",", ":")).encode()
        report[name] = {
            "seconds": seconds,
            "sha256": hashlib.sha256(encoded).hexdigest(),
            "rows": {k: len(v) for k, v in result.items()}
            if isinstance(result, dict)
            else len(result),
        }
    save(args.worker_output, report)


def run(args):
    from benchmark_postgres_gold import export_source
    from fred_pipeline.catalog_config import load_series_catalog
    from fred_pipeline.rates_complex_config import load_benchmark_board
    from fred_pipeline.io.postgres_config import resolve_postgres_settings
    from fred_pipeline.io.warehouse_factory import load_warehouse_config

    args.output_dir.mkdir(parents=True)
    args.output_dir.chmod(0o700)
    sources = {}
    ids = set()
    for label, ref in (
        ("baseline", args.baseline_ref),
        ("candidate", args.candidate_ref),
    ):
        sources[label] = args.output_dir / label
        export_source(ref, sources[label])
        catalog = load_series_catalog(str(sources[label] / "config/series_catalog.yml"))
        board = load_benchmark_board(str(sources[label] / "config/benchmark_rates.yml"))
        ids.update(entry.series_id for entry in catalog)
        ids.update(rate.series_id for rate in board.rates)
        ids.update(rate.benchmark for rate in board.rates if rate.benchmark)
    settings = resolve_postgres_settings(
        load_warehouse_config(environment="dev").backends["postgres"]
    )
    input_path = args.output_dir / "input.jsonl.gz"
    digest = hashlib.sha256()
    count = 0
    with psycopg.connect(settings.dsn) as connection:
        connection.read_only = True
        connection.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        connection.execute("SET LOCAL statement_timeout='120s'")
        snapshot = connection.execute(
            "SELECT txid_current_snapshot()::text"
        ).fetchone()[0]
        with connection.cursor(
            name="terminal_snapshot", row_factory=psycopg.rows.dict_row
        ) as cursor:
            cursor.itersize = 10_000
            cursor.execute(
                "SELECT source, series_id, observation_date, value, realtime_start, "
                "is_missing, ingested_at FROM gold.fred_latest_observation "
                "WHERE series_id=ANY(%s) ORDER BY series_id, observation_date",
                (sorted(ids),),
            )
            with gzip.open(input_path, "wt") as handle:
                for row in cursor:
                    encoded = json.dumps(row, sort_keys=True, default=str) + "\n"
                    handle.write(encoded)
                    digest.update(encoded.encode())
                    count += 1
    input_path.chmod(0o600)
    report = {
        "baseline_ref": args.baseline_ref,
        "candidate_ref": args.candidate_ref,
        "configured_ids": len(ids),
        "input_rows": count,
        "input_sha256": digest.hexdigest(),
        "snapshot": snapshot,
        "as_of": args.as_of,
        "samples": [],
    }
    save(args.output_dir / "results.json", report)
    print(
        json.dumps({"event": "snapshot", "configured_ids": len(ids), "rows": count}),
        flush=True,
    )
    for repetition in range(args.repeats):
        sample = {}
        order = (
            ("baseline", "candidate")
            if repetition % 2 == 0
            else ("candidate", "baseline")
        )
        for label in order:
            output = args.output_dir / f"{label}_{repetition}.json"
            command = [
                sys.executable,
                str(Path(__file__).resolve()),
                "--worker",
                "--input",
                str(input_path),
                "--worker-output",
                str(output),
                "--as-of",
                args.as_of,
                "--output-dir",
                str(args.output_dir),
            ]
            subprocess.run(
                command,
                env=dict(
                    os.environ,
                    PYTHONPATH=str(sources[label] / "src"),
                    FRED_BENCHMARK_SOURCE=str(sources[label]),
                    FRED_NOTIFY_ON="never",
                ),
                check=True,
            )
            sample[label] = json.loads(output.read_text())
        for name, baseline in sample["baseline"].items():
            candidate = sample["candidate"][name]
            if (baseline["sha256"], baseline["rows"]) != (
                candidate["sha256"],
                candidate["rows"],
            ):
                raise AssertionError(f"Terminal output mismatch: {name}")
        report["samples"].append(sample)
        save(args.output_dir / "results.json", report)
        print(
            json.dumps(
                {
                    "repetition": repetition,
                    "seconds": {
                        label: {
                            name: round(value["seconds"], 4)
                            for name, value in measurements.items()
                        }
                        for label, measurements in sample.items()
                    },
                }
            ),
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--baseline-ref", default="69348e5")
    parser.add_argument("--candidate-ref", default="HEAD")
    parser.add_argument("--as-of", required=True)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--input", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--worker-output", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.output_dir = args.output_dir.resolve()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    worker(args) if args.worker else run(args)
