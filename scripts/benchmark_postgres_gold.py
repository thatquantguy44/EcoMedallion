"""Compare Git revisions on disposable PostgreSQL copies of real histories.

The source connection is repeatable-read/read-only. Only UUID-owned databases
are initialized, mutated or removed. Secrets travel through the environment,
never command arguments or reports. No provider requests or notifications.
"""

import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import re
import shutil
import statistics
import subprocess
import sys
import tarfile
import time
import uuid

import psycopg
from psycopg import sql

SERIES = [
    "CPIAUCSL",
    "PCEPI",
    "UNRATE",
    "INDPRO",
    "USREC",
    "DGS10",
    "DGS2",
    "DFF",
    "SOFR",
] + [
    f"{ticker}:{field}"
    for ticker in ("SPY", "RSP")
    for field in ("adjClose", "close", "divCash", "splitFactor")
]
EXCLUDED = {"build_watermark", "incremental_checkpoint"}
PREFIX = "fred_bench018_"
WORKLOADS = ("upgrade", "unchanged", "append", "revision", "full")
REVISION_PHASES = (
    "core_refresh",
    "calendar",
    "terminal_compute",
    "terminal_writes",
    "terminal_deletes",
    "terminal_reads",
    "downstream_refresh",
    "commit",
)


def resolve_revision(ref):
    return subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", ref + "^{commit}"],
        text=True,
        stderr=subprocess.DEVNULL,
    ).strip()


def load_cohort(path):
    values = list(SERIES) if path is None else json.loads(Path(path).read_text())
    if (
        not isinstance(values, list)
        or not values
        or len(values) > 256
        or any(
            not isinstance(v, str)
            or not v
            or len(v) > 300
            or v != v.strip()
            or any(c in v for c in ("\n", "\r", "\0"))
            for v in values
        )
        or len(set(values)) != len(values)
        or "DGS10" not in values
    ):
        raise ValueError("Cohort must contain unique nonempty IDs including DGS10")
    return values


def target_dsn(source_dsn, env_name):
    if env_name is None:
        return source_dsn
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", env_name) or not os.environ.get(
        env_name
    ):
        raise ValueError("Benchmark target must name a populated environment variable")
    return os.environ[env_name]


def reset_bootstrap_progress(warehouse):
    """Owned worker only: retain Gold data but force genuine checkpoint bootstrap."""
    warehouse.conn.execute("DELETE FROM gold_incremental_checkpoint")
    warehouse.conn.execute("DELETE FROM gold_build_watermark")
    warehouse.conn.commit()


def summarize_samples(samples, target_reduction_percent=50, max_regression_percent=10):
    """Output parity is mandatory; timings only certify the declared cohort."""
    if (
        not samples
        or not 0 <= target_reduction_percent < 100
        or not 0 <= max_regression_percent <= 100
    ):
        raise ValueError("Invalid benchmark samples or gate thresholds")
    timings = {
        label: {name: [] for name in WORKLOADS} for label in ("baseline", "candidate")
    }
    peaks = {label: [] for label in timings}
    for sample in samples:
        try:
            for label in timings:
                workloads = sample[label]["workloads"]
                if set(workloads) != set(WORKLOADS):
                    raise ValueError("Incomplete workload comparison")
                for name in WORKLOADS:
                    seconds = workloads[name]["seconds"]
                    if (
                        type(seconds) not in (int, float)
                        or not math.isfinite(seconds)
                        or seconds <= 0
                    ):
                        raise ValueError("Invalid workload duration")
                    timings[label][name].append(seconds)
                    outputs = workloads[name]["outputs"]
                    if not isinstance(outputs, dict) or any(
                        not isinstance(v, dict)
                        or type(v.get("rows")) is not int
                        or v["rows"] < 0
                        or not isinstance(v.get("sha256"), str)
                        or not re.fullmatch(r"[a-f0-9]{64}", v["sha256"])
                        for v in outputs.values()
                    ):
                        raise ValueError("Invalid Gold output evidence")
                    if (
                        not outputs
                        or outputs != sample["baseline"]["workloads"][name]["outputs"]
                    ):
                        raise ValueError("Gold output mismatch")
                peak = sample[label].get("worker_peak_rss_bytes")
                if type(peak) in (int, float) and math.isfinite(peak) and peak > 0:
                    peaks[label].append(peak)
        except (KeyError, TypeError) as exc:
            raise ValueError("Incomplete benchmark record") from exc
    medians = {
        label: {name: statistics.median(v) for name, v in values.items()}
        for label, values in timings.items()
    }
    reductions = {
        name: 100 * (1 - medians["candidate"][name] / medians["baseline"][name])
        for name in ("unchanged", "append", "revision")
    }
    full_regression = 100 * (
        medians["candidate"]["full"] / medians["baseline"]["full"] - 1
    )
    rss_regression = (
        100
        * (
            statistics.median(peaks["candidate"]) / statistics.median(peaks["baseline"])
            - 1
        )
        if all(len(v) == len(samples) for v in peaks.values())
        else None
    )
    return {
        "sample_count": len(samples),
        "basis": "declared_cohort_not_production_verification",
        "median_seconds": medians,
        "ranges_seconds": {
            label: {name: [min(v), max(v)] for name, v in values.items()}
            for label, values in timings.items()
        },
        "routine_reduction_percent": reductions,
        "full_regression_percent": full_regression,
        "rss_regression_percent": rss_regression,
        "targets_passed": len(samples) >= 3
        and all(v >= target_reduction_percent for v in reductions.values())
        and full_regression <= max_regression_percent
        and rss_regression is not None
        and rss_regression <= max_regression_percent,
    }


def revision_attribution(profile):
    """Return an exclusive historical-revision timing breakdown.

    The collector records nested spans. Summing every span double-counts work,
    so this report attributes only the direct children of the outer ``gold``
    span. It fails closed when detail was truncated or those child durations
    overlap, keeping the evidence suitable for a measured follow-up.
    """

    if not isinstance(profile, dict) or profile.get("span_samples_truncated"):
        raise ValueError("Revision profile is missing or truncated")
    spans = profile.get("spans")
    if not isinstance(spans, list):
        raise ValueError("Revision profile has no span samples")
    finished = [
        item
        for item in spans
        if isinstance(item, dict) and item.get("event") == "span_finished"
    ]
    roots = [
        item
        for item in finished
        if item.get("name") == "gold" and item.get("parent_span_id") is None
    ]
    if len(roots) != 1 or not isinstance(roots[0].get("span_id"), str):
        raise ValueError("Revision profile requires exactly one Gold root span")
    root = roots[0]
    root_seconds = root.get("duration_seconds")
    if (
        type(root_seconds) not in (int, float)
        or not math.isfinite(root_seconds)
        or root_seconds <= 0
    ):
        raise ValueError("Revision profile has an invalid Gold duration")
    children = [
        item for item in finished if item.get("parent_span_id") == root["span_id"]
    ]
    phases = {name: 0.0 for name in REVISION_PHASES}
    writes = []
    for item in children:
        seconds = item.get("duration_seconds")
        if (
            type(seconds) not in (int, float)
            or not math.isfinite(seconds)
            or seconds < 0
        ):
            raise ValueError("Revision profile has an invalid child duration")
        name = item.get("name")
        attributes = item.get("attributes")
        attributes = attributes if isinstance(attributes, dict) else {}
        if name in {"gold.core_change_detection", "gold.core_features"} or (
            isinstance(name, str) and name.startswith(("gold.latest_", "gold.core_"))
        ):
            phase = "core_refresh"
        elif isinstance(name, str) and name.startswith(
            ("gold.calendar_", "gold.market_calendar")
        ):
            phase = "calendar"
        elif name == "gold.compute_parallel_total":
            phase = "terminal_compute"
        elif (
            name in {"warehouse.write", "warehouse.write_frame"}
            and isinstance(attributes.get("table"), str)
            and attributes["table"].startswith("gold_")
        ):
            phase = "terminal_writes"
            rows = attributes.get("rows_written", 0)
            if type(rows) is not int or rows < 0:
                raise ValueError("Revision profile has an invalid direct write count")
            writes.append(
                {
                    "table": attributes["table"],
                    "seconds": seconds,
                    "rows_written": rows,
                }
            )
        elif name == "gold.sql_delete":
            phase = "terminal_deletes"
        elif name == "gold.sql_select":
            phase = "terminal_reads"
        elif name == "warehouse.commit":
            phase = "commit"
        else:
            phase = "downstream_refresh"
        phases[phase] += seconds
    accounted_seconds = sum(phases.values())
    if accounted_seconds > root_seconds + 1e-9:
        raise ValueError("Revision profile has overlapping direct child spans")
    return {
        "wall_seconds": root_seconds,
        "accounted_seconds": accounted_seconds,
        "unattributed_seconds": root_seconds - accounted_seconds,
        "phases": phases,
        "direct_writes": sorted(
            writes, key=lambda item: (-item["seconds"], item["table"])
        ),
    }


def save(path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n")
    path.chmod(0o600)


class OwnedDatabases:
    def __init__(self, admin_dsn):
        self.admin_dsn = admin_dsn
        self.prefix = PREFIX + uuid.uuid4().hex[:12] + "_"
        self.names = set()

    def create(self, suffix, template=None):
        name = self.prefix + suffix
        if template is not None and template not in self.names:
            raise ValueError("Only an owned template can be cloned")
        statement = sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name))
        if template:
            statement += sql.SQL(" TEMPLATE {}").format(sql.Identifier(template))
        with psycopg.connect(self.admin_dsn, autocommit=True) as connection:
            connection.execute(statement)
        self.names.add(name)
        return name

    def dsn(self, name):
        if name not in self.names:
            raise ValueError("Database is not owned by this run")
        return psycopg.conninfo.make_conninfo(self.admin_dsn, dbname=name)

    def drop(self, name):
        if name not in self.names:
            raise ValueError("Refusing to drop an unowned database")
        with psycopg.connect(self.admin_dsn, autocommit=True) as connection:
            connection.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )
        self.names.remove(name)

    def close(self):
        for name in list(self.names):
            self.drop(name)


def copy_snapshot(source_dsn, target_dsn, series_ids, max_rows=1_000_000):
    result = {}
    with psycopg.connect(source_dsn) as source, psycopg.connect(target_dsn) as target:
        source.read_only = True
        source.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        source.execute("SET LOCAL statement_timeout='120s'")
        result["snapshot"] = source.execute(
            "SELECT txid_current_snapshot()::text"
        ).fetchone()[0]
        rows = source.execute(
            "SELECT COUNT(*) FROM silver.fred_observation WHERE series_id=ANY(%s)",
            (series_ids,),
        ).fetchone()[0]
        if rows > max_rows:
            raise ValueError("Source cohort exceeds the bounded benchmark row limit")
        for schema, table, ids in (
            ("silver", "fred_observation", series_ids),
            (
                "meta",
                "fred_series",
                sorted(
                    set(series_ids)
                    | {s.partition(":")[0] for s in series_ids}
                    | {"SPY", "RSP"}
                ),
            ),
        ):
            columns = [
                row[0]
                for row in target.execute(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                    (schema, table),
                )
            ]
            identifiers = sql.SQL(",").join(map(sql.Identifier, columns))
            relation = sql.Identifier(schema, table)
            selection = sql.SQL(
                "SELECT {} FROM {} WHERE series_id=ANY(%s) ORDER BY series_id"
            ).format(identifiers, relation)
            count = 0
            with source.cursor().copy(
                sql.SQL("COPY ({}) TO STDOUT (FORMAT BINARY)").format(selection), (ids,)
            ) as reader:
                with target.cursor().copy(
                    sql.SQL("COPY {} ({}) FROM STDIN (FORMAT BINARY)").format(
                        relation, identifiers
                    )
                ) as writer:
                    for block in reader:
                        writer.write(block)
            count = target.execute(
                sql.SQL("SELECT count(*) FROM {}").format(relation)
            ).fetchone()[0]
            result[f"{schema}.{table}"] = count
            target.execute(sql.SQL("ANALYZE {}").format(relation))
        result["captured_series_rows"] = dict(
            target.execute(
                "SELECT series_id, COUNT(*) FROM silver.fred_observation GROUP BY series_id ORDER BY series_id"
            ).fetchall()
        )
    return result


def output_hashes(connection):
    """Stream sorted COPY text; escaped field newlines cannot split records."""

    def metadata_query(query, params=()):
        with connection.cursor(row_factory=psycopg.rows.tuple_row) as cursor:
            return cursor.execute(query, params).fetchall()

    result = {}
    tables = metadata_query(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='gold' AND table_type='BASE TABLE' ORDER BY table_name"
    )
    for (table,) in tables:
        if table in EXCLUDED:
            continue
        columns = [
            r[0]
            for r in metadata_query(
                "SELECT column_name FROM information_schema.columns WHERE table_schema='gold' AND table_name=%s ORDER BY ordinal_position",
                (table,),
            )
        ]
        query = sql.SQL("COPY (SELECT * FROM {} ORDER BY {}) TO STDOUT").format(
            sql.Identifier("gold", table),
            sql.SQL(",").join(map(sql.Identifier, columns)),
        )
        digest, count = hashlib.sha256(), 0
        with connection.cursor().copy(query) as copy:
            for block in copy:
                value = bytes(block)
                digest.update(value)
                count += value.count(b"\n")
        result[table] = {"rows": count, "sha256": digest.hexdigest()}
    connection.commit()
    return result


def mutate(warehouse, workload):
    if workload not in {"append", "revision"}:
        return
    row = warehouse.query(
        "SELECT * FROM silver_fred_observation WHERE series_id='DGS10' AND value IS NOT NULL "
        "ORDER BY observation_date "
        + ("DESC" if workload == "append" else "ASC")
        + ", realtime_start DESC LIMIT 1"
    )[0]
    latest = warehouse.query(
        "SELECT MAX(ingested_at) AS stamp, MAX(observation_date) AS day FROM silver_fred_observation"
    )[0]
    row["ingested_at"] = (
        datetime.fromisoformat(latest["stamp"]) + timedelta(seconds=1)
    ).isoformat()
    if workload == "append":
        row["observation_date"] = (
            date.fromisoformat(latest["day"]) + timedelta(days=1)
        ).isoformat()
    row["value"] += 0.001
    row["raw_value"] = str(row["value"])
    row["row_hash"] = hashlib.sha256(f"{workload}:{row['value']}".encode()).hexdigest()
    warehouse.merge_silver([row])


def worker(args):
    import fred_pipeline
    from fred_pipeline.config import Environment, PipelineConfig
    from fred_pipeline.io.postgres_store import PostgresWarehouse
    from fred_pipeline.performance import PerformanceCollector, span

    if (
        not Path(fred_pipeline.__file__)
        .resolve()
        .is_relative_to(Path(os.environ["FRED_BENCHMARK_SOURCE"]).resolve())
    ):
        raise RuntimeError("Worker imported a different source revision")

    dsn = os.environ["FRED_BENCHMARK_DSN"]
    if not psycopg.conninfo.conninfo_to_dict(dsn).get("dbname", "").startswith(PREFIX):
        raise ValueError("Worker requires an owned benchmark database")
    started = time.perf_counter()
    warehouse = PostgresWarehouse(
        PipelineConfig(environment=Environment.TEST, fred_api_key="benchmark"), dsn=dsn
    )
    report = {"initialization_seconds": time.perf_counter() - started, "workloads": {}}
    try:
        if not args.prepare:
            reset_bootstrap_progress(warehouse)
            report["bootstrap_checkpoints_cleared"] = True
        for workload in ["prepare"] if args.prepare else WORKLOADS:
            mutate(warehouse, workload)
            collector = PerformanceCollector(output_dir=args.output_dir, detailed=True)
            sql_profile = args.revision_attribution and workload == "revision"
            old_sql_profile = os.environ.get("FRED_GOLD_SQL_PROFILE")
            if sql_profile:
                os.environ["FRED_GOLD_SQL_PROFILE"] = "1"
            try:
                with collector.activate():
                    started = time.perf_counter()
                    with span("gold", kind="stage"):
                        warehouse.build_gold(
                            full=workload in {"prepare", "full"},
                            benchmark_as_of=date.fromisoformat(args.as_of),
                        )
                    elapsed = time.perf_counter() - started
            finally:
                if sql_profile:
                    if old_sql_profile is None:
                        os.environ.pop("FRED_GOLD_SQL_PROFILE", None)
                    else:
                        os.environ["FRED_GOLD_SQL_PROFILE"] = old_sql_profile
            profile = collector.finish("success")
            report["workloads"][workload] = {
                "seconds": elapsed,
                "profile": collector.run_id,
                "gold_stages": {
                    a["name"]: a["worker_seconds"]
                    for a in profile["aggregates"]
                    if a["name"].startswith("gold")
                },
                "outputs": output_hashes(warehouse._pg_conn),
                "core_diagnostics": [
                    {"name": s["name"], "attributes": s["attributes"]}
                    for s in profile["spans"]
                    if s["name"]
                    in {
                        "gold.core_change_detection",
                        "gold.core_resume_plan",
                        "gold.core_resume_fallback",
                    }
                ],
                "diagnostic_samples_truncated": profile["span_samples_truncated"],
            }
            if workload == "revision":
                report["workloads"][workload]["attribution"] = revision_attribution(
                    profile
                )
                report["workloads"][workload]["sql_profile_enabled"] = any(
                    item.get("name", "").startswith("gold.sql_")
                    for item in profile["spans"]
                    if isinstance(item, dict)
                )
            save(args.worker_output, report)
            print(
                json.dumps({"workload": workload, "seconds": round(elapsed, 3)}),
                flush=True,
            )
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        report["worker_peak_rss_bytes"] = (
            rss if sys.platform == "darwin" else rss * 1024
        )
        save(args.worker_output, report)
    finally:
        warehouse.close()


def export_source(ref, target):
    target.mkdir()
    process = subprocess.Popen(
        ["git", "archive", "--format=tar", ref, "src", "config"], stdout=subprocess.PIPE
    )
    with tarfile.open(fileobj=process.stdout, mode="r|") as archive:
        archive.extractall(target, filter="data")
    if process.wait():
        raise RuntimeError("Source export failed")


def run(args):
    from fred_pipeline.io.postgres_config import resolve_postgres_settings
    from fred_pipeline.io.warehouse_factory import load_warehouse_config

    args.output_dir.mkdir(parents=True)
    args.output_dir.chmod(0o700)
    if shutil.disk_usage(args.output_dir).free < 8 * 1024**3:
        raise RuntimeError("At least 8 GiB scratch space is required")
    settings = resolve_postgres_settings(
        load_warehouse_config(environment="dev").backends["postgres"]
    )
    series = load_cohort(args.series_file)
    commits = {
        label: resolve_revision(ref)
        for label, ref in (
            ("baseline", args.baseline_ref),
            ("candidate", args.candidate_ref),
        )
    }
    source_dsn = os.environ.get("FRED_BENCHMARK_SOURCE_DSN") or settings.dsn
    destination_dsn = target_dsn(settings.dsn, args.target_dsn_env)
    databases = OwnedDatabases(
        psycopg.conninfo.make_conninfo(destination_dsn, dbname="postgres")
    )
    result = {
        "baseline_ref": args.baseline_ref,
        "candidate_ref": args.candidate_ref,
        "baseline_commit": commits["baseline"],
        "candidate_commit": commits["candidate"],
        "as_of": args.as_of,
        "series": series,
        "target_configured_separately": args.target_dsn_env is not None,
        "scope": "bounded_declared_cohort",
        "samples": [],
    }
    sources = {}
    for label, ref in (
        ("baseline", args.baseline_ref),
        ("candidate", args.candidate_ref),
    ):
        sources[label] = args.output_dir / label
        export_source(commits[label], sources[label])

    def launch(label, database, output, prepare=False):
        env = dict(
            os.environ,
            PYTHONPATH=str((sources[label] / "src").resolve()),
            FRED_BENCHMARK_SOURCE=str((sources[label] / "src").resolve()),
            FRED_CODE_REVISION=commits[label],
            FRED_BENCHMARK_DSN=databases.dsn(database),
            FRED_NOTIFY_ON="never",
        )
        command = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--worker",
            "--worker-output",
            str(output),
            "--output-dir",
            str(args.output_dir),
            "--as-of",
            args.as_of,
        ]
        if prepare:
            command.append("--prepare")
        if args.revision_attribution:
            command.append("--revision-attribution")
        print(
            json.dumps(
                {"event": "worker_started", "label": label, "output": output.name}
            ),
            flush=True,
        )
        with output.with_suffix(".log").open("w") as log:
            output.with_suffix(".log").chmod(0o600)
            code = subprocess.call(
                command, env=env, stdout=log, stderr=subprocess.STDOUT
            )
        if code:
            raise RuntimeError(
                f"Benchmark worker failed; inspect protected {output.name} log"
            )
        return json.loads(output.read_text())

    try:
        seed = databases.create("seed")
        # Initialize legacy schema, copy one consistent read-only source snapshot,
        # then populate legacy Gold to include upgrade index costs in clones.
        subprocess.run(
            [
                sys.executable,
                "-c",
                "from fred_pipeline.config import PipelineConfig; from fred_pipeline.io.postgres_store import PostgresWarehouse; import os; PostgresWarehouse(PipelineConfig(),dsn=os.environ['FRED_BENCHMARK_DSN']).close()",
            ],
            env=dict(
                os.environ,
                PYTHONPATH=str((sources["baseline"] / "src").resolve()),
                FRED_BENCHMARK_DSN=databases.dsn(seed),
            ),
            check=True,
        )
        result["snapshot"] = copy_snapshot(source_dsn, databases.dsn(seed), series)
        save(args.output_dir / "results.json", result)
        result["seed_preparation"] = launch(
            "baseline", seed, args.output_dir / "seed.json", prepare=True
        )
        for repeat in range(args.repeats):
            sample = {}
            for label in (
                ("baseline", "candidate")
                if repeat % 2 == 0
                else ("candidate", "baseline")
            ):
                name = databases.create(f"{label}_{repeat}", template=seed)
                try:
                    sample[label] = launch(
                        label, name, args.output_dir / f"{label}_{repeat}.json"
                    )
                finally:
                    databases.drop(name)
            for workload in sample["baseline"]["workloads"]:
                if (
                    sample["baseline"]["workloads"][workload]["outputs"]
                    != sample["candidate"]["workloads"][workload]["outputs"]
                ):
                    raise AssertionError(f"Output mismatch in {workload}")
            result["samples"].append(sample)
            save(args.output_dir / "results.json", result)
        result["performance_gate"] = summarize_samples(
            result["samples"],
            args.target_reduction_percent,
            args.max_regression_percent,
        )
        result["median_seconds"] = result["performance_gate"]["median_seconds"]
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        save(args.output_dir / "results.json", result)
        print(json.dumps(result["median_seconds"]), flush=True)
        if (
            args.require_performance_targets
            and not result["performance_gate"]["targets_passed"]
        ):
            raise RuntimeError(
                "Cohort performance targets were not met; inspect results.json"
            )
    finally:
        databases.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--baseline-ref", default="54371e5")
    parser.add_argument("--candidate-ref", default="a7deae3")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--as-of", required=True)
    parser.add_argument(
        "--series-file",
        type=Path,
        help="JSON list of IDs, including DGS10; defaults to the established cohort",
    )
    parser.add_argument(
        "--target-dsn-env",
        help="Protected environment variable for the disposable target; source remains read-only",
    )
    parser.add_argument("--target-reduction-percent", type=float, default=50)
    parser.add_argument("--max-regression-percent", type=float, default=10)
    parser.add_argument(
        "--require-performance-targets",
        action="store_true",
        help="Fail unless at least three paired trials meet every cohort timing/RSS target",
    )
    parser.add_argument(
        "--revision-attribution",
        action="store_true",
        help=(
            "Capture sanitized SQL-operation spans for the revision workload; "
            "use for diagnosis, not timing acceptance."
        ),
    )
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--prepare", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--worker-output", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.output_dir = args.output_dir.resolve()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    if (
        not 0 <= args.target_reduction_percent < 100
        or not 0 <= args.max_regression_percent <= 100
        or (args.require_performance_targets and args.repeats < 3)
    ):
        parser.error(
            "Timing gates require valid percentages and at least three repeats"
        )
    try:
        date.fromisoformat(args.as_of)
    except ValueError:
        parser.error("as-of must be an ISO date")
    worker(args) if args.worker else run(args)
