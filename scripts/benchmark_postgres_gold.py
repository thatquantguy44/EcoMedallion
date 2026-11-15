"""Compare Git revisions on disposable PostgreSQL copies of real histories.

The source connection is repeatable-read/read-only. Only UUID-owned databases
are initialized, mutated or removed. Secrets travel through the environment,
never command arguments or reports. No provider requests or notifications.
"""

import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import resource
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


def copy_snapshot(source_dsn, target_dsn, series_ids):
    result = {}
    with psycopg.connect(source_dsn) as source, psycopg.connect(target_dsn) as target:
        source.read_only = True
        source.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        source.execute("SET LOCAL statement_timeout='120s'")
        result["snapshot"] = source.execute(
            "SELECT txid_current_snapshot()::text"
        ).fetchone()[0]
        for schema, table, ids in (
            ("silver", "fred_observation", series_ids),
            ("meta", "fred_series", series_ids + ["SPY", "RSP"]),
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
        for workload in (
            ["prepare"]
            if args.prepare
            else ["upgrade", "unchanged", "append", "revision", "full"]
        ):
            mutate(warehouse, workload)
            collector = PerformanceCollector(output_dir=args.output_dir, detailed=True)
            with collector.activate():
                started = time.perf_counter()
                with span("gold", kind="stage"):
                    warehouse.build_gold(
                        full=workload in {"prepare", "full"},
                        benchmark_as_of=date.fromisoformat(args.as_of),
                    )
                elapsed = time.perf_counter() - started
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
            }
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
    databases = OwnedDatabases(
        psycopg.conninfo.make_conninfo(settings.dsn, dbname="postgres")
    )
    result = {
        "baseline_ref": args.baseline_ref,
        "candidate_ref": args.candidate_ref,
        "as_of": args.as_of,
        "series": SERIES,
        "samples": [],
    }
    sources = {}
    for label, ref in (
        ("baseline", args.baseline_ref),
        ("candidate", args.candidate_ref),
    ):
        sources[label] = args.output_dir / label
        export_source(ref, sources[label])

    def launch(label, database, output, prepare=False):
        env = dict(
            os.environ,
            PYTHONPATH=str((sources[label] / "src").resolve()),
            FRED_BENCHMARK_SOURCE=str((sources[label] / "src").resolve()),
            FRED_CODE_REVISION=args.baseline_ref
            if label == "baseline"
            else args.candidate_ref,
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
        result["snapshot"] = copy_snapshot(settings.dsn, databases.dsn(seed), SERIES)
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
        result["median_seconds"] = {
            label: {
                workload: statistics.median(
                    s[label]["workloads"][workload]["seconds"]
                    for s in result["samples"]
                )
                for workload in result["samples"][0][label]["workloads"]
            }
            for label in ("baseline", "candidate")
        }
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        save(args.output_dir / "results.json", result)
        print(json.dumps(result["median_seconds"]), flush=True)
    finally:
        databases.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--baseline-ref", default="54371e5")
    parser.add_argument("--candidate-ref", default="a7deae3")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--as-of", required=True)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--prepare", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--worker-output", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.output_dir = args.output_dir.resolve()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    worker(args) if args.worker else run(args)
