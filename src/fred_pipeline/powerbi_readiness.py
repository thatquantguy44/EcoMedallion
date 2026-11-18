"""Read-only report contracts and safe SQL readiness evidence (no Dagster)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from fred_pipeline.powerbi_parquet import EXPORTS, columns


@dataclass(frozen=True)
class TableContract:
    keys: tuple[str, ...]
    date_column: str
    groups: tuple[str, ...] = ()
    calendar: bool = False


CONTRACTS = {
    "DimDate": TableContract(("date",), "date", calendar=True),
    "DimFedwire": TableContract(("calendar_date",), "calendar_date", calendar=True),
    "FactFundingTape": TableContract(
        ("metric_name", "observation_date"), "observation_date", ("metric_name",)
    ),
    "FactFundingStress": TableContract(("observation_date",), "observation_date"),
    "FactCredit": TableContract(
        ("instrument", "observation_date"), "observation_date", ("instrument",)
    ),
    "FactCurveSpread": TableContract(
        ("spread_name", "observation_date"), "observation_date", ("spread_name",)
    ),
    "FactRegime": TableContract(("observation_date",), "observation_date"),
    "FactBenchmark": TableContract(("series_id",), "latest_date", ("series_id",)),
    "FactMoneyMarket": TableContract(
        ("instrument_id",), "observation_date", ("instrument_id",)
    ),
    "FactEquityReturns": TableContract(
        ("ticker", "observation_date"), "observation_date", ("ticker",)
    ),
    "FactEquityVol": TableContract(
        ("ticker", "observation_date", "window"),
        "observation_date",
        ("ticker", "window"),
    ),
    "FactETFConstituents": TableContract(
        ("index_etf", "constituent", "observation_date"),
        "observation_date",
        ("index_etf",),
    ),
    "FactEquityFactors": TableContract(
        ("ticker", "observation_date", "window", "factor"),
        "observation_date",
        ("ticker", "window", "factor"),
    ),
    "FactFactorImplied": TableContract(
        ("ticker", "observation_date", "window"),
        "observation_date",
        ("ticker", "window"),
    ),
    "FactVolGap": TableContract(
        ("observation_date", "realized_window_sessions"),
        "observation_date",
        ("realized_window_sessions",),
    ),
    "FactRecessionProb": TableContract(("observation_date",), "observation_date"),
    "FactSeriesCorrelation": TableContract(
        (
            "series_a",
            "series_b",
            "transform_a",
            "transform_b",
            "window",
            "observation_date",
        ),
        "observation_date",
        ("series_a", "series_b", "transform_a", "transform_b", "window"),
    ),
    "FactCrossSeriesRevised": TableContract(
        ("feature_name", "observation_date"), "observation_date", ("feature_name",)
    ),
    "FactCrossSeriesPIT": TableContract(
        ("feature_name", "observation_date", "basis"),
        "observation_date",
        ("feature_name", "basis"),
    ),
    "AuditRun": TableContract(("run_id",), "started_at"),
    "SeriesRun": TableContract(("run_id", "series_id"), "ended_at"),
    "SeriesStaleness": TableContract(
        ("source", "series_id"), "checked_at", ("source", "series_id")
    ),
}


def compatible_type(kind: str, oid: int) -> bool:
    text = {18, 19, 25, 1042, 1043}
    number = {20, 21, 23, 700, 701, 1700}
    return (
        oid
        in {
            "str": text | number | {16, 1082, 1114, 1184, 2950},
            "date": text | {1082, 1114, 1184},
            "bool": text | {16, 20, 21, 23},
            "int": text | number,
            "float": text | number,
        }[kind]
    )


def load_policy(path: Path | None = None) -> dict:
    path = path or Path(
        os.environ.get("FRED_POWERBI_READINESS_CONFIG", "config/powerbi_readiness.yml")
    )
    data = yaml.safe_load(path.read_text())
    if (
        not isinstance(data, dict)
        or set(data)
        - {"version", "timezone", "statement_timeout_seconds", "defaults", "tables"}
        or type(data.get("version")) is not int
        or data.get("version") != 1
    ):
        raise ValueError("Invalid readiness policy")
    ZoneInfo(data.get("timezone", "America/New_York"))
    timeout = data.get("statement_timeout_seconds", 120)
    if type(timeout) is not int or not 1 <= timeout <= 600:
        raise ValueError("Invalid readiness timeout")
    overrides = data.get("tables", {})
    if not isinstance(overrides, dict) or set(overrides) - CONTRACTS.keys():
        raise ValueError("Unknown readiness table")
    if not isinstance(data.get("defaults", {}), dict) or any(
        not isinstance(v, dict) for v in overrides.values()
    ):
        raise ValueError("Readiness defaults and table options must be mappings")
    defaults = {
        "min_rows": 1,
        "max_age_days": 7,
        "future_tolerance_days": 1,
        "require_all_groups": False,
        **data.get("defaults", {}),
    }
    tables = {}
    for name in CONTRACTS:
        options = {**defaults, **overrides.get(name, {})}
        if set(options) - {
            "min_rows",
            "max_rows",
            "max_age_days",
            "future_tolerance_days",
            "require_all_groups",
        }:
            raise ValueError("Unknown readiness option")
        for key in ("min_rows", "max_rows", "max_age_days", "future_tolerance_days"):
            if key in options and (type(options[key]) is not int or options[key] < 0):
                raise ValueError("Readiness bounds must be nonnegative integers")
        if (
            options.get("max_rows", options["min_rows"]) < options["min_rows"]
            or type(options["require_all_groups"]) is not bool
        ):
            raise ValueError("Invalid readiness bounds")
        tables[name] = options
    return {
        "version": 1,
        "timezone": data.get("timezone", "America/New_York"),
        "statement_timeout_seconds": timeout,
        "tables": tables,
    }


def reference_date(policy: dict, as_of: date | None = None) -> date:
    return as_of or datetime.now(ZoneInfo(policy["timezone"])).date()


def table_error(name: str, error_type: str) -> dict:
    return {
        "table": name,
        "status": "fail",
        "ready": False,
        "stats": None,
        "error_type": error_type,
        "checks": [
            {"check": "query_or_schema", "status": "fail", "detail": error_type}
        ],
    }


def evaluate_table(name: str, stats: dict, policy: dict, as_of: date) -> dict:
    checks = []

    def check(key, ok, detail, warning=False):
        checks.append(
            {
                "check": key,
                "status": "pass" if ok else ("warn" if warning else "fail"),
                "detail": detail,
            }
        )

    rows = stats["rows"]
    check(
        "row_count",
        policy.get("min_rows", 1) <= rows <= policy.get("max_rows", float("inf")),
        str(rows),
    )
    check(
        "duplicate_keys",
        stats["duplicate_groups"] == 0,
        f"{stats['duplicate_groups']} groups; {stats['duplicate_rows']} excess rows",
    )
    check("null_keys", stats["null_key_rows"] == 0, str(stats["null_key_rows"]))
    minimum = (
        date.fromisoformat(str(stats["min_date"])[:10])
        if stats.get("min_date")
        else None
    )
    maximum = (
        date.fromisoformat(str(stats["max_date"])[:10])
        if stats.get("max_date")
        else None
    )
    if CONTRACTS[name].calendar:
        check(
            "calendar_coverage",
            bool(
                minimum
                and maximum
                and minimum <= as_of <= maximum
                and stats.get("as_of_rows") == 1
            ),
            f"{minimum} through {maximum}",
        )
    else:
        age = (as_of - maximum).days if maximum else None
        check(
            "freshness",
            age is not None and age <= policy.get("max_age_days", 7),
            f"latest {maximum}; age {age} days",
        )
        check(
            "future_dates",
            maximum is None
            or maximum
            <= as_of + timedelta(days=policy.get("future_tolerance_days", 1)),
            str(maximum),
        )
        check(
            "entity_freshness",
            stats.get("stale_groups", 0) == 0,
            f"{stats.get('stale_groups', 0)} stale of {stats.get('group_count', 0)} groups",
            warning=not policy.get("require_all_groups", False),
        )
    statuses = {c["status"] for c in checks}
    return {
        "table": name,
        "key": list(CONTRACTS[name].keys),
        "ready": "fail" not in statuses,
        "status": "fail"
        if "fail" in statuses
        else ("warn" if "warn" in statuses else "pass"),
        "stats": stats,
        "checks": checks,
        "policy": policy,
    }


def _row(cursor) -> dict:
    row = cursor.fetchone()
    return (
        row
        if isinstance(row, dict)
        else dict(zip((c.name for c in cursor.description), row))
    )


def postgres_fingerprint(connection) -> str:
    row = _row(
        connection.execute(
            "SELECT current_database() AS db, inet_server_addr()::text AS address, inet_server_port() AS port"
        )
    )
    row["endpoint_host"] = connection.info.host
    row["endpoint_port"] = connection.info.port
    return hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()


class ReadOnlyIdentityError(ValueError):
    pass


def check_identity(connection, expected_fingerprint: str | None = None) -> dict:
    row = _row(
        connection.execute("""SELECT current_user AS role,
        current_setting('transaction_read_only') AS read_only,
        rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls
        FROM pg_roles WHERE rolname=current_user""")
    )
    if row["read_only"] != "on" or any(
        row[k]
        for k in (
            "rolsuper",
            "rolcreatedb",
            "rolcreaterole",
            "rolreplication",
            "rolbypassrls",
        )
    ):
        raise ReadOnlyIdentityError("A non-elevated read-only connection is required")
    writes = _row(
        connection.execute("""SELECT COUNT(*) AS n FROM pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE c.relkind IN ('r','p','v','m','f') AND n.nspname NOT LIKE 'pg_%'
        AND n.nspname<>'information_schema' AND (
        has_table_privilege(c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
        OR has_any_column_privilege(c.oid,'INSERT,UPDATE,REFERENCES'))""")
    )["n"]
    if writes:
        raise ReadOnlyIdentityError("Export role has write privileges")
    creates = _row(
        connection.execute("""SELECT COUNT(*) AS n FROM pg_namespace
        WHERE nspname NOT LIKE 'pg_%' AND nspname<>'information_schema'
        AND has_schema_privilege(oid,'CREATE')""")
    )["n"]
    if creates:
        raise ReadOnlyIdentityError("Export role has schema creation privileges")
    fingerprint = postgres_fingerprint(connection)
    if expected_fingerprint and fingerprint != expected_fingerprint:
        raise ReadOnlyIdentityError("Gold and export database fingerprints differ")
    return {"role": row["role"], "fingerprint": fingerprint, "read_only": True}


def inspect_table(connection, name: str, options: dict, as_of: date) -> dict:
    from psycopg import sql

    schema, table, spec = EXPORTS[name]
    fields = dict(columns(spec))
    contract = CONTRACTS[name]
    relation = sql.Identifier(schema, table)
    where = (
        sql.SQL(" WHERE calendar_name='FEDWIRE'")
        if name == "DimFedwire"
        else sql.SQL("")
    )
    projected = sql.SQL(", ").join(sql.Identifier(c) for c in fields)
    description = connection.execute(
        sql.SQL("SELECT {} FROM {}{} LIMIT 0").format(projected, relation, where)
    ).description
    if [c.name for c in description] != list(fields) or any(
        not compatible_type(fields[c.name], c.type_code) for c in description
    ):
        raise ValueError("Unsupported projected schema")

    def normalized(key):
        kind = fields[key]
        source_type = next(c.type_code for c in description if c.name == key)
        if kind == "int" and source_type in (700, 701, 1700):
            # Match Python int(value) in Parquet conversion; PostgreSQL's
            # direct numeric-to-bigint cast rounds instead of truncating.
            return sql.SQL("trunc({}::numeric)::bigint").format(sql.Identifier(key))
        typ = "date" if kind == "date" else ("bigint" if kind == "int" else "text")
        return sql.SQL("{}::{}").format(sql.Identifier(key), sql.SQL(typ))

    keys = sql.SQL(", ").join(
        sql.SQL("{} AS {}").format(normalized(k), sql.Identifier(k))
        for k in contract.keys
    )
    positions = sql.SQL(", ").join(
        sql.SQL(str(i + 1)) for i in range(len(contract.keys))
    )
    missing = sql.SQL(" OR ").join(
        sql.SQL("{} IS NULL OR btrim({}::text)=''").format(
            sql.Identifier(k), sql.Identifier(k)
        )
        for k in contract.keys
    )
    grouped = sql.SQL("SELECT {},COUNT(*) AS n FROM {}{} GROUP BY {}").format(
        keys, relation, where, positions
    )
    counts = _row(
        connection.execute(
            sql.SQL("""WITH grouped AS ({}) SELECT
        COALESCE(SUM(n),0)::bigint AS rows,
        COUNT(*) FILTER (WHERE n>1) AS duplicate_groups,
        COALESCE(SUM(n-1) FILTER (WHERE n>1),0)::bigint AS duplicate_rows,
        COALESCE(SUM(n) FILTER (WHERE {}),0)::bigint AS null_key_rows
        FROM grouped""").format(grouped, missing)
        )
    )
    if counts["duplicate_groups"] or counts["null_key_rows"]:
        cursor = connection.execute(
            sql.SQL("SELECT * FROM ({}) g WHERE n>1 OR {} LIMIT 5").format(
                grouped, missing
            )
        )
        counts["key_samples"] = [
            dict(zip((c.name for c in cursor.description), r))
            if not isinstance(r, dict)
            else r
            for r in cursor.fetchall()
        ]
    groupfields = sql.SQL(", ").join(sql.Identifier(k) for k in contract.groups)
    prefix = sql.SQL("{}, ").format(groupfields) if contract.groups else sql.SQL("")
    suffix = (
        sql.SQL(" GROUP BY {}").format(groupfields) if contract.groups else sql.SQL("")
    )
    dates = sql.SQL(
        "SELECT {}MIN({}::date) AS earliest,MAX({}::date) AS latest FROM {}{}{}"
    ).format(
        prefix,
        sql.Identifier(contract.date_column),
        sql.Identifier(contract.date_column),
        relation,
        where,
        suffix,
    )
    lower = as_of - timedelta(days=options["max_age_days"])
    upper = as_of + timedelta(days=options["future_tolerance_days"])
    counts.update(
        _row(
            connection.execute(
                sql.SQL("""WITH dated AS ({}) SELECT
        MIN(earliest) AS min_date,MAX(latest) AS max_date,COUNT(*) AS group_count,
        COUNT(*) FILTER (WHERE latest IS NULL OR latest<%s) AS stale_groups,
        COUNT(*) FILTER (WHERE latest>%s) AS future_groups,
        (SELECT COALESCE(json_agg(sample),'[]'::json) FROM
          (SELECT * FROM dated WHERE latest IS NULL OR latest<%s ORDER BY latest NULLS FIRST LIMIT 5) sample) AS stale_samples
        FROM dated""").format(dates),
                (lower, upper, lower),
            )
        )
    )
    if contract.calendar:
        condition = sql.SQL(" AND ") if name == "DimFedwire" else sql.SQL(" WHERE ")
        counts["as_of_rows"] = _row(
            connection.execute(
                sql.SQL("SELECT COUNT(*) AS n FROM {}{}{}{}::date=%s").format(
                    relation, where, condition, sql.Identifier(contract.date_column)
                ),
                (as_of,),
            )
        )["n"]
    counts = json.loads(json.dumps(counts, default=str))
    return evaluate_table(name, counts, options, as_of)


def report_result(report_id: str, tables: dict, identity: dict, as_of: date) -> dict:
    from fred_pipeline.powerbi_reports import REPORTS

    selected = {n: tables[n] for n in REPORTS[report_id]}
    ready = all(t["ready"] for t in selected.values())
    warning = any(t["status"] == "warn" for t in selected.values())
    return {
        "report_id": report_id,
        "ready": ready,
        "status": "fail" if not ready else ("warn" if warning else "pass"),
        "as_of": as_of.isoformat(),
        "identity": identity,
        "tables": selected,
    }


def validate_connection(
    connection,
    report_id: str,
    policy: dict,
    as_of: date | None = None,
    expected_fingerprint: str | None = None,
) -> dict:
    from fred_pipeline.powerbi_reports import REPORTS

    as_of = reference_date(policy, as_of)
    identity = check_identity(connection, expected_fingerprint)
    connection.execute(
        "SELECT set_config('statement_timeout',%s,true)",
        (str(policy["statement_timeout_seconds"] * 1000),),
    )
    tables = {}
    for name in REPORTS[report_id]:
        try:
            with connection.transaction():
                tables[name] = inspect_table(
                    connection, name, policy["tables"][name], as_of
                )
        except Exception as exc:
            tables[name] = table_error(name, type(exc).__name__)
    return report_result(report_id, tables, identity, as_of)


def audit_reports(
    policy: dict, as_of: date | None = None, expected_fingerprint: str | None = None
) -> dict:
    import psycopg
    from fred_pipeline.powerbi_reports import REPORTS, load_settings

    as_of = reference_date(policy, as_of)
    results = {}
    groups = {}
    for report_id in REPORTS:
        try:
            config = load_settings(report_id)
            dsn = os.environ.get(config.dsn_env)
            if not dsn:
                raise ValueError("Export DSN is missing")
            groups.setdefault(dsn, []).append(report_id)
        except Exception as exc:
            results[report_id] = report_result(
                report_id,
                {n: table_error(n, type(exc).__name__) for n in REPORTS[report_id]},
                {},
                as_of,
            )
    for dsn, reports in groups.items():
        tables = {}
        try:
            with psycopg.connect(dsn) as connection:
                connection.execute(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                )
                identity = check_identity(connection, expected_fingerprint)
                connection.execute(
                    "SELECT set_config('statement_timeout',%s,true)",
                    (str(policy["statement_timeout_seconds"] * 1000),),
                )
                for name in sorted({n for r in reports for n in REPORTS[r]}):
                    try:
                        with connection.transaction():
                            tables[name] = inspect_table(
                                connection, name, policy["tables"][name], as_of
                            )
                    except Exception as exc:
                        tables[name] = table_error(name, type(exc).__name__)
                for report_id in reports:
                    results[report_id] = report_result(
                        report_id, tables, identity, as_of
                    )
        except Exception as exc:
            for report_id in reports:
                results[report_id] = report_result(
                    report_id,
                    {n: table_error(n, type(exc).__name__) for n in REPORTS[report_id]},
                    {},
                    as_of,
                )
    return {r: results[r] for r in REPORTS}
