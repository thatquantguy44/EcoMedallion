"""Postgres warehouse backend for the medallion pipeline.

This backend mirrors ``LocalWarehouse`` semantically but uses real Postgres
schemas (``meta``, ``audit``, ``bronze``, ``silver``, ``gold``) instead of
SQLite's flat ``gold_*`` table names.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
import os
import re
from collections.abc import Iterable, Mapping, Sequence
from contextlib import ExitStack, nullcontext
from itertools import chain
from types import TracebackType
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    # typing.Self doesn't exist until Python 3.11 (PEP 673), but this repo
    # supports >=3.10; TYPE_CHECKING-gated so it never actually executes at
    # runtime (annotations are lazily-stringified anyway, per the
    # __future__ import above) while still satisfying static type checkers
    # and ruff's PYI034 (__enter__ should return Self).
    from typing import Self

from fred_pipeline.audit import EtlRun, EtlSeriesRun
from fred_pipeline.benchmark_as_of import (
    benchmark_as_of_date,
    select_benchmark_vintages,
)
from fred_pipeline.config import PipelineConfig
from fred_pipeline.io.local_store import (
    _SCHEMA as _SQLITE_SCHEMA,
)
from fred_pipeline.io.local_store import (
    LocalWarehouse,
    _encode,
)
from fred_pipeline.io.postgres_config import resolve_postgres_settings
from fred_pipeline.manifest import Manifest
from fred_pipeline.meta import build_meta_rows
from fred_pipeline.quality import QualityReport
from fred_pipeline.performance import span
from fred_pipeline.timing import timed
from fred_pipeline.warehouse import dq_rows

_MEDALLION_SCHEMAS = ("meta", "audit", "bronze", "silver", "gold")

# These builders emit scalar dictionaries. Keep other payloads and upserts on
# their established adapter; small writes do not repay frame construction.
_BULK_GOLD_TABLES = frozenset(
    {
        "gold_fred_macro_feature_daily",
        "gold_fred_feature_transforms",
        "gold_fred_series_zscore_rolling",
        "gold_zscore_heatmap",
        "gold_treasury_curve_rolling",
        "gold_curve_spread_rolling",
        "gold_credit_spread_rolling",
    }
)
_COPY_BATCH_ROWS = 32768
_SCALAR_COPY_BATCH_ROWS = 8192

log = logging.getLogger("fred_pipeline")

# The tables this backend upserts into, and the columns each ON CONFLICT
# targets. Postgres only accepts ON CONFLICT (cols) when a unique index on
# exactly those columns exists, so this is both what the call sites use and
# what _ensure_upsert_keys() makes sure is true at startup.
#
# Why that check exists: scripts/copy_sqlite_to_postgres.py creates tables from
# column names alone, with no primary keys, and the CREATE TABLE IF NOT EXISTS
# in _bootstrap_schema (which does declare them) is then a no-op on tables that
# already exist. A database seeded by the copy script therefore cannot run the
# pipeline: the first upsert fails with "there is no unique or exclusion
# constraint matching the ON CONFLICT specification".
_UPSERT_KEYS: dict[str, tuple[str, ...]] = {
    "meta_fred_series": ("series_id",),
    "meta_fred_manifest": ("manifest_name",),
    "meta_fred_series_manifest_map": ("series_id", "manifest_name"),
    "silver_fred_observation": (
        "source",
        "series_id",
        "observation_date",
        "realtime_start",
    ),
    "silver_fred_observation_history": ("observation_event_id",),
    "audit_etl_run": ("run_id",),
    "audit_run_performance": ("run_id",),
    "audit_run_span": ("span_id",),
    "bronze_ecb_eligible_asset_release": ("release_id",),
    "bronze_ecb_eligible_asset_artifact": ("release_id", "artifact_kind"),
    "silver_ecb_eligible_asset_release": ("release_id",),
    "silver_ecb_eligible_asset_version": ("asset_key", "valid_from_release_id"),
    "silver_ecb_eligible_asset_change": ("release_id", "asset_key"),
    "silver_ecb_eligible_asset_dictionary": ("dictionary_hash", "domain", "code"),
    "silver_ecb_eligible_asset_backfill_run": ("run_id",),
    "silver_ecb_eligible_asset_release_stage": ("run_id", "release_id"),
    "silver_ecb_eligible_asset_version_stage": (
        "run_id",
        "asset_key",
        "valid_from_release_id",
    ),
    "silver_ecb_eligible_asset_change_stage": (
        "run_id",
        "release_id",
        "asset_key",
    ),
}


class PostgresSchemaError(RuntimeError):
    """The existing Postgres schema cannot support the pipeline as-is."""


_TABLE_RE = re.compile(
    r"CREATE TABLE IF NOT EXISTS\s+([A-Za-z0-9_]+)\s*\((.*?)\);",
    re.IGNORECASE | re.DOTALL,
)
_FLAT_TABLE_RE = re.compile(
    r"(?<![.\"])\b((?:meta|audit|bronze|silver|gold)_[A-Za-z0-9_]+)\b"
)
_NAMED_PARAM = re.compile(r"(?<!:):([A-Za-z_][A-Za-z0-9_]*)")


def _gold_sql_span(statement: str):
    """Optionally expose sanitized SQL-operation timing for Gold diagnosis."""

    if os.getenv("FRED_GOLD_SQL_PROFILE") != "1":
        return nullcontext(None)
    operation = (
        statement.lstrip().split(None, 1)[0].lower() if statement.strip() else "other"
    )
    if operation not in {"delete", "insert", "select", "update"}:
        operation = "other"
    return span(f"gold.sql_{operation}")


class _CursorResult:
    def __init__(self, cursor: Any):
        self._cursor = cursor
        self.rowcount = cursor.rowcount

    def fetchone(self) -> Any:
        return self._cursor.fetchone()

    def fetchall(self) -> list[Any]:
        return list(self._cursor.fetchall())


class _PostgresConnAdapter:
    """Tiny compatibility shim for ``LocalWarehouse``'s SQL-heavy Gold flow."""

    def __init__(self, warehouse: PostgresWarehouse):
        self._warehouse = warehouse

    def execute(self, sql: str, params: Sequence[Any] | Mapping[str, Any] = ()):
        sql, params = self._warehouse._adapt_sql(sql, params)
        cur = self._warehouse._pg_conn.cursor()
        try:
            with _gold_sql_span(sql):
                cur.execute(sql, params or None)
        except Exception:
            self._warehouse._rollback_unless_deferred()
            raise
        return _CursorResult(cur)

    def executemany(
        self, sql: str, params_seq: Sequence[Sequence[Any] | Mapping[str, Any]]
    ) -> None:
        if not params_seq:
            return
        sql, _ = self._warehouse._adapt_sql(sql, params_seq[0])
        cur = self._warehouse._pg_conn.cursor()
        try:
            with _gold_sql_span(sql):
                cur.executemany(sql, list(params_seq))
        except Exception:
            self._warehouse._rollback_unless_deferred()
            raise

    def commit(self) -> None:
        self._warehouse._pg_conn.commit()

    def rollback(self) -> None:
        self._warehouse._pg_conn.rollback()

    def close(self) -> None:
        self._warehouse._pg_conn.close()


def _borrowed_from_local_warehouse(cls: type) -> type:
    """Bind LocalWarehouse's spec003 Phase 3 (incremental Gold) and spec007
    (due-date gating) methods onto this class, the same way
    ``_build_gold_inner`` below reuses LocalWarehouse's orchestration
    wholesale: these are pure Python over ``self.conn``/``self._insert``/
    ``self._load_checkpoints`` with no SQLite-specific API surface once
    ``_PostgresConnAdapter`` translates placeholders and flat table names.
    Without the spec003 methods, PostgresWarehouse.build_gold() raises
    AttributeError the moment ``_build_gold_inner`` reaches the checkpoint
    watermark/per-table incremental logic -- these were added to
    LocalWarehouse on a branch that merged in after PostgresWarehouse first
    shipped, and never got ported.
    """
    for name in (
        "_get_build_watermark",
        "_set_build_watermark",
        "_touched_series_since_watermark",
        "last_ingested_at_by_series",
        "_load_checkpoints",
        "_write_checkpoints_batch",
        "_clear_checkpoints",
        "_build_curve_spread_daily",
        "_build_credit_spread_daily",
        "_build_funding_tape_daily",
        "_build_funding_stress_daily",
        "_build_series_correlation",
        "_build_equity_total_return_index",
        "_rebuild_ecb_fx_reference_rates",
        "_read_gold_silver_subset",
        "_gold_latest_inventory",
    ):
        setattr(cls, name, getattr(LocalWarehouse, name))
    return cls


@_borrowed_from_local_warehouse
class PostgresWarehouse:
    """PostgreSQL implementation of the write-side Warehouse protocol."""

    supports_incremental_audit = True
    _bounded_gold_memory = True

    def __init__(
        self, config: PipelineConfig, *, initialize: bool = True, **kwargs: Any
    ):
        """Connect, optionally deferring schema setup to a separately guarded step.

        ``initialize=False`` performs no schema validation or migration and
        does not make subsequent operations read-only. Callers must ensure the
        destination has been initialized before using its relations.
        """
        self.config = config
        self.settings = resolve_postgres_settings(kwargs)
        self._pg_conn = self._connect(self.settings.dsn)
        self.conn = _PostgresConnAdapter(self)
        self._defer_commits = False
        try:
            if initialize:
                from fred_pipeline.ecb_writer_lock import ecb_writer_scope

                with ecb_writer_scope(self):
                    self._bootstrap_schema()
        except BaseException:
            # A half-constructed warehouse is never returned to anyone to close.
            self._pg_conn.close()
            raise

    def _rollback_unless_deferred(self) -> None:
        """Clear the aborted transaction a failed statement leaves behind.

        Postgres refuses every further command on a connection until the failed
        transaction is rolled back ("current transaction is aborted..."), so
        without this a single error here made every later call fail with that
        unrelated message and hid the real cause. Not done while build_gold is
        deferring commits: that transaction spans the whole rebuild and its own
        handler decides what to do with it.
        """
        if not self._defer_commits:
            self._pg_conn.rollback()

    def _connect(self, dsn: str) -> Any:
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError:
            raise ImportError(
                "psycopg required for Postgres warehouse backend. "
                "Install with: pip install -e '.[postgres]'"
            )

        return psycopg.connect(dsn, row_factory=dict_row)

    # ---- schema ---------------------------------------------------------

    def _bootstrap_schema(self) -> None:
        with self._pg_conn.cursor() as cur:
            for schema in _MEDALLION_SCHEMAS:
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {_pg_ident(schema)}")
            for table_name, body in _sqlite_table_defs():
                schema, table = _split_table_name(table_name)
                cur.execute(_postgres_create_table_sql(schema, table, body))
            for flat_table, column, coltype in self._ADDED_COLUMNS:
                schema, table = _split_table_name(flat_table)
                cur.execute(
                    f"ALTER TABLE {_pg_name(schema, table)} "
                    f"ADD COLUMN IF NOT EXISTS {_pg_ident(column)} {_pg_type(coltype)}"
                )
            for sql in _POSTGRES_SERIES_GEOGRAPHY_DDL:
                cur.execute(sql)
            for sql in _POSTGRES_INDEX_SQL:
                cur.execute(sql)
            self._ensure_upsert_keys(cur)
            cur.execute(_POSTGRES_VIEW_SQL)
            cur.execute(_POSTGRES_SERIES_GEOGRAPHY_VIEW_SQL)
        self._pg_conn.commit()
        self._backfill_observation_history()

    @timed("startup.observation_history_migration", log_completion=False)
    def _backfill_observation_history(self) -> None:
        """Seed pre-Spec015 compact rows as their one known observed state."""
        from fred_pipeline.data.observation_history import observation_event

        # Keep this one-time migration bounded and atomic: partial history must
        # never make the next startup mistake an interrupted seed for completion.
        previous_defer = self._defer_commits
        self._defer_commits = True
        try:
            with self._pg_conn.transaction():
                with self._pg_conn.cursor() as cur:
                    cur.execute(
                        "LOCK TABLE silver.fred_observation_history "
                        "IN SHARE ROW EXCLUSIVE MODE"
                    )
                    cur.execute("SELECT 1 FROM silver.fred_observation_history LIMIT 1")
                    if cur.fetchone() is not None:
                        return
                total = 0
                with self._pg_conn.cursor(name="observation_history_backfill") as cur:
                    cur.execute("SELECT * FROM silver.fred_observation")
                    while rows := cur.fetchmany(10_000):
                        events = [observation_event(dict(row)) for row in rows]
                        self._insert(
                            "silver_fred_observation_history",
                            events,
                            upsert_keys=_UPSERT_KEYS["silver_fred_observation_history"],
                            conflict_where="FALSE",
                        )
                        total += len(events)
                        if total % 100_000 == 0:
                            log.info(
                                "Observation history migration: %s rows staged", total
                            )
                if total:
                    log.info("Observation history migration: %s rows complete", total)
        finally:
            self._defer_commits = previous_defer

    def _ensure_upsert_keys(self, cur: Any) -> None:
        """Make sure every upsert target has the unique index ON CONFLICT needs.

        A no-op on a database this backend created itself. On one seeded by the
        copy script it builds the missing indexes once; the silver one covers
        tens of millions of rows and can take minutes, hence the warning.
        """
        for flat_table, columns in _UPSERT_KEYS.items():
            schema, table = _split_table_name(flat_table)
            if self._has_unique_index(cur, schema, table, columns):
                continue
            rel = _pg_name(schema, table)
            collist = ", ".join(_pg_ident(c) for c in columns)
            log.warning(
                "%s has no unique key on (%s), which the pipeline's upserts need "
                "(typical of a database seeded by copy_sqlite_to_postgres.py). "
                "Building it now; this is one-time and can take minutes on large "
                "tables.",
                rel,
                ", ".join(columns),
            )
            try:
                cur.execute(
                    f"CREATE UNIQUE INDEX IF NOT EXISTS "
                    f"{_pg_ident('ux_' + table + '_upsert_key')} ON {rel} ({collist})"
                )
            except Exception as exc:  # psycopg.errors.UniqueViolation, narrowed below
                if type(exc).__name__ != "UniqueViolation":
                    raise
                self._pg_conn.rollback()
                raise PostgresSchemaError(
                    f"Cannot build the unique key on {rel} ({', '.join(columns)}): "
                    f"duplicate rows exist for that key. Find them with\n"
                    f"  SELECT {collist}, count(*) FROM {rel} GROUP BY {collist} "
                    f"HAVING count(*) > 1;\n"
                    f"and remove the duplicates, then start again. Nothing was "
                    f"changed."
                ) from exc

    @staticmethod
    def _has_unique_index(
        cur: Any, schema: str, table: str, columns: Sequence[str]
    ) -> bool:
        """True if a plain (non-partial, non-expression) valid unique index
        covers exactly ``columns``. Column order does not matter to ON CONFLICT
        inference, so neither does it here."""
        cur.execute(
            """
            SELECT 1
            FROM pg_index i
            JOIN pg_class t ON t.oid = i.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE n.nspname = %s AND t.relname = %s
              AND i.indisunique AND i.indisvalid
              AND i.indpred IS NULL AND i.indexprs IS NULL
              AND (
                SELECT array_agg(a.attname::text ORDER BY a.attname::text)
                FROM unnest(i.indkey::int2[]) AS k(attnum)
                JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
              ) = %s::text[]
            LIMIT 1
            """,
            (schema, table, sorted(columns)),
        )
        return cur.fetchone() is not None

    _ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
        ("gold_benchmark_rate_board", "source", "TEXT"),
        ("gold_benchmark_rate_board", "latest_revision_start", "TEXT"),
        ("gold_benchmark_rate_board", "latest_ingested_at", "TEXT"),
        ("gold_benchmark_rate_board", "history_unknown_vintage_count", "INTEGER"),
        ("gold_dim_series", "geo", "TEXT"),
        ("gold_dim_series", "metric", "TEXT"),
        ("gold_dim_date", "is_imm_date", "INTEGER"),
        ("gold_dim_date", "is_monthly_option_expiry", "INTEGER"),
        ("gold_dim_date", "is_triple_witching", "INTEGER"),
        ("audit_etl_run", "series_skipped_not_due", "INTEGER"),
        ("silver_fred_observation", "exact_value", "TEXT"),
        ("silver_fred_observation", "provider_valid_from", "TEXT"),
        ("silver_fred_observation", "provider_valid_to", "TEXT"),
        ("silver_fred_observation", "base_currency", "TEXT"),
        ("silver_fred_observation", "quote_currency", "TEXT"),
        ("silver_fred_observation", "unit_multiplier", "INTEGER"),
        ("silver_fred_observation", "observation_status", "TEXT"),
        ("silver_fred_observation", "observation_action", "TEXT"),
        ("silver_fred_observation", "is_deleted", "INTEGER"),
        ("silver_fred_observation", "observation_event_id", "TEXT"),
    )

    # ---- low-level helpers --------------------------------------------

    def _adapt_sql(
        self, sql: str, params: Sequence[Any] | Mapping[str, Any] = ()
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        translated = _translate_flat_tables(sql)
        if isinstance(params, Mapping):
            translated = _NAMED_PARAM.sub(r"%(\1)s", translated)
            return translated, params
        if params:
            translated = translated.replace("?", "%s")
        return translated, params

    @timed(
        "warehouse.write",
        log_completion=False,
        attributes=lambda self, table, *_a, **_k: {"table": table},
        count_result="rows_written",
    )
    def _insert(
        self,
        table: str,
        rows: Sequence[dict[str, Any]],
        upsert_keys: Sequence[str] | None = None,
        conflict_where: str | None = None,
    ) -> int:
        if not rows:
            return 0
        cols = list(rows[0].keys())
        rel = _relation_from_flat(table)
        collist = _pg_column_list(cols)
        placeholders = ", ".join(["%s"] * len(cols))
        sql = f"INSERT INTO {rel} ({collist}) VALUES ({placeholders})"
        if upsert_keys:
            updates = ", ".join(
                f"{_pg_ident(c)}=EXCLUDED.{_pg_ident(c)}"
                for c in cols
                if c not in upsert_keys
            )
            conflict = _pg_column_list(upsert_keys)
            sql += f" ON CONFLICT ({conflict}) DO UPDATE SET {updates}"
            if conflict_where:
                sql += f" WHERE {conflict_where}"
            data = [tuple(_encode(r.get(c)) for c in cols) for r in rows]
            try:
                with self._pg_conn.cursor() as cur:
                    cur.executemany(sql, data)
            except Exception:
                self._rollback_unless_deferred()
                raise
        else:
            try:
                bulk = (
                    table in _BULK_GOLD_TABLES
                    and len(rows) >= 1024
                    and self._copy_scalar_rows(rel, cols, rows)
                )
                if not bulk:
                    self._copy_rows(rel, cols, ([r.get(c) for c in cols] for r in rows))
            except Exception:
                self._rollback_unless_deferred()
                raise
        if not self._defer_commits:
            self._pg_conn.commit()
        return len(rows)

    @timed(
        "warehouse.write",
        log_completion=False,
        attributes=lambda self, table, *_a, **_k: {"table": table},
        count_result="rows_written",
    )
    def _insert_calendar_rows(self, table: str, rows: Iterable[dict[str, Any]]) -> int:
        """Consume lazy calendar rows through one COPY in the Gold transaction."""
        if not self._defer_commits:
            raise RuntimeError("Calendar writes require the Gold transaction")
        iterator = iter(rows)
        first = next(iterator, None)
        if first is None:
            return 0
        columns = list(first)
        count = 0

        def values():
            nonlocal count
            for row in chain((first,), iterator):
                count += 1
                yield [row.get(column) for column in columns]

        self._copy_rows(_relation_from_flat(table), columns, values())
        return count

    @timed(
        "warehouse.write_frame",
        log_completion=False,
        attributes=lambda self, table, *_a, **_k: {"table": table},
        count_result="rows_written",
    )
    def _insert_frame(
        self,
        table: str,
        df: Any,
        upsert_keys: Sequence[str] | None = None,
    ) -> int:
        if df.is_empty():
            return 0
        if upsert_keys:
            return self._insert(table, df.to_dicts(), upsert_keys=upsert_keys)
        rel = _relation_from_flat(table)
        cols = list(df.columns)
        import polars as pl

        scalar = {pl.String, pl.Null, pl.Boolean, pl.Date, pl.Float32, pl.Float64}
        columnar = all(t in scalar or t.is_integer() for t in df.dtypes)
        try:
            if columnar:
                self._copy_frame_csv(rel, df)
            else:
                self._copy_rows(rel, cols, df.iter_rows())
        except Exception:
            self._rollback_unless_deferred()
            raise
        if not self._defer_commits:
            self._pg_conn.commit()
        return df.height

    def _copy_frame_csv(self, relation: str, frame: Any, *, writer=None) -> None:
        import polars as pl

        # Preserve the exact Python float value for Float32 and _encode's
        # integer representation of booleans. CSV distinguishes null and "".
        casts = [
            pl.col(name).cast(pl.Int8 if typ == pl.Boolean else pl.Float64)
            for name, typ in frame.schema.items()
            if typ in (pl.Boolean, pl.Float32)
        ]
        encoded = frame.with_columns(casts) if casts else frame
        with ExitStack() as stack:
            if writer is None:
                command = f"COPY {relation} ({_pg_column_list(frame.columns)}) FROM STDIN (FORMAT CSV)"
                cur = stack.enter_context(self._pg_conn.cursor())
                writer = stack.enter_context(cur.copy(command))
            for batch in encoded.iter_slices(n_rows=_COPY_BATCH_ROWS):
                writer.write(batch.write_csv(include_header=False))

    def _copy_scalar_rows(self, relation, columns, rows):
        try:
            import polars as pl
        except (ImportError, OSError):
            return False
        scalar = {pl.String, pl.Null, pl.Boolean, pl.Date, pl.Float32, pl.Float64}
        with ExitStack() as stack:
            writer = None
            for first in range(0, len(rows), _SCALAR_COPY_BATCH_ROWS):
                batch = rows[first : first + _SCALAR_COPY_BATCH_ROWS]
                try:
                    frame = pl.from_dicts(
                        batch, schema=columns, infer_schema_length=None
                    )
                except (pl.exceptions.PolarsError, TypeError, ValueError):
                    frame = None
                if frame is not None and all(
                    typ in scalar or typ.is_integer() for typ in frame.dtypes
                ):
                    # Stream bounded frames through one COPY, rather than
                    # restarting the server's bulk-insert state per frame.
                    if writer is None:
                        command = f"COPY {relation} ({_pg_column_list(columns)}) FROM STDIN (FORMAT CSV)"
                        cur = stack.enter_context(self._pg_conn.cursor())
                        writer = stack.enter_context(cur.copy(command))
                    self._copy_frame_csv(relation, frame, writer=writer)
                else:
                    # End CSV before switching adapters; all segments still
                    # share the original enclosing transaction and rollback.
                    stack.close()
                    writer = None
                    self._copy_rows(
                        relation,
                        columns,
                        ([row.get(c) for c in columns] for row in batch),
                    )
                del frame
        return True

    def _copy_rows(
        self,
        relation: str,
        columns: Sequence[str],
        rows: Iterable[Sequence[Any]],
    ) -> None:
        copy_sql = f"COPY {relation} ({_pg_column_list(columns)}) FROM STDIN"
        with self._pg_conn.cursor() as cur, cur.copy(copy_sql) as copy:
            for row in rows:
                copy.write_row([_encode(value) for value in row])

    @timed(
        "warehouse.read",
        log_completion=False,
        attributes=lambda self, table: {"table": table},
        count_result="rows",
    )
    def _read(self, table: str) -> list[dict[str, Any]]:
        with self._pg_conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {_relation_from_flat(table)}")
            return [dict(row) for row in cur.fetchall()]

    @timed("gold.read_latest_subset", log_completion=False, count_result="rows")
    def _read_gold_latest_subset(
        self, *, series_ids: Sequence[str], start_dates=None
    ) -> list[dict[str, Any]]:
        """Read one bounded Latest slice without using client ``fetchall()``."""
        ids = tuple(dict.fromkeys(series_ids))
        if not ids:
            return []
        from fred_pipeline.io.gold_core import series_predicate

        clause, params = series_predicate(ids, start_dates)
        clause = clause.replace("?", "%s")
        with self._pg_conn.cursor(name="gold_latest_subset") as cur:
            cur.itersize = 10_000
            cur.execute(
                "SELECT series_id, observation_date, value, realtime_start, "
                "realtime_end, is_missing, revision_number, ingested_at "
                "FROM gold.fred_latest_observation " + clause + " "
                "ORDER BY series_id, observation_date",
                params,
            )
            rows = [dict(row) for row in cur]
        for row in rows:
            row["is_missing"] = bool(row.get("is_missing"))
        return rows

    def _read_benchmark_as_of(
        self, *, series_ids: Sequence[str], as_of: _dt.date
    ) -> list[dict[str, Any]]:
        """Stream complete per-series histories through the existing as-of rules."""
        ids = tuple(dict.fromkeys(series_ids))
        if not ids:
            return []
        # Disjoint branches let PostgreSQL plan each requested history using
        # its indexes. One globally ordered SELECT retains one statement
        # snapshot and the reference's validation/ambiguity order.
        history = (
            "(SELECT source, series_id, observation_date, value, realtime_start, "
            "is_missing, ingested_at FROM silver.fred_observation "
            "WHERE source = 'fred' AND series_id = %s "
            "ORDER BY series_id, observation_date, realtime_start)"
        )
        query = (
            "SELECT * FROM ("
            + " UNION ALL ".join(history for _ in ids)
            + ") AS benchmark_history "
            "ORDER BY series_id, observation_date, realtime_start"
        )
        if not self._defer_commits:
            self._log_query(query)
        with (
            _gold_sql_span(query) as measurement,
            self._pg_conn.cursor(name="gold_benchmark_as_of") as cur,
        ):
            cur.itersize = 8192
            cur.execute(query, ids)
            count = 0

            def rows():
                nonlocal count
                for row in cur:
                    count += 1
                    row["is_missing"] = bool(row.get("is_missing"))
                    yield row

            selected = select_benchmark_vintages(rows(), as_of)
            if measurement is not None:
                measurement.count("rows", count)
            return selected

    def query(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] = (),
        *,
        caller: str = "",
    ) -> list[dict[str, Any]]:
        if not self._defer_commits:
            self._log_query(sql, caller=caller)
        sql, params = self._adapt_sql(sql, params)
        with _gold_sql_span(sql) as measurement, self._pg_conn.cursor() as cur:
            cur.execute(sql, params or None)
            rows = [dict(row) for row in cur.fetchall()]
            if measurement is not None:
                measurement.count("rows", len(rows))
        return rows

    def _log_query(self, sql: str, *, caller: str = "") -> None:
        query_hash = hashlib.sha256(sql.encode("utf-8")).hexdigest()
        self._insert(
            "audit_query_log",
            [
                {
                    "queried_at": _dt.datetime.now(_dt.timezone.utc).isoformat(),
                    "query_text_hash": query_hash,
                    "caller": caller,
                }
            ],
        )

    # ---- Warehouse surface --------------------------------------------

    def sync_meta(self, manifests: Iterable[Manifest]) -> dict[str, int]:
        rows = build_meta_rows(list(manifests))
        counts = {}
        counts["fred_series"] = self._insert(
            "meta_fred_series",
            rows["fred_series"],
            upsert_keys=_UPSERT_KEYS["meta_fred_series"],
        )
        counts["fred_manifest"] = self._insert(
            "meta_fred_manifest",
            rows["fred_manifest"],
            upsert_keys=_UPSERT_KEYS["meta_fred_manifest"],
        )
        counts["fred_series_manifest_map"] = self._insert(
            "meta_fred_series_manifest_map",
            rows["fred_series_manifest_map"],
            upsert_keys=_UPSERT_KEYS["meta_fred_series_manifest_map"],
        )
        return counts

    def restate_start(self, series_id: str, n: int) -> str | None:
        rows = self.query(
            """
            SELECT MIN(observation_date) AS start FROM (
                SELECT DISTINCT observation_date FROM silver_fred_observation
                WHERE series_id = %s
                ORDER BY observation_date DESC
                LIMIT %s
            ) s
            """,
            (series_id, int(n)),
        )
        return rows[0]["start"] if rows and rows[0]["start"] is not None else None

    @timed("bronze.write", log_completion=False, count_result="rows_written")
    def write_bronze(self, rows: list[dict[str, Any]]) -> int:
        return self._insert("bronze_fred_api_response", rows)

    def read_bronze(self, series_ids: list[str] | None = None) -> list[dict[str, Any]]:
        sql = (
            "SELECT source, series_id, response_payload, run_id, ingested_at "
            "FROM bronze_fred_api_response"
        )
        params: tuple[Any, ...] = ()
        if series_ids:
            placeholders = ", ".join(["%s"] * len(series_ids))
            sql += f" WHERE series_id IN ({placeholders})"
            params = tuple(series_ids)
        sql += " ORDER BY ingested_at"
        return self.query(sql, params)

    @timed("silver.merge", log_completion=False, count_result="rows_written")
    def merge_silver(self, rows: list[dict[str, Any]]) -> int:
        from fred_pipeline.data.observation_history import (
            observation_event,
            with_observation_event,
        )

        prepared = [with_observation_event(row) for row in rows]
        current_hashes: dict[tuple[str, str, str, str], Any] = {}
        changed: list[dict[str, Any]] = []
        try:
            with self._pg_conn.cursor() as cur:
                for source, series_id in {
                    (str(row.get("source") or "fred"), str(row.get("series_id") or ""))
                    for row in prepared
                }:
                    cur.execute(
                        """
                        SELECT observation_date, realtime_start, row_hash
                        FROM silver.fred_observation
                        WHERE source = %s AND series_id = %s
                        """,
                        (source, series_id),
                    )
                    for current in cur.fetchall():
                        current_hashes[
                            (
                                source,
                                series_id,
                                str(current["observation_date"]),
                                str(current["realtime_start"] or ""),
                            )
                        ] = current["row_hash"]
            for row in prepared:
                natural_key = (
                    str(row.get("source") or "fred"),
                    str(row.get("series_id") or ""),
                    str(row.get("observation_date") or ""),
                    str(row.get("realtime_start") or ""),
                )
                if current_hashes.get(natural_key) != row.get("row_hash"):
                    changed.append(observation_event(row))
        except Exception:
            self._rollback_unless_deferred()
            raise
        if changed:
            self._insert(
                "silver_fred_observation_history",
                changed,
                upsert_keys=_UPSERT_KEYS["silver_fred_observation_history"],
                conflict_where="FALSE",
            )
        return self._insert(
            "silver_fred_observation",
            prepared,
            upsert_keys=_UPSERT_KEYS["silver_fred_observation"],
            conflict_where=(
                'EXCLUDED."row_hash" IS DISTINCT FROM "fred_observation"."row_hash"'
            ),
        )

    def build_gold(
        self, full: bool = False, *, benchmark_as_of: _dt.date | None = None
    ) -> dict[str, str]:
        cutoff = benchmark_as_of_date(benchmark_as_of)
        self.conn.execute("BEGIN")
        self._defer_commits = True
        try:
            result = self._build_gold_inner(full=full, benchmark_as_of=cutoff)
        except BaseException:
            self.conn.rollback()
            raise
        else:
            with span("warehouse.commit"):
                self.conn.commit()
            return result
        finally:
            self._defer_commits = False

    def _rebuild_gold_latest_observation_sql(
        self, *, series_ids=None, start_dates=None
    ) -> int:
        from fred_pipeline.io.gold_core import delete_series, series_predicate

        delete_series(self, "gold_fred_latest_observation", series_ids, start_dates)
        clause, params = series_predicate(series_ids, start_dates)
        clause = clause.replace("?", "%s")
        with self._pg_conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO gold.fred_latest_observation (
                    series_id, observation_date, value, realtime_start, realtime_end,
                    is_missing, revision_number, ingested_at
                )
                WITH ranked AS (
                    SELECT
                        series_id,
                        observation_date,
                        value,
                        realtime_start,
                        realtime_end,
                        is_missing,
                        revision_number,
                        ingested_at,
                        ROW_NUMBER() OVER (
                            PARTITION BY series_id, observation_date
                            ORDER BY COALESCE(realtime_start, '') DESC, ctid DESC
                        ) AS rn
                    FROM silver.fred_observation{clause}
                )
                SELECT
                    series_id,
                    observation_date,
                    value,
                    realtime_start,
                    realtime_end,
                    is_missing,
                    revision_number,
                    ingested_at
                FROM ranked
                WHERE rn = 1
                ORDER BY series_id, observation_date
                """,
                params,
            )
            return max(cur.rowcount, 0)

    def _rebuild_gold_revision_stats(
        self, insert: Any, builder: Any, *, series_ids=None, start_dates=None
    ) -> int:
        """Rebuild revision statistics entirely inside PostgreSQL.

        ``insert`` and ``builder`` are accepted for the shared LocalWarehouse
        orchestration contract but deliberately unused. Returning every
        Silver vintage to Python was the dominant Gold peak-memory failure.
        """
        del insert, builder
        from fred_pipeline.io.gold_core import delete_series, series_predicate

        delete_series(self, "gold_fred_revision_stats", series_ids, start_dates)
        clause, params = series_predicate(series_ids, start_dates)
        clause = clause.replace(" WHERE ", " AND ", 1).replace("?", "%s")
        with self._pg_conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO gold.fred_revision_stats (
                    series_id, observation_date, revision_count,
                    first_value, first_realtime_start,
                    latest_value, latest_realtime_start,
                    revision_delta, revision_pct
                )
                WITH ranked AS (
                    SELECT
                        series_id,
                        observation_date,
                        value,
                        COALESCE(realtime_start, '') AS realtime_start,
                        COUNT(*) OVER (
                            PARTITION BY series_id, observation_date
                        ) AS revision_count,
                        ROW_NUMBER() OVER (
                            PARTITION BY series_id, observation_date
                            ORDER BY COALESCE(revision_number, 0),
                                     COALESCE(realtime_start, ''), ctid
                        ) AS first_rank,
                        ROW_NUMBER() OVER (
                            PARTITION BY series_id, observation_date
                            ORDER BY COALESCE(revision_number, 0) DESC,
                                     COALESCE(realtime_start, '') DESC, ctid DESC
                        ) AS latest_rank
                    FROM silver.fred_observation
                    WHERE COALESCE(is_missing, 0) = 0
                      AND value IS NOT NULL{clause}
                ),
                collapsed AS (
                    SELECT
                        series_id,
                        observation_date,
                        MAX(revision_count) AS revision_count,
                        MAX(value) FILTER (WHERE first_rank = 1) AS first_value,
                        MAX(realtime_start) FILTER (
                            WHERE first_rank = 1
                        ) AS first_realtime_start,
                        MAX(value) FILTER (WHERE latest_rank = 1) AS latest_value,
                        MAX(realtime_start) FILTER (
                            WHERE latest_rank = 1
                        ) AS latest_realtime_start
                    FROM ranked
                    GROUP BY series_id, observation_date
                )
                SELECT
                    series_id,
                    observation_date,
                    revision_count,
                    first_value,
                    first_realtime_start,
                    latest_value,
                    latest_realtime_start,
                    latest_value - first_value AS revision_delta,
                    CASE
                        WHEN first_value <> 0
                        THEN (latest_value - first_value) / first_value
                    END AS revision_pct
                FROM collapsed
                """,
                params,
            )
            return max(cur.rowcount, 0)

    def _build_gold_inner(
        self, full: bool = False, *, benchmark_as_of: _dt.date | None = None
    ) -> dict[str, str]:
        # Reuse the SQLite backend's pure-Python Gold orchestration. The
        # low-level table operations above translate flat table names into
        # Postgres schemas. Latest-observation and revision-stat rebuilds stay
        # in PostgreSQL; the remaining raw-Silver consumers use predicate-
        # pushed, projected reads from the shared orchestration.
        from fred_pipeline.io.local_store import LocalWarehouse

        return LocalWarehouse._build_gold_inner(
            self, full=full, benchmark_as_of=benchmark_as_of
        )

    def point_in_time_features(self, as_of: str) -> list[dict[str, Any]]:
        from fred_pipeline.features import point_in_time_snapshot

        silver = self._read("silver_fred_observation_history")
        for row in silver:
            row["is_missing"] = bool(row.get("is_missing"))
            row["is_deleted"] = bool(row.get("is_deleted"))
        return point_in_time_snapshot(silver, as_of)

    def write_lifecycle(self, rows: list[dict[str, Any]]) -> int:
        return self._insert("meta_fred_series_lifecycle", rows)

    def write_drift(self, rows: list[dict[str, Any]]) -> int:
        return self._insert("meta_fred_series_drift", rows)

    def latest_observation_dates(
        self, series_ids: Sequence[str] | None = None
    ) -> dict[str, str]:
        if series_ids is not None and not series_ids:
            return {}
        sql = (
            "SELECT series_id, MAX(observation_date) AS latest "
            "FROM silver_fred_observation WHERE COALESCE(is_missing, 0) = 0"
        )
        params: list[Any] = []
        if series_ids:
            placeholders = ", ".join(["%s"] * len(series_ids))
            sql += f" AND series_id IN ({placeholders})"
            params.extend(series_ids)
        sql += " GROUP BY series_id"
        return {
            row["series_id"]: row["latest"]
            for row in self.query(sql, tuple(params))
            if row["latest"] is not None
        }

    def write_staleness(self, rows: list[dict[str, Any]]) -> int:
        return self._insert("meta_series_staleness", rows)

    def write_release_calendar(self, rows: list[dict[str, Any]]) -> int:
        with self._pg_conn.cursor() as cur:
            cur.execute("DELETE FROM gold.release_calendar")
        if not self._defer_commits:
            self._pg_conn.commit()
        return self._insert("gold_release_calendar", rows)

    def persist_run_state(self, run: EtlRun) -> None:
        self._insert(
            "audit_etl_run", [run.to_row()], upsert_keys=_UPSERT_KEYS["audit_etl_run"]
        )

    def persist_series_run(self, series_run: EtlSeriesRun) -> None:
        with self._pg_conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM audit.etl_series_run
                WHERE run_id = %s AND series_id = %s
                """,
                (series_run.run_id, series_run.series_id),
            )
        self._insert("audit_etl_series_run", [series_run.to_row()])

    def persist_series_runs(self, series_runs: Sequence[EtlSeriesRun]) -> None:
        """Replace one run's series audit rows with one bulk insert."""
        if not series_runs:
            return
        run_ids = {series_run.run_id for series_run in series_runs}
        if len(run_ids) != 1:
            raise ValueError("persist_series_runs requires one run_id")
        try:
            with self._pg_conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM audit.etl_series_run WHERE run_id = %s",
                    (next(iter(run_ids)),),
                )
        except Exception:
            self._rollback_unless_deferred()
            raise
        self._insert("audit_etl_series_run", [s.to_row() for s in series_runs])

    def persist_run(self, run: EtlRun) -> None:
        self.persist_run_state(run)
        self.persist_series_runs(run.series_runs)

    def persist_dq(self, run_id: str, report: QualityReport) -> None:
        self.persist_dq_reports(run_id, [report])

    @timed("audit.quality", log_completion=False)
    def persist_dq_reports(self, run_id: str, reports: list[QualityReport]) -> None:
        self._insert(
            "audit_data_quality_result",
            [row for report in reports for row in dq_rows(run_id, report)],
        )

    def close(self) -> None:
        self.conn.close()

    def tables(self) -> list[str]:
        rows = self.query(
            """
            SELECT table_schema || '.' || table_name AS name
            FROM information_schema.tables
            WHERE table_schema IN ('meta', 'audit', 'bronze', 'silver', 'gold')
            ORDER BY table_schema, table_name
            """
        )
        return [row["name"] for row in rows]

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()


def _sqlite_table_defs() -> list[tuple[str, str]]:
    return [
        (match.group(1), match.group(2)) for match in _TABLE_RE.finditer(_SQLITE_SCHEMA)
    ]


def _postgres_create_table_sql(schema: str, table: str, sqlite_body: str) -> str:
    parts = _split_sql_parts(_strip_sql_comments(sqlite_body))
    converted = []
    for part in parts:
        if not part:
            continue
        converted.append(_convert_table_part(part))
    return (
        f"CREATE TABLE IF NOT EXISTS {_pg_name(schema, table)} (\n    "
        + ",\n    ".join(converted)
        + "\n)"
    )


def _convert_table_part(part: str) -> str:
    text = " ".join(part.split())
    upper = text.upper()
    if upper.startswith("PRIMARY KEY"):
        cols = text[text.index("(") + 1 : text.rindex(")")]
        return f"PRIMARY KEY ({_pg_column_list([c.strip() for c in cols.split(',')])})"
    if upper.startswith("UNIQUE"):
        cols = text[text.index("(") + 1 : text.rindex(")")]
        return f"UNIQUE ({_pg_column_list([c.strip() for c in cols.split(',')])})"

    source_parts = text.split(None, 2)
    name = source_parts[0]
    sqlite_type = source_parts[1] if len(source_parts) > 1 else "TEXT"
    rest = source_parts[2] if len(source_parts) > 2 else ""
    converted_parts = (
        _pg_ident(name),
        _pg_type(sqlite_type),
        _quote_inline_constraints(rest),
    )
    return " ".join(part for part in converted_parts if part)


def _quote_inline_constraints(rest: str) -> str:
    if not rest:
        return ""

    def quote_pk(match: re.Match[str]) -> str:
        columns = [c.strip() for c in match.group(1).split(",")]
        return f"PRIMARY KEY ({_pg_column_list(columns)})"

    return re.sub(
        r"PRIMARY KEY\s*\(([^)]+)\)",
        quote_pk,
        rest,
        flags=re.IGNORECASE,
    )


def _strip_sql_comments(sql: str) -> str:
    return "\n".join(line.split("--", 1)[0] for line in sql.splitlines())


def _split_sql_parts(sql: str) -> list[str]:
    parts: list[str] = []
    start = 0
    depth = 0
    in_quote = False
    for idx, char in enumerate(sql):
        if char == "'":
            in_quote = not in_quote
        elif not in_quote:
            if char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
            elif char == "," and depth == 0:
                parts.append(sql[start:idx].strip())
                start = idx + 1
    tail = sql[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _translate_flat_tables(sql: str) -> str:
    return _FLAT_TABLE_RE.sub(lambda m: _relation_from_flat(m.group(1)), sql)


def _relation_from_flat(flat_table: str) -> str:
    schema, table = _split_table_name(flat_table)
    return _pg_name(schema, table)


def _split_table_name(flat_table: str) -> tuple[str, str]:
    for schema in _MEDALLION_SCHEMAS:
        prefix = f"{schema}_"
        if flat_table.startswith(prefix):
            return schema, flat_table[len(prefix) :]
    return "public", flat_table


def _pg_type(sqlite_type: str) -> str:
    normalized = sqlite_type.upper()
    if "INT" in normalized:
        return "BIGINT"
    if any(token in normalized for token in ("REAL", "FLOA", "DOUB")):
        return "DOUBLE PRECISION"
    if "BLOB" in normalized:
        return "BYTEA"
    return "TEXT"


def _pg_name(schema: str, table: str) -> str:
    return f"{_pg_ident(schema)}.{_pg_ident(table)}"


def _pg_column_list(columns: Sequence[str]) -> str:
    return ", ".join(_pg_ident(col) for col in columns)


def _pg_ident(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


_POSTGRES_SERIES_GEOGRAPHY_DDL = (
    """
    CREATE TABLE IF NOT EXISTS meta.series_geography (
        mapping_id TEXT PRIMARY KEY,
        source TEXT NOT NULL CHECK (source <> ''),
        series_id TEXT NOT NULL CHECK (series_id <> ''),
        geo_type TEXT NOT NULL CHECK (
            geo_type IN ('country', 'subnational', 'region', 'supranational', 'global', 'unknown')
        ),
        geo_code TEXT NOT NULL CHECK (geo_code <> ''),
        country_iso3 TEXT,
        status TEXT NOT NULL CHECK (
            status IN ('candidate', 'approved', 'rejected', 'superseded')
        ),
        evidence_kind TEXT NOT NULL CHECK (
            evidence_kind IN ('global_config', 'fred_geo_tag', 'manual_review')
        ),
        evidence_ref TEXT NOT NULL CHECK (evidence_ref <> ''),
        evidence_hash TEXT NOT NULL CHECK (evidence_hash <> ''),
        observed_at_utc TIMESTAMPTZ NOT NULL,
        reviewed_at_utc TIMESTAMPTZ,
        reviewed_by TEXT,
        mapping_version BIGINT NOT NULL CHECK (mapping_version >= 1),
        created_at_utc TIMESTAMPTZ NOT NULL,
        superseded_at_utc TIMESTAMPTZ,
        CHECK (
            (geo_type = 'country' AND country_iso3 = geo_code
             AND country_iso3 ~ '^[A-Z]{3}$')
            OR (geo_type <> 'country' AND country_iso3 IS NULL)
        ),
        CHECK (
            (status = 'candidate' AND reviewed_at_utc IS NULL
             AND reviewed_by IS NULL AND superseded_at_utc IS NULL)
            OR (status IN ('approved', 'rejected') AND reviewed_at_utc IS NOT NULL
                AND reviewed_by IS NOT NULL AND superseded_at_utc IS NULL)
            OR (status = 'superseded' AND reviewed_at_utc IS NOT NULL
                AND reviewed_by IS NOT NULL AND superseded_at_utc IS NOT NULL)
        ),
        UNIQUE (
            source, series_id, geo_type, geo_code, evidence_kind, evidence_hash
        )
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS ux_series_geography_approved_country
    ON meta.series_geography (source, series_id)
    WHERE status = 'approved' AND geo_type = 'country'
    """,
)


_POSTGRES_SERIES_GEOGRAPHY_VIEW_SQL = """
CREATE OR REPLACE VIEW meta.v_approved_series_country AS
SELECT
    source,
    series_id,
    country_iso3,
    evidence_kind,
    evidence_ref,
    mapping_version,
    reviewed_at_utc
FROM meta.series_geography
WHERE status = 'approved' AND geo_type = 'country'
"""


_POSTGRES_INDEX_SQL = (
    "CREATE INDEX IF NOT EXISTS ix_gold_daily_sid_date ON gold.fred_macro_feature_daily(series_id, as_of_date)",
    "CREATE INDEX IF NOT EXISTS ix_gold_transforms_sid_date ON gold.fred_feature_transforms(series_id, observation_date)",
    "CREATE INDEX IF NOT EXISTS ix_gold_zscore_sid_date ON gold.fred_series_zscore_rolling(series_id, observation_date)",
    "CREATE INDEX IF NOT EXISTS ix_gold_heatmap_sid_date ON gold.zscore_heatmap(series_id, observation_date)",
    "CREATE INDEX IF NOT EXISTS ix_gold_revision_sid_date ON gold.fred_revision_stats(series_id, observation_date)",
    "CREATE INDEX IF NOT EXISTS idx_performance_comparison ON audit.run_performance(comparison_key, started_at)",
    "CREATE INDEX IF NOT EXISTS idx_performance_run_span ON audit.run_span(run_id)",
    """
    CREATE INDEX IF NOT EXISTS ix_silver_obs_sid_rt
        ON silver.fred_observation(series_id, realtime_start DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_silver_obs_sid_date
        ON silver.fred_observation(series_id, observation_date)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_gold_latest_sid
        ON gold.fred_latest_observation(series_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_factor_scores_date
        ON gold.macro_factor_scores(observation_date)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_equity_attr_ticker_window
        ON gold.equity_factor_attribution(ticker, "window")
    """,
    # spec003 Phase 3's touched-series watermark index and spec007's
    # per-series last-pull index -- both defined in LocalWarehouse's
    # _SCHEMA but never mirrored here, so lookups that need them fall back
    # to a full table scan on Postgres.
    """
    CREATE INDEX IF NOT EXISTS ix_silver_obs_ingested_at
        ON silver.fred_observation(ingested_at)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_silver_obs_sid_ingested
        ON silver.fred_observation(series_id, ingested_at)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_ecb_asset_version_interval
        ON silver.ecb_eligible_asset_version(asset_key, valid_from_utc, valid_to_utc)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_ecb_asset_version_open
        ON silver.ecb_eligible_asset_version(valid_to_utc, is_eligible)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_ecb_asset_release_publication
        ON silver.ecb_eligible_asset_release(publication_at_utc)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_ecb_asset_change_publication
        ON silver.ecb_eligible_asset_change(publication_at_utc, computed_change_type)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_ecb_asset_stage_release_date
        ON silver.ecb_eligible_asset_release_stage(run_id, snapshot_date)
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_ecb_asset_stage_version_interval
        ON silver.ecb_eligible_asset_version_stage(
            run_id, asset_key, valid_from_utc, valid_to_utc
        )
    """,
    """
    CREATE INDEX IF NOT EXISTS ix_ecb_asset_stage_version_open
        ON silver.ecb_eligible_asset_version_stage(
            run_id, valid_to_utc, is_eligible
        )
    """,
)

_POSTGRES_VIEW_SQL = """
CREATE OR REPLACE VIEW gold.v_latest_revised AS
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY series_id, observation_date
        ORDER BY realtime_start DESC
    ) AS rn
    FROM silver.fred_observation
)
SELECT series_id, observation_date, value, realtime_start, realtime_end,
       is_missing, revision_number, ingested_at
FROM ranked
WHERE rn = 1;

CREATE OR REPLACE VIEW gold.v_point_in_time AS
SELECT series_id, observation_date, realtime_start, realtime_end, value,
       revision_number, is_missing, ingested_at
FROM silver.fred_observation;

-- Mirrors LocalWarehouse's gold_fred_point_in_time (spec003 section 7: a
-- pure 1:1 view over Silver, not a materialized table). This is the name
-- the flat-table-name translation in _translate_flat_tables expects when
-- pipeline code reads "gold_fred_point_in_time" -- v_point_in_time above is
-- a separate, human-facing alias for BI tools and is kept for that reason,
-- not as a stand-in for this one.
CREATE OR REPLACE VIEW gold.fred_point_in_time AS
SELECT series_id, observation_date, realtime_start, realtime_end, value,
       revision_number, is_missing, ingested_at
FROM silver.fred_observation;

CREATE OR REPLACE VIEW gold.v_series_latest_value AS
WITH latest AS (
    SELECT series_id, observation_date, value,
        ROW_NUMBER() OVER (
            PARTITION BY series_id ORDER BY observation_date DESC
        ) AS rn
    FROM gold.v_latest_revised
    WHERE COALESCE(is_missing, 0) = 0
)
SELECT series_id, observation_date, value
FROM latest
WHERE rn = 1;

CREATE OR REPLACE VIEW gold.v_series_revision_summary AS
SELECT series_id,
    COUNT(*)               AS observation_count,
    AVG(revision_count)    AS avg_revision_count,
    MAX(revision_count)    AS max_revision_count,
    AVG(ABS(revision_pct)) AS avg_abs_revision_pct,
    MAX(ABS(revision_pct)) AS max_abs_revision_pct
FROM gold.fred_revision_stats
GROUP BY series_id;

CREATE OR REPLACE VIEW gold.v_source_coverage AS
WITH per_series AS (
    SELECT source, series_id,
           MAX(observation_date)            AS latest_observation_date,
           COUNT(DISTINCT observation_date) AS observation_count
    FROM silver.fred_observation
    GROUP BY source, series_id
),
aged AS (
    SELECT p.source, p.series_id, m.category, m.frequency,
           p.latest_observation_date, p.observation_count,
           CURRENT_DATE - p.latest_observation_date::date AS days_since_last
    FROM per_series p
    LEFT JOIN meta.fred_series m ON m.series_id = p.series_id
)
SELECT source, series_id, category, frequency, latest_observation_date,
       observation_count, days_since_last,
       CASE
         WHEN frequency IN ('d','daily')       AND days_since_last > 10  THEN 1
         WHEN frequency IN ('w','weekly')      AND days_since_last > 21  THEN 1
         WHEN frequency IN ('bw','biweekly')   AND days_since_last > 30  THEN 1
         WHEN frequency IN ('m','monthly')     AND days_since_last > 75  THEN 1
         WHEN frequency IN ('q','quarterly')   AND days_since_last > 200 THEN 1
         WHEN frequency IN ('sa','semiannual') AND days_since_last > 380 THEN 1
         WHEN frequency IN ('a','annual')      AND days_since_last > 550 THEN 1
         ELSE 0
       END AS is_stale
FROM aged;

CREATE OR REPLACE VIEW gold.v_company_ratio_ranks AS
SELECT cik, ratio_name, observation_date, value,
       PERCENT_RANK() OVER (
           PARTITION BY ratio_name, observation_date ORDER BY value
       ) AS pct_rank,
       ROW_NUMBER() OVER (
           PARTITION BY ratio_name, observation_date ORDER BY value DESC
       ) AS rank_desc
FROM gold.fred_company_ratios;

CREATE OR REPLACE VIEW gold.ecb_eligible_security_history AS
SELECT v.*,
       at.definition AS asset_type_label,
       hc.definition AS haircut_category_label,
       rm.definition AS reference_market_label,
       cd.definition AS coupon_definition_label
FROM silver.ecb_eligible_asset_version v
LEFT JOIN silver.ecb_eligible_asset_dictionary at
  ON at.dictionary_hash = v.dictionary_hash
 AND at.domain = 'assetTypes' AND at.code = v.asset_type
LEFT JOIN silver.ecb_eligible_asset_dictionary hc
  ON hc.dictionary_hash = v.dictionary_hash
 AND hc.domain = 'assetHaircutCategories' AND hc.code = v.haircut_category
LEFT JOIN silver.ecb_eligible_asset_dictionary rm
  ON rm.dictionary_hash = v.dictionary_hash
 AND rm.domain = 'assetReferenceMarkets' AND rm.code = v.reference_market
LEFT JOIN silver.ecb_eligible_asset_dictionary cd
  ON cd.dictionary_hash = v.dictionary_hash
 AND cd.domain = 'assetCouponDefinitions' AND cd.code = v.coupon_definition;

CREATE OR REPLACE VIEW gold.ecb_eligible_security_current AS
SELECT * FROM gold.ecb_eligible_security_history
WHERE valid_to_utc IS NULL AND is_eligible = 1;

CREATE OR REPLACE VIEW gold.ecb_eligible_security_change AS
SELECT * FROM silver.ecb_eligible_asset_change;

CREATE OR REPLACE VIEW gold.ecb_eligible_security_coverage AS
SELECT * FROM silver.ecb_eligible_asset_release;
"""
