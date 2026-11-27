"""Guarded calendar no-op/append updates inside the existing Gold transaction."""

from datetime import timedelta
import re

from fred_pipeline.io.gold_dependencies import fingerprint
from fred_pipeline.performance import code_revision, span
from fred_pipeline.writer import terminal_views as terminal

NAMESPACE = "gold_calendars"


def rules_key():
    revision = code_revision()
    if not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", revision):
        return None
    return fingerprint(
        {
            "version": 1,
            "revision": revision,
            "calendars": terminal.MARKET_CALENDARS,
            "closures": [
                (c.date.isoformat(), c.name) for c in terminal.NYSE_ADHOC_CLOSURES
            ],
        }
    )


def intact(warehouse, start, end):
    """Reject missing/extra/duplicate dates and unexpected calendar names."""
    days = (end - start).days + 1
    bounds = (start.isoformat(), end.isoformat())
    row = warehouse.query(
        "SELECT COUNT(*) AS n, COUNT(DISTINCT date) AS d, MIN(date) AS lo, MAX(date) AS hi FROM gold_dim_date"
    )[0]
    if (row["n"], row["d"], row["lo"], row["hi"]) != (days, days, *bounds):
        return False
    rows = warehouse.query(
        # Group dates once, allowing hash aggregation instead of sorting all
        # market rows for COUNT(DISTINCT). COUNT(date) still excludes nulls.
        "SELECT calendar_name, SUM(n) AS n, COUNT(calendar_date) AS d, "
        "MIN(calendar_date) AS lo, MAX(calendar_date) AS hi FROM ("
        "SELECT calendar_name, calendar_date, COUNT(*) AS n "
        "FROM gold_market_calendar GROUP BY calendar_name, calendar_date"
        ") calendar_dates GROUP BY calendar_name"
    )
    return set(r["calendar_name"] for r in rows) == set(
        terminal.MARKET_CALENDARS
    ) and all((r["n"], r["d"], r["lo"], r["hi"]) == (days, days, *bounds) for r in rows)


def refresh_calendars(warehouse, start, end, recession_rows, *, full=False):
    lo, hi = terminal._parse(start), terminal._parse(end)
    if lo is None or hi is None or lo > hi:
        warehouse.conn.execute("DELETE FROM gold_dim_date")
        warehouse.conn.execute("DELETE FROM gold_market_calendar")
        warehouse._clear_checkpoints(NAMESPACE)
        return
    key = rules_key()
    recession_rows = list(recession_rows)
    recession_key = fingerprint(terminal._recession_flags(recession_rows))
    record = warehouse._load_checkpoints(NAMESPACE).get("calendar", {})
    state = record.get("state", {})
    if not isinstance(state, dict):
        state = {}
    previous_end = terminal._parse(state.get("end"))
    reusable = (
        not full
        and key is not None
        and record.get("config_hash") == key
        and state.get("start") == lo.isoformat()
        and state.get("recession_key") == recession_key
        and previous_end is not None
        and lo <= previous_end <= hi
    )
    if reusable:
        with span("gold.calendar_validation"):
            reusable = intact(warehouse, lo, previous_end)
    if reusable and previous_end == hi:
        for name in ("calendar_dim_date", "market_calendar"):
            with span("gold." + name, cache_hit=True) as measurement:
                measurement.outcome("unchanged")
        return
    reason = "append" if reusable else "rebuild"
    first = previous_end + timedelta(days=1) if reusable else lo
    if not reusable:
        warehouse.conn.execute("DELETE FROM gold_dim_date")
        warehouse.conn.execute("DELETE FROM gold_market_calendar")
    with span("gold.calendar_dim_date", reason=reason) as measurement:
        measurement.count(
            "rows_written",
            warehouse._insert_calendar_rows(
                "gold_dim_date", terminal.iter_dim_date(first, hi, recession_rows)
            ),
        )
    with span("gold.market_calendar", reason=reason) as measurement:
        measurement.count(
            "rows_written",
            warehouse._insert_calendar_rows(
                "gold_market_calendar",
                terminal.iter_market_calendar(
                    first, hi, calendars=terminal.MARKET_CALENDARS
                ),
            ),
        )
    warehouse._write_checkpoints_batch(
        NAMESPACE,
        [
            (
                "calendar",
                hi.isoformat(),
                {
                    "start": lo.isoformat(),
                    "end": hi.isoformat(),
                    "recession_key": recession_key,
                },
                key or "",
            )
        ],
    )
