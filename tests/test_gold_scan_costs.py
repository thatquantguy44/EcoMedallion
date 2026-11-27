"""Reduce scans while retaining complete inventory and calendar checks."""

# ruff: noqa: F811 - pytest injects imported adapter fixtures.
from datetime import date

import pytest

from fred_pipeline import terminal_views as terminal
from fred_pipeline.io.gold_calendars import intact
from tests.test_gold_calendars import warehouse  # noqa: F401
from tests.test_postgres_warehouse import postgres_dsn  # noqa: F401


@pytest.mark.parametrize("kind", ["empty", "all_missing", "mixed"])
def test_inventory_uses_one_scan_with_exact_ids_bounds_and_count(
    warehouse, monkeypatch, kind
):
    rows = []
    if kind != "empty":
        rows = [
            {"series_id": "MISSING", "observation_date": "1800-01-01", "is_missing": 1}
        ]
    if kind == "mixed":
        rows += [
            {"series_id": "Z", "observation_date": "2024-03-01", "is_missing": 0},
            {"series_id": "A", "observation_date": "2024-01-01", "is_missing": None},
            {"series_id": "A", "observation_date": "2024-01-01", "is_missing": 0},
        ]
    warehouse._insert("gold_fred_latest_observation", rows)
    expected = ([], None, None, 0) if kind == "empty" else (["MISSING"], None, None, 1)
    if kind == "mixed":
        expected = (["A", "MISSING", "Z"], "2024-01-01", "2024-03-01", 4)
    original = warehouse.query
    scans = []

    def observe(query, *args, **kwargs):
        if "gold_fred_latest_observation" in query:
            scans.append(query)
        return original(query, *args, **kwargs)

    monkeypatch.setattr(warehouse, "query", observe)
    assert warehouse._gold_latest_inventory() == expected
    assert len(scans) == 1


@pytest.mark.parametrize(
    "damage", ["valid", "duplicate", "null_date", "null_name", "empty"]
)
def test_calendar_grouping_retains_duplicate_null_and_name_checks(warehouse, damage):
    warehouse._insert(
        "gold_dim_date", terminal.build_dim_date("2024-01-01", "2024-01-03")
    )
    warehouse._insert(
        "gold_market_calendar",
        terminal.compute_market_calendar("2024-01-01", "2024-01-03"),
    )
    if damage == "empty":
        warehouse.conn.execute("DELETE FROM gold_market_calendar")
    elif damage != "valid":
        value = {"duplicate": "'2024-01-01'", "null_date": "NULL", "null_name": "NULL"}[
            damage
        ]
        column = "calendar_name" if damage == "null_name" else "calendar_date"
        warehouse.conn.execute(
            f"UPDATE gold_market_calendar SET {column}={value} WHERE calendar_name='NYSE' AND calendar_date='2024-01-02'"
        )
    assert intact(warehouse, date(2024, 1, 1), date(2024, 1, 3)) == (damage == "valid")
