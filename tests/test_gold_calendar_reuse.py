"""Calendar reuse preserves reference values and atomic recovery."""

# ruff: noqa: F811 - pytest injects the imported parametrized fixtures.
import pytest
from tests.test_gold_calendars import warehouse, _gold_snapshot  # noqa: F401
from tests.test_postgres_warehouse import postgres_dsn  # noqa: F401
from tests.test_gold_core_incremental import silver_row
from fred_pipeline import terminal_views as terminal


@pytest.fixture(autouse=True)
def stable_revision(monkeypatch):
    from fred_pipeline.io import gold_calendars

    monkeypatch.setattr(gold_calendars, "code_revision", lambda: "a" * 40)


def calendar_data(wh):
    return {
        "dates": wh.query("SELECT * FROM gold_dim_date ORDER BY date"),
        "markets": wh.query(
            "SELECT * FROM gold_market_calendar ORDER BY calendar_name,calendar_date"
        ),
    }


def test_unchanged_calendar_does_not_generate_or_replace_rows(warehouse, monkeypatch):
    wh = warehouse
    wh.build_gold()
    before = calendar_data(wh)

    def forbidden(*args, **kwargs):
        raise AssertionError("unchanged calendars must not regenerate")

    monkeypatch.setattr(terminal, "iter_dim_date", forbidden)
    monkeypatch.setattr(terminal, "iter_market_calendar", forbidden)
    wh.build_gold()
    assert calendar_data(wh) == before


@pytest.mark.parametrize("new_end", ["2026-02-02", "2028-03-01"])
def test_calendar_append_generates_only_suffix_and_matches_full(
    warehouse, monkeypatch, new_end
):
    wh = warehouse
    wh.build_gold()
    seen = []
    for name in ("iter_dim_date", "iter_market_calendar"):
        original = getattr(terminal, name)

        def observe(start, end, *args, _original=original, **kwargs):
            seen.append(start)
            return _original(start, end, *args, **kwargs)

        monkeypatch.setattr(terminal, name, observe)
    wh.merge_silver([silver_row("CAL", new_end, 3.0, stamp="2026-04-01")])
    wh.build_gold()
    assert seen and all(str(start)[:10] == "2026-01-09" for start in seen)
    candidate = calendar_data(wh)
    wh.build_gold(full=True)
    assert calendar_data(wh) == candidate


@pytest.mark.parametrize(
    "kind",
    [
        "backfill",
        "retreat",
        "recession",
        "missing",
        "duplicate",
        "names",
        "progress",
        "rules",
    ],
)
def test_incompatible_or_damaged_calendars_recover_to_full(
    warehouse, monkeypatch, kind
):
    from dataclasses import replace
    from datetime import date

    wh = warehouse
    wh.build_gold()
    if kind == "backfill":
        wh.merge_silver([silver_row("CAL", "2017-12-01", 3.0, stamp="2026-04-01")])
    elif kind == "retreat":
        wh.merge_silver([silver_row("CAL", "2026-01-08", None, stamp="2026-04-01")])
    elif kind == "recession":
        wh.merge_silver([silver_row("USREC", "2025-12-01", 1.0, stamp="2026-04-01")])
    elif kind == "missing":
        wh.conn.execute("DELETE FROM gold_dim_date WHERE date='2019-01-01'")
        wh.conn.commit()
    elif kind == "duplicate":
        wh.conn.execute(
            "INSERT INTO gold_market_calendar SELECT * FROM gold_market_calendar WHERE calendar_name='NYSE' AND calendar_date='2019-01-02'"
        )
        wh.conn.execute(
            "DELETE FROM gold_market_calendar WHERE calendar_name='NYSE' AND calendar_date='2019-01-03'"
        )
        wh.conn.commit()
    elif kind == "names":
        wh.conn.execute(
            "UPDATE gold_market_calendar SET calendar_name='OTHER' WHERE calendar_name='NYSE' AND calendar_date='2019-01-02'"
        )
        wh.conn.commit()
    elif kind == "progress":
        cp = wh._load_checkpoints("gold_calendars")["calendar"]
        state = {**cp["state"], "end": "invalid"}
        wh._write_checkpoints_batch(
            "gold_calendars", [("calendar", "invalid", state, cp["config_hash"])]
        )
        wh.conn.commit()
    else:
        extra = replace(
            terminal.NYSE_ADHOC_CLOSURES[0],
            date=date(2025, 12, 24),
            name="Fixture Closure",
        )
        monkeypatch.setattr(
            terminal, "NYSE_ADHOC_CLOSURES", (*terminal.NYSE_ADHOC_CLOSURES, extra)
        )
    wh.build_gold()
    candidate = calendar_data(wh)
    wh.build_gold(full=True)
    assert calendar_data(wh) == candidate


def test_unverifiable_revision_disables_reuse(warehouse, monkeypatch):
    from fred_pipeline.io import gold_calendars

    wh = warehouse
    wh.build_gold()
    seen = []
    original = terminal.iter_dim_date

    def observe(*args, **kwargs):
        seen.append(args[0])
        return original(*args, **kwargs)

    monkeypatch.setattr(gold_calendars, "code_revision", lambda: "unknown")
    monkeypatch.setattr(terminal, "iter_dim_date", observe)
    wh.build_gold()
    wh.build_gold()
    assert len(seen) == 2 and all(str(day) == "2018-11-29" for day in seen)


def test_failed_calendar_append_rolls_back_all_gold_and_retries(warehouse, monkeypatch):
    wh = warehouse
    wh.build_gold()
    before = _gold_snapshot(wh)
    wh.merge_silver([silver_row("CAL", "2026-02-02", 3.0, stamp="2026-04-01")])
    original = wh._insert_calendar_rows

    def fail_after_market(table, rows):
        result = original(table, rows)
        if table == "gold_market_calendar":
            raise RuntimeError("injected append failure")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(wh, "_insert_calendar_rows", fail_after_market)
        with pytest.raises(RuntimeError, match="injected append"):
            wh.build_gold()
    assert _gold_snapshot(wh) == before
    wh.build_gold()
    candidate = calendar_data(wh)
    wh.build_gold(full=True)
    assert calendar_data(wh) == candidate
