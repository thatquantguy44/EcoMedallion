import importlib.util
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "macro_monitor",
    Path(__file__).resolve().parents[1] / "resources/dagster/macos/check_macro_run.py",
)
monitor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(monitor)


def test_daily_monitor_requires_schedule_lineage_and_followups(tmp_path):
    db = tmp_path / "runs.db"
    c = sqlite3.connect(db)
    c.executescript(
        "CREATE TABLE runs (id INTEGER PRIMARY KEY, run_id TEXT, status TEXT, pipeline_name TEXT, create_timestamp TEXT); CREATE TABLE run_tags (run_id TEXT, key TEXT, value TEXT);"
    )
    now = datetime(2026, 12, 4, 16, tzinfo=timezone.utc)
    assert monitor.assess(db, now)[0] == "missing"
    c.execute(
        "insert into runs values (1,'m','SUCCESS','macro_pipeline_job','2026-12-04 12:00:00')"
    )
    c.execute("insert into run_tags values ('m','macro/macro-scheduled','true')")
    c.commit()
    assert monitor.assess(db, now)[0] == "reconciliation"
    c.execute(
        "insert into runs values (2,'r','SUCCESS','metadata_reconciliation_job','2026-12-04 12:01:00')"
    )
    c.execute("insert into run_tags values ('r','macro/macro-run','m')")
    c.commit()
    assert monitor.assess(db, now)[0] == "health"
    c.execute(
        "insert into runs values (3,'h','SUCCESS','warehouse_health_job','2026-12-04 12:02:00')"
    )
    c.execute("insert into run_tags values ('h','macro/source-run','r')")
    c.commit()
    assert monitor.assess(db, now)[0] == "ok"
    c.close()
    assert (
        monitor.assess(db, datetime(2026, 12, 4, 13, tzinfo=timezone.utc))[0]
        == "waiting"
    )


def test_monitor_waits_until_first_expected_date(tmp_path):
    missing_db = tmp_path / "not-yet-created.db"
    now = datetime(2026, 12, 5, 16, tzinfo=timezone.utc)
    assert monitor.assess(missing_db, now, not_before=date(2026, 12, 6))[0] == "waiting"
    db = tmp_path / "runs.db"
    with sqlite3.connect(db) as c:
        c.executescript(
            "CREATE TABLE runs (id INTEGER PRIMARY KEY, run_id TEXT, status TEXT, pipeline_name TEXT, create_timestamp TEXT); CREATE TABLE run_tags (run_id TEXT, key TEXT, value TEXT);"
        )
    next_day = datetime(2026, 12, 6, 16, tzinfo=timezone.utc)
    assert monitor.assess(db, next_day, not_before=date(2026, 12, 6))[0] == "missing"
