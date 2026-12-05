"""Inspect scheduled macro evidence and notify the current Mac user of missing runs."""

import argparse
import json
import sqlite3
import subprocess
from datetime import date, datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo


def assess(db, now, zone="America/New_York", deadline_hour=10, not_before=None):
    local = now.astimezone(ZoneInfo(zone))
    if not_before is not None and local.date() < not_before:
        return "waiting", "Monitoring starts on the first scheduled date."
    if local.time() < time(deadline_hour):
        return "waiting", "The daily macro deadline has not yet arrived."
    midnight = datetime.combine(
        local.date(), time.min, tzinfo=ZoneInfo(zone)
    ).astimezone(timezone.utc)
    end = datetime.combine(local.date(), time.max, tzinfo=ZoneInfo(zone)).astimezone(
        timezone.utc
    )
    start_s, end_s = (d.strftime("%Y-%m-%d %H:%M:%S") for d in (midnight, end))
    with sqlite3.connect(
        db.resolve().as_uri() + "?mode=ro", uri=True, timeout=3
    ) as conn:
        rows = conn.execute(
            """SELECT r.run_id, r.status FROM runs r JOIN run_tags t ON t.run_id=r.run_id
            WHERE r.pipeline_name='macro_pipeline_job' AND t.key='macro/macro-scheduled' AND t.value='true'
            AND r.create_timestamp >= ? AND r.create_timestamp <= ? ORDER BY r.id DESC LIMIT 1""",
            (start_s, end_s),
        ).fetchall()
        if not rows:
            return "missing", "No scheduled macro run has been recorded today."
        run_id, status = rows[0]
        if status != "SUCCESS":
            if status in ("QUEUED", "STARTING", "STARTED", "CANCELING", "NOT_STARTED"):
                return "running", f"Today's scheduled macro run is {status.lower()}."
            return "failed", "Today's scheduled macro run did not succeed."
        recon = conn.execute(
            """SELECT r.run_id, r.status FROM runs r JOIN run_tags t ON t.run_id=r.run_id
             WHERE t.key='macro/macro-run' AND t.value=? AND r.pipeline_name='metadata_reconciliation_job'
             ORDER BY r.id DESC LIMIT 1""",
            (run_id,),
        ).fetchone()
        if not recon or recon[1] != "SUCCESS":
            return (
                "reconciliation",
                "Macro succeeded; reconciliation is missing or not successful.",
            )
        health = conn.execute(
            """SELECT r.status FROM runs r JOIN run_tags t ON t.run_id=r.run_id
             WHERE t.key='macro/source-run' AND t.value=? AND r.pipeline_name='warehouse_health_job'
             ORDER BY r.id DESC LIMIT 1""",
            (recon[0],),
        ).fetchone()
        if not health or health[0] != "SUCCESS":
            return (
                "health",
                "Macro and reconciliation succeeded; health is missing or not successful.",
            )
    return "ok", "Today's scheduled macro, reconciliation, and health checks succeeded."


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dagster-home", type=Path, required=True)
    p.add_argument("--zone", default="America/New_York")
    p.add_argument("--deadline-hour", type=int, default=10, choices=range(24))
    p.add_argument("--not-before", type=date.fromisoformat)
    p.add_argument("--notify", action="store_true")
    args = p.parse_args()
    try:
        code, message = assess(
            args.dagster_home / "history/runs.db",
            datetime.now(timezone.utc),
            args.zone,
            args.deadline_hour,
            args.not_before,
        )
    except (sqlite3.Error, OSError, ValueError):
        code, message = "unknown", "Cannot inspect the Dagster run ledger."
    state_file = args.dagster_home / "macro-monitor-status.json"
    previous = None
    try:
        previous = json.loads(state_file.read_text())
    except (OSError, ValueError):
        pass
    now = datetime.now(timezone.utc)
    state = {
        "date": now.astimezone(ZoneInfo(args.zone)).date().isoformat(),
        "status": code,
        "message": message,
        "checked_at_utc": now.isoformat(),
    }
    temp = state_file.with_suffix(".tmp")
    temp.write_text(json.dumps(state) + "\n")
    temp.chmod(0o600)
    temp.replace(state_file)
    if (
        args.notify
        and code not in ("ok", "waiting")
        and (
            not previous
            or previous.get("status") != code
            or previous.get("date") != state["date"]
        )
    ):
        # User-facing text is fixed above and never contains database content.
        subprocess.run(
            [
                "osascript",
                "-e",
                f'display notification "{message}" with title "EcoMedallion macro"',
            ],
            check=False,
        )
    print(json.dumps(state))
    return 0 if code in ("ok", "waiting") else 1


if __name__ == "__main__":
    raise SystemExit(main())
