"""Invented observations exercise the upstream/downstream report boundary."""

import json
import sqlite3
from pathlib import Path

import pytest

from fred_pipeline.report_snapshot import (
    build_snapshot,
    consumer_context,
    publish_snapshot,
    read_history,
)

CUTOFF = "2026-11-17T11:30:00+00:00"
SERIES = [
    {
        "source": "fred",
        "series_id": sid,
        "units": "percent",
        "kind": "yield",
        "max_age_days": 5,
        "source_url": "https://fred.stlouisfed.org/series/" + sid,
    }
    for sid in ["DGS2", "DGS10"]
]
CONFIG = {
    "version": 1,
    "series": SERIES,
    "spreads": [{"name": "2s10s", "long": "DGS10", "short": "DGS2"}],
}


def event(sid, day, value, captured="2026-11-17T10:00:00+00:00", **kw):
    return {
        "source": "fred",
        "series_id": sid,
        "observation_date": day,
        "value": value,
        "ingested_at": captured,
        "realtime_start": day,
        "is_missing": False,
        "is_deleted": False,
        "observation_event_id": f"{sid}-{day}-{captured}-{value}",
        **kw,
    }


def test_cutoff_preserves_revision_then_reversion_and_freezes_history():
    rows = [
        event("DGS2", "2026-11-16", 4),
        event("DGS10", "2026-11-16", 5),
        event("DGS2", "2026-11-16", 9, "2026-11-17T12:00:00Z"),
        event("DGS2", "2026-11-16", 4, "2026-11-17T13:00:00Z"),
    ]
    early = build_snapshot(rows, CONFIG, CUTOFF)
    assert early["observations"][0]["value"] == 4
    assert early["spreads"][0]["value_bp"] == 100
    middle = build_snapshot(rows, CONFIG, "2026-11-17T12:30:00Z")
    assert middle["observations"][0]["value"] == 9
    late = build_snapshot(rows, CONFIG, "2026-11-17T13:30:00Z")
    assert late["observations"][0]["value"] == 4
    assert build_snapshot(list(reversed(rows)), CONFIG, CUTOFF) == early
    assert early["snapshot_id"] != late["snapshot_id"]


def test_missing_and_deleted_states_do_not_fall_back_to_old_valid_version():
    rows = [
        event("DGS2", "2026-11-16", 4),
        event(
            "DGS2",
            "2026-11-16",
            None,
            "2026-11-17T11:00:00Z",
            is_missing=True,
            is_deleted=True,
        ),
    ]
    result = build_snapshot(rows, CONFIG, CUTOFF)
    assert result["observations"][0]["status"] == "missing"
    assert result["spreads"][0]["value_bp"] is None


def test_matching_dates_required_and_stale_metrics_are_labelled():
    rows = [event("DGS2", "2026-11-01", 4), event("DGS10", "2026-11-16", 5)]
    result = build_snapshot(rows, CONFIG, CUTOFF)
    assert result["observations"][0]["status"] == "stale"
    assert result["spreads"][0]["reason"] == "observation_dates_differ"


def test_changes_keep_reference_dates_and_units():
    rows = [event("DGS2", "2026-11-13", 4.1), event("DGS2", "2026-11-16", 4)]
    result = build_snapshot(rows, CONFIG, CUTOFF)
    metric = result["observations"][0]["changes"]["previous_observation"]
    assert metric["value"] == pytest.approx(-10)
    assert metric["units"] == "basis_points"
    assert metric["reference_date"] == "2026-11-13"


@pytest.mark.parametrize("captured", ["2026-11-17T10:00:00", "bad-time"])
def test_unknown_capture_time_refuses(captured):
    with pytest.raises(ValueError, match="timezone-aware"):
        build_snapshot([event("DGS2", "2026-11-16", 4, captured)], CONFIG, CUTOFF)


def test_future_vintage_is_not_known_at_cutoff():
    result = build_snapshot(
        [event("DGS2", "2026-11-16", 4, realtime_start="2026-11-18")], CONFIG, CUTOFF
    )
    assert result["observations"][0]["status"] == "unavailable"


def test_atomic_publication_is_immutable_and_consumer_checks_hash(tmp_path):
    packet = build_snapshot([event("DGS2", "2026-11-16", 4)], CONFIG, CUTOFF)
    path = publish_snapshot(packet, tmp_path)
    before = path.stat().st_mtime_ns
    assert publish_snapshot(packet, tmp_path) == path
    assert path.stat().st_mtime_ns == before
    assert "EcoMedallion" in consumer_context(path, CUTOFF)
    tampered = json.loads(path.read_text())
    tampered["observations"][0]["value"] = 99
    path.write_text(json.dumps(tampered))
    with pytest.raises(ValueError, match="checksum"):
        consumer_context(path, CUTOFF)
    with pytest.raises(ValueError, match="conflict"):
        publish_snapshot(packet, tmp_path)


def test_read_only_sqlite_never_creates_or_migrates(tmp_path):
    missing = tmp_path / "missing.db"
    with pytest.raises(sqlite3.OperationalError):
        read_history(CONFIG, sqlite_path=missing)
    assert not missing.exists()
    db = tmp_path / "source.db"
    with sqlite3.connect(db) as con:
        con.execute("CREATE TABLE meta_fred_series (series_id TEXT, units TEXT)")
        con.execute("INSERT INTO meta_fred_series VALUES ('DGS2', 'Percent')")
        con.execute(
            "CREATE TABLE silver_fred_observation_history (source TEXT, "
            "series_id TEXT, observation_date TEXT, value REAL, "
            "ingested_at TEXT, observation_event_id TEXT, realtime_start TEXT, "
            "is_missing INTEGER, is_deleted INTEGER)"
        )
        row = event("DGS2", "2026-11-16", 4)
        con.execute(
            "INSERT INTO silver_fred_observation_history VALUES "
            "(:source,:series_id,:observation_date,:value,:ingested_at,"
            ":observation_event_id,:realtime_start,:is_missing,:is_deleted)",
            row,
        )
    assert len(read_history(CONFIG, sqlite_path=db)) == 1
    assert Path(db).exists()
    with sqlite3.connect(db) as con:
        con.execute("UPDATE meta_fred_series SET units = 'Basis Points'")
    with pytest.raises(ValueError, match="units"):
        read_history(CONFIG, sqlite_path=db)


def test_packet_cutoff_and_freshness_are_checked_before_consumption(tmp_path):
    packet = build_snapshot([], CONFIG, CUTOFF)
    path = publish_snapshot(packet, tmp_path)
    with pytest.raises(ValueError, match="future-dated"):
        consumer_context(path, "2026-11-17T11:00:00Z")
    with pytest.raises(ValueError, match="too old"):
        consumer_context(path, "2026-11-19T11:30:00Z")


def test_price_returns_use_same_window_and_missing_history_is_explicit():
    config = json.loads(json.dumps(CONFIG))
    config["series"] = [{**SERIES[0], "kind": "price", "units": "USD"}]
    config["spreads"] = []
    rows = [event("DGS2", "2026-11-13", 100), event("DGS2", "2026-11-16", 110)]
    result = build_snapshot(rows, config, CUTOFF)["observations"][0]
    assert result["changes"]["previous_observation"]["value"] == pytest.approx(10)
    assert result["changes"]["five_observations"]["reason"] == "insufficient_history"


def test_ambiguous_capture_state_and_naive_cutoff_refuse():
    rows = [event("DGS2", "2026-11-16", 4), event("DGS2", "2026-11-16", 9)]
    with pytest.raises(ValueError, match="Conflicting states"):
        build_snapshot(rows, CONFIG, CUTOFF)
    with pytest.raises(ValueError, match="timezone-aware"):
        build_snapshot([], CONFIG, "2026-11-17T06:30:00")


def test_late_backfill_of_old_vintage_cannot_replace_newer_known_vintage():
    rows = [
        event("DGS2", "2026-11-13", 4, realtime_start="2026-11-16"),
        event(
            "DGS2", "2026-11-13", 3, "2026-11-17T11:00:00Z", realtime_start="2026-11-13"
        ),
    ]
    result = build_snapshot(rows, CONFIG, CUTOFF)
    assert result["observations"][0]["value"] == 4


def test_conflicting_old_clocks_refuse_independent_of_query_order():
    rows = [
        event("DGS2", "2026-11-16", 4),
        event("DGS2", "2026-11-16", 9),
        event("DGS2", "2026-11-16", 8, "2026-11-17T11:00:00Z"),
    ]
    for order in [rows, list(reversed(rows))]:
        with pytest.raises(ValueError, match="Conflicting states"):
            build_snapshot(order, CONFIG, CUTOFF)


def test_existing_warehouse_retries_revisions_and_cli_export_without_network(
    tmp_path, monkeypatch, capsys
):
    import socket
    from fred_pipeline.config import Environment, PipelineConfig
    from fred_pipeline.io.local_store import LocalWarehouse
    from fred_pipeline.report_snapshot import main

    monkeypatch.setattr(
        socket.socket, "connect", lambda *_a: pytest.fail("unexpected network")
    )
    database = tmp_path / "warehouse.db"
    warehouse = LocalWarehouse(
        PipelineConfig(environment=Environment.DEV, fred_api_key="fixture"),
        db_path=str(database),
    )
    warehouse.conn.execute(
        "INSERT INTO meta_fred_series (series_id,units) VALUES ('DGS2','Percent')"
    )
    warehouse.conn.commit()
    original = event("DGS2", "2026-11-16", 4)
    original.pop("observation_event_id")
    original.update(row_hash="original", raw_value="4", run_id="invented-original")
    warehouse.merge_silver([original])
    warehouse.merge_silver([original])
    correction = {
        **original,
        "value": 9,
        "row_hash": "correction",
        "raw_value": "9",
        "ingested_at": "2026-11-17T12:00:00Z",
        "run_id": "invented-correction",
    }
    warehouse.merge_silver([correction])
    warehouse.merge_silver(
        [
            {
                **original,
                "ingested_at": "2026-11-17T13:00:00Z",
                "run_id": "invented-reversion",
            }
        ]
    )
    warehouse.close()
    rows = read_history(CONFIG, sqlite_path=database)
    assert len(rows) == 3
    assert build_snapshot(rows, CONFIG, CUTOFF)["observations"][0]["value"] == 4
    assert (
        build_snapshot(rows, CONFIG, "2026-11-17T12:30:00Z")["observations"][0]["value"]
        == 9
    )
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(CONFIG))
    assert (
        main(
            [
                "export",
                "--sqlite",
                str(database),
                "--config",
                str(config_path),
                "--as-of",
                CUTOFF,
                "--output-dir",
                str(tmp_path / "packets"),
            ]
        )
        == 0
    )
    result = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert main(["context", "--snapshot", result["snapshot"], "--as-of", CUTOFF]) == 0
    assert "ecomedallion.market-report.v1" in capsys.readouterr().out


def test_large_input_retains_only_exact_calculation_window(tmp_path):
    from datetime import date, timedelta

    rows = [
        event("DGS2", (date(2020, 1, 1) + timedelta(days=i)).isoformat(), 4)
        for i in range(2000)
    ]
    packet = build_snapshot(rows, CONFIG, CUTOFF)
    assert len(packet["input_observations"]) == 22
    assert packet["observations"][0]["history_observations"] == 22
    assert publish_snapshot(packet, tmp_path).stat().st_size < 20000


def test_sql_cutoff_precedes_row_limit_and_preserves_microsecond_precision(
    tmp_path, monkeypatch
):
    from fred_pipeline.config import Environment, PipelineConfig
    from fred_pipeline.io.local_store import LocalWarehouse
    import fred_pipeline.report_snapshot as mod

    db = tmp_path / "history.db"
    wh = LocalWarehouse(
        PipelineConfig(environment=Environment.DEV, fred_api_key="fixture"),
        db_path=str(db),
    )
    wh.conn.execute(
        "INSERT INTO meta_fred_series (series_id, units) VALUES ('DGS2','Percent')"
    )
    wh.conn.commit()
    for i, captured in enumerate(
        [
            "2026-11-17T11:30:00.000100Z",
            "2026-11-17T11:30:00.000300Z",
            "2026-11-17T12:30:00Z",
        ]
    ):
        row = event("DGS2", "2026-11-16", i + 4, captured)
        row.update(row_hash=str(i), run_id=str(i))
        wh.merge_silver([row])
    wh.close()
    monkeypatch.setattr(mod, "MAX_ROWS", 1)
    rows = read_history(CONFIG, sqlite_path=db, as_of="2026-11-17T11:30:00.000200Z")
    assert len(rows) == 1 and rows[0]["value"] == 4


def test_v1_does_not_guess_non_fred_validity_semantics():
    config = json.loads(json.dumps(CONFIG))
    config["series"][0]["source"] = "ecb"
    with pytest.raises(ValueError, match="only FRED"):
        build_snapshot([], config, CUTOFF)


def test_funding_spread_uses_latest_common_date_and_exact_input_events():
    config = json.loads(json.dumps(CONFIG))
    config["series"][0]["series_id"] = "SOFR"
    config["series"][1]["series_id"] = "IORB"
    config["spreads"] = [{"name": "funding", "long": "SOFR", "short": "IORB"}]
    rows = [
        event("SOFR", "2026-11-13", 3.9),
        event("IORB", "2026-11-13", 3.9),
        event("IORB", "2026-11-16", 4.0),
    ]
    spread = build_snapshot(rows, config, CUTOFF)["spreads"][0]
    assert spread["observation_date"] == "2026-11-13"
    assert spread["value_bp"] == 0
    assert spread["input_event_ids"] == [
        rows[0]["observation_event_id"],
        rows[1]["observation_event_id"],
    ]


def test_fred_window_end_is_retained_but_not_reinterpreted_as_expiry():
    packet = build_snapshot(
        [event("DGS2", "2026-11-16", 4, realtime_end="2026-11-16")], CONFIG, CUTOFF
    )
    assert packet["observations"][0]["value"] == 4
    assert packet["input_observations"][0]["realtime_end"] == "2026-11-16"


def test_self_hashed_wrong_contract_shape_refuses(tmp_path):
    import hashlib

    packet = build_snapshot([], CONFIG, CUTOFF)
    packet["observations"] = "not a data panel"
    packet.pop("snapshot_id")
    data = (json.dumps(packet, sort_keys=True, separators=(",", ":")) + "\n").encode()
    packet["snapshot_id"] = hashlib.sha256(data).hexdigest()
    path = tmp_path / "bad.json"
    path.write_text(json.dumps(packet))
    with pytest.raises(ValueError, match="contract shape"):
        consumer_context(path, CUTOFF)
